"""Lightweight Local Web Server for the Unified Steam VN HTML Dashboard.

Zero external web framework dependencies (uses Python stdlib ThreadingHTTPServer).
Serves `docs/index.html` and powers Local-Mode APIs:
- Instant SQL search across all 269,000+ Steam Games/DLCs in DuckDB (< 15ms)
- Full Wishlist CRUD (target_price_vnd + min_discount_pct [default 70%] + is_active) -> data/wishlist.csv
- On-Demand Steam Intro & PC System Requirements fetch + permanent DuckDB cache (dim_game_details)
- 1-click incremental pipeline run & 1-click Git sync for `data/wishlist.csv` to GitHub
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import subprocess
import sys
import urllib.parse
from datetime import date, datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from src.dashboard import _df_to_records, _fetch_wishlist_history, generate_html_dashboard
from src.extract import build_session, fetch_steam_vn_prices_batch
from src.game_details import ensure_game_details_cached
from src.transform import classify_price_tier_vnd
from src.warehouse import query_gold_marts

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("steam_server")

BASE_DIR = Path(__file__).resolve().parent.parent
WAREHOUSE_PATH = BASE_DIR / "data" / "warehouse" / "steam_vn.duckdb"
WISHLIST_CSV = BASE_DIR / "data" / "wishlist.csv"
DOCS_DIR = BASE_DIR / "docs"
INDEX_HTML = DOCS_DIR / "index.html"


def _parse_optional_int(val: Any) -> int | None:
    if val is None:
        return None
    s = str(val).strip()
    if not s or s.lower() in {"none", "nan", "null"}:
        return None
    try:
        n = int(float(s))
        return n if n > 0 else None
    except ValueError:
        return None


def _parse_min_discount(val: Any, default: int = 70) -> int:
    if val is None or str(val).strip() == "":
        return default
    try:
        n = int(float(str(val).strip()))
        return max(1, min(100, n))
    except ValueError:
        return default


def _parse_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    return str(val).strip().lower() in {"true", "1", "yes", "y"}


def read_wishlist_csv(csv_path: Path = WISHLIST_CSV) -> list[dict[str, Any]]:
    """Read data/wishlist.csv into normalized JSON-ready dicts."""
    if not csv_path.exists():
        return []
    rows: list[dict[str, Any]] = []
    with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            name = (r.get("game_name") or "").strip()
            if not name:
                continue
            rows.append(
                {
                    "game_name": name,
                    "target_price_vnd": _parse_optional_int(r.get("target_price_vnd")),
                    "min_discount_pct": _parse_min_discount(r.get("min_discount_pct"), 70),
                    "is_active": _parse_bool(r.get("is_active", "true")),
                }
            )
    return rows


def write_wishlist_csv(rows: list[dict[str, Any]], csv_path: Path = WISHLIST_CSV) -> list[dict[str, Any]]:
    """Deduplicate, normalize, and persist wishlist rows cleanly to data/wishlist.csv."""
    dedup: dict[str, dict[str, Any]] = {}
    for r in rows:
        name = str(r.get("game_name") or "").strip()
        if not name:
            continue
        dedup[name.lower()] = {
            "game_name": name,
            "target_price_vnd": _parse_optional_int(r.get("target_price_vnd")),
            "min_discount_pct": _parse_min_discount(r.get("min_discount_pct"), 70),
            "is_active": _parse_bool(r.get("is_active", True)),
        }
    cleaned = list(dedup.values())
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f, fieldnames=["game_name", "target_price_vnd", "min_discount_pct", "is_active"]
        )
        writer.writeheader()
        for item in cleaned:
            writer.writerow(
                {
                    "game_name": item["game_name"],
                    "target_price_vnd": "" if item["target_price_vnd"] is None else item["target_price_vnd"],
                    "min_discount_pct": item["min_discount_pct"],
                    "is_active": "true" if item["is_active"] else "false",
                }
            )
    return cleaned


def _resolve_single_game(
    con: duckdb.DuckDBPyConnection,
    game_name: str,
    hinted_app_id: int | None = None,
) -> tuple[int | None, str, str]:
    """Resolve a wishlist game_name to (app_id, matched_title, app_type) via DuckDB or Steam search."""
    if hinted_app_id:
        row = con.execute(
            "SELECT app_id, title, app_type FROM dim_all_steam_games WHERE app_id = ? LIMIT 1",
            [int(hinted_app_id)],
        ).fetchone()
        if row:
            return int(row[0]), str(row[1]), str(row[2] or "game")
        return int(hinted_app_id), game_name, "game"

    row = con.execute(
        "SELECT app_id, title, app_type FROM dim_all_steam_games WHERE LOWER(title) = LOWER(?) LIMIT 1",
        [game_name],
    ).fetchone()
    if row:
        return int(row[0]), str(row[1]), str(row[2] or "game")

    row = con.execute(
        """
        SELECT app_id, title, app_type
        FROM dim_all_steam_games
        WHERE title ILIKE ?
        ORDER BY CASE WHEN LOWER(title) LIKE LOWER(?) THEN 0 ELSE 1 END, LENGTH(title) ASC
        LIMIT 1
        """,
        [f"%{game_name}%", f"{game_name}%"],
    ).fetchone()
    if row:
        return int(row[0]), str(row[1]), str(row[2] or "game")

    # Fallback: Steam storesearch API
    try:
        resp = build_session().get(
            "https://store.steampowered.com/api/storesearch/",
            params={"term": game_name, "l": "english", "cc": "vn"},
            timeout=10,
        )
        if resp.status_code == 200:
            items = (resp.json() or {}).get("items") or []
            if items:
                top = items[0]
                return int(top["id"]), str(top.get("name", game_name)), "game"
    except Exception:
        pass
    return None, game_name, "game"


def sync_wishlist_instant(
    rows: list[dict[str, Any]],
    app_id_hints: dict[str, int] | None = None,
    csv_path: Path = WISHLIST_CSV,
    warehouse_path: Path = WAREHOUSE_PATH,
    fetch_live_prices: bool = True,
) -> list[dict[str, Any]]:
    """
    Save data/wishlist.csv AND immediately sync DuckDB `dim_wishlist` + fetch live Steam VNĐ
    prices (and game details) for any newly added games so Tab 1 updates instantly (< 1s).
    """
    saved = write_wishlist_csv(rows, csv_path=csv_path)
    if not warehouse_path.exists():
        return saved

    hints = {k.lower(): int(v) for k, v in (app_id_hints or {}).items() if v}
    today_str = date.today().isoformat()
    resolved_rows: list[dict[str, Any]] = []

    with duckdb.connect(str(warehouse_path)) as con:
        max_dt_row = con.execute("SELECT MAX(snapshot_date) FROM fact_daily_prices").fetchone()
        snap_date = str(max_dt_row[0]) if max_dt_row and max_dt_row[0] else today_str

        for item in saved:
            hint_id = hints.get(item["game_name"].lower())
            aid, matched_title, app_type = _resolve_single_game(con, item["game_name"], hint_id)
            if aid is not None:
                resolved_rows.append(
                    {
                        "app_id": aid,
                        "wishlist_name": item["game_name"],
                        "matched_title": matched_title,
                        "app_type": app_type,
                        "target_price_vnd": item["target_price_vnd"],
                        "min_discount_pct": item["min_discount_pct"],
                        "is_active": item["is_active"],
                    }
                )

        # Refresh dim_wishlist immediately (dedup by app_id, keeping latest entry)
        dedup_wl: dict[int, dict[str, Any]] = {r["app_id"]: r for r in resolved_rows}
        con.execute("DELETE FROM dim_wishlist;")
        for r in dedup_wl.values():
            con.execute(
                """
                INSERT INTO dim_wishlist (
                    app_id, wishlist_name, matched_title, target_price_vnd, min_discount_pct, is_active, updated_date
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    r["app_id"],
                    r["wishlist_name"],
                    r["matched_title"],
                    r["target_price_vnd"],
                    r["min_discount_pct"],
                    r["is_active"],
                    snap_date,
                ],
            )

        # Check which wishlist AppIDs are missing today's price in fact_daily_prices
        priced_ids = {
            int(x[0])
            for x in con.execute(
                "SELECT app_id FROM fact_daily_prices WHERE snapshot_date = ?", [snap_date]
            ).fetchall()
        }
        missing_ids = [aid for aid in dedup_wl.keys() if aid not in priced_ids]

    # Fetch live VNĐ prices outside DuckDB lock so we keep DB lock short
    if fetch_live_prices and missing_ids:
        try:
            price_map = fetch_steam_vn_prices_batch(missing_ids, cc="vn", delay_sec=0.0, timeout_sec=12)
            with duckdb.connect(str(warehouse_path)) as con:
                for aid in missing_ids:
                    r = dedup_wl[aid]
                    p = price_map.get(aid, {"initial_vnd": 0, "final_vnd": 0, "discount_pct": 0})
                    init_v = int(p.get("initial_vnd", 0) or 0)
                    final_v = int(p.get("final_vnd", 0) or 0)
                    disc_p = int(p.get("discount_pct", 0) or 0)
                    con.execute(
                        """
                        INSERT INTO fact_daily_prices (
                            snapshot_date, app_id, title, app_type, event_source,
                            initial_vnd, final_vnd, discount_pct, price_tier_vnd,
                            steam_rating_pct, deal_rating, steam_url
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (snapshot_date, app_id) DO UPDATE SET
                            initial_vnd = excluded.initial_vnd,
                            final_vnd = excluded.final_vnd,
                            discount_pct = excluded.discount_pct,
                            price_tier_vnd = excluded.price_tier_vnd;
                        """,
                        [
                            snap_date,
                            aid,
                            r["matched_title"],
                            r["app_type"],
                            "Wishlist Tracked",
                            init_v,
                            final_v,
                            disc_p,
                            classify_price_tier_vnd(final_v),
                            None,
                            None,
                            f"https://store.steampowered.com/app/{aid}/",
                        ],
                    )
            ensure_game_details_cached(warehouse_path, missing_ids, max_new_fetches=3, delay_sec=0.1)
        except Exception as exc:
            logger.warning("Instant Steam price fetch for newly added wishlist items failed: %s", exc)

    return saved


def search_catalog_duckdb(
    query: str,
    app_type: str = "all",
    limit: int = 60,
    warehouse_path: Path = WAREHOUSE_PATH,
) -> list[dict[str, Any]]:
    """Instant SQL search across all 269,000+ Steam Games/DLCs in DuckDB."""
    if not warehouse_path.exists():
        return []
    q = query.strip()
    lim = max(1, min(200, int(limit)))
    clauses: list[str] = []
    params: list[Any] = []

    if app_type and app_type != "all":
        clauses.append("app_type = ?")
        params.append(app_type)

    if q:
        clauses.append("(title ILIKE ? OR CAST(app_id AS VARCHAR) = ?)")
        params.extend([f"%{q}%", q])

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    if q:
        order_sql = "ORDER BY CASE WHEN LOWER(title) = LOWER(?) THEN 0 WHEN LOWER(title) LIKE LOWER(?) THEN 1 ELSE 2 END, LENGTH(title) ASC, title ASC"
        params.extend([q, f"{q}%"])
    else:
        order_sql = "ORDER BY last_seen_date DESC, app_id DESC"

    sql = f"""
        SELECT app_id, title, app_type, steam_url
        FROM dim_all_steam_games
        {where_sql}
        {order_sql}
        LIMIT {lim};
    """
    with duckdb.connect(str(warehouse_path), read_only=True) as con:
        df = con.execute(sql, params).df()
    return _df_to_records(df)


def get_or_fetch_game_detail(app_id: int, warehouse_path: Path = WAREHOUSE_PATH) -> dict[str, Any]:
    """Read game intro & PC requirements from DuckDB cache; fetch On-Demand from Steam if missing."""
    if not warehouse_path.exists():
        return {"app_id": app_id, "found": False}

    def _read_row() -> dict[str, Any] | None:
        with duckdb.connect(str(warehouse_path), read_only=True) as con:
            df = con.execute(
                """
                SELECT
                    d.app_id,
                    COALESCE(g.title, 'App ' || CAST(d.app_id AS VARCHAR)) AS title,
                    COALESCE(g.app_type, 'game') AS app_type,
                    d.header_image_url,
                    d.short_description,
                    d.genres,
                    d.developers,
                    d.publishers,
                    d.release_date_text,
                    d.pc_min_requirements,
                    d.pc_rec_requirements,
                    d.fetched_at_date,
                    'https://store.steampowered.com/app/' || CAST(d.app_id AS VARCHAR) || '/' AS steam_url
                FROM dim_game_details d
                LEFT JOIN dim_all_steam_games g ON d.app_id = g.app_id
                WHERE d.app_id = ?;
                """,
                [int(app_id)],
            ).df()
        recs = _df_to_records(df)
        return recs[0] if recs else None

    row = _read_row()
    if row is None:
        ensure_game_details_cached(warehouse_path, [int(app_id)], max_new_fetches=1, delay_sec=0.0)
        row = _read_row()

    if row is None:
        return {
            "app_id": int(app_id),
            "found": False,
            "steam_url": f"https://store.steampowered.com/app/{int(app_id)}/",
        }
    row["found"] = True
    return row


def check_git_remote_ready(base_dir: Path = BASE_DIR) -> tuple[bool, str]:
    """Check whether base_dir is a git repository with an `origin` remote configured."""
    try:
        r = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            cwd=str(base_dir),
            capture_output=True,
            text=True,
            timeout=5,
        )
        if r.returncode == 0 and r.stdout.strip():
            return True, r.stdout.strip()
        return False, ""
    except Exception:
        return False, ""


def sync_wishlist_to_github(base_dir: Path = BASE_DIR) -> dict[str, Any]:
    """Safely stage ONLY data/wishlist.csv, commit if changed, and push to origin."""
    ready, remote = check_git_remote_ready(base_dir)
    if not ready:
        return {
            "ok": False,
            "message": "Dự án chưa kết nối với GitHub remote (origin). Hãy chạy `git init` & `git remote add origin <repo-url>` trước khi đồng bộ.",
        }
    try:
        add_p = subprocess.run(
            ["git", "add", "data/wishlist.csv"],
            cwd=str(base_dir),
            capture_output=True,
            text=True,
            timeout=15,
        )
        if add_p.returncode != 0:
            return {"ok": False, "message": f"Lỗi git add: {add_p.stderr.strip()}"}

        diff_p = subprocess.run(
            ["git", "diff", "--cached", "--quiet", "--", "data/wishlist.csv"],
            cwd=str(base_dir),
            capture_output=True,
            text=True,
            timeout=10,
        )
        if diff_p.returncode == 0:
            return {"ok": True, "message": "Wishlist trên GitHub đã khớp với máy local (không có thay đổi mới)."}

        commit_p = subprocess.run(
            ["git", "commit", "-m", "chore: update Steam wishlist.csv from local UI", "--", "data/wishlist.csv"],
            cwd=str(base_dir),
            capture_output=True,
            text=True,
            timeout=15,
        )
        if commit_p.returncode != 0:
            return {"ok": False, "message": f"Lỗi git commit: {(commit_p.stderr or commit_p.stdout).strip()}"}

        push_p = subprocess.run(
            ["git", "push"],
            cwd=str(base_dir),
            capture_output=True,
            text=True,
            timeout=30,
        )
        if push_p.returncode != 0:
            return {"ok": False, "message": f"Đã commit local nhưng git push lỗi: {(push_p.stderr or push_p.stdout).strip()}"}

        return {
            "ok": True,
            "message": f"Đã đồng bộ data/wishlist.csv lên GitHub ({remote})! GitHub Actions sẽ tự quét giá & cập nhật GitHub Pages.",
        }
    except Exception as exc:
        return {"ok": False, "message": f"Lỗi đồng bộ Git: {exc}"}


def build_live_dashboard_payload(
    warehouse_path: Path = WAREHOUSE_PATH,
    wishlist_csv: Path = WISHLIST_CSV,
) -> dict[str, Any]:
    """Assemble live JSON payload from DuckDB Gold Marts + current data/wishlist.csv."""
    wishlist_raw = read_wishlist_csv(wishlist_csv)
    if not warehouse_path.exists():
        return {
            "snapshot_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
            "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "stats": {},
            "wishlist": [],
            "wishlist_raw": wishlist_raw,
            "wishlist_history": [],
            "top10": [],
            "events": [],
            "event_deals": [],
            "price_tiers": [],
            "catalog": [],
            "runs": [],
        }

    marts = query_gold_marts(warehouse_path)
    runs_df = marts["runs"]
    wl_df = marts["wishlist"]
    live_wl_on_sale = int((wl_df["discount_pct"] > 0).sum()) if not wl_df.empty else 0
    live_wl_notify = (
        int(wl_df["should_notify"].astype(bool).sum())
        if not wl_df.empty and "should_notify" in wl_df.columns
        else 0
    )
    if not runs_df.empty:
        latest = runs_df.iloc[0]
        snapshot_date = str(latest["snapshot_date"])
        stats = {
            "catalog_total": int(latest["catalog_total"]),
            "new_apps_added": int(latest["new_apps_added"]),
            "deals_count": int(latest["deals_count"]),
            "events_count": int(latest["events_count"]),
            "wishlist_on_sale": live_wl_on_sale,
            "wishlist_hit_target": live_wl_notify,
        }
    else:
        snapshot_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        stats = {
            "wishlist_on_sale": live_wl_on_sale,
            "wishlist_hit_target": live_wl_notify,
        }

    return {
        "snapshot_date": snapshot_date,
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "stats": stats,
        "wishlist": _df_to_records(marts["wishlist"]),
        "wishlist_raw": wishlist_raw,
        "wishlist_history": _fetch_wishlist_history(warehouse_path),
        "top10": _df_to_records(marts["top10"]),
        "events": _df_to_records(marts["events"]),
        "event_deals": _df_to_records(marts["event_deals"].head(160)),
        "price_tiers": _df_to_records(marts["price_tiers"]),
        "catalog": _df_to_records(marts["catalog_sample"]),
        "runs": _df_to_records(runs_df.head(10)),
    }


def _ensure_index_html() -> Path:
    if INDEX_HTML.exists():
        return INDEX_HTML
    if WAREHOUSE_PATH.exists():
        payload = build_live_dashboard_payload()
        marts = query_gold_marts(WAREHOUSE_PATH)
        return generate_html_dashboard(
            marts=marts,
            stats=payload["stats"],
            warehouse_path=WAREHOUSE_PATH,
            docs_dir=DOCS_DIR,
            snapshot_date=payload["snapshot_date"],
        )
    raise FileNotFoundError("docs/index.html not found. Run `python -m src.pipeline` first.")


class SteamDashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        logger.info("%s - %s", self.address_string(), format % args)

    def _send_json(self, data: Any, status: int = HTTPStatus.OK) -> None:
        body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html_bytes: bytes) -> None:
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(html_bytes)))
        self.end_headers()
        self.wfile.write(html_bytes)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8")
        return json.loads(raw) if raw.strip() else {}

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        try:
            if path in {"/", "/index.html"}:
                html_path = _ensure_index_html()
                self._send_html(html_path.read_bytes())
                return

            if path == "/api/health":
                git_ready, _ = check_git_remote_ready()
                cat_total = 0
                if WAREHOUSE_PATH.exists():
                    with duckdb.connect(str(WAREHOUSE_PATH), read_only=True) as con:
                        cat_total = int(con.execute("SELECT COUNT(*) FROM dim_all_steam_games").fetchone()[0])
                self._send_json(
                    {
                        "ok": True,
                        "mode": "local",
                        "catalog_total": cat_total,
                        "wishlist_count": len(read_wishlist_csv()),
                        "git_remote_ready": git_ready,
                    }
                )
                return

            if path == "/api/dashboard-data":
                self._send_json(build_live_dashboard_payload())
                return

            if path == "/api/wishlist":
                self._send_json({"items": read_wishlist_csv()})
                return

            if path == "/api/catalog/search":
                q = (qs.get("q") or [""])[0]
                app_type = (qs.get("type") or ["all"])[0]
                limit = int((qs.get("limit") or ["60"])[0])
                results = search_catalog_duckdb(q, app_type=app_type, limit=limit)
                self._send_json({"results": results, "query": q})
                return

            if path.startswith("/api/game-detail/"):
                aid_str = path.rsplit("/", 1)[-1]
                if not aid_str.isdigit():
                    self._send_json({"error": "Invalid app_id"}, status=HTTPStatus.BAD_REQUEST)
                    return
                detail = get_or_fetch_game_detail(int(aid_str))
                self._send_json(detail)
                return

            self._send_json({"error": "Not Found"}, status=HTTPStatus.NOT_FOUND)
        except Exception as exc:
            logger.exception("GET %s failed", path)
            self._send_json({"error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        try:
            body = self._read_json_body()

            if path == "/api/wishlist/add":
                game_name = str(body.get("game_name") or "").strip()
                if not game_name:
                    self._send_json({"ok": False, "error": "Thiếu tên game."}, status=HTTPStatus.BAD_REQUEST)
                    return
                app_id_hint = _parse_optional_int(body.get("app_id"))
                rows = read_wishlist_csv()
                rows.append(
                    {
                        "game_name": game_name,
                        "target_price_vnd": body.get("target_price_vnd"),
                        "min_discount_pct": body.get("min_discount_pct", 70),
                        "is_active": body.get("is_active", True),
                    }
                )
                hints = {game_name: app_id_hint} if app_id_hint else None
                saved = sync_wishlist_instant(rows, app_id_hints=hints)
                dashboard = build_live_dashboard_payload()
                self._send_json(
                    {
                        "ok": True,
                        "items": saved,
                        "dashboard": dashboard,
                        "message": f"Đã thêm '{game_name}' & cập nhật giá VNĐ ngay vào Wishlist!",
                    }
                )
                return

            if path == "/api/wishlist/save":
                items = body.get("items")
                if not isinstance(items, list):
                    self._send_json({"ok": False, "error": "Danh sách items không hợp lệ."}, status=HTTPStatus.BAD_REQUEST)
                    return
                saved = sync_wishlist_instant(items)
                dashboard = build_live_dashboard_payload()
                self._send_json(
                    {
                        "ok": True,
                        "items": saved,
                        "dashboard": dashboard,
                        "message": f"Đã lưu & cập nhật {len(saved)} game trong Wishlist!",
                    }
                )
                return

            if path == "/api/wishlist/delete":
                game_name = str(body.get("game_name") or "").strip().lower()
                rows = [r for r in read_wishlist_csv() if r["game_name"].lower() != game_name]
                saved = sync_wishlist_instant(rows, fetch_live_prices=False)
                dashboard = build_live_dashboard_payload()
                self._send_json(
                    {
                        "ok": True,
                        "items": saved,
                        "dashboard": dashboard,
                        "message": "Đã xóa game khỏi Wishlist & cập nhật bảng ngay.",
                    }
                )
                return

            if path == "/api/pipeline/run":
                send_email = bool(body.get("send_email", False))
                cmd = [sys.executable, "-m", "src.pipeline"]
                if send_email:
                    cmd.append("--send-email")
                proc = subprocess.run(
                    cmd,
                    cwd=str(BASE_DIR),
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=240,
                )
                log_tail = "\n".join(((proc.stdout or "") + "\n" + (proc.stderr or "")).strip().splitlines()[-12:])
                self._send_json(
                    {
                        "ok": proc.returncode == 0,
                        "returncode": proc.returncode,
                        "log_tail": log_tail,
                    }
                )
                return

            if path == "/api/git/sync-wishlist":
                res = sync_wishlist_to_github()
                self._send_json(res)
                return

            self._send_json({"error": "Not Found"}, status=HTTPStatus.NOT_FOUND)
        except Exception as exc:
            logger.exception("POST %s failed", path)
            self._send_json({"ok": False, "error": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)


def run_server(host: str = "127.0.0.1", port: int = 8000) -> None:
    server = ThreadingHTTPServer((host, port), SteamDashboardHandler)
    logger.info("Steam VN Unified HTML Dashboard running at http://%s:%d", host, port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Shutting down server...")
    finally:
        server.server_close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run local Steam VN HTML Dashboard server.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    run_server(host=args.host, port=args.port)


if __name__ == "__main__":
    main()
