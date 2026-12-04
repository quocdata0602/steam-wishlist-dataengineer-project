"""Transform & Data Quality layer (Silver Data Lake — partitioned Snappy Parquet)."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)

ALLOWED_APP_TYPES = {"game", "dlc", "soundtrack", "music"}
EXCLUDED_APP_TYPES = {"video", "advertising", "demo", "hardware", "episode", "series", "software", "mod"}
EXCLUDED_NAME_REGEX = re.compile(
    r"\b(trailer|teaser|playtest|demo|benchmark|dedicated server|sdk|soundtrack preview)\b",
    re.IGNORECASE,
)


@dataclass
class DataQualityReport:
    raw_count: int
    excluded_non_game_count: int
    duplicate_count: int
    invalid_price_count: int
    clean_count: int

    @property
    def pass_rate_pct(self) -> float:
        if self.raw_count == 0:
            return 0.0
        return round((self.clean_count / self.raw_count) * 100.0, 2)


def is_excluded_asset(name: str, app_type: str = "game") -> bool:
    """Reject trailers, videos, demos, playtests, hardware, and advertisements."""
    t = str(app_type or "game").strip().lower()
    if t in EXCLUDED_APP_TYPES:
        return True
    if not name or not name.strip():
        return True
    return bool(EXCLUDED_NAME_REGEX.search(name))


def normalize_app_type(name: str, raw_type: str = "game") -> str:
    t = str(raw_type or "game").strip().lower()
    if t == "music" or "soundtrack" in name.lower() or " ost" in name.lower():
        return "soundtrack"
    if t == "dlc":
        return "dlc"
    return "game"


def classify_price_tier_vnd(price_vnd: int) -> str:
    if price_vnd <= 0:
        return "Miễn phí / F2P"
    if price_vnd < 100_000:
        return "< 100k₫"
    if price_vnd < 300_000:
        return "100k - 300k₫"
    if price_vnd < 600_000:
        return "300k - 600k₫"
    return "> 600k₫"


def build_silver_catalog(
    raw_catalog: list[dict[str, Any]],
    extra_apps: list[dict[str, Any]],
    silver_dir: Path,
    run_date: str,
) -> tuple[pd.DataFrame, Path]:
    """Clean, filter out non-game clutter, deduplicate, and write Parquet catalog."""
    combined = list(raw_catalog) + list(extra_apps)
    rows: list[dict[str, Any]] = []
    seen_ids: set[int] = set()

    for item in combined:
        aid = item.get("app_id")
        name = str(item.get("name") or item.get("title") or "").strip()
        raw_type = str(item.get("app_type", "game")).strip().lower()
        if not aid or is_excluded_asset(name, raw_type):
            continue
        aid = int(aid)
        if aid in seen_ids:
            continue
        seen_ids.add(aid)
        rows.append(
            {
                "app_id": aid,
                "title": re.sub(r"\s+", " ", name),
                "app_type": normalize_app_type(name, raw_type),
                "steam_url": f"https://store.steampowered.com/app/{aid}/",
                "catalog_source": str(item.get("catalog_source", "steam")),
            }
        )

    df = pd.DataFrame(
        rows,
        columns=["app_id", "title", "app_type", "steam_url", "catalog_source"],
    )
    out_dir = silver_dir / "steam_catalog" / f"dt={run_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "catalog.parquet"
    df.to_parquet(out_path, index=False, compression="snappy")
    logger.info("Wrote Silver Parquet catalog (%d clean Game/DLC/OST apps) -> %s", len(df), out_path)
    return df, out_path


def build_silver_daily_prices(
    deals: list[dict[str, Any]],
    wishlist: list[dict[str, Any]],
    top10_all: list[dict[str, Any]],
    vn_price_map: dict[int, dict[str, Any]],
    title_lookup: dict[int, tuple[str, str]],
    silver_dir: Path,
    run_date: str,
) -> tuple[pd.DataFrame, DataQualityReport, Path]:
    """Merge all tracked Steam AppIDs with official Steam VN VNĐ prices into Silver Parquet."""
    # Collect unified candidate records keyed by app_id (deals first, enriched by wishlist/top10)
    raw_list: list[dict[str, Any]] = []

    for d in deals:
        raw_list.append(
            {
                "app_id": int(d["app_id"]),
                "title": str(d.get("title", "")).strip(),
                "app_type": "game",
                "event_source": str(d.get("event_source", "Steam Store Sale")),
                "fallback_initial_vnd": int(d.get("initial_vnd") or 0),
                "fallback_final_vnd": int(d.get("final_vnd") or 0),
                "fallback_discount_pct": int(d.get("discount_pct") or 0),
                "steam_rating_pct": d.get("steam_rating_pct"),
                "deal_rating": d.get("deal_rating"),
            }
        )

    for w in wishlist:
        raw_list.append(
            {
                "app_id": int(w["app_id"]),
                "title": str(w.get("matched_title") or w.get("wishlist_name") or "").strip(),
                "app_type": str(w.get("app_type", "game")),
                "event_source": "Wishlist",
                "fallback_initial_vnd": 0,
                "fallback_final_vnd": 0,
                "fallback_discount_pct": 0,
                "steam_rating_pct": None,
                "deal_rating": None,
            }
        )

    for t in top10_all:
        raw_list.append(
            {
                "app_id": int(t["app_id"]),
                "title": str(t.get("title", "")).strip(),
                "app_type": "game",
                "event_source": f"Steam {t.get('chart_type', 'Top 10')}",
                "fallback_initial_vnd": 0,
                "fallback_final_vnd": 0,
                "fallback_discount_pct": 0,
                "steam_rating_pct": None,
                "deal_rating": None,
            }
        )

    raw_count = len(raw_list)
    excluded_cnt = 0
    invalid_price_cnt = 0
    dedup_map: dict[int, dict[str, Any]] = {}
    duplicate_cnt = 0

    for item in raw_list:
        aid = item["app_id"]
        known_title, known_type = title_lookup.get(aid, ("", item["app_type"]))
        title = item["title"] or known_title or f"Steam App {aid}"
        app_type = normalize_app_type(title, known_type or item["app_type"])

        if is_excluded_asset(title, app_type):
            excluded_cnt += 1
            continue

        vn = vn_price_map.get(aid)
        if vn and (vn["initial_vnd"] > 0 or vn["final_vnd"] > 0):
            initial_vnd = int(vn["initial_vnd"])
            final_vnd = int(vn["final_vnd"])
            discount_pct = int(vn["discount_pct"])
        else:
            initial_vnd = int(item["fallback_initial_vnd"])
            final_vnd = int(item["fallback_final_vnd"])
            discount_pct = int(item["fallback_discount_pct"])

        if initial_vnd < 0 or final_vnd < 0:
            invalid_price_cnt += 1
            continue

        if aid in dedup_map:
            duplicate_cnt += 1
            # Keep richer event_source (prefer actual Event/Special over generic Wishlist/Top10)
            prev = dedup_map[aid]
            if prev["event_source"] in {"Wishlist", "Steam Most Played", "Steam Top Sellers"} and item["event_source"] not in {"Wishlist"}:
                prev["event_source"] = item["event_source"]
            if prev["steam_rating_pct"] is None and item["steam_rating_pct"] is not None:
                prev["steam_rating_pct"] = item["steam_rating_pct"]
            if prev["deal_rating"] is None and item["deal_rating"] is not None:
                prev["deal_rating"] = item["deal_rating"]
            continue

        dedup_map[aid] = {
            "snapshot_date": run_date,
            "app_id": aid,
            "title": re.sub(r"\s+", " ", title),
            "app_type": app_type,
            "event_source": item["event_source"],
            "initial_vnd": initial_vnd,
            "final_vnd": final_vnd,
            "discount_pct": discount_pct,
            "price_tier_vnd": classify_price_tier_vnd(final_vnd),
            "steam_rating_pct": item["steam_rating_pct"],
            "deal_rating": item["deal_rating"],
            "steam_url": f"https://store.steampowered.com/app/{aid}/",
        }

    df = pd.DataFrame(
        list(dedup_map.values()),
        columns=[
            "snapshot_date",
            "app_id",
            "title",
            "app_type",
            "event_source",
            "initial_vnd",
            "final_vnd",
            "discount_pct",
            "price_tier_vnd",
            "steam_rating_pct",
            "deal_rating",
            "steam_url",
        ],
    )
    if not df.empty:
        df = df.sort_values(by=["discount_pct", "final_vnd"], ascending=[False, True]).reset_index(drop=True)

    out_dir = silver_dir / "daily_prices" / f"dt={run_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "prices.parquet"
    df.to_parquet(out_path, index=False, compression="snappy")

    dq = DataQualityReport(
        raw_count=raw_count,
        excluded_non_game_count=excluded_cnt,
        duplicate_count=duplicate_cnt,
        invalid_price_count=invalid_price_cnt,
        clean_count=len(df),
    )
    logger.info(
        "Wrote Silver Parquet daily prices (%d clean rows, DQ pass=%.1f%%) -> %s",
        len(df),
        dq.pass_rate_pct,
        out_path,
    )
    return df, dq, out_path


def build_silver_top10(
    top10_all: list[dict[str, Any]],
    vn_price_map: dict[int, dict[str, Any]],
    title_lookup: dict[int, tuple[str, str]],
    silver_dir: Path,
    run_date: str,
) -> tuple[pd.DataFrame, Path]:
    rows: list[dict[str, Any]] = []
    for item in top10_all:
        aid = int(item["app_id"])
        known_title, _ = title_lookup.get(aid, ("", "game"))
        title = item.get("title") or known_title or f"Steam App {aid}"
        vn = vn_price_map.get(aid, {})
        rows.append(
            {
                "snapshot_date": run_date,
                "chart_type": str(item["chart_type"]),
                "rank": int(item["rank"]),
                "app_id": aid,
                "title": re.sub(r"\s+", " ", title),
                "peak_in_game": int(item.get("peak_in_game", 0) or 0),
                "initial_vnd": int(vn.get("initial_vnd", 0) or 0),
                "final_vnd": int(vn.get("final_vnd", 0) or 0),
                "discount_pct": int(vn.get("discount_pct", 0) or 0),
                "steam_url": f"https://store.steampowered.com/app/{aid}/",
            }
        )
    df = pd.DataFrame(
        rows,
        columns=[
            "snapshot_date",
            "chart_type",
            "rank",
            "app_id",
            "title",
            "peak_in_game",
            "initial_vnd",
            "final_vnd",
            "discount_pct",
            "steam_url",
        ],
    )
    out_dir = silver_dir / "top10_steam" / f"dt={run_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "top10.parquet"
    df.to_parquet(out_path, index=False, compression="snappy")
    return df, out_path


def build_silver_events(
    events: list[dict[str, Any]],
    silver_dir: Path,
    run_date: str,
) -> tuple[pd.DataFrame, Path]:
    rows: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for ev in events:
        title = str(ev.get("event_title", "")).strip()
        url = str(ev.get("event_url", "")).strip()
        if not title or (title, url) in seen:
            continue
        seen.add((title, url))
        rows.append(
            {
                "snapshot_date": run_date,
                "event_type": str(ev.get("event_type", "Event")).strip(),
                "event_title": title,
                "event_url": url,
                "linked_app_id": ev.get("linked_app_id"),
            }
        )
    df = pd.DataFrame(
        rows,
        columns=["snapshot_date", "event_type", "event_title", "event_url", "linked_app_id"],
    )
    out_dir = silver_dir / "steam_events" / f"dt={run_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "events.parquet"
    df.to_parquet(out_path, index=False, compression="snappy")
    return df, out_path


def build_silver_wishlist(
    wishlist: list[dict[str, Any]],
    silver_dir: Path,
    run_date: str,
) -> tuple[pd.DataFrame, Path]:
    rows = [
        {
            "app_id": int(w["app_id"]),
            "wishlist_name": str(w["wishlist_name"]),
            "matched_title": str(w["matched_title"]),
            "target_price_vnd": w.get("target_price_vnd"),
            "min_discount_pct": int(w.get("min_discount_pct", 70) if w.get("min_discount_pct") is not None else 70),
            "is_active": bool(w.get("is_active", True)),
            "updated_date": run_date,
        }
        for w in wishlist
    ]
    df = pd.DataFrame(
        rows,
        columns=[
            "app_id",
            "wishlist_name",
            "matched_title",
            "target_price_vnd",
            "min_discount_pct",
            "is_active",
            "updated_date",
        ],
    )
    out_dir = silver_dir / "wishlist" / f"dt={run_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "wishlist.parquet"
    df.to_parquet(out_path, index=False, compression="snappy")
    return df, out_path
