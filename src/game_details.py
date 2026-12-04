"""Incremental & On-Demand Steam Game Details Cache (Intro, Genres, Header Image & PC Specs).

Fetches official Steam appdetails (short_description, genres, developers, publishers,
release_date, pc_requirements Minimum/Recommended), strips HTML cleanly, and caches
results permanently into DuckDB `dim_game_details` so each AppID is fetched only ONCE.
"""

from __future__ import annotations

import html
import logging
import re
import time
from datetime import date
from pathlib import Path
from typing import Any

import duckdb

from src.extract import STEAM_STORE_BASE, build_session

logger = logging.getLogger(__name__)

TAG_BREAK_REGEX = re.compile(r"<(?:br|/li|/p|/div)\s*/?>", re.IGNORECASE)
TAG_STRIP_REGEX = re.compile(r"<[^>]+>")


def strip_steam_html(raw_html: str | None) -> str:
    """Convert Steam HTML fragments (e.g. pc_requirements) into clean readable text."""
    if not raw_html:
        return ""
    text = TAG_BREAK_REGEX.sub("\n", str(raw_html))
    text = TAG_STRIP_REGEX.sub("", text)
    text = html.unescape(text)
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in text.splitlines()]
    cleaned = "\n".join(ln for ln in lines if ln)
    return cleaned.strip()


def fetch_single_game_detail(
    app_id: int,
    cc: str = "vn",
    timeout_sec: int = 15,
) -> dict[str, Any] | None:
    """Fetch official Steam Store metadata (intro, genres, PC requirements) for 1 AppID."""
    session = build_session()
    try:
        resp = session.get(
            f"{STEAM_STORE_BASE}/appdetails",
            params={"appids": str(app_id), "cc": cc, "l": "english"},
            timeout=timeout_sec,
        )
        if resp.status_code != 200:
            return None
        entry = (resp.json() or {}).get(str(app_id), {})
        if not entry.get("success") or not isinstance(entry.get("data"), dict):
            return None

        d = entry["data"]
        genres_list = [str(g.get("description", "")).strip() for g in d.get("genres", []) if g.get("description")]
        devs = ", ".join(str(x) for x in d.get("developers", []) if x)
        pubs = ", ".join(str(x) for x in d.get("publishers", []) if x)
        rel = d.get("release_date", {})
        rel_text = str(rel.get("date", "")) if isinstance(rel, dict) else ""

        pc_req = d.get("pc_requirements")
        min_req, rec_req = "", ""
        if isinstance(pc_req, dict):
            min_req = strip_steam_html(pc_req.get("minimum"))
            rec_req = strip_steam_html(pc_req.get("recommended"))

        return {
            "app_id": int(app_id),
            "header_image_url": str(d.get("header_image", "")).strip(),
            "short_description": strip_steam_html(d.get("short_description")),
            "genres": ", ".join(genres_list),
            "developers": devs,
            "publishers": pubs,
            "release_date_text": rel_text,
            "pc_min_requirements": min_req,
            "pc_rec_requirements": rec_req,
            "fetched_at_date": date.today().isoformat(),
        }
    except Exception as exc:
        logger.debug("Could not fetch details for AppID %s: %s", app_id, exc)
        return None


def ensure_game_details_cached(
    warehouse_path: Path,
    app_ids: list[int],
    max_new_fetches: int = 30,
    cc: str = "vn",
    delay_sec: float = 0.25,
) -> int:
    """
    Incremental Cache: check which AppIDs are missing from `dim_game_details` in DuckDB,
    fetch up to `max_new_fetches` from Steam Store API, and persist them permanently.
    """
    unique_ids = [int(x) for x in dict.fromkeys(app_ids) if x]
    if not unique_ids or not warehouse_path.exists():
        return 0

    with duckdb.connect(str(warehouse_path)) as con:
        existing = {
            int(r[0]) for r in con.execute("SELECT app_id FROM dim_game_details").fetchall()
        }

    missing = [aid for aid in unique_ids if aid not in existing][:max_new_fetches]
    if not missing:
        return 0

    logger.info("Fetching Steam intro & PC specs for %d uncached games...", len(missing))
    fetched_rows: list[dict[str, Any]] = []
    for aid in missing:
        detail = fetch_single_game_detail(aid, cc=cc)
        if detail:
            fetched_rows.append(detail)
        if delay_sec > 0:
            time.sleep(delay_sec)

    if fetched_rows:
        with duckdb.connect(str(warehouse_path)) as con:
            for r in fetched_rows:
                con.execute(
                    """
                    INSERT INTO dim_game_details (
                        app_id, header_image_url, short_description, genres,
                        developers, publishers, release_date_text,
                        pc_min_requirements, pc_rec_requirements, fetched_at_date
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (app_id) DO UPDATE SET
                        header_image_url = excluded.header_image_url,
                        short_description = excluded.short_description,
                        genres = excluded.genres,
                        developers = excluded.developers,
                        publishers = excluded.publishers,
                        release_date_text = excluded.release_date_text,
                        pc_min_requirements = excluded.pc_min_requirements,
                        pc_rec_requirements = excluded.pc_rec_requirements,
                        fetched_at_date = excluded.fetched_at_date;
                    """,
                    [
                        r["app_id"],
                        r["header_image_url"],
                        r["short_description"],
                        r["genres"],
                        r["developers"],
                        r["publishers"],
                        r["release_date_text"],
                        r["pc_min_requirements"],
                        r["pc_rec_requirements"],
                        r["fetched_at_date"],
                    ],
                )
        logger.info("Cached Steam details & PC specs for %d new games in dim_game_details.", len(fetched_rows))
    return len(fetched_rows)
