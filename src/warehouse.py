"""Gold Data Warehouse layer (DuckDB): reads Silver Parquet -> Star Schema + Gold Marts."""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

from src.transform import DataQualityReport

logger = logging.getLogger(__name__)

SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS dim_all_steam_games (
    app_id          BIGINT PRIMARY KEY,
    title           VARCHAR NOT NULL,
    app_type        VARCHAR NOT NULL,
    steam_url       VARCHAR NOT NULL,
    catalog_source  VARCHAR NOT NULL,
    first_seen_date VARCHAR NOT NULL,
    last_seen_date  VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_game_details (
    app_id               BIGINT PRIMARY KEY,
    header_image_url     VARCHAR,
    short_description    VARCHAR,
    genres               VARCHAR,
    developers           VARCHAR,
    publishers           VARCHAR,
    release_date_text    VARCHAR,
    pc_min_requirements  VARCHAR,
    pc_rec_requirements  VARCHAR,
    fetched_at_date      VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_wishlist (
    app_id            BIGINT PRIMARY KEY,
    wishlist_name     VARCHAR NOT NULL,
    matched_title     VARCHAR NOT NULL,
    target_price_vnd  BIGINT,
    min_discount_pct  INTEGER DEFAULT 70,
    is_active         BOOLEAN NOT NULL,
    updated_date      VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_daily_prices (
    snapshot_date     VARCHAR NOT NULL,
    app_id            BIGINT NOT NULL,
    title             VARCHAR NOT NULL,
    app_type          VARCHAR NOT NULL,
    event_source      VARCHAR NOT NULL,
    initial_vnd       BIGINT NOT NULL,
    final_vnd         BIGINT NOT NULL,
    discount_pct      INTEGER NOT NULL,
    price_tier_vnd    VARCHAR NOT NULL,
    steam_rating_pct  INTEGER,
    deal_rating       DOUBLE,
    steam_url         VARCHAR NOT NULL,
    PRIMARY KEY (snapshot_date, app_id)
);

CREATE TABLE IF NOT EXISTS fact_top10_steam (
    snapshot_date  VARCHAR NOT NULL,
    chart_type     VARCHAR NOT NULL,
    rank           INTEGER NOT NULL,
    app_id         BIGINT NOT NULL,
    title          VARCHAR NOT NULL,
    peak_in_game   BIGINT NOT NULL,
    initial_vnd    BIGINT NOT NULL,
    final_vnd      BIGINT NOT NULL,
    discount_pct   INTEGER NOT NULL,
    steam_url      VARCHAR NOT NULL,
    PRIMARY KEY (snapshot_date, chart_type, rank)
);

CREATE TABLE IF NOT EXISTS fact_steam_events (
    snapshot_date  VARCHAR NOT NULL,
    event_type     VARCHAR NOT NULL,
    event_title    VARCHAR NOT NULL,
    event_url      VARCHAR NOT NULL,
    linked_app_id  BIGINT,
    PRIMARY KEY (snapshot_date, event_title, event_url)
);

CREATE TABLE IF NOT EXISTS meta_pipeline_runs (
    run_timestamp_utc    VARCHAR NOT NULL,
    snapshot_date        VARCHAR NOT NULL,
    last_sync_unix       BIGINT NOT NULL,
    catalog_mode         VARCHAR NOT NULL,
    catalog_total        BIGINT NOT NULL,
    new_apps_added       BIGINT NOT NULL,
    deals_count          BIGINT NOT NULL,
    events_count         BIGINT NOT NULL,
    wishlist_on_sale     BIGINT NOT NULL,
    wishlist_hit_target  BIGINT NOT NULL,
    dq_pass_rate_pct     DOUBLE NOT NULL,
    status               VARCHAR NOT NULL
);
"""


def init_duckdb(warehouse_path: Path, marts_sql_path: Path) -> None:
    warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(warehouse_path)) as con:
        con.execute(SCHEMA_DDL)
        # Non-destructive schema migration for existing DuckDB databases (preserves 269k+ catalog!)
        con.execute("ALTER TABLE dim_wishlist ADD COLUMN IF NOT EXISTS min_discount_pct INTEGER DEFAULT 70;")
        if marts_sql_path.exists():
            con.execute(marts_sql_path.read_text(encoding="utf-8"))


def get_last_sync_unix(warehouse_path: Path) -> int:
    """Return last successful Valve catalog sync unix timestamp for incremental delta loading."""
    if not warehouse_path.exists():
        return 0
    with duckdb.connect(str(warehouse_path)) as con:
        tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
        if "meta_pipeline_runs" not in tables:
            return 0
        row = con.execute(
            """
            SELECT MAX(last_sync_unix)
            FROM meta_pipeline_runs
            WHERE catalog_mode LIKE 'valve_%' AND status = 'SUCCESS'
            """
        ).fetchone()
        return int(row[0]) if row and row[0] else 0


def get_catalog_lookup(warehouse_path: Path) -> tuple[dict[str, int], dict[int, tuple[str, str]]]:
    """Load existing app_id <-> (title, app_type) lookup maps from DuckDB."""
    if not warehouse_path.exists():
        return {}, {}
    with duckdb.connect(str(warehouse_path)) as con:
        tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
        if "dim_all_steam_games" not in tables:
            return {}, {}
        rows = con.execute("SELECT app_id, title, app_type FROM dim_all_steam_games").fetchall()
        name_to_id = {str(t).lower(): int(aid) for aid, t, _ in rows}
        id_to_info = {int(aid): (str(t), str(at)) for aid, t, at in rows}
        return name_to_id, id_to_info


def load_silver_parquets_to_duckdb(
    warehouse_path: Path,
    marts_sql_path: Path,
    catalog_parquet: Path,
    prices_parquet: Path,
    top10_parquet: Path,
    events_parquet: Path,
    wishlist_parquet: Path,
    dq_report: DataQualityReport,
    snapshot_date: str,
    catalog_mode: str,
) -> dict[str, int]:
    """Idempotently load Silver Parquet partitions directly into DuckDB Star Schema."""
    init_duckdb(warehouse_path, marts_sql_path)
    run_ts = datetime.now(timezone.utc).isoformat()
    now_unix = int(time.time())

    with duckdb.connect(str(warehouse_path)) as con:
        before_catalog_cnt = con.execute("SELECT COUNT(*) FROM dim_all_steam_games").fetchone()[0]

        # 1. Upsert dim_all_steam_games from Silver Parquet (preserves first_seen_date!)
        con.execute(
            """
            INSERT INTO dim_all_steam_games (
                app_id, title, app_type, steam_url, catalog_source, first_seen_date, last_seen_date
            )
            SELECT
                app_id, title, app_type, steam_url, catalog_source, ?, ?
            FROM read_parquet(?, hive_partitioning=false)
            ON CONFLICT (app_id) DO UPDATE SET
                title = excluded.title,
                app_type = excluded.app_type,
                last_seen_date = excluded.last_seen_date;
            """,
            [snapshot_date, snapshot_date, str(catalog_parquet)],
        )
        after_catalog_cnt = con.execute("SELECT COUNT(*) FROM dim_all_steam_games").fetchone()[0]
        new_apps_added = max(0, after_catalog_cnt - before_catalog_cnt)

        # 2. Refresh dim_wishlist (sync current active wishlist)
        con.execute("DELETE FROM dim_wishlist;")
        con.execute(
            """
            INSERT INTO dim_wishlist (
                app_id, wishlist_name, matched_title, target_price_vnd, min_discount_pct, is_active, updated_date
            )
            SELECT app_id, wishlist_name, matched_title, target_price_vnd, min_discount_pct, is_active, updated_date
            FROM read_parquet(?, hive_partitioning=false);
            """,
            [str(wishlist_parquet)],
        )

        # 3. Idempotent upsert fact_daily_prices
        con.execute(
            """
            INSERT INTO fact_daily_prices (
                snapshot_date, app_id, title, app_type, event_source,
                initial_vnd, final_vnd, discount_pct, price_tier_vnd,
                steam_rating_pct, deal_rating, steam_url
            )
            SELECT
                snapshot_date, app_id, title, app_type, event_source,
                initial_vnd, final_vnd, discount_pct, price_tier_vnd,
                steam_rating_pct, deal_rating, steam_url
            FROM read_parquet(?, hive_partitioning=false)
            ON CONFLICT (snapshot_date, app_id) DO UPDATE SET
                title = excluded.title,
                app_type = excluded.app_type,
                event_source = excluded.event_source,
                initial_vnd = excluded.initial_vnd,
                final_vnd = excluded.final_vnd,
                discount_pct = excluded.discount_pct,
                price_tier_vnd = excluded.price_tier_vnd,
                steam_rating_pct = excluded.steam_rating_pct,
                deal_rating = excluded.deal_rating;
            """,
            [str(prices_parquet)],
        )

        # 4. Idempotent upsert fact_top10_steam
        con.execute(
            """
            INSERT INTO fact_top10_steam (
                snapshot_date, chart_type, rank, app_id, title,
                peak_in_game, initial_vnd, final_vnd, discount_pct, steam_url
            )
            SELECT
                snapshot_date, chart_type, rank, app_id, title,
                peak_in_game, initial_vnd, final_vnd, discount_pct, steam_url
            FROM read_parquet(?, hive_partitioning=false)
            ON CONFLICT (snapshot_date, chart_type, rank) DO UPDATE SET
                app_id = excluded.app_id,
                title = excluded.title,
                peak_in_game = excluded.peak_in_game,
                initial_vnd = excluded.initial_vnd,
                final_vnd = excluded.final_vnd,
                discount_pct = excluded.discount_pct;
            """,
            [str(top10_parquet)],
        )

        # 5. Idempotent upsert fact_steam_events
        con.execute(
            """
            INSERT INTO fact_steam_events (
                snapshot_date, event_type, event_title, event_url, linked_app_id
            )
            SELECT snapshot_date, event_type, event_title, event_url, linked_app_id
            FROM read_parquet(?, hive_partitioning=false)
            ON CONFLICT (snapshot_date, event_title, event_url) DO UPDATE SET
                event_type = excluded.event_type,
                linked_app_id = excluded.linked_app_id;
            """,
            [str(events_parquet)],
        )

        # Refresh Gold Views
        con.execute(marts_sql_path.read_text(encoding="utf-8"))

        # Compute summary metrics from Gold Marts
        deals_cnt = con.execute("SELECT COUNT(*) FROM mart_event_deals").fetchone()[0]
        events_cnt = con.execute("SELECT COUNT(*) FROM mart_current_events").fetchone()[0]
        wl_on_sale = con.execute(
            "SELECT COUNT(*) FROM mart_wishlist_status WHERE discount_pct > 0"
        ).fetchone()[0]
        wl_hit_target = con.execute(
            "SELECT COUNT(*) FROM mart_wishlist_status WHERE should_notify = TRUE"
        ).fetchone()[0]

        con.execute(
            """
            INSERT INTO meta_pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            [
                run_ts,
                snapshot_date,
                now_unix,
                catalog_mode,
                after_catalog_cnt,
                new_apps_added,
                deals_cnt,
                events_cnt,
                wl_on_sale,
                wl_hit_target,
                dq_report.pass_rate_pct,
                "SUCCESS",
            ],
        )

    stats = {
        "catalog_total": int(after_catalog_cnt),
        "new_apps_added": int(new_apps_added),
        "deals_count": int(deals_cnt),
        "events_count": int(events_cnt),
        "wishlist_on_sale": int(wl_on_sale),
        "wishlist_hit_target": int(wl_hit_target),
    }
    logger.info("DuckDB Gold Warehouse updated: %s", stats)
    return stats


def query_gold_marts(warehouse_path: Path) -> dict[str, pd.DataFrame]:
    """Read all Gold Mart tables for Excel report, Email alerts, and Google Sheets sync."""
    with duckdb.connect(str(warehouse_path), read_only=True) as con:
        return {
            "wishlist": con.execute("SELECT * FROM mart_wishlist_status").df(),
            "top10": con.execute("SELECT * FROM mart_top10_steam").df(),
            "events": con.execute("SELECT * FROM mart_current_events").df(),
            "event_deals": con.execute("SELECT * FROM mart_event_deals").df(),
            "price_tiers": con.execute("SELECT * FROM mart_price_tier_summary").df(),
            "runs": con.execute(
                "SELECT * FROM meta_pipeline_runs ORDER BY run_timestamp_utc DESC LIMIT 20"
            ).df(),
            "catalog_sample": con.execute(
                "SELECT app_id, title, app_type, steam_url FROM dim_all_steam_games ORDER BY title LIMIT 1000"
            ).df(),
        }
