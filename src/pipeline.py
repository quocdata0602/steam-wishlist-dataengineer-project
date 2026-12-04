"""Main CLI orchestrator for the Steam Vietnam Lakehouse (Parquet + DuckDB + GitHub Pages)."""

from __future__ import annotations

import argparse
import logging
from datetime import date

import duckdb

from src.config import get_settings
from src.dashboard import generate_html_dashboard
from src.delivery import generate_excel_report, send_dual_email_alerts
from src.game_details import ensure_game_details_cached
from src.extract import (
    extract_events_specials_and_topsellers,
    extract_steam_catalog,
    extract_top10_most_played,
    fetch_missing_app_names,
    fetch_steam_vn_prices_batch,
    resolve_wishlist,
    save_bronze_json,
    search_steam_app_vn,
)
from src.transform import (
    build_silver_catalog,
    build_silver_daily_prices,
    build_silver_events,
    build_silver_top10,
    build_silver_wishlist,
)
from src.warehouse import (
    get_catalog_lookup,
    get_last_sync_unix,
    load_silver_parquets_to_duckdb,
    query_gold_marts,
)


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Steam Vietnam Data Lakehouse pipeline.")
    parser.add_argument("--date", default=date.today().isoformat(), help="Snapshot date (YYYY-MM-DD).")
    parser.add_argument(
        "--steamspy-pages",
        type=int,
        default=1,
        help="Pages of SteamSpy catalog when STEAM_API_KEY is unset (1 page = 1,000 games).",
    )
    parser.add_argument(
        "--full-catalog",
        action="store_true",
        help="Force full catalog reload instead of incremental delta (when STEAM_API_KEY is set).",
    )
    parser.add_argument("--send-email", action="store_true", help="Send Daily + Target Hit emails.")
    parser.add_argument(
        "--search",
        default=None,
        help="Search any game/DLC inside local DuckDB catalog or live Steam VN store.",
    )
    return parser.parse_args()


def run_search_cli(query: str) -> None:
    settings = get_settings()
    print(f"\n=== Searching Steam VN Catalog for: '{query}' ===")
    if settings.warehouse_path.exists():
        with duckdb.connect(str(settings.warehouse_path), read_only=True) as con:
            rows = con.execute(
                """
                SELECT app_id, title, app_type, steam_url
                FROM dim_all_steam_games
                WHERE LOWER(title) LIKE LOWER(?)
                LIMIT 10;
                """,
                [f"%{query}%"],
            ).fetchall()
            if rows:
                print("Found in local DuckDB Warehouse:")
                for aid, title, atype, url in rows:
                    print(f"  [{aid}] ({atype}) {title} -> {url}")
    live = search_steam_app_vn(query, cc=settings.steam_cc)
    if live:
        print(f"\nLive Steam VN Match: [{live['app_id']}] ({live['app_type']}) {live['name']}")
        prices = fetch_steam_vn_prices_batch([live["app_id"]], cc=settings.steam_cc)
        p = prices.get(live["app_id"], {})
        print(
            f"  Price VN: {p.get('final_vnd', 0):,}₫ (Normal: {p.get('initial_vnd', 0):,}₫, -{p.get('discount_pct', 0)}%)"
        )


def run_pipeline() -> None:
    setup_logging()
    logger = logging.getLogger("steam_pipeline")
    args = parse_args()
    settings = get_settings()

    if args.search:
        run_search_cli(args.search)
        return

    run_date = args.date
    marts_sql = settings.base_dir / "sql" / "gold_marts.sql"
    logger.info("=== Starting Steam Vietnam Lakehouse | date=%s ===", run_date)

    # 0. Read existing catalog lookup & incremental watermark from DuckDB
    existing_name_to_id, existing_id_to_info = get_catalog_lookup(settings.warehouse_path)
    last_sync_unix = 0 if args.full_catalog else get_last_sync_unix(settings.warehouse_path)

    # 1. EXTRACT (Bronze Layer)
    raw_catalog, catalog_mode = extract_steam_catalog(
        steam_api_key=settings.steam_api_key,
        if_modified_since=last_sync_unix,
        steamspy_pages=args.steamspy_pages,
        timeout_sec=settings.request_timeout_sec,
    )
    top10_played = extract_top10_most_played(timeout_sec=settings.request_timeout_sec)
    events, deals, top10_sellers, new_releases = extract_events_specials_and_topsellers(
        cc=settings.steam_cc,
        cheapshark_pages=2,
        timeout_sec=settings.request_timeout_sec,
    )
    top10_all = top10_played + top10_sellers

    for item in raw_catalog + new_releases:
        aid = item.get("app_id")
        nm = str(item.get("name", "")).strip()
        at = str(item.get("app_type", "game"))
        if aid and nm:
            existing_name_to_id[nm.lower()] = int(aid)
            existing_id_to_info[int(aid)] = (nm, at)

    wishlist = resolve_wishlist(settings.wishlist_csv, existing_name_to_id, cc=settings.steam_cc)
    for w in wishlist:
        existing_id_to_info[int(w["app_id"])] = (w["matched_title"], w.get("app_type", "game"))

    missing_name_ids = [
        int(x["app_id"])
        for x in top10_all + deals
        if not x.get("title") and int(x["app_id"]) not in existing_id_to_info
    ]
    if missing_name_ids:
        fetched_info = fetch_missing_app_names(missing_name_ids[:25], cc=settings.steam_cc)
        existing_id_to_info.update(fetched_info)

    all_price_ids = (
        [int(d["app_id"]) for d in deals]
        + [int(w["app_id"]) for w in wishlist]
        + [int(t["app_id"]) for t in top10_all]
    )
    vn_price_map = fetch_steam_vn_prices_batch(
        all_price_ids,
        cc=settings.steam_cc,
        batch_size=40,
        timeout_sec=settings.request_timeout_sec,
    )

    save_bronze_json(raw_catalog, settings.bronze_dir, run_date, "steam_catalog_raw.json")
    save_bronze_json(top10_all, settings.bronze_dir, run_date, "steam_top10_raw.json")
    save_bronze_json(events, settings.bronze_dir, run_date, "steam_events_raw.json")
    save_bronze_json(deals, settings.bronze_dir, run_date, "steam_deals_raw.json")
    save_bronze_json(vn_price_map, settings.bronze_dir, run_date, "steam_vn_prices_raw.json")

    # 2. TRANSFORM & DATA QUALITY (Silver Parquet Data Lake)
    extra_apps = (
        new_releases
        + [{"app_id": w["app_id"], "name": w["matched_title"], "app_type": w.get("app_type", "game"), "catalog_source": "wishlist"} for w in wishlist]
        + [{"app_id": aid, "name": info[0], "app_type": info[1], "catalog_source": "steam_basic"} for aid, info in existing_id_to_info.items()]
    )
    _, catalog_pq = build_silver_catalog(raw_catalog, extra_apps, settings.silver_dir, run_date)
    _, dq_report, prices_pq = build_silver_daily_prices(
        deals, wishlist, top10_all, vn_price_map, existing_id_to_info, settings.silver_dir, run_date
    )
    _, top10_pq = build_silver_top10(top10_all, vn_price_map, existing_id_to_info, settings.silver_dir, run_date)
    _, events_pq = build_silver_events(events, settings.silver_dir, run_date)
    _, wishlist_pq = build_silver_wishlist(wishlist, settings.silver_dir, run_date)

    # 3. LOAD TO GOLD WAREHOUSE (DuckDB Star Schema + Mart Views)
    stats = load_silver_parquets_to_duckdb(
        warehouse_path=settings.warehouse_path,
        marts_sql_path=marts_sql,
        catalog_parquet=catalog_pq,
        prices_parquet=prices_pq,
        top10_parquet=top10_pq,
        events_parquet=events_pq,
        wishlist_parquet=wishlist_pq,
        dq_report=dq_report,
        snapshot_date=run_date,
        catalog_mode=catalog_mode,
    )

    # 3.5 INCREMENTAL GAME DETAILS CACHE (Intro, Genres, Header Image & PC Requirements)
    # Pre-cache details for Wishlist + Top 10 + top 15 Event Deals (each AppID fetched only once!)
    priority_detail_ids = (
        [int(w["app_id"]) for w in wishlist]
        + [int(t["app_id"]) for t in top10_all[:15]]
        + [int(d["app_id"]) for d in deals[:15]]
    )
    ensure_game_details_cached(
        warehouse_path=settings.warehouse_path,
        app_ids=priority_detail_ids,
        max_new_fetches=25,
        cc=settings.steam_cc,
    )

    # 4. DELIVERY (Interactive HTML Dashboard + Excel VNĐ + Anti-Spam Dual Email Alerts)
    marts = query_gold_marts(settings.warehouse_path)
    report_path = generate_excel_report(marts, stats, settings.reports_dir, run_date)
    dashboard_path = generate_html_dashboard(
        marts=marts,
        stats=stats,
        warehouse_path=settings.warehouse_path,
        docs_dir=settings.docs_dir,
        snapshot_date=run_date,
        github_repo=settings.github_repository,
    )

    dashboard_url = settings.dashboard_url
    if not dashboard_url and settings.github_repository and "/" in settings.github_repository:
        owner, repo = settings.github_repository.split("/", 1)
        dashboard_url = f"https://{owner}.github.io/{repo}/"

    if args.send_email or settings.enable_email:
        send_dual_email_alerts(marts, stats, report_path, run_date, settings, sheet_url=dashboard_url or None)

    logger.info(
        "=== Steam VN Lakehouse Finished | Dashboard: %s | Excel: %s ===",
        dashboard_path,
        report_path,
    )


if __name__ == "__main__":
    run_pipeline()
