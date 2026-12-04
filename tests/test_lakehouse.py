"""Unit tests for Steam VN Lakehouse v2: asset filtering, HTML stripping, Silver Parquet, and DuckDB Gold Marts."""

from __future__ import annotations

import json
import re
from pathlib import Path

import duckdb

from src.dashboard import generate_html_dashboard
from src.game_details import strip_steam_html
from src.server import read_wishlist_csv, search_catalog_duckdb, sync_wishlist_instant, write_wishlist_csv
from src.transform import (
    build_silver_catalog,
    build_silver_daily_prices,
    build_silver_events,
    build_silver_top10,
    build_silver_wishlist,
    classify_price_tier_vnd,
    is_excluded_asset,
    normalize_app_type,
)
from src.warehouse import load_silver_parquets_to_duckdb, query_gold_marts


def test_asset_filtering_keeps_games_dlc_soundtrack_and_drops_clutter() -> None:
    assert is_excluded_asset("ELDEN RING", "game") is False
    assert is_excluded_asset("ELDEN RING Shadow of the Erdtree", "dlc") is False
    assert is_excluded_asset("Hollow Knight - Official Soundtrack", "music") is False

    assert is_excluded_asset("Official Launch Trailer", "game") is True
    assert is_excluded_asset("Game Teaser Video", "video") is True
    assert is_excluded_asset("Cyberpunk 2077 Demo", "demo") is True
    assert is_excluded_asset("Steam Deck", "hardware") is True
    assert normalize_app_type("Hollow Knight OST", "music") == "soundtrack"
    assert normalize_app_type("Phantom Liberty", "dlc") == "dlc"


def test_classify_price_tier_vnd() -> None:
    assert classify_price_tier_vnd(0) == "Miễn phí / F2P"
    assert classify_price_tier_vnd(85_000) == "< 100k₫"
    assert classify_price_tier_vnd(297_000) == "100k - 300k₫"
    assert classify_price_tier_vnd(450_000) == "300k - 600k₫"
    assert classify_price_tier_vnd(990_000) == "> 600k₫"


def test_strip_steam_html_cleans_pc_requirements() -> None:
    raw = (
        '<strong>Minimum:</strong><br><ul class="bb_ul">'
        "<li><strong>OS:</strong> Windows 10 &amp; 11</li>"
        "<li><strong>Memory:</strong> 16 GB RAM</li>"
        "<li><strong>Graphics:</strong> GTX 1060 6GB</li></ul>"
    )
    cleaned = strip_steam_html(raw)
    assert "Minimum:" in cleaned
    assert "OS: Windows 10 & 11" in cleaned
    assert "Memory: 16 GB RAM" in cleaned
    assert "<" not in cleaned and "&amp;" not in cleaned
    assert strip_steam_html(None) == ""


def test_parquet_to_duckdb_lakehouse_v2_alerts_and_details(tmp_path: Path) -> None:
    silver_dir = tmp_path / "silver"
    db_path = tmp_path / "test_steam.duckdb"
    marts_sql = Path(__file__).resolve().parent.parent / "sql" / "gold_marts.sql"

    raw_catalog = [
        {"app_id": 1091500, "name": "Cyberpunk 2077", "app_type": "game", "catalog_source": "test"},
        {"app_id": 2778580, "name": "ELDEN RING Shadow of the Erdtree", "app_type": "dlc", "catalog_source": "test"},
        {"app_id": 1245620, "name": "ELDEN RING", "app_type": "game", "catalog_source": "test"},
        {"app_id": 367520, "name": "Hollow Knight", "app_type": "game", "catalog_source": "test"},
        {"app_id": 440000, "name": "Giveaway Game", "app_type": "game", "catalog_source": "test"},
        {"app_id": 999999, "name": "Official Launch Trailer", "app_type": "video", "catalog_source": "test"},
    ]
    wishlist = [
        {"app_id": 1091500, "wishlist_name": "Cyberpunk 2077", "matched_title": "Cyberpunk 2077", "app_type": "game", "target_price_vnd": 350000, "min_discount_pct": 70, "is_active": True},
        {"app_id": 2778580, "wishlist_name": "ELDEN RING Shadow of the Erdtree", "matched_title": "ELDEN RING Shadow of the Erdtree", "app_type": "dlc", "target_price_vnd": None, "min_discount_pct": 70, "is_active": True},
        {"app_id": 1245620, "wishlist_name": "ELDEN RING", "matched_title": "ELDEN RING", "app_type": "game", "target_price_vnd": None, "min_discount_pct": 70, "is_active": True},
        {"app_id": 367520, "wishlist_name": "Hollow Knight", "matched_title": "Hollow Knight", "app_type": "game", "target_price_vnd": None, "min_discount_pct": 70, "is_active": True},
        {"app_id": 440000, "wishlist_name": "Giveaway Game", "matched_title": "Giveaway Game", "app_type": "game", "target_price_vnd": None, "min_discount_pct": 70, "is_active": True},
    ]
    top10 = [
        {"chart_type": "Most Played", "rank": 1, "app_id": 1091500, "title": "Cyberpunk 2077", "peak_in_game": 120000},
    ]
    events = [
        {"event_type": "Spotlights", "event_title": "Publisher Sale: test2026", "event_url": "https://store.steampowered.com/sale/test2026", "linked_app_id": None},
    ]
    title_lookup = {
        1091500: ("Cyberpunk 2077", "game"),
        2778580: ("ELDEN RING Shadow of the Erdtree", "dlc"),
        1245620: ("ELDEN RING", "game"),
        367520: ("Hollow Knight", "game"),
        440000: ("Giveaway Game", "game"),
    }

    # --- Day 1 snapshot (2026-12-03): baseline prices for NEW LOW detection ---
    deals_d1 = [
        {"app_id": 1091500, "title": "Cyberpunk 2077", "event_source": "Weekend Deal", "initial_vnd": 990000, "final_vnd": 495000, "discount_pct": 50, "steam_rating_pct": 85, "deal_rating": 8.0},
    ]
    vn_prices_d1 = {
        1091500: {"initial_vnd": 990000, "final_vnd": 495000, "discount_pct": 50},
        2778580: {"initial_vnd": 799000, "final_vnd": 319000, "discount_pct": 60},
        1245620: {"initial_vnd": 990000, "final_vnd": 247500, "discount_pct": 75},
        367520: {"initial_vnd": 200000, "final_vnd": 160000, "discount_pct": 20},
        440000: {"initial_vnd": 200000, "final_vnd": 200000, "discount_pct": 0},
    }
    _, cat_pq_d1 = build_silver_catalog(raw_catalog, [], silver_dir, "2026-12-03")
    _, dq_d1, price_pq_d1 = build_silver_daily_prices(deals_d1, wishlist, top10, vn_prices_d1, title_lookup, silver_dir, "2026-12-03")
    _, top10_pq_d1 = build_silver_top10(top10, vn_prices_d1, title_lookup, silver_dir, "2026-12-03")
    _, ev_pq_d1 = build_silver_events(events, silver_dir, "2026-12-03")
    _, wl_pq_d1 = build_silver_wishlist(wishlist, silver_dir, "2026-12-03")
    load_silver_parquets_to_duckdb(db_path, marts_sql, cat_pq_d1, price_pq_d1, top10_pq_d1, ev_pq_d1, wl_pq_d1, dq_d1, "2026-12-03", "test")

    # --- Day 2 snapshot (2026-12-04): test all 5 alert statuses + idempotency ---
    deals_d2 = [
        {"app_id": 1091500, "title": "Cyberpunk 2077", "event_source": "Weekend Deal", "initial_vnd": 990000, "final_vnd": 297000, "discount_pct": 70, "steam_rating_pct": 85, "deal_rating": 9.5},
    ]
    vn_prices_d2 = {
        1091500: {"initial_vnd": 990000, "final_vnd": 297000, "discount_pct": 70},  # HIT TARGET (<= 350k)
        2778580: {"initial_vnd": 799000, "final_vnd": 319000, "discount_pct": 60},  # ON SALE (< 70%, not cheaper than Day 1 -> NO notify!)
        1245620: {"initial_vnd": 990000, "final_vnd": 247500, "discount_pct": 75},  # DEEP SALE (>= 70% -> notify!)
        367520: {"initial_vnd": 200000, "final_vnd": 120000, "discount_pct": 40},   # NEW LOW (120k < 160k Day 1 -> notify even at 40%!)
        440000: {"initial_vnd": 200000, "final_vnd": 0, "discount_pct": 100},       # FREE 100% -> notify!
    }
    _, cat_pq_d2 = build_silver_catalog(raw_catalog, [], silver_dir, "2026-12-04")
    _, dq_d2, price_pq_d2 = build_silver_daily_prices(deals_d2, wishlist, top10, vn_prices_d2, title_lookup, silver_dir, "2026-12-04")
    _, top10_pq_d2 = build_silver_top10(top10, vn_prices_d2, title_lookup, silver_dir, "2026-12-04")
    _, ev_pq_d2 = build_silver_events(events, silver_dir, "2026-12-04")
    _, wl_pq_d2 = build_silver_wishlist(wishlist, silver_dir, "2026-12-04")

    # Run load twice for Day 2 -> idempotent
    stats1 = load_silver_parquets_to_duckdb(db_path, marts_sql, cat_pq_d2, price_pq_d2, top10_pq_d2, ev_pq_d2, wl_pq_d2, dq_d2, "2026-12-04", "test")
    stats2 = load_silver_parquets_to_duckdb(db_path, marts_sql, cat_pq_d2, price_pq_d2, top10_pq_d2, ev_pq_d2, wl_pq_d2, dq_d2, "2026-12-04", "test")

    assert stats1["catalog_total"] == 5  # Trailer was excluded!
    assert stats2["catalog_total"] == 5  # Idempotent!
    assert stats2["new_apps_added"] == 0
    assert stats2["wishlist_on_sale"] == 5     # All 5 are discounted today
    assert stats2["wishlist_hit_target"] == 4  # 4 trigger should_notify (HIT TARGET + DEEP SALE + NEW LOW + FREE 100%; 60% DLC suppressed!)

    # Seed dim_game_details to verify Gold Mart enrichment & HTML modal JSON
    with duckdb.connect(str(db_path)) as con:
        con.execute(
            """
            INSERT INTO dim_game_details VALUES (
                1091500,
                'https://cdn.example.com/cp2077.jpg',
                'Open-world RPG in Night City.',
                'RPG, Action',
                'CD PROJEKT RED',
                'CD PROJEKT RED',
                '10 Dec, 2020',
                'OS: Windows 10\nRAM: 12 GB',
                'OS: Windows 10\nRAM: 16 GB',
                '2026-12-04'
            )
            """
        )

    marts = query_gold_marts(db_path)
    wl_df = marts["wishlist"]
    wl_statuses = dict(zip(wl_df["app_id"], wl_df["alert_status"]))
    wl_notify = dict(zip(wl_df["app_id"], wl_df["should_notify"]))

    assert wl_statuses[440000] == "FREE 100%"
    assert wl_statuses[1091500] == "HIT TARGET"
    assert wl_statuses[367520] == "NEW LOW"
    assert wl_statuses[1245620] == "DEEP SALE"
    assert wl_statuses[2778580] == "ON SALE"

    assert bool(wl_notify[440000]) is True
    assert bool(wl_notify[1091500]) is True
    assert bool(wl_notify[367520]) is True
    assert bool(wl_notify[1245620]) is True
    assert bool(wl_notify[2778580]) is False  # Anti-spam: 60% < 70% default threshold!

    cp_row = wl_df[wl_df["app_id"] == 1091500].iloc[0]
    assert cp_row["genres"] == "RPG, Action"
    assert "RAM: 12 GB" in cp_row["pc_min_requirements"]

    docs_dir = tmp_path / "docs"
    html_path = generate_html_dashboard(marts, stats2, db_path, docs_dir, "2026-12-04", "user/repo")
    assert html_path.exists()
    content = html_path.read_text(encoding="utf-8")
    assert "Cyberpunk 2077" in content
    assert "Open-world RPG in Night City." in content
    assert "https://github.com/user/repo/edit/main/data/wishlist.csv" in content

    # Verify embedded JSON parses strictly with no NaN tokens
    m = re.search(r'<script id="dashboard-data" type="application/json">(.*?)</script>', content, re.S)
    assert m is not None
    parsed = json.loads(m.group(1).replace("<\\/", "</"))
    assert len(parsed["wishlist"]) == 5
    cp_json = next(item for item in parsed["wishlist"] if item["app_id"] == 1091500)
    assert cp_json["should_notify"] is True
    assert "RAM: 12 GB" in cp_json["pc_min_requirements"]

    # Verify unified local server DuckDB search & wishlist CSV roundtrip
    hits = search_catalog_duckdb("Elden", app_type="all", limit=10, warehouse_path=db_path)
    assert len(hits) == 2
    dlc_hits = search_catalog_duckdb("Elden", app_type="dlc", limit=10, warehouse_path=db_path)
    assert len(dlc_hits) == 1 and dlc_hits[0]["app_id"] == 2778580

    wl_csv = tmp_path / "wishlist.csv"
    saved = write_wishlist_csv(
        [
            {"game_name": "Cyberpunk 2077", "target_price_vnd": 300000, "min_discount_pct": 70, "is_active": True},
            {"game_name": "cyberpunk 2077", "target_price_vnd": 250000, "min_discount_pct": 75, "is_active": True},
            {"game_name": "Hollow Knight", "target_price_vnd": None, "min_discount_pct": "", "is_active": True},
        ],
        csv_path=wl_csv,
    )
    assert len(saved) == 2  # Case-insensitive dedup
    reloaded = read_wishlist_csv(csv_path=wl_csv)
    by_name = {r["game_name"].lower(): r for r in reloaded}
    assert by_name["cyberpunk 2077"]["target_price_vnd"] == 250000
    assert by_name["cyberpunk 2077"]["min_discount_pct"] == 75
    assert by_name["hollow knight"]["target_price_vnd"] is None
    assert by_name["hollow knight"]["min_discount_pct"] == 70

    # Verify instant wishlist sync updates DuckDB dim_wishlist immediately (without full pipeline run)
    sync_wishlist_instant(
        [{"game_name": "Cyberpunk 2077", "target_price_vnd": 200000, "min_discount_pct": 80, "is_active": True}],
        app_id_hints={"Cyberpunk 2077": 1091500},
        csv_path=wl_csv,
        warehouse_path=db_path,
        fetch_live_prices=False,
    )
    refreshed_wl = query_gold_marts(db_path)["wishlist"]
    assert len(refreshed_wl) == 1
    assert int(refreshed_wl.iloc[0]["app_id"]) == 1091500
    assert int(refreshed_wl.iloc[0]["effective_min_discount_pct"]) == 80
    assert refreshed_wl.iloc[0]["alert_status"] == "NEW LOW"  # No longer HIT TARGET (297k > 200k), correctly falls back to NEW LOW (297k < 495k Day 1)!
