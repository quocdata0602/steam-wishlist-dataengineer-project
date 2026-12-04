-- ============================================================================
-- GOLD ANALYTICAL MARTS v2 (DuckDB SQL — Star Schema + Smart Alert Engine)
-- Default deep-sale threshold: >= 70% (anti-spam vs. default Steam emails)
-- ============================================================================

-- 1. Wishlist Smart Alerts (Target Price OR >= min_discount_pct [default 70%] OR Lower Than Prev Sale OR Free 100%)
CREATE OR REPLACE VIEW mart_wishlist_status AS
WITH latest_dt AS (
    SELECT MAX(snapshot_date) AS max_date FROM fact_daily_prices
),
wishlist_history AS (
    SELECT
        f.snapshot_date,
        w.app_id,
        COALESCE(f.title, g.title, w.wishlist_name) AS title,
        COALESCE(f.app_type, g.app_type, 'game') AS app_type,
        w.target_price_vnd,
        COALESCE(w.min_discount_pct, 70) AS effective_min_discount_pct,
        w.is_active,
        f.initial_vnd,
        f.final_vnd,
        f.discount_pct,
        f.steam_rating_pct,
        f.event_source,
        d.header_image_url,
        d.short_description,
        d.genres,
        d.pc_min_requirements,
        d.pc_rec_requirements,
        -- Previous day's price (any status)
        LAG(f.final_vnd) OVER (PARTITION BY w.app_id ORDER BY f.snapshot_date) AS prev_day_vnd,
        -- Lowest price recorded strictly BEFORE today's snapshot (to detect New Historical Low / Lower than prev sale)
        MIN(CASE WHEN f.snapshot_date < (SELECT max_date FROM latest_dt) AND f.final_vnd > 0 THEN f.final_vnd END)
            OVER (PARTITION BY w.app_id) AS prev_lowest_vnd,
        -- Lowest price across all history including today
        MIN(CASE WHEN f.final_vnd > 0 THEN f.final_vnd END)
            OVER (PARTITION BY w.app_id) AS lowest_tracked_vnd,
        'https://store.steampowered.com/app/' || CAST(w.app_id AS VARCHAR) || '/' AS steam_url
    FROM dim_wishlist w
    JOIN fact_daily_prices f ON w.app_id = f.app_id
    LEFT JOIN dim_all_steam_games g ON w.app_id = g.app_id
    LEFT JOIN dim_game_details d ON w.app_id = d.app_id
    WHERE w.is_active = TRUE
)
SELECT
    snapshot_date,
    app_id,
    title,
    app_type,
    final_vnd,
    initial_vnd,
    discount_pct,
    target_price_vnd,
    effective_min_discount_pct,
    lowest_tracked_vnd,
    prev_lowest_vnd,
    CASE
        WHEN prev_day_vnd IS NOT NULL THEN final_vnd - prev_day_vnd
        ELSE NULL
    END AS diff_vs_yesterday_vnd,
    CASE
        WHEN initial_vnd > 0 AND final_vnd = 0 AND discount_pct = 100 THEN 'FREE 100%'
        WHEN target_price_vnd IS NOT NULL AND final_vnd > 0 AND final_vnd <= target_price_vnd THEN 'HIT TARGET'
        WHEN discount_pct > 0 AND prev_lowest_vnd IS NOT NULL AND final_vnd < prev_lowest_vnd THEN 'NEW LOW'
        WHEN discount_pct >= effective_min_discount_pct THEN 'DEEP SALE'
        WHEN discount_pct > 0 THEN 'ON SALE'
        ELSE 'Normal'
    END AS alert_status,
    CASE
        WHEN (initial_vnd > 0 AND final_vnd = 0 AND discount_pct = 100)
          OR (target_price_vnd IS NOT NULL AND final_vnd > 0 AND final_vnd <= target_price_vnd)
          OR (discount_pct > 0 AND prev_lowest_vnd IS NOT NULL AND final_vnd < prev_lowest_vnd)
          OR (discount_pct >= effective_min_discount_pct)
        THEN TRUE
        ELSE FALSE
    END AS should_notify,
    event_source,
    header_image_url,
    short_description,
    genres,
    pc_min_requirements,
    pc_rec_requirements,
    steam_url
FROM wishlist_history
WHERE snapshot_date = (SELECT max_date FROM latest_dt)
ORDER BY
    CASE
        WHEN initial_vnd > 0 AND final_vnd = 0 AND discount_pct = 100 THEN 1
        WHEN target_price_vnd IS NOT NULL AND final_vnd > 0 AND final_vnd <= target_price_vnd THEN 2
        WHEN discount_pct > 0 AND prev_lowest_vnd IS NOT NULL AND final_vnd < prev_lowest_vnd THEN 3
        WHEN discount_pct >= effective_min_discount_pct THEN 4
        WHEN discount_pct > 0 THEN 5
        ELSE 6
    END,
    discount_pct DESC;

-- 2. Official Steam Top 10 Games (Most Played & Top Sellers) enriched with Game Details
CREATE OR REPLACE VIEW mart_top10_steam AS
WITH latest_dt AS (
    SELECT MAX(snapshot_date) AS max_date FROM fact_top10_steam
)
SELECT
    t.snapshot_date,
    t.chart_type,
    t.rank,
    t.app_id,
    t.title,
    t.peak_in_game,
    t.final_vnd,
    t.initial_vnd,
    t.discount_pct,
    d.header_image_url,
    d.short_description,
    d.genres,
    d.pc_min_requirements,
    d.pc_rec_requirements,
    t.steam_url
FROM fact_top10_steam t
LEFT JOIN dim_game_details d ON t.app_id = d.app_id
WHERE t.snapshot_date = (SELECT max_date FROM latest_dt)
ORDER BY t.chart_type, t.rank;

-- 3. Current Active Steam Events / Spotlights
CREATE OR REPLACE VIEW mart_current_events AS
WITH latest_dt AS (
    SELECT MAX(snapshot_date) AS max_date FROM fact_steam_events
)
SELECT
    snapshot_date,
    event_type,
    event_title,
    event_url,
    linked_app_id
FROM fact_steam_events
WHERE snapshot_date = (SELECT max_date FROM latest_dt)
ORDER BY event_type, event_title;

-- 4. Sale-First View: ONLY Currently Discounted Games on Steam VN enriched with Details & PC Specs
CREATE OR REPLACE VIEW mart_event_deals AS
WITH latest_dt AS (
    SELECT MAX(snapshot_date) AS max_date FROM fact_daily_prices
)
SELECT
    f.snapshot_date,
    f.app_id,
    f.title,
    f.app_type,
    f.event_source,
    f.final_vnd,
    f.initial_vnd,
    f.discount_pct,
    f.price_tier_vnd,
    f.steam_rating_pct,
    f.deal_rating,
    d.header_image_url,
    d.short_description,
    d.genres,
    d.pc_min_requirements,
    d.pc_rec_requirements,
    f.steam_url
FROM fact_daily_prices f
LEFT JOIN dim_game_details d ON f.app_id = d.app_id
WHERE f.snapshot_date = (SELECT max_date FROM latest_dt)
  AND f.discount_pct > 0
ORDER BY
    CASE WHEN f.event_source != 'Steam Store Sale' THEN 0 ELSE 1 END,
    f.discount_pct DESC,
    COALESCE(f.steam_rating_pct, 0) DESC;

-- 5. Price Tier VNĐ Distribution for Discounted Games
CREATE OR REPLACE VIEW mart_price_tier_summary AS
WITH latest_dt AS (
    SELECT MAX(snapshot_date) AS max_date FROM fact_daily_prices
)
SELECT
    price_tier_vnd,
    COUNT(*) AS game_count,
    ROUND(AVG(discount_pct), 1) AS avg_discount_pct,
    CAST(ROUND(AVG(final_vnd)) AS BIGINT) AS avg_final_vnd
FROM fact_daily_prices
WHERE snapshot_date = (SELECT max_date FROM latest_dt)
  AND discount_pct > 0
GROUP BY price_tier_vnd
ORDER BY avg_final_vnd;
