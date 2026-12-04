"""Extract layer (Bronze Data Lake): official Steam VN APIs + full/incremental Steam catalog."""

from __future__ import annotations

import json
import logging
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

USER_AGENT = "SteamVNLakehouse/1.0 (Data Engineering Portfolio)"
STEAM_API_BASE = "https://api.steampowered.com"
STEAM_STORE_BASE = "https://store.steampowered.com/api"
STEAMSPY_URL = "https://steamspy.com/api.php"
CHEAPSHARK_URL = "https://www.cheapshark.com/api/1.0/deals"

APP_URL_ID_REGEX = re.compile(r"/app/(\d+)")
HARDWARE_KEYWORDS = ("steam deck", "steam machine", "steam frame", "valve index", "steam controller")


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def _fetch_valve_applist_by_type(
    session: requests.Session,
    steam_api_key: str,
    app_type: str,
    if_modified_since: int = 0,
    timeout_sec: int = 25,
) -> list[dict[str, Any]]:
    """Paginate Valve IStoreService/GetAppList/v1 for a single asset type ('game' or 'dlc')."""
    extracted_at = datetime.now(timezone.utc).isoformat()
    apps: list[dict[str, Any]] = []
    last_appid = 0
    page = 0

    while True:
        page += 1
        params: dict[str, Any] = {
            "key": steam_api_key,
            "include_games": "true" if app_type == "game" else "false",
            "include_dlc": "true" if app_type == "dlc" else "false",
            "include_software": "false",
            "include_videos": "false",
            "include_hardware": "false",
            "max_results": 50000,
        }
        if if_modified_since > 0:
            params["if_modified_since"] = if_modified_since
        if last_appid > 0:
            params["last_appid"] = last_appid

        resp = session.get(
            f"{STEAM_API_BASE}/IStoreService/GetAppList/v1/",
            params=params,
            timeout=timeout_sec,
        )
        resp.raise_for_status()
        data = resp.json().get("response", {})
        batch = data.get("apps", [])
        for item in batch:
            name = str(item.get("name", "")).strip()
            inferred_type = "soundtrack" if "soundtrack" in name.lower() else app_type
            apps.append(
                {
                    "app_id": int(item["appid"]),
                    "name": name,
                    "app_type": inferred_type,
                    "catalog_source": "valve_istoreservice",
                    "extracted_at_utc": extracted_at,
                }
            )
        logger.info(
            "Valve IStoreService [%s] page %d: +%d apps (total=%d).",
            app_type,
            page,
            len(batch),
            len(apps),
        )
        if not data.get("have_more_results") or not data.get("last_appid"):
            break
        last_appid = int(data["last_appid"])
        time.sleep(0.4)

    return apps


def extract_steam_catalog(
    steam_api_key: str = "",
    if_modified_since: int = 0,
    steamspy_pages: int = 1,
    timeout_sec: int = 25,
) -> tuple[list[dict[str, Any]], str]:
    """
    Fetch Steam catalog (Games + Paid DLC/Soundtracks; excludes videos/trailers/hardware/software):
    - With STEAM_API_KEY: Official Valve IStoreService (Full load on day 1, Incremental Delta via
      if_modified_since on subsequent days).
    - Without STEAM_API_KEY: Keyless SteamSpy Top popular games (1,000 games/page).
    """
    session = build_session()
    extracted_at = datetime.now(timezone.utc).isoformat()

    if steam_api_key:
        mode = "valve_incremental" if if_modified_since > 0 else "valve_full"
        logger.info("Fetching Steam catalog via official Valve IStoreService (%s)...", mode)
        games = _fetch_valve_applist_by_type(
            session, steam_api_key, "game", if_modified_since, timeout_sec
        )
        dlcs = _fetch_valve_applist_by_type(
            session, steam_api_key, "dlc", if_modified_since, timeout_sec
        )
        return games + dlcs, mode

    logger.info(
        "STEAM_API_KEY not set -> fetching keyless SteamSpy catalog (%d page(s))...",
        steamspy_pages,
    )
    apps: list[dict[str, Any]] = []
    for page in range(steamspy_pages):
        resp = session.get(
            STEAMSPY_URL,
            params={"request": "all", "page": page},
            timeout=timeout_sec,
        )
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict) or not payload:
            break
        for appid_str, item in payload.items():
            name = str(item.get("name", "")).strip()
            inferred_type = "soundtrack" if "soundtrack" in name.lower() else "game"
            apps.append(
                {
                    "app_id": int(appid_str),
                    "name": name,
                    "app_type": inferred_type,
                    "catalog_source": f"steamspy_p{page}",
                    "extracted_at_utc": extracted_at,
                }
            )
        logger.info("SteamSpy page %d fetched %d games.", page, len(payload))
        if page < steamspy_pages - 1:
            time.sleep(1.0)
    return apps, "steamspy_keyless"


def extract_top10_most_played(timeout_sec: int = 20) -> list[dict[str, Any]]:
    """Fetch official Steam Top 10 Most Played Games right now via ISteamChartsService."""
    session = build_session()
    resp = session.get(
        f"{STEAM_API_BASE}/ISteamChartsService/GetMostPlayedGames/v1/",
        timeout=timeout_sec,
    )
    resp.raise_for_status()
    ranks = resp.json().get("response", {}).get("ranks", [])[:10]
    results = [
        {
            "chart_type": "Most Played",
            "rank": int(r["rank"]),
            "app_id": int(r["appid"]),
            "title": "",
            "peak_in_game": int(r.get("peak_in_game", 0) or 0),
        }
        for r in ranks
    ]
    logger.info("Fetched official Steam Top %d Most Played Games.", len(results))
    return results


def _is_hardware_name(name: str) -> bool:
    low = name.lower()
    return any(kw in low for kw in HARDWARE_KEYWORDS)


def extract_events_specials_and_topsellers(
    cc: str = "vn",
    cheapshark_pages: int = 2,
    timeout_sec: int = 20,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """
    Fetch official Steam VN data:
    - Current Steam Events & Spotlights (featuredcategories numbered sections)
    - Active Event / Featured / Store Steam Deals (enriched with CheapShark Steam ratings)
    - Top 10 Steam Top Sellers (filtering out Valve hardware)
    - Newly discovered games from New Releases & Coming Soon (for keyless daily catalog growth)
    """
    session = build_session()
    extracted_at = datetime.now(timezone.utc).isoformat()
    events: list[dict[str, Any]] = []
    deal_candidates: dict[int, dict[str, Any]] = {}
    top_sellers: list[dict[str, Any]] = []
    discovered_new_apps: list[dict[str, Any]] = []

    # 1. Official Steam featuredcategories (?cc=vn)
    fc_resp = session.get(
        f"{STEAM_STORE_BASE}/featuredcategories/",
        params={"cc": cc, "l": "english"},
        timeout=timeout_sec,
    )
    fc_resp.raise_for_status()
    fc = fc_resp.json()

    seen_top_seller_ids: set[int] = set()

    for key, section in fc.items():
        if not isinstance(section, dict) or "items" not in section:
            continue
        sec_name = str(section.get("name", key)).strip()
        items = section.get("items", [])

        if key.isdigit():
            for item in items:
                ev_name = str(item.get("name", "")).strip() or sec_name
                ev_url = str(item.get("url") or "").strip()
                match = APP_URL_ID_REGEX.search(ev_url)
                linked_app_id = (
                    int(match.group(1))
                    if match
                    else (int(item["id"]) if item.get("id") else None)
                )

                display_title = ev_name
                if "/sale/" in ev_url:
                    slug = ev_url.rstrip("/").split("/sale/")[-1].split("?")[0]
                    display_title = f"{ev_name}: {slug}"

                events.append(
                    {
                        "event_type": sec_name,
                        "event_title": display_title,
                        "event_url": ev_url
                        or (
                            f"https://store.steampowered.com/app/{linked_app_id}/"
                            if linked_app_id
                            else ""
                        ),
                        "linked_app_id": linked_app_id,
                    }
                )
                if linked_app_id:
                    deal_candidates[linked_app_id] = {
                        "app_id": linked_app_id,
                        "title": ev_name if sec_name == "Daily Deal" else "",
                        "event_source": display_title,
                        "initial_vnd": int((item.get("original_price") or 0) // 100),
                        "final_vnd": int((item.get("final_price") or 0) // 100),
                        "discount_pct": int(item.get("discount_percent") or 0),
                        "steam_rating_pct": None,
                        "deal_rating": None,
                    }
        elif key == "top_sellers":
            for item in items:
                app_id = item.get("id")
                title = str(item.get("name", "")).strip()
                if not app_id or not title or _is_hardware_name(title):
                    continue
                app_id = int(app_id)
                if app_id in seen_top_seller_ids:
                    continue
                seen_top_seller_ids.add(app_id)
                if len(top_sellers) < 10:
                    top_sellers.append(
                        {
                            "chart_type": "Top Sellers",
                            "rank": len(top_sellers) + 1,
                            "app_id": app_id,
                            "title": title,
                            "peak_in_game": 0,
                        }
                    )
                disc = int(item.get("discount_percent") or 0)
                if disc > 0:
                    deal_candidates[app_id] = {
                        "app_id": app_id,
                        "title": title,
                        "event_source": "Steam Top Sellers Sale",
                        "initial_vnd": int((item.get("original_price") or 0) // 100),
                        "final_vnd": int((item.get("final_price") or 0) // 100),
                        "discount_pct": disc,
                        "steam_rating_pct": None,
                        "deal_rating": None,
                    }
        elif key in {"specials", "new_releases", "coming_soon"}:
            for item in items:
                app_id = item.get("id")
                title = str(item.get("name", "")).strip()
                if not app_id or not title or _is_hardware_name(title):
                    continue
                app_id = int(app_id)
                if key in {"new_releases", "coming_soon"}:
                    discovered_new_apps.append(
                        {
                            "app_id": app_id,
                            "name": title,
                            "app_type": "game",
                            "catalog_source": f"steam_{key}",
                            "extracted_at_utc": extracted_at,
                        }
                    )
                disc = int(item.get("discount_percent") or 0)
                if key == "specials" or disc > 0:
                    existing = deal_candidates.get(app_id, {})
                    deal_candidates[app_id] = {
                        "app_id": app_id,
                        "title": title or existing.get("title", ""),
                        "event_source": existing.get("event_source") or f"Steam {sec_name}",
                        "initial_vnd": int((item.get("original_price") or 0) // 100),
                        "final_vnd": int((item.get("final_price") or 0) // 100),
                        "discount_pct": disc,
                        "steam_rating_pct": existing.get("steam_rating_pct"),
                        "deal_rating": existing.get("deal_rating"),
                    }

    # 2. Official Steam featured (?cc=vn)
    feat_resp = session.get(
        f"{STEAM_STORE_BASE}/featured/",
        params={"cc": cc, "l": "english"},
        timeout=timeout_sec,
    )
    if feat_resp.status_code == 200:
        feat = feat_resp.json()
        for item in feat.get("featured_win", []):
            app_id = item.get("id")
            title = str(item.get("name", "")).strip()
            disc = int(item.get("discount_percent") or 0)
            if app_id and title and disc > 0 and not _is_hardware_name(title):
                app_id = int(app_id)
                if app_id not in deal_candidates:
                    deal_candidates[app_id] = {
                        "app_id": app_id,
                        "title": title,
                        "event_source": "Steam Featured Event",
                        "initial_vnd": int((item.get("original_price") or 0) // 100),
                        "final_vnd": int((item.get("final_price") or 0) // 100),
                        "discount_pct": disc,
                        "steam_rating_pct": None,
                        "deal_rating": None,
                    }

    # 3. CheapShark Steam-only (storeID=1) for broader Steam deals + Steam Rating %
    for page in range(cheapshark_pages):
        cs_resp = session.get(
            CHEAPSHARK_URL,
            params={
                "storeID": 1,
                "onSale": 1,
                "pageNumber": page,
                "pageSize": 60,
                "sortBy": "DealRating",
            },
            timeout=timeout_sec,
        )
        if cs_resp.status_code != 200:
            break
        for d in cs_resp.json():
            steam_app_id = d.get("steamAppID")
            if not steam_app_id:
                continue
            app_id = int(steam_app_id)
            rating_pct = int(d.get("steamRatingPercent") or 0) or None
            deal_rating = round(float(d.get("dealRating") or 0), 1) or None
            title = str(d.get("title", "")).strip()
            if app_id in deal_candidates:
                deal_candidates[app_id]["steam_rating_pct"] = rating_pct
                deal_candidates[app_id]["deal_rating"] = deal_rating
                if not deal_candidates[app_id]["title"]:
                    deal_candidates[app_id]["title"] = title
            else:
                deal_candidates[app_id] = {
                    "app_id": app_id,
                    "title": title,
                    "event_source": "Steam Store Sale",
                    "initial_vnd": 0,
                    "final_vnd": 0,
                    "discount_pct": int(round(float(d.get("savings") or 0))),
                    "steam_rating_pct": rating_pct,
                    "deal_rating": deal_rating,
                }
        time.sleep(0.3)

    logger.info(
        "Extracted %d Steam events, %d sale candidates, %d Top Sellers, %d new releases.",
        len(events),
        len(deal_candidates),
        len(top_sellers),
        len(discovered_new_apps),
    )
    return events, list(deal_candidates.values()), top_sellers, discovered_new_apps


def search_steam_app_vn(
    query_name: str, cc: str = "vn", timeout_sec: int = 15
) -> dict[str, Any] | None:
    """Resolve ANY Steam game/DLC/soundtrack via Steam Store Search API (cc=vn)."""
    session = build_session()
    resp = session.get(
        f"{STEAM_STORE_BASE}/storesearch/",
        params={"term": query_name, "l": "english", "cc": cc},
        timeout=timeout_sec,
    )
    resp.raise_for_status()
    items = resp.json().get("items", [])
    if not items:
        return None
    exact = next((x for x in items if str(x.get("name", "")).lower() == query_name.lower()), None)
    chosen = exact or items[0]
    return {
        "app_id": int(chosen["id"]),
        "name": str(chosen.get("name", query_name)).strip(),
        "app_type": str(chosen.get("type", "game")).lower(),
    }


def resolve_wishlist(
    wishlist_csv: Path,
    catalog_lookup: dict[str, int],
    cc: str = "vn",
) -> list[dict[str, Any]]:
    """Read wishlist.csv and resolve every game/DLC to its official Steam AppID."""
    if not wishlist_csv.exists():
        logger.warning("Wishlist CSV not found at %s", wishlist_csv)
        return []

    df = pd.read_csv(wishlist_csv)
    resolved: list[dict[str, Any]] = []
    for row in df.itertuples(index=False):
        name = str(getattr(row, "game_name", "")).strip()
        if not name:
            continue
        is_active = str(getattr(row, "is_active", "true")).strip().lower() in {
            "1",
            "true",
            "yes",
            "y",
        }
        raw_target = getattr(row, "target_price_vnd", None)
        target_vnd = (
            int(float(raw_target))
            if raw_target is not None and not pd.isna(raw_target) and str(raw_target).strip() != ""
            else None
        )
        raw_min_disc = getattr(row, "min_discount_pct", None)
        min_disc_pct = (
            int(float(raw_min_disc))
            if raw_min_disc is not None and not pd.isna(raw_min_disc) and str(raw_min_disc).strip() != ""
            else 70
        )

        app_id = catalog_lookup.get(name.lower())
        matched_name = name
        app_type = "game"
        if not app_id:
            found = search_steam_app_vn(name, cc=cc)
            if found:
                app_id = found["app_id"]
                matched_name = found["name"]
                app_type = found.get("app_type", "game")
            time.sleep(0.25)

        if app_id:
            resolved.append(
                {
                    "app_id": int(app_id),
                    "wishlist_name": name,
                    "matched_title": matched_name,
                    "app_type": app_type,
                    "target_price_vnd": target_vnd,
                    "min_discount_pct": min_disc_pct,
                    "is_active": is_active,
                }
            )
        else:
            logger.warning("Could not resolve Steam AppID for wishlist entry: %s", name)

    logger.info("Resolved %d wishlist entries to Steam AppIDs.", len(resolved))
    return resolved


def fetch_steam_vn_prices_batch(
    app_ids: list[int],
    cc: str = "vn",
    batch_size: int = 40,
    delay_sec: float = 0.35,
    timeout_sec: int = 20,
) -> dict[int, dict[str, Any]]:
    """Fetch official Steam Vietnam VNĐ prices in batches of 40 AppIDs per HTTP call."""
    session = build_session()
    unique_ids = sorted({int(aid) for aid in app_ids if aid})
    price_map: dict[int, dict[str, Any]] = {}

    for i in range(0, len(unique_ids), batch_size):
        chunk = unique_ids[i : i + batch_size]
        resp = session.get(
            f"{STEAM_STORE_BASE}/appdetails",
            params={
                "appids": ",".join(str(x) for x in chunk),
                "cc": cc,
                "filters": "price_overview",
            },
            timeout=timeout_sec,
        )
        if resp.status_code != 200:
            logger.warning("Steam batch price call HTTP %d for chunk %d", resp.status_code, i)
            continue
        payload = resp.json() or {}
        for aid_str, entry in payload.items():
            if not isinstance(entry, dict) or not entry.get("success"):
                continue
            data = entry.get("data")
            if isinstance(data, dict) and isinstance(data.get("price_overview"), dict):
                po = data["price_overview"]
                price_map[int(aid_str)] = {
                    "currency": str(po.get("currency", "VND")),
                    "initial_vnd": int(po.get("initial", 0) // 100),
                    "final_vnd": int(po.get("final", 0) // 100),
                    "discount_pct": int(po.get("discount_percent", 0)),
                }
            else:
                price_map[int(aid_str)] = {
                    "currency": "VND",
                    "initial_vnd": 0,
                    "final_vnd": 0,
                    "discount_pct": 0,
                }
        if i + batch_size < len(unique_ids) and delay_sec > 0:
            time.sleep(delay_sec)

    logger.info("Fetched official Steam VN prices for %d / %d AppIDs.", len(price_map), len(unique_ids))
    return price_map


def fetch_missing_app_names(
    app_ids: list[int],
    cc: str = "vn",
    timeout_sec: int = 15,
) -> dict[int, tuple[str, str]]:
    """Fetch official Steam (title, type) for a small set of AppIDs missing names (e.g., Top 10 / Events)."""
    session = build_session()
    info_map: dict[int, tuple[str, str]] = {}
    for aid in sorted({int(x) for x in app_ids if x}):
        try:
            resp = session.get(
                f"{STEAM_STORE_BASE}/appdetails",
                params={"appids": str(aid), "cc": cc, "filters": "basic"},
                timeout=timeout_sec,
            )
            if resp.status_code == 200:
                entry = (resp.json() or {}).get(str(aid), {})
                if entry.get("success") and isinstance(entry.get("data"), dict):
                    d = entry["data"]
                    title = str(d.get("name", f"App {aid}")).strip()
                    raw_type = str(d.get("type", "game")).strip().lower()
                    norm_type = "soundtrack" if raw_type == "music" else raw_type
                    info_map[aid] = (title, norm_type)
            time.sleep(0.2)
        except Exception:
            continue
    return info_map


def save_bronze_json(data: Any, bronze_dir: Path, run_date: str, filename: str) -> Path:
    day_dir = bronze_dir / f"dt={run_date}"
    day_dir.mkdir(parents=True, exist_ok=True)
    out = day_dir / filename
    with out.open("w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2)
    return out
