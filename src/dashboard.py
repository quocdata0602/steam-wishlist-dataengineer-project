"""Unified Interactive HTML Dashboard Generator (1 Single UI for Local Mode & GitHub Pages).

- Local Mode (`python -m src.server` -> http://localhost:8000):
  Auto-detects `/api/health` and unlocks full interactive controls:
  * Instant SQL search across all 269,000+ Steam Games/DLCs/Soundtracks
  * Inline Wishlist Manager (add/edit/delete `target_price_vnd`, `min_discount_pct` default 70%, `is_active`)
  * On-Demand Steam Intro & PC System Requirements fetch (cached permanently in DuckDB)
  * 1-click incremental pipeline refresh & 1-click Git sync (`data/wishlist.csv` -> GitHub)
- GitHub Pages Mode (static `docs/index.html`):
  Cleanly renders all embedded DuckDB Gold Marts (Sale-First Wishlist, Events, Discounted Deals,
  Top 10, Charts, and cached Game Intro + PC Specs Modal) with zero server cost.
"""

from __future__ import annotations

import json
import logging
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

logger = logging.getLogger(__name__)


def _sanitize_value(val: Any) -> Any:
    """Convert pandas/numpy NaN, NaT, and scalar types to strict JSON-safe Python values."""
    if val is None:
        return None
    if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(val, "item"):
        val = val.item()
        if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
            return None
    return val


def _df_to_records(df: pd.DataFrame) -> list[dict[str, Any]]:
    if df is None or df.empty:
        return []
    raw_records = df.to_dict(orient="records")
    return [{k: _sanitize_value(v) for k, v in rec.items()} for rec in raw_records]


def _fetch_wishlist_history(warehouse_path: Path) -> list[dict[str, Any]]:
    """Query daily price history for all active Wishlist games to draw the trend Line Chart."""
    if not warehouse_path.exists():
        return []
    with duckdb.connect(str(warehouse_path), read_only=True) as con:
        df = con.execute(
            """
            SELECT
                f.snapshot_date,
                COALESCE(f.title, w.matched_title, w.wishlist_name) AS title,
                f.final_vnd,
                f.discount_pct
            FROM dim_wishlist w
            JOIN fact_daily_prices f ON w.app_id = f.app_id
            WHERE w.is_active = TRUE
            ORDER BY f.snapshot_date ASC, title ASC;
            """
        ).df()
    return _df_to_records(df)


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Steam VN Sale &amp; Wishlist Intelligence</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.7/dist/chart.umd.min.js"></script>
  <style>
    :root {
      --bg: #0c1219;
      --surface: #151f2b;
      --surface-2: #1c2a3a;
      --border: #283c52;
      --text: #e6eef7;
      --muted: #8fa3b8;
      --accent: #66c0f4;
      --green: #4caf50;
      --green-bg: rgba(76, 175, 80, 0.16);
      --orange: #ff9800;
      --orange-bg: rgba(255, 152, 0, 0.16);
      --red: #ef5350;
      --red-bg: rgba(239, 83, 80, 0.16);
      --purple: #ab47bc;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }
    a { color: var(--accent); text-decoration: none; }
    a:hover { text-decoration: underline; }
    .container { max-width: 1340px; margin: 0 auto; padding: 20px 18px 64px; }
    header {
      display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
      gap: 14px; padding: 18px 22px; background: linear-gradient(135deg, #1b2838 0%, #0f1822 100%);
      border: 1px solid var(--border); border-radius: 14px; margin-bottom: 18px;
    }
    header h1 { margin: 0; font-size: 1.4rem; letter-spacing: 0.2px; }
    header .sub { color: var(--muted); font-size: 0.86rem; margin-top: 4px; display: flex; flex-wrap: wrap; align-items: center; gap: 10px; }
    .mode-pill {
      display: inline-flex; align-items: center; gap: 6px; padding: 2px 10px;
      border-radius: 999px; font-size: 0.76rem; font-weight: 700;
      background: rgba(102, 192, 244, 0.14); color: var(--accent); border: 1px solid rgba(102,192,244,0.35);
    }
    .mode-pill.local {
      background: var(--green-bg); color: #81c784; border-color: rgba(76, 175, 80, 0.45);
    }
    .btn {
      display: inline-flex; align-items: center; gap: 6px; padding: 7px 13px;
      border-radius: 8px; border: 1px solid var(--border); background: var(--surface-2);
      color: var(--text); font-size: 0.84rem; font-weight: 600; cursor: pointer;
      transition: background 0.15s ease;
    }
    .btn:hover:not(:disabled) { background: #293e55; text-decoration: none; }
    .btn:disabled { opacity: 0.55; cursor: not-allowed; }
    .btn-primary { background: #1e6ea7; border-color: #2f8ccf; color: #fff; }
    .btn-primary:hover:not(:disabled) { background: #2680c0; }
    .btn-success { background: #2e7d32; border-color: #43a047; color: #fff; }
    .btn-success:hover:not(:disabled) { background: #388e3c; }
    .btn-danger { background: var(--red-bg); border-color: rgba(239,83,80,0.4); color: #ff8a80; }
    .btn-danger:hover:not(:disabled) { background: rgba(239,83,80,0.28); }
    .btn-sm { padding: 4px 9px; font-size: 0.78rem; border-radius: 6px; }
    .kpi-grid {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
      gap: 12px; margin-bottom: 18px;
    }
    .kpi-card {
      background: var(--surface); border: 1px solid var(--border); border-radius: 12px;
      padding: 14px 16px; position: relative; overflow: hidden;
    }
    .kpi-card::before {
      content: ""; position: absolute; top: 0; left: 0; right: 0; height: 3px;
      background: var(--kpi-color, var(--accent));
    }
    .kpi-label { font-size: 0.75rem; text-transform: uppercase; letter-spacing: 0.55px; color: var(--muted); font-weight: 700; }
    .kpi-value { font-size: 1.65rem; font-weight: 800; margin-top: 4px; }
    .kpi-sub { font-size: 0.78rem; color: var(--muted); margin-top: 2px; }
    .nav-tabs {
      display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 18px;
      background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 6px;
    }
    .nav-tab {
      flex: 1 1 180px; border: none; background: transparent; color: var(--muted);
      padding: 10px 14px; border-radius: 8px; font-size: 0.9rem; font-weight: 700;
      cursor: pointer; text-align: center; transition: all 0.15s ease;
    }
    .nav-tab:hover { color: var(--text); background: rgba(255,255,255,0.04); }
    .nav-tab.active { background: #1e6ea7; color: #fff; }
    .tab-pane { display: none; }
    .tab-pane.active { display: block; }
    .section {
      background: var(--surface); border: 1px solid var(--border); border-radius: 14px;
      padding: 18px 20px; margin-bottom: 18px;
    }
    .section-head {
      display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
      gap: 12px; margin-bottom: 14px;
    }
    .section-head h2 { margin: 0; font-size: 1.12rem; }
    .section-head h3 { margin: 0; font-size: 1rem; }
    .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(400px, 1fr)); gap: 16px; margin-top: 16px; }
    .chart-box {
      background: var(--surface-2); border: 1px solid var(--border); border-radius: 10px;
      padding: 14px; min-height: 270px; position: relative;
    }
    .chart-box h3 { margin: 0 0 10px; font-size: 0.92rem; color: var(--muted); }
    .table-wrap { overflow-x: auto; border-radius: 10px; border: 1px solid var(--border); }
    table { width: 100%; border-collapse: collapse; font-size: 0.87rem; }
    th {
      background: #101924; color: var(--muted); text-transform: uppercase; font-size: 0.73rem;
      letter-spacing: 0.5px; text-align: left; padding: 10px 11px; white-space: nowrap;
    }
    td { padding: 9px 11px; border-top: 1px solid var(--border); vertical-align: middle; }
    tr:hover td { background: rgba(102, 192, 244, 0.04); }
    .num { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
    .badge {
      display: inline-block; padding: 3px 8px; border-radius: 999px; font-size: 0.74rem;
      font-weight: 700; white-space: nowrap;
    }
    .badge-hit { background: var(--green-bg); color: #81c784; border: 1px solid rgba(76,175,80,0.4); }
    .badge-sale { background: var(--orange-bg); color: #ffb74d; border: 1px solid rgba(255,152,0,0.4); }
    .badge-normal { background: rgba(143,163,184,0.12); color: var(--muted); }
    .badge-disc { background: #2d5a27; color: #a4d007; font-weight: 800; padding: 3px 7px; border-radius: 6px; }
    .strike { text-decoration: line-through; color: var(--muted); font-size: 0.79rem; margin-left: 6px; }
    .sub-tabs { display: inline-flex; background: #101924; border: 1px solid var(--border); border-radius: 8px; padding: 3px; }
    .sub-tab-btn {
      border: none; background: transparent; color: var(--muted); padding: 6px 12px;
      border-radius: 6px; font-size: 0.83rem; font-weight: 600; cursor: pointer;
    }
    .sub-tab-btn.active { background: #1e6ea7; color: #fff; }
    .events-grid {
      display: grid; grid-template-columns: repeat(auto-fill, minmax(250px, 1fr));
      gap: 12px; margin-bottom: 16px;
    }
    .event-card {
      background: var(--surface-2); border: 1px solid var(--border); border-radius: 10px;
      padding: 12px 14px; display: flex; flex-direction: column; justify-content: space-between; gap: 6px;
    }
    .event-type { font-size: 0.72rem; text-transform: uppercase; color: #ce93d8; font-weight: 700; }
    .event-title { font-weight: 700; font-size: 0.94rem; }
    .controls { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
    input[type="text"], input[type="number"], select {
      background: #101924; border: 1px solid var(--border); color: var(--text);
      padding: 7px 11px; border-radius: 8px; font-size: 0.86rem; outline: none;
    }
    input[type="text"]:focus, input[type="number"]:focus, select:focus { border-color: var(--accent); }
    .hint-box {
      background: rgba(102, 192, 244, 0.08); border: 1px solid rgba(102, 192, 244, 0.28);
      border-radius: 10px; padding: 10px 14px; font-size: 0.84rem; color: #c7dff2; margin-bottom: 14px;
    }
    .toast {
      position: fixed; right: 20px; bottom: 20px; z-index: 1200; max-width: 440px;
      padding: 12px 16px; border-radius: 10px; font-size: 0.86rem; font-weight: 600;
      box-shadow: 0 10px 30px rgba(0,0,0,0.45); display: none;
      border: 1px solid rgba(76,175,80,0.5); background: #142b19; color: #c8e6c9;
    }
    .toast.err { border-color: rgba(239,83,80,0.55); background: #2d1416; color: #ffcdd2; }
    .modal-overlay {
      display: none; position: fixed; inset: 0; background: rgba(0,0,0,0.78);
      z-index: 1000; align-items: center; justify-content: center; padding: 18px;
    }
    .modal-card {
      background: var(--surface); border: 1px solid var(--border); border-radius: 14px;
      max-width: 800px; width: 100%; max-height: 90vh; overflow-y: auto; padding: 22px;
    }
    pre.spec-box {
      white-space: pre-wrap; word-break: break-word; font-size: 0.81rem;
      color: var(--text); margin: 0; font-family: ui-monospace, SFMono-Regular, Consolas, monospace;
      line-height: 1.5;
    }
    footer { text-align: center; color: var(--muted); font-size: 0.8rem; margin-top: 28px; }
    @media (max-width: 680px) {
      .grid-2 { grid-template-columns: 1fr; }
    }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>🎮 Steam VN Sale &amp; Wishlist Intelligence</h1>
        <div class="sub">
          <span id="meta-sub">Đang tải dữ liệu...</span>
          <span id="mode-pill" class="mode-pill">🌐 GitHub Pages (Chế độ Xem Online)</span>
        </div>
      </div>
      <div class="controls" id="header-actions"></div>
    </header>

    <section class="kpi-grid" id="kpi-grid"></section>

    <nav class="nav-tabs" role="tablist">
      <button class="nav-tab active" data-tab="tab-wishlist" onclick="switchTab('tab-wishlist')">🎯 Wishlist &amp; Quản Lý</button>
      <button class="nav-tab" data-tab="tab-events" onclick="switchTab('tab-events')">🎉 Event &amp; Game Đang Giảm</button>
      <button class="nav-tab" data-tab="tab-top10" onclick="switchTab('tab-top10')">🏆 Top 10 Steam</button>
      <button class="nav-tab" data-tab="tab-catalog" onclick="switchTab('tab-catalog')">📚 Tra Cứu Kho Game Steam</button>
    </nav>

    <!-- TAB 1: WISHLIST (SALE-FIRST) + LOCAL MANAGER -->
    <div id="tab-wishlist" class="tab-pane active">
      <section class="section">
        <div class="section-head">
          <h2>🎯 Wishlist Đang Giảm Giá (VNĐ — Luật Chống Spam ≥ 70%)</h2>
          <div class="controls">
            <label style="font-size:0.85rem;color:var(--muted);cursor:pointer;">
              <input type="checkbox" id="wl-sale-only" checked onchange="renderWishlist()" /> Chỉ hiện game đang giảm giá
            </label>
          </div>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Game / DLC</th>
                <th>Thể loại</th>
                <th class="num">Giá Steam VN</th>
                <th class="num">Giảm</th>
                <th class="num">Target / Ngưỡng</th>
                <th class="num">Đáy lịch sử</th>
                <th>Trạng thái</th>
                <th>Chi tiết</th>
              </tr>
            </thead>
            <tbody id="wishlist-tbody"></tbody>
          </table>
        </div>
        <div class="grid-2">
          <div class="chart-box">
            <h3>So sánh Giá hiện tại vs Giá gốc Wishlist (VNĐ)</h3>
            <canvas id="wishlistPriceChart"></canvas>
          </div>
          <div class="chart-box">
            <h3>Xu hướng lịch sử giá Wishlist theo ngày (VNĐ)</h3>
            <canvas id="wishlistTrendChart"></canvas>
          </div>
        </div>
      </section>

      <!-- LOCAL-ONLY INTERACTIVE WISHLIST EDITOR -->
      <section class="section" id="local-wishlist-editor" style="display:none;">
        <div class="section-head">
          <h2>✏️ Quản Lý Trực Tiếp Wishlist (Lưu thẳng vào data/wishlist.csv)</h2>
          <div class="controls">
            <button class="btn btn-success" onclick="saveWishlistEdits()">💾 Lưu thay đổi Wishlist</button>
          </div>
        </div>
        <div class="hint-box">
          Luật gửi Gmail thông minh: chỉ báo khi <b>🎁 Free 100%</b>, <b>🎯 Chạm Trần Giá mục tiêu</b>, <b>📉 Rẻ hơn đáy trước đó</b>, hoặc <b>🔥 Giảm ≥ ngưỡng %</b> (mặc định <b>70%</b>). Sau khi thêm/sửa xong, bấm <b>🔄 Cập nhật giá VNĐ</b> để quét giá ngay hoặc <b>☁️ Đồng bộ Wishlist lên GitHub</b> để GitHub Actions &amp; Pages cập nhật theo.
        </div>
        <div class="controls" style="margin-bottom:14px;">
          <input type="text" id="quick-wl-name" placeholder="Nhập nhanh tên Game / DLC Steam..." style="min-width:260px;flex:1;" />
          <input type="number" id="quick-wl-target" placeholder="Trần giá VNĐ (để trống nếu không đặt)" min="0" step="10000" style="width:230px;" />
          <input type="number" id="quick-wl-disc" value="70" min="1" max="100" step="5" style="width:110px;" title="Ngưỡng giảm tối thiểu (%)" />
          <button class="btn btn-primary" onclick="quickAddWishlist()">➕ Thêm vào Wishlist</button>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Tên Game / DLC</th>
                <th style="width:190px;">Trần giá mục tiêu (VNĐ)</th>
                <th style="width:150px;">Giảm tối thiểu (%)</th>
                <th style="width:100px;text-align:center;">Theo dõi?</th>
                <th style="width:90px;text-align:center;">Xóa</th>
              </tr>
            </thead>
            <tbody id="wishlist-editor-tbody"></tbody>
          </table>
        </div>
      </section>
    </div>

    <!-- TAB 2: EVENTS & ACTIVE DISCOUNTED GAMES -->
    <div id="tab-events" class="tab-pane">
      <section class="section">
        <div class="section-head">
          <h2>🎉 Sự Kiện Steam Đang Diễn Ra</h2>
        </div>
        <div class="events-grid" id="events-grid"></div>

        <div class="section-head" style="margin-top:16px;">
          <h3>🔥 Game Đang Giảm Giá Trên Steam VN (Sale-First)</h3>
          <div class="controls">
            <input type="text" id="deal-search" placeholder="Tìm tên game..." oninput="renderDeals()" />
            <select id="deal-event-filter" onchange="renderDeals()">
              <option value="ALL">Tất cả Event</option>
            </select>
            <select id="deal-genre-filter" onchange="renderDeals()">
              <option value="ALL">Tất cả Thể loại</option>
            </select>
            <select id="deal-min-disc" onchange="renderDeals()">
              <option value="0">Mọi mức giảm</option>
              <option value="30">Giảm ≥ 30%</option>
              <option value="50">Giảm ≥ 50%</option>
              <option value="70">Giảm ≥ 70%</option>
            </select>
          </div>
        </div>
        <div class="table-wrap" style="max-height:460px;overflow-y:auto;">
          <table>
            <thead>
              <tr>
                <th>Tên game &amp; Thể loại</th>
                <th>Nguồn Event</th>
                <th class="num">Giá sale (₫)</th>
                <th class="num">Giảm</th>
                <th class="num">Rating</th>
                <th>Hành động</th>
              </tr>
            </thead>
            <tbody id="deals-tbody"></tbody>
          </table>
        </div>
        <div class="grid-2">
          <div class="chart-box">
            <h3>Phân bổ game đang giảm theo tầm giá VNĐ</h3>
            <canvas id="priceTierChart"></canvas>
          </div>
          <div class="chart-box">
            <h3>Tỷ trọng theo mức giảm giá (%)</h3>
            <canvas id="discountTierChart"></canvas>
          </div>
        </div>
      </section>
    </div>

    <!-- TAB 3: TOP 10 STEAM -->
    <div id="tab-top10" class="tab-pane">
      <section class="section">
        <div class="section-head">
          <h2>🏆 Top 10 Game Của Steam Hôm Nay</h2>
          <div class="sub-tabs">
            <button class="sub-tab-btn active" id="tab-most-played" onclick="renderTop10('Most Played')">Most Played</button>
            <button class="sub-tab-btn" id="tab-top-sellers" onclick="renderTop10('Top Sellers')">Top Sellers (VN)</button>
          </div>
        </div>
        <div class="grid-2" style="margin-top:0;">
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>#</th>
                  <th>Tên game</th>
                  <th class="num" id="top10-metric-hdr">Peak Players</th>
                  <th class="num">Giá Steam VN</th>
                  <th class="num">Giảm</th>
                  <th>Chi tiết</th>
                </tr>
              </thead>
              <tbody id="top10-tbody"></tbody>
            </table>
          </div>
          <div class="chart-box">
            <h3 id="top10-chart-title">Top 10 Game Nhiều Người Chơi Nhất Steam</h3>
            <canvas id="top10Chart"></canvas>
          </div>
        </div>
      </section>
    </div>

    <!-- TAB 4: FULL CATALOG SEARCH -->
    <div id="tab-catalog" class="tab-pane">
      <section class="section">
        <div class="section-head">
          <h2 id="catalog-heading">📚 Tra Cứu Kho Game &amp; DLC Steam</h2>
        </div>
        <div class="hint-box" id="catalog-mode-hint">
          Ở chế độ xem tĩnh (GitHub Pages), bảng dưới hiển thị mẫu 1.000 tựa game. Mở Local (<code>python -m src.server</code>) để tra tức thì toàn bộ <b>269.000+ Game &amp; DLC</b>, xem Cấu hình PC On-Demand và bấm thêm trực tiếp vào Wishlist!
        </div>
        <div class="controls" style="margin-bottom:14px;">
          <input type="text" id="catalog-search" placeholder="Gõ tên Game/DLC hoặc AppID (VD: Hollow Knight, Elden Ring, 1091500)..." oninput="onCatalogInput()" style="min-width:300px;flex:1;" />
          <select id="catalog-type" onchange="onCatalogInput()">
            <option value="all">Tất cả loại</option>
            <option value="game">Game</option>
            <option value="dlc">DLC</option>
            <option value="soundtrack">Soundtrack</option>
          </select>
          <input type="number" id="catalog-default-target" placeholder="Trần giá VNĐ (tùy chọn)" min="0" step="10000" style="width:190px;" />
          <input type="number" id="catalog-default-disc" value="70" min="1" max="100" step="5" style="width:105px;" title="% giảm tối thiểu mặc định" />
        </div>
        <div class="table-wrap" style="max-height:460px;overflow-y:auto;">
          <table>
            <thead>
              <tr>
                <th>AppID</th>
                <th>Tên Game / DLC</th>
                <th>Loại</th>
                <th>Hành động</th>
              </tr>
            </thead>
            <tbody id="catalog-tbody"></tbody>
          </table>
        </div>
      </section>
    </div>

    <footer>
      Steam Vietnam Sale &amp; Wishlist Intelligence • Bronze JSON → Silver Parquet → Gold DuckDB • 1 Giao Diện HTML Duy Nhất (Local &amp; GitHub Pages)
    </footer>
  </div>

  <!-- GAME DETAIL MODAL (Intro + Genres + PC System Requirements — On-Demand Cached in Local Mode) -->
  <div id="detail-modal" class="modal-overlay" onclick="if(event.target===this) closeModal()">
    <div class="modal-card">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:12px;">
        <h2 id="m-title" style="margin:0;font-size:1.22rem;"></h2>
        <button class="btn" onclick="closeModal()">✕ Đóng</button>
      </div>
      <img id="m-img" src="" alt="" style="width:100%;max-height:240px;object-fit:cover;border-radius:10px;margin-bottom:12px;display:none;" />
      <div id="m-meta" style="color:var(--accent);font-size:0.85rem;font-weight:600;margin-bottom:8px;"></div>
      <p id="m-desc" style="color:var(--text);font-size:0.92rem;margin-top:0;"></p>
      <div class="grid-2" style="margin-top:14px;">
        <div class="chart-box" style="min-height:auto;">
          <h3>💻 Cấu hình Tối thiểu (Minimum)</h3>
          <pre id="m-min" class="spec-box"></pre>
        </div>
        <div class="chart-box" style="min-height:auto;">
          <h3>🚀 Cấu hình Đề nghị (Recommended)</h3>
          <pre id="m-rec" class="spec-box"></pre>
        </div>
      </div>
      <div style="margin-top:16px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;">
        <div id="m-local-actions"></div>
        <a id="m-link" class="btn btn-primary" href="#" target="_blank">Mở trên Steam Store ↗</a>
      </div>
    </div>
  </div>

  <div id="toast" class="toast"></div>

  <script id="dashboard-data" type="application/json">__SAFE_JSON__</script>
  <script>
    let DATA = JSON.parse(document.getElementById("dashboard-data").textContent);
    let LOCAL_MODE = false;
    let WISHLIST_RAW = [];
    let CURRENT_TOP10_TYPE = "Most Played";
    let catalogDebounce = null;

    const CHARTS = { wlPrice: null, wlTrend: null, top10: null, priceTier: null, discTier: null };
    const DETAILS_BY_ID = {};

    function showToast(msg, isErr = false) {
      const el = document.getElementById("toast");
      el.textContent = msg;
      el.className = "toast" + (isErr ? " err" : "");
      el.style.display = "block";
      clearTimeout(el._t);
      el._t = setTimeout(() => { el.style.display = "none"; }, 5000);
    }

    function fmtVnd(v) {
      if (v === null || v === undefined || v === "") return "-";
      const n = Math.round(Number(v));
      if (isNaN(n) || n <= 0) return "Miễn phí / F2P";
      return n.toLocaleString("vi-VN") + "₫";
    }

    function fmtNum(v) {
      if (v === null || v === undefined || v === "") return "-";
      return Number(v).toLocaleString("vi-VN");
    }

    function esc(s) {
      return String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
    }

    function switchTab(tabId) {
      document.querySelectorAll(".nav-tab").forEach(b => b.classList.toggle("active", b.dataset.tab === tabId));
      document.querySelectorAll(".tab-pane").forEach(p => p.classList.toggle("active", p.id === tabId));
      if (tabId === "tab-catalog" && LOCAL_MODE) fetchLocalCatalog();
    }

    function indexDetails() {
      [...(DATA.wishlist || []), ...(DATA.top10 || []), ...(DATA.event_deals || [])].forEach(item => {
        if (item && item.app_id) DETAILS_BY_ID[item.app_id] = Object.assign({}, DETAILS_BY_ID[item.app_id] || {}, item);
      });
    }

    function renderHeaderAndKpis() {
      document.getElementById("meta-sub").textContent =
        `Snapshot: ${DATA.snapshot_date || "-"} • Cập nhật: ${DATA.generated_at_utc || "-"} • Giá Steam VNĐ chính chủ`;

      const pill = document.getElementById("mode-pill");
      const actions = document.getElementById("header-actions");
      if (LOCAL_MODE) {
        pill.textContent = "🟢 Local Mode (Sửa Wishlist & Tra 269k+ Game)";
        pill.className = "mode-pill local";
        actions.innerHTML = `
          <button class="btn btn-primary" id="btn-run-pipe" onclick="runPipelineNow()">🔄 Cập nhật giá VNĐ</button>
          <button class="btn btn-success" id="btn-git-sync" onclick="syncWishlistGitHub()">☁️ Đồng bộ Wishlist lên GitHub</button>
        `;
      } else {
        pill.textContent = "🌐 GitHub Pages (Chế độ Xem Online)";
        pill.className = "mode-pill";
        actions.innerHTML = DATA.edit_wishlist_url
          ? `<a class="btn btn-primary" href="${esc(DATA.edit_wishlist_url)}" target="_blank">✏️ Sửa Wishlist trên GitHub</a>`
          : "";
      }

      const st = DATA.stats || {};
      const wlCount = LOCAL_MODE ? WISHLIST_RAW.length : (DATA.wishlist || []).length;
      const wlTabBtn = document.querySelector('.nav-tab[data-tab="tab-wishlist"]');
      if (wlTabBtn) wlTabBtn.textContent = `🎯 Wishlist & Quản Lý (${wlCount})`;

      const kpis = [
        { label: "Kho Tra Cứu Steam", value: fmtNum(st.catalog_total || 0), sub: `+${st.new_apps_added || 0} game/DLC mới`, color: "#66c0f4" },
        { label: "Wishlist Đang Sale", value: `${st.wishlist_on_sale || 0} / ${wlCount}`, sub: "Hiển thị ưu tiên Sale-First", color: "#ff9800" },
        { label: "Đạt Ngưỡng Báo Gmail", value: st.wishlist_hit_target || 0, sub: "Free / Target / Phá đáy / ≥70%", color: "#4caf50" },
        { label: "Event Steam Hiện Tại", value: st.events_count || 0, sub: "Spotlight, Weekend & Daily Deal", color: "#ab47bc" },
        { label: "Game Đang Giảm (VNĐ)", value: fmtNum(st.deals_count || 0), sub: "Đã lọc trùng & kiểm định DQ", color: "#26c6da" },
      ];
      document.getElementById("kpi-grid").innerHTML = kpis.map(k => `
        <div class="kpi-card" style="--kpi-color:${k.color}">
          <div class="kpi-label">${k.label}</div>
          <div class="kpi-value">${k.value}</div>
          <div class="kpi-sub">${k.sub}</div>
        </div>
      `).join("");
    }

    function isInWishlist(title) {
      const low = String(title || "").trim().toLowerCase();
      return WISHLIST_RAW.some(x => String(x.game_name || "").trim().toLowerCase() === low);
    }

    function openDetailFromBtn(btn) {
      openDetail(Number(btn.dataset.appid), btn.dataset.title || "");
    }

    function addWishlistFromBtn(btn, useCatalogDefaults = false) {
      const title = btn.dataset.title || "";
      const appId = btn.dataset.appid ? Number(btn.dataset.appid) : null;
      const target = useCatalogDefaults ? (document.getElementById("catalog-default-target")?.value.trim() || "") : "";
      const disc = useCatalogDefaults ? (Number(document.getElementById("catalog-default-disc")?.value) || 70) : 70;
      quickAddWishlist(title, target, disc, appId, btn);
    }

    function deleteWishlistFromBtn(btn) {
      deleteWishlistItem(btn.dataset.title || "");
    }

    function applyWishlistResponse(dashboardPayload, items) {
      if (dashboardPayload) {
        DATA = Object.assign({}, DATA, dashboardPayload);
      }
      if (Array.isArray(items)) {
        WISHLIST_RAW = items;
      } else if (dashboardPayload && Array.isArray(dashboardPayload.wishlist_raw)) {
        WISHLIST_RAW = dashboardPayload.wishlist_raw;
      }
      indexDetails();
      renderHeaderAndKpis();
      renderWishlist();
      renderWishlistCharts();
      renderWishlistEditor();
      renderDeals();
      renderTop10(CURRENT_TOP10_TYPE);
    }

    function renderWishlist() {
      const onlySale = document.getElementById("wl-sale-only")?.checked;
      const allWl = DATA.wishlist || [];
      const rows = onlySale ? allWl.filter(w => Number(w.discount_pct || 0) > 0) : allWl;
      document.getElementById("wishlist-tbody").innerHTML = rows.length
        ? rows.map(w => {
            const isTop = ["HIT TARGET", "FREE 100%", "NEW LOW"].includes(w.alert_status);
            const badgeCls = isTop ? "badge-hit" : (["DEEP SALE", "ON SALE"].includes(w.alert_status) ? "badge-sale" : "badge-normal");
            const icons = { "FREE 100%": "🎁 ", "HIT TARGET": "🎯 ", "NEW LOW": "📉 ", "DEEP SALE": "🔥 ", "ON SALE": "🏷️ " };
            const targetTxt = w.target_price_vnd ? fmtVnd(w.target_price_vnd) : `≥ ${w.effective_min_discount_pct || 70}%`;
            return `<tr>
              <td><b>${esc(w.title)}</b></td>
              <td><span class="badge badge-normal">${esc(w.genres || w.app_type)}</span></td>
              <td class="num"><b>${fmtVnd(w.final_vnd)}</b>${w.discount_pct > 0 ? `<span class="strike">${fmtVnd(w.initial_vnd)}</span>` : ""}</td>
              <td class="num">${w.discount_pct > 0 ? `<span class="badge-disc">-${w.discount_pct}%</span>` : "0%"}</td>
              <td class="num">${targetTxt}</td>
              <td class="num">${fmtVnd(w.lowest_tracked_vnd)}</td>
              <td><span class="badge ${badgeCls}">${icons[w.alert_status] || ""}${esc(w.alert_status)}</span></td>
              <td><button class="btn btn-sm" data-appid="${w.app_id}" data-title="${esc(w.title)}" onclick="openDetailFromBtn(this)">ℹ️ Cấu hình</button></td>
            </tr>`;
          }).join("")
        : `<tr><td colspan="8" style="text-align:center;color:var(--muted);padding:18px;">Chưa có game Wishlist nào đang giảm giá hôm nay (bỏ tích bên trên để xem toàn bộ ${allWl.length} game trong Wishlist).</td></tr>`;
    }

    function renderWishlistCharts() {
      if (typeof Chart === "undefined") return;
      if (CHARTS.wlPrice) { CHARTS.wlPrice.destroy(); CHARTS.wlPrice = null; }
      if (CHARTS.wlTrend) { CHARTS.wlTrend.destroy(); CHARTS.wlTrend = null; }

      const wl = DATA.wishlist || [];
      if (wl.length > 0) {
        CHARTS.wlPrice = new Chart(document.getElementById("wishlistPriceChart"), {
          type: "bar",
          data: {
            labels: wl.map(w => w.title.length > 22 ? w.title.slice(0, 22) + "…" : w.title),
            datasets: [
              { label: "Giá hiện tại (₫)", data: wl.map(w => w.final_vnd), backgroundColor: "#ff9800", borderRadius: 6 },
              { label: "Giá gốc (₫)", data: wl.map(w => w.initial_vnd), backgroundColor: "#455a64", borderRadius: 6 }
            ]
          },
          options: {
            responsive: true,
            plugins: { legend: { labels: { color: "#e6eef7" } } },
            scales: {
              x: { ticks: { color: "#8fa3b8" }, grid: { color: "rgba(255,255,255,0.05)" } },
              y: { ticks: { color: "#8fa3b8", callback: v => (v / 1000) + "k₫" }, grid: { color: "rgba(255,255,255,0.08)" } }
            }
          }
        });
      }

      const hist = DATA.wishlist_history || [];
      const histDates = [...new Set(hist.map(h => h.snapshot_date))].sort();
      const histGames = [...new Set(hist.map(h => h.title))];
      const palette = ["#66c0f4", "#ff9800", "#4caf50", "#ab47bc", "#ef5350", "#26c6da", "#ffd54f"];
      const trendDatasets = histGames.map((title, i) => {
        const byDate = Object.fromEntries(hist.filter(h => h.title === title).map(h => [h.snapshot_date, h.final_vnd]));
        return {
          label: title.length > 20 ? title.slice(0, 20) + "…" : title,
          data: histDates.map(d => byDate[d] ?? null),
          borderColor: palette[i % palette.length],
          backgroundColor: palette[i % palette.length],
          tension: 0.25,
          fill: false,
        };
      });
      CHARTS.wlTrend = new Chart(document.getElementById("wishlistTrendChart"), {
        type: "line",
        data: { labels: histDates, datasets: trendDatasets },
        options: {
          responsive: true,
          plugins: { legend: { labels: { color: "#e6eef7" } } },
          scales: {
            x: { ticks: { color: "#8fa3b8" }, grid: { color: "rgba(255,255,255,0.05)" } },
            y: { ticks: { color: "#8fa3b8", callback: v => (v / 1000) + "k₫" }, grid: { color: "rgba(255,255,255,0.08)" } }
          }
        }
      });
    }

    function renderWishlistEditor() {
      const box = document.getElementById("local-wishlist-editor");
      if (!LOCAL_MODE) { box.style.display = "none"; return; }
      box.style.display = "block";
      const tbody = document.getElementById("wishlist-editor-tbody");
      if (!WISHLIST_RAW.length) {
        tbody.innerHTML = `<tr><td colspan="5" style="text-align:center;color:var(--muted);padding:16px;">Wishlist đang trống — thêm game ở ô trên hoặc sang Tab <b>📚 Tra Cứu Kho Game Steam</b>!</td></tr>`;
        return;
      }
      tbody.innerHTML = WISHLIST_RAW.map((item, idx) => `
        <tr data-idx="${idx}">
          <td><input type="text" class="wl-ed-name" value="${esc(item.game_name)}" style="width:100%;" /></td>
          <td><input type="number" class="wl-ed-target" value="${item.target_price_vnd ?? ""}" placeholder="Không đặt" min="0" step="10000" style="width:100%;" /></td>
          <td><input type="number" class="wl-ed-disc" value="${item.min_discount_pct ?? 70}" min="1" max="100" step="5" style="width:100%;" /></td>
          <td style="text-align:center;"><input type="checkbox" class="wl-ed-active" ${item.is_active ? "checked" : ""} /></td>
          <td style="text-align:center;"><button class="btn btn-sm btn-danger" data-title="${esc(item.game_name)}" onclick="deleteWishlistFromBtn(this)">🗑️</button></td>
        </tr>
      `).join("");
    }

    async function quickAddWishlist(customName = null, customTarget = null, customDisc = null, appId = null, triggerBtn = null) {
      const name = (customName ?? document.getElementById("quick-wl-name").value).trim();
      if (!name) { showToast("Vui lòng nhập tên Game / DLC.", true); return; }
      const targetVal = customTarget !== null ? customTarget : document.getElementById("quick-wl-target").value.trim();
      const discVal = customDisc !== null ? customDisc : (document.getElementById("quick-wl-disc").value || 70);
      if (triggerBtn) { triggerBtn.disabled = true; triggerBtn.textContent = "⏳ Đang thêm..."; }
      try {
        const res = await fetch("/api/wishlist/add", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            game_name: name,
            app_id: appId,
            target_price_vnd: targetVal === "" ? null : Number(targetVal),
            min_discount_pct: Number(discVal) || 70,
            is_active: true,
          })
        });
        const j = await res.json();
        if (!res.ok || !j.ok) throw new Error(j.error || "Không thể thêm game.");
        if (customName === null) {
          document.getElementById("quick-wl-name").value = "";
          document.getElementById("quick-wl-target").value = "";
        }
        applyWishlistResponse(j.dashboard, j.items);
        if (triggerBtn) { triggerBtn.textContent = "✅ Trong Wishlist"; triggerBtn.className = "btn btn-sm btn-success"; triggerBtn.disabled = false; }
        showToast(`✅ ${j.message}`);
      } catch (e) {
        if (triggerBtn) { triggerBtn.disabled = false; triggerBtn.textContent = "➕ Thêm Wishlist"; }
        showToast("❌ " + e.message, true);
      }
    }

    async function saveWishlistEdits() {
      const rows = Array.from(document.querySelectorAll("#wishlist-editor-tbody tr[data-idx]"));
      const items = rows.map(tr => ({
        game_name: tr.querySelector(".wl-ed-name").value.trim(),
        target_price_vnd: tr.querySelector(".wl-ed-target").value.trim() === "" ? null : Number(tr.querySelector(".wl-ed-target").value),
        min_discount_pct: Number(tr.querySelector(".wl-ed-disc").value) || 70,
        is_active: tr.querySelector(".wl-ed-active").checked,
      })).filter(x => x.game_name);

      try {
        const res = await fetch("/api/wishlist/save", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ items })
        });
        const j = await res.json();
        if (!res.ok || !j.ok) throw new Error(j.error || "Lỗi lưu Wishlist.");
        applyWishlistResponse(j.dashboard, j.items);
        showToast(`✅ ${j.message}`);
      } catch (e) {
        showToast("❌ " + e.message, true);
      }
    }

    async function deleteWishlistItem(name) {
      try {
        const res = await fetch("/api/wishlist/delete", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ game_name: name })
        });
        const j = await res.json();
        if (!res.ok || !j.ok) throw new Error(j.error || "Lỗi xóa game.");
        applyWishlistResponse(j.dashboard, j.items);
        showToast(`🗑️ Đã xóa "${name}" khỏi Wishlist.`);
      } catch (e) {
        showToast("❌ " + e.message, true);
      }
    }

    async function runPipelineNow() {
      const btn = document.getElementById("btn-run-pipe");
      if (btn) { btn.disabled = true; btn.textContent = "⏳ Đang quét giá VNĐ & cache..."; }
      showToast("⏳ Đang chạy pipeline cập nhật giá Steam VNĐ & cấu hình PC...");
      try {
        const res = await fetch("/api/pipeline/run", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ send_email: false })
        });
        const j = await res.json();
        if (!j.ok) throw new Error(j.log_tail || "Pipeline chạy thất bại.");
        await refreshFromLocalApi();
        showToast("✅ Đã cập nhật xong giá Steam VNĐ, Event & Wishlist mới nhất!");
      } catch (e) {
        showToast("❌ Lỗi chạy pipeline: " + e.message, true);
      } finally {
        if (btn) { btn.disabled = false; btn.textContent = "🔄 Cập nhật giá VNĐ"; }
      }
    }

    async function syncWishlistGitHub() {
      const btn = document.getElementById("btn-git-sync");
      if (btn) { btn.disabled = true; btn.textContent = "⏳ Đang đồng bộ..."; }
      try {
        const res = await fetch("/api/git/sync-wishlist", { method: "POST" });
        const j = await res.json();
        showToast((j.ok ? "☁️ " : "⚠️ ") + (j.message || ""), !j.ok);
      } catch (e) {
        showToast("❌ Lỗi đồng bộ GitHub: " + e.message, true);
      } finally {
        if (btn) { btn.disabled = false; btn.textContent = "☁️ Đồng bộ Wishlist lên GitHub"; }
      }
    }

    // Events & Deals
    function populateDealFilters() {
      const selEv = document.getElementById("deal-event-filter");
      const curEv = selEv.value || "ALL";
      selEv.innerHTML = `<option value="ALL">Tất cả Event</option>`;
      [...new Set((DATA.event_deals || []).map(d => d.event_source).filter(Boolean))].sort().forEach(src => {
        const opt = document.createElement("option"); opt.value = src; opt.textContent = src; selEv.appendChild(opt);
      });
      selEv.value = curEv;

      const selGe = document.getElementById("deal-genre-filter");
      const curGe = selGe.value || "ALL";
      selGe.innerHTML = `<option value="ALL">Tất cả Thể loại</option>`;
      const genreSet = new Set();
      (DATA.event_deals || []).forEach(d => {
        if (d.genres) String(d.genres).split(",").forEach(g => { const t = g.trim(); if (t) genreSet.add(t); });
      });
      [...genreSet].sort().forEach(g => {
        const opt = document.createElement("option"); opt.value = g; opt.textContent = g; selGe.appendChild(opt);
      });
      selGe.value = curGe;
    }

    function renderEvents() {
      document.getElementById("events-grid").innerHTML = (DATA.events || []).map(e => `
        <div class="event-card">
          <div>
            <div class="event-type">${esc(e.event_type)}</div>
            <div class="event-title">${esc(e.event_title)}</div>
          </div>
          <div>${e.event_url ? `<a href="${esc(e.event_url)}" target="_blank">Mở trang Event trên Steam ↗</a>` : ""}</div>
        </div>
      `).join("");
    }

    function renderDeals() {
      const q = (document.getElementById("deal-search").value || "").trim().toLowerCase();
      const evFilter = document.getElementById("deal-event-filter").value;
      const geFilter = document.getElementById("deal-genre-filter").value;
      const minDisc = Number(document.getElementById("deal-min-disc").value || 0);
      const filtered = (DATA.event_deals || []).filter(d =>
        (!q || String(d.title).toLowerCase().includes(q)) &&
        (evFilter === "ALL" || d.event_source === evFilter) &&
        (geFilter === "ALL" || String(d.genres || "").includes(geFilter)) &&
        (Number(d.discount_pct || 0) >= minDisc)
      );
      document.getElementById("deals-tbody").innerHTML = filtered.slice(0, 100).map(d => {
        const inWl = LOCAL_MODE && isInWishlist(d.title);
        const addBtn = LOCAL_MODE
          ? (inWl
              ? ` <button class="btn btn-sm btn-success" disabled>✅ Trong Wishlist</button>`
              : ` <button class="btn btn-sm btn-primary" data-appid="${d.app_id}" data-title="${esc(d.title)}" onclick="addWishlistFromBtn(this, false)">➕ Wishlist</button>`)
          : "";
        return `<tr>
          <td><b>${esc(d.title)}</b>${d.genres ? `<div style="font-size:0.75rem;color:var(--muted);">${esc(d.genres)}</div>` : ""}</td>
          <td><span class="badge badge-normal">${esc(d.event_source)}</span></td>
          <td class="num"><b>${fmtVnd(d.final_vnd)}</b><span class="strike">${fmtVnd(d.initial_vnd)}</span></td>
          <td class="num"><span class="badge-disc">-${d.discount_pct}%</span></td>
          <td class="num">${d.steam_rating_pct ? d.steam_rating_pct + "%" : "-"}</td>
          <td style="white-space:nowrap;">
            <button class="btn btn-sm" data-appid="${d.app_id}" data-title="${esc(d.title)}" onclick="openDetailFromBtn(this)">ℹ️ Cấu hình</button>${addBtn}
            <a href="${esc(d.steam_url)}" target="_blank" style="margin-left:6px;font-size:0.82rem;">Steam ↗</a>
          </td>
        </tr>`;
      }).join("") || `<tr><td colspan="6" style="text-align:center;color:var(--muted);padding:16px;">Không có game phù hợp bộ lọc.</td></tr>`;
    }

    function renderDealCharts() {
      if (typeof Chart === "undefined") return;
      if (CHARTS.priceTier) { CHARTS.priceTier.destroy(); CHARTS.priceTier = null; }
      if (CHARTS.discTier) { CHARTS.discTier.destroy(); CHARTS.discTier = null; }

      CHARTS.priceTier = new Chart(document.getElementById("priceTierChart"), {
        type: "bar",
        data: {
          labels: (DATA.price_tiers || []).map(p => p.price_tier_vnd),
          datasets: [{ label: "Số lượng game", data: (DATA.price_tiers || []).map(p => p.game_count), backgroundColor: "#26c6da", borderRadius: 6 }]
        },
        options: {
          responsive: true,
          plugins: { legend: { display: false } },
          scales: {
            x: { ticks: { color: "#e6eef7" }, grid: { display: false } },
            y: { ticks: { color: "#8fa3b8" }, grid: { color: "rgba(255,255,255,0.08)" } }
          }
        }
      });

      const deals = DATA.event_deals || [];
      const dTiers = [
        { label: "< 30% Off", count: deals.filter(d => d.discount_pct < 30).length },
        { label: "30% - 49% Off", count: deals.filter(d => d.discount_pct >= 30 && d.discount_pct < 50).length },
        { label: "50% - 69% Off", count: deals.filter(d => d.discount_pct >= 50 && d.discount_pct < 70).length },
        { label: "≥ 70% Deep Sale", count: deals.filter(d => d.discount_pct >= 70).length },
      ];
      CHARTS.discTier = new Chart(document.getElementById("discountTierChart"), {
        type: "doughnut",
        data: {
          labels: dTiers.map(x => x.label),
          datasets: [{ data: dTiers.map(x => x.count), backgroundColor: ["#64b5f6", "#26c6da", "#ff9800", "#4caf50"], borderWidth: 0 }]
        },
        options: {
          responsive: true,
          cutout: "58%",
          plugins: { legend: { position: "bottom", labels: { color: "#e6eef7" } } }
        }
      });
    }

    // Top 10 Steam
    function renderTop10(chartType) {
      CURRENT_TOP10_TYPE = chartType;
      document.getElementById("tab-most-played").classList.toggle("active", chartType === "Most Played");
      document.getElementById("tab-top-sellers").classList.toggle("active", chartType === "Top Sellers");
      const rows = (DATA.top10 || []).filter(x => x.chart_type === chartType).slice(0, 10);
      const isPlayed = chartType === "Most Played";
      document.getElementById("top10-metric-hdr").textContent = isPlayed ? "Peak Players" : "AppID";
      document.getElementById("top10-chart-title").textContent = isPlayed
        ? "Top 10 Game Nhiều Người Chơi Nhất Steam (Peak Players)"
        : "Top Game Bán Chạy Nhất Steam VN (Giá VNĐ)";

      document.getElementById("top10-tbody").innerHTML = rows.map(r => {
        const inWl = LOCAL_MODE && isInWishlist(r.title);
        const addBtn = LOCAL_MODE
          ? (inWl
              ? ` <button class="btn btn-sm btn-success" disabled>✅</button>`
              : ` <button class="btn btn-sm btn-primary" data-appid="${r.app_id}" data-title="${esc(r.title)}" onclick="addWishlistFromBtn(this, false)">➕</button>`)
          : "";
        return `<tr>
          <td><b>#${r.rank}</b></td>
          <td><a href="${esc(r.steam_url)}" target="_blank"><b>${esc(r.title)}</b></a></td>
          <td class="num">${isPlayed ? fmtNum(r.peak_in_game) : r.app_id}</td>
          <td class="num">${fmtVnd(r.final_vnd)}</td>
          <td class="num">${r.discount_pct > 0 ? `<span class="badge-disc">-${r.discount_pct}%</span>` : "-"}</td>
          <td style="white-space:nowrap;"><button class="btn btn-sm" data-appid="${r.app_id}" data-title="${esc(r.title)}" onclick="openDetailFromBtn(this)">ℹ️ Cấu hình</button>${addBtn}</td>
        </tr>`;
      }).join("");

      if (typeof Chart === "undefined") return;
      if (CHARTS.top10) { CHARTS.top10.destroy(); CHARTS.top10 = null; }
      CHARTS.top10 = new Chart(document.getElementById("top10Chart"), {
        type: "bar",
        data: {
          labels: rows.map(r => r.title.length > 22 ? r.title.slice(0, 22) + "…" : r.title),
          datasets: [{
            label: isPlayed ? "Peak Players" : "Giá VNĐ",
            data: rows.map(r => isPlayed ? r.peak_in_game : r.final_vnd),
            backgroundColor: isPlayed ? "#66c0f4" : "#4caf50",
            borderRadius: 6
          }]
        },
        options: {
          indexAxis: "y",
          responsive: true,
          plugins: { legend: { display: false } },
          scales: {
            x: { ticks: { color: "#8fa3b8" }, grid: { color: "rgba(255,255,255,0.08)" } },
            y: { ticks: { color: "#e6eef7" }, grid: { display: false } }
          }
        }
      });
    }

    // Catalog Search (Local DuckDB 269k+ vs Static 1k sample)
    function onCatalogInput() {
      clearTimeout(catalogDebounce);
      if (LOCAL_MODE) {
        catalogDebounce = setTimeout(fetchLocalCatalog, 200);
      } else {
        renderStaticCatalog();
      }
    }

    async function fetchLocalCatalog() {
      const q = (document.getElementById("catalog-search").value || "").trim();
      const t = document.getElementById("catalog-type").value || "all";
      try {
        const res = await fetch(`/api/catalog/search?q=${encodeURIComponent(q)}&type=${encodeURIComponent(t)}&limit=60`);
        const j = await res.json();
        renderCatalogRows(j.results || []);
      } catch (e) {
        showToast("❌ Lỗi tra cứu DuckDB: " + e.message, true);
      }
    }

    function renderStaticCatalog() {
      const q = (document.getElementById("catalog-search").value || "").trim().toLowerCase();
      const t = document.getElementById("catalog-type").value || "all";
      const matched = (DATA.catalog || []).filter(c =>
        (t === "all" || c.app_type === t) &&
        (!q || String(c.title).toLowerCase().includes(q) || String(c.app_id) === q)
      ).slice(0, 60);
      renderCatalogRows(matched);
    }

    function addFromCatalog(title) {
      const target = document.getElementById("catalog-default-target").value.trim();
      const disc = Number(document.getElementById("catalog-default-disc").value) || 70;
      quickAddWishlist(title, target, disc);
    }

    function copyCsvLine(title) {
      const target = document.getElementById("catalog-default-target").value.trim();
      const disc = Number(document.getElementById("catalog-default-disc").value) || 70;
      const line = `${title},${target},${disc},true`;
      navigator.clipboard?.writeText(line);
      showToast(`📋 Đã copy: "${line}" (dán vào data/wishlist.csv)`);
    }

    function copyCsvFromBtn(btn) {
      copyCsvLine(btn.dataset.title || "");
    }

    function renderCatalogRows(rows) {
      document.getElementById("catalog-tbody").innerHTML = rows.length
        ? rows.map(c => {
            const inWl = LOCAL_MODE && isInWishlist(c.title);
            const actionHtml = LOCAL_MODE
              ? `<button class="btn btn-sm" data-appid="${c.app_id}" data-title="${esc(c.title)}" onclick="openDetailFromBtn(this)">ℹ️ Cấu hình</button>
                 ${inWl
                   ? `<button class="btn btn-sm btn-success" disabled>✅ Trong Wishlist</button>`
                   : `<button class="btn btn-sm btn-primary" data-appid="${c.app_id}" data-title="${esc(c.title)}" onclick="addWishlistFromBtn(this, true)">➕ Thêm Wishlist</button>`}`
              : `<button class="btn btn-sm" data-title="${esc(c.title)}" onclick="copyCsvFromBtn(this)">📋 Copy dòng CSV</button>`;
            return `<tr>
              <td>${c.app_id}</td>
              <td><a href="${esc(c.steam_url)}" target="_blank"><b>${esc(c.title)}</b></a></td>
              <td><span class="badge badge-normal">${esc(c.app_type)}</span></td>
              <td style="white-space:nowrap;">${actionHtml}</td>
            </tr>`;
          }).join("")
        : `<tr><td colspan="4" style="text-align:center;color:var(--muted);padding:16px;">Không tìm thấy game/DLC phù hợp.</td></tr>`;
    }

    // Game Detail Modal (Supports On-Demand Steam Fetch in Local Mode)
    function fillModal(g, appId) {
      document.getElementById("m-title").textContent = g.title || ("App " + appId);
      const img = document.getElementById("m-img");
      if (g.header_image_url) { img.src = g.header_image_url; img.style.display = "block"; }
      else { img.style.display = "none"; }

      const metaParts = [];
      if (g.genres) metaParts.push("Thể loại: " + g.genres);
      if (g.developers) metaParts.push("Dev: " + g.developers);
      if (g.release_date_text) metaParts.push("Phát hành: " + g.release_date_text);
      document.getElementById("m-meta").textContent = metaParts.join("  •  ");
      document.getElementById("m-desc").textContent = g.short_description || "Chưa có mô tả chi tiết cho tựa game này.";
      document.getElementById("m-min").textContent = g.pc_min_requirements || "Không có dữ liệu cấu hình tối thiểu.";
      document.getElementById("m-rec").textContent = g.pc_rec_requirements || "Không có dữ liệu cấu hình đề nghị.";
      document.getElementById("m-link").href = g.steam_url || `https://store.steampowered.com/app/${appId}/`;

      const localActs = document.getElementById("m-local-actions");
      if (LOCAL_MODE && g.title) {
        if (isInWishlist(g.title)) {
          localActs.innerHTML = `<button class="btn btn-success" disabled>✅ Đã có trong Wishlist</button>`;
        } else {
          localActs.innerHTML = `<button class="btn btn-primary" data-appid="${appId}" data-title="${esc(g.title)}" onclick="addWishlistFromBtn(this, false)">➕ Thêm vào Wishlist (≥70%)</button>`;
        }
      } else {
        localActs.innerHTML = "";
      }
    }

    async function openDetail(appId, fallbackTitle = "") {
      const existing = DETAILS_BY_ID[appId] || { app_id: appId, title: fallbackTitle || ("App " + appId) };
      document.getElementById("detail-modal").style.display = "flex";
      fillModal(existing, appId);

      const missingDetails = !existing.short_description && !existing.pc_min_requirements;
      if (LOCAL_MODE && missingDetails) {
        document.getElementById("m-desc").textContent = "⏳ Đang tải Giới thiệu & Cấu hình PC trực tiếp từ Steam Store và lưu cache vào DuckDB...";
        try {
          const res = await fetch(`/api/game-detail/${appId}`);
          if (res.ok) {
            const fetched = await res.json();
            if (fetched && fetched.found) {
              DETAILS_BY_ID[appId] = Object.assign({}, existing, fetched);
              fillModal(DETAILS_BY_ID[appId], appId);
            } else {
              document.getElementById("m-desc").textContent = "Steam không cung cấp thông tin chi tiết cho AppID này.";
            }
          }
        } catch (e) {
          document.getElementById("m-desc").textContent = "Không tải được chi tiết lúc này: " + e.message;
        }
      }
    }

    function closeModal() {
      document.getElementById("detail-modal").style.display = "none";
    }

    function renderAll() {
      indexDetails();
      renderHeaderAndKpis();
      renderWishlist();
      renderWishlistCharts();
      renderWishlistEditor();
      renderEvents();
      populateDealFilters();
      renderDeals();
      renderDealCharts();
      renderTop10(CURRENT_TOP10_TYPE);
      if (LOCAL_MODE) {
        document.getElementById("catalog-heading").textContent =
          `📚 Tra Cứu Toàn Bộ ${fmtNum((DATA.stats || {}).catalog_total || 0)} Game & DLC Steam (DuckDB < 15ms)`;
        document.getElementById("catalog-mode-hint").innerHTML =
          `🟢 <b>Đang chạy Local Mode:</b> Gõ bất kỳ tên Game/DLC nào trong toàn bộ <b>${fmtNum((DATA.stats || {}).catalog_total || 0)} tựa Steam</b> để xem Giới thiệu + Cấu hình PC On-Demand và thêm ngay vào Wishlist!`;
        fetchLocalCatalog();
      } else {
        renderStaticCatalog();
      }
    }

    async function refreshFromLocalApi() {
      const res = await fetch("/api/dashboard-data");
      if (!res.ok) throw new Error("Cannot load live dashboard data");
      const fresh = await res.json();
      DATA = Object.assign({}, DATA, fresh);
      WISHLIST_RAW = fresh.wishlist_raw || [];
      renderAll();
    }

    async function boot() {
      renderAll();
      // Auto-detect Local Python Server (`python -m src.server`)
      try {
        const ctrl = new AbortController();
        const t = setTimeout(() => ctrl.abort(), 1500);
        const r = await fetch("/api/health", { signal: ctrl.signal });
        clearTimeout(t);
        if (r.ok) {
          const h = await r.json();
          if (h && h.ok && h.mode === "local") {
            LOCAL_MODE = true;
            await refreshFromLocalApi();
          }
        }
      } catch (_) {
        // Static GitHub Pages or file:// mode — stay cleanly in static mode!
      }
    }

    boot();
  </script>
</body>
</html>
"""


def generate_html_dashboard(
    marts: dict[str, pd.DataFrame],
    stats: dict[str, int],
    warehouse_path: Path,
    docs_dir: Path,
    snapshot_date: str,
    github_repo: str = "",
) -> Path:
    """Render unified docs/index.html (works both via `python -m src.server` and GitHub Pages)."""
    docs_dir.mkdir(parents=True, exist_ok=True)
    (docs_dir / ".nojekyll").write_text("", encoding="utf-8")

    wishlist_history = _fetch_wishlist_history(warehouse_path)
    edit_wishlist_url = (
        f"https://github.com/{github_repo}/edit/main/data/wishlist.csv"
        if github_repo
        else ""
    )

    payload = {
        "snapshot_date": snapshot_date,
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "stats": stats,
        "edit_wishlist_url": edit_wishlist_url,
        "wishlist": _df_to_records(marts["wishlist"]),
        "wishlist_history": wishlist_history,
        "top10": _df_to_records(marts["top10"]),
        "events": _df_to_records(marts["events"]),
        "event_deals": _df_to_records(marts["event_deals"].head(160)),
        "price_tiers": _df_to_records(marts["price_tiers"]),
        "catalog": _df_to_records(marts["catalog_sample"]),
        "runs": _df_to_records(marts["runs"].head(10)),
    }

    # Strictly RFC-8259 JSON (allow_nan=False prevents NaN/Infinity syntax errors)
    safe_json = json.dumps(payload, ensure_ascii=False, allow_nan=False).replace("</", "<\\/")
    html_doc = HTML_TEMPLATE.replace("__SAFE_JSON__", safe_json)

    out_path = docs_dir / "index.html"
    out_path.write_text(html_doc, encoding="utf-8")
    logger.info("Generated unified HTML Dashboard -> %s", out_path)
    return out_path
