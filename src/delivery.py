"""Delivery layer: VNĐ Excel report, Dual Email notifications, and optional Google Sheets Reverse ETL."""

from __future__ import annotations

import html
import logging
import smtplib
from email.message import EmailMessage
from pathlib import Path
from typing import Any

import pandas as pd
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from src.config import Settings

logger = logging.getLogger(__name__)

HEADER_FILL = PatternFill(start_color="1B2838", end_color="1B2838", fill_type="solid")
HEADER_FONT = Font(color="FFFFFF", bold=True, size=11)
HIT_FILL = PatternFill(start_color="C8E6C9", end_color="C8E6C9", fill_type="solid")
SALE_FILL = PatternFill(start_color="FFE0B2", end_color="FFE0B2", fill_type="solid")


def fmt_vnd(amount: Any) -> str:
    if amount is None or pd.isna(amount):
        return "-"
    val = int(round(float(amount)))
    if val <= 0:
        return "Miễn phí / N/A"
    return f"{val:,}₫".replace(",", ".")


def _style_sheet(ws, vnd_cols: set[str] | None = None) -> None:
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    vnd_cols = vnd_cols or set()

    header_names: dict[int, str] = {}
    for col_idx, cell in enumerate(ws[1], start=1):
        cell.fill = HEADER_FILL
        cell.font = HEADER_FONT
        cell.alignment = Alignment(horizontal="center", vertical="center")
        header_names[col_idx] = str(cell.value or "")

    for row in ws.iter_rows(min_row=2):
        for col_idx, cell in enumerate(row, start=1):
            col_name = header_names.get(col_idx, "")
            if col_name in vnd_cols and isinstance(cell.value, (int, float)):
                cell.number_format = '#,##0"₫"'
            if col_name == "alert_status":
                if cell.value in {"HIT TARGET", "FREE 100%", "NEW LOW"}:
                    cell.fill = HIT_FILL
                    cell.font = Font(bold=True, color="1B5E20")
                elif cell.value in {"DEEP SALE", "ON SALE"}:
                    cell.fill = SALE_FILL
                    cell.font = Font(bold=True, color="E65100")

    for col_idx, col_cells in enumerate(ws.columns, start=1):
        max_len = max((len("" if c.value is None else str(c.value)) for c in col_cells), default=10)
        ws.column_dimensions[get_column_letter(col_idx)].width = min(max(max_len + 4, 12), 55)


def generate_excel_report(
    marts: dict[str, pd.DataFrame],
    stats: dict[str, int],
    reports_dir: Path,
    snapshot_date: str,
) -> Path:
    """Export styled 6-sheet VNĐ Excel report from DuckDB Gold Marts."""
    reports_dir.mkdir(parents=True, exist_ok=True)
    out_path = reports_dir / f"steam_vn_report_{snapshot_date}.xlsx"

    kpi_df = pd.DataFrame(
        [
            {"Metric": "Snapshot Date", "Value": snapshot_date},
            {"Metric": "Total Steam Catalog (Game/DLC/OST)", "Value": stats["catalog_total"]},
            {"Metric": "New Apps Added Today", "Value": stats["new_apps_added"]},
            {"Metric": "Active Steam Events Today", "Value": stats["events_count"]},
            {"Metric": "Steam Event / Store Deals (VNĐ)", "Value": stats["deals_count"]},
            {"Metric": "Wishlist On Sale", "Value": stats["wishlist_on_sale"]},
            {"Metric": "Wishlist Hit Target Price", "Value": stats["wishlist_hit_target"]},
        ]
    )

    vnd_columns = {
        "final_vnd",
        "initial_vnd",
        "target_price_vnd",
        "lowest_tracked_vnd",
        "diff_vs_yesterday_vnd",
        "avg_final_vnd",
    }

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        kpi_df.to_excel(writer, sheet_name="Summary_KPIs", index=False)
        marts["wishlist"].to_excel(writer, sheet_name="Wishlist_VND", index=False)
        marts["top10"].to_excel(writer, sheet_name="Top10_Steam", index=False)
        marts["events"].to_excel(writer, sheet_name="Current_Events", index=False)
        marts["event_deals"].to_excel(writer, sheet_name="Event_Deals_VND", index=False)
        marts["runs"].to_excel(writer, sheet_name="Pipeline_Run_Log", index=False)

        for ws in writer.book.worksheets:
            _style_sheet(ws, vnd_cols=vnd_columns)

    logger.info("Generated styled VNĐ Excel report -> %s", out_path)
    return out_path


def _send_smtp_html(
    settings: Settings,
    subject: str,
    plain_text: str,
    html_body: str,
    attachment_path: Path | None = None,
) -> bool:
    if not (settings.smtp_user and settings.smtp_password and settings.email_recipient):
        logger.warning("SMTP settings missing in .env. Skipping email '%s'.", subject)
        return False

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = settings.smtp_user
    msg["To"] = settings.email_recipient
    msg.set_content(plain_text)
    msg.add_alternative(html_body, subtype="html")

    if attachment_path and attachment_path.exists():
        with attachment_path.open("rb") as fh:
            msg.add_attachment(
                fh.read(),
                maintype="application",
                subtype="vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                filename=attachment_path.name,
            )

    try:
        with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=30) as server:
            server.starttls()
            server.login(settings.smtp_user, settings.smtp_password)
            server.send_message(msg)
        logger.info("Sent email: %s -> %s", subject, settings.email_recipient)
        return True
    except Exception as exc:  # pragma: no cover
        logger.error("Failed to send email '%s': %s", subject, exc)
        return False


def send_dual_email_alerts(
    marts: dict[str, pd.DataFrame],
    stats: dict[str, int],
    report_path: Path,
    snapshot_date: str,
    settings: Settings,
    sheet_url: str | None = None,
) -> tuple[bool, bool]:
    """
    Anti-Spam Smart Notification System (100% VNĐ):
    - NO spam for weak discounts (<70% unless Target Price or New Low is triggered!).
    - Email #1 (Smart Sale Digest): Sent ONLY when >= 1 Wishlist item has `should_notify == True`
      (FREE 100%, HIT TARGET, NEW LOW vs prev sale, or DEEP SALE >= min_discount_pct [default 70%]).
    - Email #2 (Separate Urgent Alert): Sent ONLY when >= 1 Wishlist item hits `HIT TARGET` or `FREE 100%`!
    """
    wl_df = marts["wishlist"]
    notify_df = (
        wl_df[wl_df["should_notify"] == True]  # noqa: E712
        if not wl_df.empty and "should_notify" in wl_df.columns
        else pd.DataFrame()
    )
    urgent_df = (
        wl_df[wl_df["alert_status"].isin(["HIT TARGET", "FREE 100%"])]
        if not wl_df.empty and "alert_status" in wl_df.columns
        else pd.DataFrame()
    )

    if notify_df.empty:
        logger.info("No Wishlist games met Smart Alert rules (>=70%% / Target / New Low / Free). Skipping email to prevent spam.")
        return False, False

    # --- EMAIL #1: SMART WISHLIST DIGEST (Only Deep Sales >=70% / New Low / Target / Free) ---
    daily_subject = f"🔥 [Steam VN] Kèo thơm {snapshot_date} — Có {len(notify_df)} game Wishlist đạt ngưỡng giảm sâu!"
    rows_html = []
    for r in notify_df.itertuples(index=False):
        badge_bg = "#1B5E20" if r.alert_status in {"HIT TARGET", "FREE 100%", "NEW LOW"} else "#E65100"
        desc = html.escape(str(r.short_description or ""))[:140]
        desc_html = f"<br><span style='font-size:11px;color:#666;'>{desc}</span>" if desc else ""
        rows_html.append(
            f"<tr>"
            f"<td style='padding:8px;border:1px solid #ddd;'><b>{html.escape(str(r.title))}</b> ({html.escape(str(r.app_type))})"
            f"{desc_html}</td>"
            f"<td style='padding:8px;border:1px solid #ddd;color:#C62828;'><b>{fmt_vnd(r.final_vnd)}</b> "
            f"<span style='text-decoration:line-through;color:#888;'>{fmt_vnd(r.initial_vnd)}</span></td>"
            f"<td style='padding:8px;border:1px solid #ddd;text-align:center;'><b>-{int(r.discount_pct)}%</b></td>"
            f"<td style='padding:8px;border:1px solid #ddd;text-align:center;'>{fmt_vnd(r.target_price_vnd)}</td>"
            f"<td style='padding:8px;border:1px solid #ddd;text-align:center;'><span style='background:{badge_bg};color:#fff;padding:3px 7px;border-radius:4px;font-size:12px;'>{r.alert_status}</span></td>"
            f"<td style='padding:8px;border:1px solid #ddd;text-align:center;'><a href='{r.steam_url}'>Mở Steam</a></td>"
            f"</tr>"
        )
    wl_block_html = (
        f"<h3 style='color:#E65100;'>🔥 Game Wishlist đạt ngưỡng săn giá ({len(notify_df)}/{len(wl_df)})</h3>"
        f"<table style='border-collapse:collapse;width:100%;font-size:13px;'>"
        f"<tr style='background:#1B2838;color:#fff;'>"
        f"<th style='padding:8px;border:1px solid #ddd;text-align:left;'>Game / DLC</th>"
        f"<th style='padding:8px;border:1px solid #ddd;text-align:left;'>Giá Steam VN</th>"
        f"<th style='padding:8px;border:1px solid #ddd;'>Giảm</th>"
        f"<th style='padding:8px;border:1px solid #ddd;'>Giá mục tiêu</th>"
        f"<th style='padding:8px;border:1px solid #ddd;'>Lý do báo</th>"
        f"<th style='padding:8px;border:1px solid #ddd;'>Link</th></tr>"
        + "".join(rows_html)
        + "</table>"
    )

    sheet_link_html = (
        f"<p>📊 <a href='{sheet_url}'><b>Mở Live Web Dashboard (Chỉ hiện Game giảm giá, Event & Cấu hình PC)</b></a></p>"
        if sheet_url
        else ""
    )

    daily_html = (
        "<div style='font-family:Arial,sans-serif;max-width:780px;color:#222;'>"
        f"<h2 style='background:#1B2838;color:#fff;padding:14px 18px;border-radius:6px;'>🎮 Steam Vietnam Smart Alert — {snapshot_date}</h2>"
        f"{wl_block_html}"
        f"{sheet_link_html}"
        f"<p style='margin-top:16px;font-size:12px;color:#555;'>Luật chống spam: chỉ báo khi Free 100%, chạm Target Price, phá đáy lịch sử, hoặc giảm ≥ 70%.</p>"
        "</div>"
    )
    daily_sent = _send_smtp_html(
        settings=settings,
        subject=daily_subject,
        plain_text=f"Steam VN Smart Alert ({snapshot_date}): {len(notify_df)} Wishlist games met deep-sale/target rules.",
        html_body=daily_html,
        attachment_path=report_path,
    )

    # --- EMAIL #2: SEPARATE URGENT EMAIL FOR TARGET PRICE HITS OR FREE 100% ---
    target_sent = False
    if not urgent_df.empty:
        first_game = urgent_df.iloc[0]
        urgent_subject = (
            f"🚨 [{first_game['alert_status']}] {first_game['title']} chỉ còn {fmt_vnd(first_game['final_vnd'])} trên Steam VN!"
            if len(urgent_df) == 1
            else f"🚨 [TARGET HIT!] {len(urgent_df)} game Wishlist đã CHẠM GIÁ MỤC TIÊU trên Steam VN!"
        )
        t_rows = []
        for r in urgent_df.itertuples(index=False):
            t_rows.append(
                f"<tr>"
                f"<td style='padding:10px;border:1px solid #C8E6C9;'><b>{html.escape(str(r.title))}</b></td>"
                f"<td style='padding:10px;border:1px solid #C8E6C9;color:#1B5E20;font-size:15px;'><b>{fmt_vnd(r.final_vnd)}</b> "
                f"<span style='text-decoration:line-through;color:#777;font-size:12px;'>{fmt_vnd(r.initial_vnd)}</span></td>"
                f"<td style='padding:10px;border:1px solid #C8E6C9;text-align:center;'><b>-{int(r.discount_pct)}%</b></td>"
                f"<td style='padding:10px;border:1px solid #C8E6C9;text-align:center;'><b>{fmt_vnd(r.target_price_vnd)}</b></td>"
                f"<td style='padding:10px;border:1px solid #C8E6C9;text-align:center;'>"
                f"<a href='{r.steam_url}' style='background:#1B5E20;color:#fff;padding:6px 12px;border-radius:4px;text-decoration:none;'>Mua trên Steam</a></td>"
                f"</tr>"
            )
        urgent_html = (
            "<div style='font-family:Arial,sans-serif;max-width:740px;color:#222;'>"
            f"<h2 style='background:#1B5E20;color:#fff;padding:14px 18px;border-radius:6px;'>🎯 CẢNH BÁO CHẠM GIÁ MỤC TIÊU — {snapshot_date}</h2>"
            "<table style='border-collapse:collapse;width:100%;font-size:13px;'>"
            "<tr style='background:#2E7D32;color:#fff;'>"
            "<th style='padding:8px;text-align:left;'>Game / DLC</th>"
            "<th style='padding:8px;text-align:left;'>Giá hiện tại VNĐ</th>"
            "<th style='padding:8px;'>Giảm</th>"
            "<th style='padding:8px;'>Giá mục tiêu</th>"
            "<th style='padding:8px;'>Hành động</th></tr>"
            + "".join(t_rows)
            + "</table></div>"
        )
        target_sent = _send_smtp_html(
            settings=settings,
            subject=urgent_subject,
            plain_text=f"TARGET HIT ({snapshot_date}): {len(urgent_df)} Wishlist games reached target VNĐ price!",
            html_body=urgent_html,
            attachment_path=None,
        )

    return daily_sent, target_sent


def sync_gold_to_google_sheets(marts: dict[str, pd.DataFrame], settings: Settings) -> bool:
    """Optional Reverse ETL: push DuckDB Gold Marts directly to Google Sheets tabs."""
    creds_path = Path(settings.google_service_account_file)
    if not creds_path.is_absolute():
        creds_path = settings.base_dir / creds_path
    if not creds_path.exists():
        logger.warning("Google Service Account JSON not found at %s. Skipping Sheets sync.", creds_path)
        return False

    try:
        import gspread
        from google.oauth2.service_account import Credentials

        scopes = [
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive",
        ]
        creds = Credentials.from_service_account_file(str(creds_path), scopes=scopes)
        client = gspread.authorize(creds)
        ss = client.open(settings.google_sheet_name)

        tab_mapping = {
            "Top10_Steam": marts["top10"],
            "Current_Events": marts["events"],
            "Event_Deals_VND": marts["event_deals"],
            "Game_Catalog": marts["catalog_sample"],
            "Run_Log": marts["runs"],
        }
        for title, df in tab_mapping.items():
            try:
                ws = ss.worksheet(title)
            except gspread.WorksheetNotFound:
                ws = ss.add_worksheet(title=title, rows=str(max(len(df) + 10, 50)), cols="20")
            ws.clear()
            clean = df.fillna("").astype(str)
            ws.update(range_name="A1", values=[clean.columns.tolist()] + clean.values.tolist())

        logger.info("Synced Gold Marts to Google Sheet '%s'.", settings.google_sheet_name)
        return True
    except Exception as exc:  # pragma: no cover
        logger.error("Google Sheets sync failed: %s", exc)
        return False
