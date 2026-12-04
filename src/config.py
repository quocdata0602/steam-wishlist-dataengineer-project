"""Centralized configuration for the Steam VN Lakehouse pipeline (Zero Google Cloud)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


def _as_bool(val: str | None, default: bool = False) -> bool:
    if val is None:
        return default
    return val.strip().lower() in {"1", "true", "yes", "y", "on"}


@dataclass(frozen=True)
class Settings:
    base_dir: Path = BASE_DIR
    bronze_dir: Path = BASE_DIR / "data" / "lake" / "bronze"
    silver_dir: Path = BASE_DIR / "data" / "lake" / "silver"
    warehouse_path: Path = BASE_DIR / "data" / "warehouse" / "steam_vn.duckdb"
    reports_dir: Path = BASE_DIR / "reports"
    docs_dir: Path = BASE_DIR / "docs"
    wishlist_csv: Path = BASE_DIR / "data" / "wishlist.csv"

    # Steam settings
    steam_api_key: str = os.getenv("STEAM_API_KEY", "").strip()
    steam_cc: str = os.getenv("STEAM_CC", "vn").strip().lower()
    request_timeout_sec: int = int(os.getenv("REQUEST_TIMEOUT_SEC", "20"))

    # GitHub Pages / Repository links
    github_repository: str = os.getenv("GITHUB_REPOSITORY", "").strip()
    dashboard_url: str = os.getenv("DASHBOARD_URL", "").strip()

    # SMTP Email
    enable_email: bool = _as_bool(os.getenv("ENABLE_EMAIL"), False)
    smtp_host: str = os.getenv("SMTP_HOST", "smtp.gmail.com")
    smtp_port: int = int(os.getenv("SMTP_PORT", "587"))
    smtp_user: str = os.getenv("SMTP_USER", "")
    smtp_password: str = os.getenv("SMTP_PASSWORD", "")
    email_recipient: str = os.getenv("EMAIL_RECIPIENT", "")

    def ensure_dirs(self) -> None:
        for p in (
            self.bronze_dir,
            self.silver_dir,
            self.warehouse_path.parent,
            self.reports_dir,
            self.docs_dir,
            self.wishlist_csv.parent,
        ):
            p.mkdir(parents=True, exist_ok=True)


def get_settings() -> Settings:
    s = Settings()
    s.ensure_dirs()
    return s
