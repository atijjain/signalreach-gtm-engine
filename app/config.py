"""Environment configuration for the GTM Outreach Engine."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


def _resolve_db_path(raw: str) -> str:
    path = Path(raw)
    if path.is_absolute():
        return os.path.abspath(str(path))
    return os.path.abspath(str(BASE_DIR / path))


def resolve_db_path() -> tuple[str, str]:
    """Resolve SQLite path with Railway-safe persistence priority.

    Priority:
      1. DB_PATH env var
      2. DATABASE_PATH env var
      3. RAILWAY_VOLUME_MOUNT_PATH/signalreach.db
      4. ./data/signalreach.db (local dev fallback)
    """
    explicit_db_path = os.getenv("DB_PATH", "").strip()
    if explicit_db_path:
        return _resolve_db_path(explicit_db_path), "DB_PATH"

    explicit_database_path = os.getenv("DATABASE_PATH", "").strip()
    if explicit_database_path:
        return _resolve_db_path(explicit_database_path), "DATABASE_PATH"

    railway_mount = os.getenv("RAILWAY_VOLUME_MOUNT_PATH", "").strip()
    if railway_mount:
        return os.path.abspath(os.path.join(railway_mount, "signalreach.db")), "RAILWAY_VOLUME_MOUNT_PATH"

    return _resolve_db_path("./data/signalreach.db"), "default(./data/signalreach.db)"


GEMINI_API_KEY: str = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL: str = os.getenv("GEMINI_MODEL", "gemini-3.8-flash").strip() or "gemini-3.8-flash"
GEMINI_EXTRACT_MODEL: str = (
    os.getenv("GEMINI_EXTRACT_MODEL", "gemini-3.6-flash").strip() or GEMINI_MODEL
)
GEMINI_DRAFT_MODEL: str = (
    os.getenv("GEMINI_DRAFT_MODEL", "gemini-helium").strip() or GEMINI_MODEL
)
TAVILY_API_KEY: str = os.getenv("TAVILY_API_KEY", "").strip()
DB_PATH, DB_PATH_SOURCE = resolve_db_path()
