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
        return str(path)
    return str((BASE_DIR / path).resolve())


GEMINI_API_KEY: str = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL: str = os.getenv("GEMINI_MODEL", "gemini-3.8-flash").strip() or "gemini-3.8-flash"
GEMINI_EXTRACT_MODEL: str = (
    os.getenv("GEMINI_EXTRACT_MODEL", "gemini-3.6-flash").strip() or GEMINI_MODEL
)
GEMINI_DRAFT_MODEL: str = (
    os.getenv("GEMINI_DRAFT_MODEL", "gemini-helium").strip() or GEMINI_MODEL
)
TAVILY_API_KEY: str = os.getenv("TAVILY_API_KEY", "").strip()
DB_PATH: str = _resolve_db_path(os.getenv("DB_PATH", "./signalreach.db").strip() or "./signalreach.db")
