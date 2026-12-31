"""Pure deterministic 100-point signal scoring engine (with Tier 4 Red Flag support)."""

from __future__ import annotations

import re
import uuid
from datetime import date, datetime
from email.utils import parsedate_to_datetime
from typing import Optional, Union

from app.models import ExtractedSignalLLM, ScoredSignal

HISTORICAL_YEAR_RE = re.compile(r"\b(202[0-4])\b")


def is_historical_red_flag(
    signal: Union[ScoredSignal, ExtractedSignalLLM, dict],
    reference_date: Optional[date] = None,
) -> tuple[bool, Optional[str]]:
    """Return (True, reason) if a tier_4_red_flag is stale (>180 days or prior-year 2020–2024)."""
    data = signal.model_dump() if hasattr(signal, "model_dump") else dict(signal)
    today = reference_date or date.today()

    pub_parsed = parse_date_safe(data.get("published_date"))
    if pub_parsed is not None:
        days_old = (today - pub_parsed).days
        if days_old > 180:
            return True, f"published_date {pub_parsed.isoformat()} is {days_old} days old (>180d)"

    text = f"{data.get('headline', '')} {data.get('quoted_snippet', '')}"
    year_match = HISTORICAL_YEAR_RE.search(text)
    if year_match:
        return True, f"references prior event year {year_match.group(1)}"

    return False, None

RELEVANCE_POINTS = {
    "tier_1_pain": 36,
    "tier_2_catalyst": 26,
    "tier_3_fluff": 6,
    "tier_4_red_flag": 0,
}

SPECIFICITY_POINTS = {
    "high": 22,
    "medium": 13,
    "low": 5,
}

TRUST_POINTS = {
    "high": 14,
    "medium": 9,
    "low": 4,
}


def parse_date_safe(value: Optional[str]) -> Optional[date]:
    """Parse YYYY-MM-DD (or common ISO / RFC-2822 dates) into a date object."""
    if not value or not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if len(text) >= 10:
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            pass
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
    except ValueError:
        pass
    try:
        return parsedate_to_datetime(text).date()
    except (TypeError, ValueError):
        return None


def compute_recency_score(published_date: Optional[str], reference_date: Optional[date] = None) -> int:
    parsed = parse_date_safe(published_date)
    if parsed is None:
        return 2
    today = reference_date or date.today()
    days_old = (today - parsed).days
    if days_old < 0:
        days_old = 0
    if days_old <= 30:
        return 20
    if days_old <= 90:
        return 14
    if days_old <= 180:
        return 6
    return 2


def score_signal(
    signal: Union[ExtractedSignalLLM, dict],
    reference_date: Optional[date] = None,
    run_id: str = "",
    signal_id: Optional[str] = None,
) -> ScoredSignal:
    """Deterministically score a single extracted signal out of 100 points."""
    data = signal.model_dump() if isinstance(signal, ExtractedSignalLLM) else dict(signal)

    raw_tier = data.get("signal_tier", "tier_3_fluff")
    tier = raw_tier if raw_tier in RELEVANCE_POINTS else "tier_3_fluff"
    spec = data.get("specificity_level", "low")
    trust = data.get("source_trust", "low")
    pub_raw = data.get("published_date")
    parsed_pub = parse_date_safe(pub_raw)
    pub_iso = parsed_pub.isoformat() if parsed_pub else None

    score_relevance = RELEVANCE_POINTS[tier]
    score_specificity = SPECIFICITY_POINTS.get(spec, 5)
    score_recency = compute_recency_score(pub_iso, reference_date=reference_date)
    score_trust = TRUST_POINTS.get(trust, 4)
    total_score = score_relevance + score_specificity + score_recency + score_trust

    return ScoredSignal(
        id=signal_id or data.get("id") or f"sig_{uuid.uuid4().hex[:10]}",
        run_id=run_id or data.get("run_id", ""),
        headline=str(data.get("headline", "")).strip(),
        source_url=str(data.get("source_url", "")).strip(),
        source_domain=str(data.get("source_domain", "")).strip(),
        published_date=pub_iso,
        quoted_snippet=str(data.get("quoted_snippet", "")).strip(),
        signal_tier=tier,
        specificity_level=spec if spec in SPECIFICITY_POINTS else "low",
        source_trust=trust if trust in TRUST_POINTS else "low",
        relevance_reason=str(data.get("relevance_reason", "")).strip(),
        score_relevance=score_relevance,
        score_specificity=score_specificity,
        score_recency=score_recency,
        score_trust=score_trust,
        total_score=total_score,
        rank_order=0,
    )


def score_and_rank_signals(
    signals: list[Union[ExtractedSignalLLM, dict]],
    run_id: str,
    reference_date: Optional[date] = None,
) -> list[ScoredSignal]:
    """Score all signals, sort descending by total_score, and assign rank_order starting at 1."""
    tier_priority = {
        "tier_1_pain": 3,
        "tier_2_catalyst": 2,
        "tier_3_fluff": 1,
        "tier_4_red_flag": 0,
    }
    scored = [
        score_signal(sig, reference_date=reference_date, run_id=run_id)
        for sig in signals
    ]
    scored.sort(
        key=lambda s: (
            s.total_score,
            tier_priority.get(s.signal_tier, 0),
            s.score_recency,
            s.score_specificity,
            s.score_trust,
        ),
        reverse=True,
    )
    for idx, sig in enumerate(scored, start=1):
        sig.rank_order = idx
    return scored
