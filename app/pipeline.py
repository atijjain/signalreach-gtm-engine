"""7-stage async outreach pipeline with 4 production guardrails, PDF quote repair, and QA Critic."""

from __future__ import annotations

import asyncio
import difflib
import json
import re
import time
import unicodedata
from collections import Counter
from datetime import date
from typing import Any, AsyncGenerator, Optional
from urllib.parse import urlparse, urlunparse

from google import genai
from google.genai import types
from tavily import TavilyClient

from app import config, db
from app.models import (
    DraftResponse,
    ExtractedSignalsResponse,
    SellerProfile,
)
from app.scoring import is_historical_red_flag, parse_date_safe, score_and_rank_signals

TERMINAL_STATUSES = {
    "Ready for Review",
    "Needs Human Input",
    "Suppressed",
    "Disambiguation Required",
    "Sensitivity Hold",
    "Approved",
    "Skipped",
    "Error",
}

_ACTIVE_RUNS: dict[str, asyncio.Event] = {}
_ACTIVE_LOCK = asyncio.Lock()

STAGE_2_TIMEOUT_SECONDS = 120.0
STAGE_3_TIMEOUT_SECONDS = 120.0
STAGE_5_TIMEOUT_SECONDS = 120.0
STAGE_6_REWRITE_TIMEOUT_SECONDS = 120.0
LLM_HTTP_TIMEOUT_MS = 120_000


class RunCancelledError(Exception):
    """Raised when a user cancels an active run or disconnects."""


def request_cancel_run(run_id: str) -> bool:
    """Signal the cancellation event for an active run_id (no-op if finished)."""
    event = _ACTIVE_RUNS.get(run_id)
    if event is None:
        return False
    event.set()
    return True


async def _is_disconnected(request: Any) -> bool:
    if request is None:
        return False
    try:
        return bool(await request.is_disconnected())
    except Exception:
        return False


async def _check_cancelled(cancel_event: Optional[asyncio.Event], request: Any) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise RunCancelledError("Stopped by user")
    if await _is_disconnected(request):
        if cancel_event is not None:
            cancel_event.set()
        raise RunCancelledError("Client disconnected")


async def _await_with_cancel(
    awaitable: Any,
    cancel_event: Optional[asyncio.Event],
    request: Any,
    timeout_s: float,
    stage_label: str,
) -> Any:
    """Await a coroutine/thread call alongside cancel_event with a hard per-stage timeout."""
    await _check_cancelled(cancel_event, request)
    call_task = asyncio.ensure_future(awaitable)
    if cancel_event is None:
        try:
            return await asyncio.wait_for(call_task, timeout=timeout_s)
        except asyncio.TimeoutError as exc:
            call_task.cancel()
            raise TimeoutError(f"{stage_label} timed out after {int(timeout_s)}s") from exc

    cancel_wait_task = asyncio.create_task(cancel_event.wait())
    try:
        done, pending = await asyncio.wait(
            [call_task, cancel_wait_task],
            timeout=timeout_s,
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        if cancel_wait_task in done or cancel_event.is_set():
            if not call_task.done():
                call_task.cancel()
            raise RunCancelledError("Stopped by user")
        if not done:
            raise TimeoutError(f"{stage_label} timed out after {int(timeout_s)}s")
        return call_task.result()
    except BaseException:
        for task in (call_task, cancel_wait_task):
            if not task.done():
                task.cancel()
        raise

MAX_TAVILY_CONTENT_CHARS = 3500

STAGE_NAMES = {
    1: "Ingest & CRM Suppression Gate",
    2: "Multi-Source Signal Harvest",
    3: "Structured Signal Extraction & Disambiguation",
    4: "Deterministic Scoring & Policy Gate",
    5: "Grounded Draft Generation",
    6: "QA Critic & Grounding Audit",
    7: "Save & Queue for Human Review",
}

BANNED_CLICHES = [
    "hope this finds you well",
    "hope you're doing well",
    "in today's fast-paced",
    "synergy",
    "game-changer",
    "revolutionize",
    "touching base",
    "impressed by your journey",
    "circle back",
]

HR_BOILERPLATE_PHRASES = [
    "multicultural team",
    "fast-paced environment",
    "self-starter",
    "team player",
    "dynamic environment",
    "passionate about",
    "exceptional warehouse operations",
    "work hard play hard",
]

_SMART_TRANS = str.maketrans(
    {
        "\u2018": "'",
        "\u2019": "'",
        "\u201a": "'",
        "\u201b": "'",
        "\u2032": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u201e": '"',
        "\u201f": '"',
        "\u2033": '"',
        "\u2013": "-",
        "\u2014": "-",
        "\u2212": "-",
        "\u00a0": " ",
        "\u2026": "...",
    }
)


# ---------------------------------------------------------------------------
# Normalization & Strict Two-Pass Quote Verification (with PDF artifact fix)
# ---------------------------------------------------------------------------


def normalize_text(text: str) -> str:
    """Normalize unicode, smart quotes, dashes, whitespace, and case."""
    if not text:
        return ""
    cleaned = unicodedata.normalize("NFKC", text).translate(_SMART_TRANS)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    cleaned = cleaned.strip('"\'')
    return cleaned.casefold()


def normalize_url(url: str) -> str:
    """Canonicalize URL for exact source-list matching."""
    if not url:
        return ""
    raw = url.strip()
    if raw.startswith("user://"):
        return raw.casefold().rstrip("/")
    parsed = urlparse(raw)
    scheme = (parsed.scheme or "https").lower()
    netloc = parsed.netloc.lower()
    path = parsed.path.rstrip("/")
    return urlunparse((scheme, netloc, path, "", parsed.query, ""))


def extract_domain(url: str) -> str:
    if not url:
        return "unknown"
    if url.startswith("user://"):
        return "Manual Input"
    host = urlparse(url).netloc.lower()
    return host.removeprefix("www.") or "unknown"


def _numeric_tokens(text: str) -> Counter[str]:
    """Extract numeric tokens (integers, decimals, comma numbers, percentages, years)."""
    raw = re.findall(r"\d+(?:[.,]\d+)*%?", text or "")
    return Counter(raw)


def _numeric_tokens_match(quote: str, matched_window: str) -> bool:
    """Every numeric token in quote must appear identically in matched source window."""
    q_nums = _numeric_tokens(quote)
    if not q_nums:
        return True
    s_nums = _numeric_tokens(matched_window)
    for tok, count in q_nums.items():
        if s_nums.get(tok, 0) < count:
            return False
    return True


def _compact_alnum_with_map(text: str) -> tuple[str, list[int]]:
    """Return space/punctuation-stripped lowercase alphanumeric string and char index map."""
    chars: list[str] = []
    idx_map: list[int] = []
    for idx, ch in enumerate(text):
        if ch.isalnum():
            chars.append(ch.lower())
            idx_map.append(idx)
    return "".join(chars), idx_map


def _quote_in_source(quote: Optional[str], source_text: str, min_len: int = 8) -> bool:
    """Verify quote against source text.

    Pass 1: Exact substring match after normalizing whitespace, case, and smart quotes.
    Pass 2 (PDF artifact fallback):
      - Space-stripped alphanumeric lowercase match (catches PDF splits like 'logis tics' vs 'logistics'), OR
      - Sliding-window difflib.SequenceMatcher ratio >= 0.92
      ONLY IF every numeric token (digits/percentages/years) in the quote appears identically
      in the matched source window.
    """
    if not quote or not source_text:
        return False
    nq = normalize_text(quote)
    ns = normalize_text(source_text)
    if len(nq) < min_len:
        return False

    # Pass 1: exact normalized substring
    if nq in ns:
        return True

    # Pass 2a: space/punctuation-stripped alphanumeric fallback (with numeric token guard)
    q_compact, _ = _compact_alnum_with_map(nq)
    s_compact, s_map = _compact_alnum_with_map(ns)
    if len(q_compact) >= max(min_len, 6):
        search_from = 0
        while True:
            pos = s_compact.find(q_compact, search_from)
            if pos == -1:
                break
            orig_start = s_map[pos]
            orig_end = s_map[pos + len(q_compact) - 1] + 1
            # Expand slightly to avoid slicing a trailing '%' or digit token on the boundary
            win_start = max(0, orig_start - 1)
            win_end = min(len(ns), orig_end + 2)
            window = ns[win_start:win_end]
            if _numeric_tokens_match(nq, window):
                return True
            search_from = pos + 1

    # Pass 2b: sliding-window SequenceMatcher ratio >= 0.92 (with numeric token guard)
    q_len = len(nq)
    if q_len >= 16 and len(ns) >= q_len - 4:
        # Step on word starts for speed and clean boundaries
        word_starts = [m.start() for m in re.finditer(r"\S+", ns)]
        max_len_delta = max(2, int(q_len * 0.08))
        target_lens = [q_len]
        if q_len + max_len_delta != q_len:
            target_lens.append(q_len + max_len_delta)

        q_nums = _numeric_tokens(nq)
        for start in word_starts:
            if start > len(ns) - max(8, q_len - max_len_delta):
                break
            # Fast pre-filter: skip windows whose first char isn't close or too short
            for tlen in target_lens:
                end = min(len(ns), start + tlen)
                window = ns[start:end]
                if q_nums and not _numeric_tokens_match(nq, window):
                    continue
                ratio = difflib.SequenceMatcher(None, nq, window).ratio()
                if ratio >= 0.92 and _numeric_tokens_match(nq, window):
                    return True

    return False


def _prospect_name_in_text(prospect_name: str, text: str) -> bool:
    norm_text = normalize_text(text)
    tokens = [t for t in re.split(r"[^a-z0-9]+", normalize_text(prospect_name)) if len(t) >= 2]
    if not tokens:
        return False
    last_name = tokens[-1]
    if last_name not in norm_text:
        return False
    if len(tokens) == 1:
        return True
    first = tokens[0]
    first_prefix = first[:3] if len(first) >= 3 else first
    return first in norm_text or first_prefix in norm_text


def _verify_identity(
    raw_identity: dict[str, Any],
    source_map: dict[str, dict[str, Any]],
    prospect_name: str,
) -> dict[str, Any]:
    """Strictly verify Gemini's identity & company-fit claims against retrieved source text."""
    result = dict(raw_identity)
    rejected_reasons: list[str] = []

    p_status = result.get("person_role_status", "unknown")
    p_url_raw = result.get("person_role_evidence_url") or ""
    p_quote = result.get("person_role_evidence_quote") or ""
    p_norm_url = normalize_url(p_url_raw)

    if p_status == "verified":
        src = source_map.get(p_norm_url)
        if not src:
            result["person_role_status"] = "unknown"
            result["person_role_evidence_url"] = None
            result["person_role_evidence_quote"] = None
            msg = "Evidence URL was not found in retrieved sources; downgraded to unknown."
            result["person_role_note"] = f"{result.get('person_role_note', '')} ({msg})".strip()
            rejected_reasons.append("person_role: url_not_in_sources")
        elif not _quote_in_source(p_quote, src["combined_text"], min_len=8):
            result["person_role_status"] = "unknown"
            result["person_role_evidence_url"] = None
            result["person_role_evidence_quote"] = None
            msg = "Evidence quote failed verbatim/PDF verification; downgraded to unknown."
            result["person_role_note"] = f"{result.get('person_role_note', '')} ({msg})".strip()
            rejected_reasons.append("person_role: quote_not_in_source")
        elif not _prospect_name_in_text(prospect_name, src["combined_text"]):
            result["person_role_status"] = "unknown"
            result["person_role_evidence_url"] = None
            result["person_role_evidence_quote"] = None
            msg = "Prospect name was not present in the cited source text; downgraded to unknown."
            result["person_role_note"] = f"{result.get('person_role_note', '')} ({msg})".strip()
            rejected_reasons.append("person_role: name_not_in_source")
        else:
            result["person_role_evidence_url"] = src["url"]
    else:
        result["person_role_status"] = "unknown"
        result["person_role_evidence_url"] = None
        result["person_role_evidence_quote"] = None

    c_status = result.get("company_fit_status", "unknown")
    c_url_raw = result.get("company_fit_evidence_url") or ""
    c_quote = result.get("company_fit_evidence_quote") or ""
    c_norm_url = normalize_url(c_url_raw)

    if c_status == "verified":
        src = source_map.get(c_norm_url)
        if not src:
            result["company_fit_status"] = "unknown"
            result["company_fit_evidence_url"] = None
            result["company_fit_evidence_quote"] = None
            msg = "Evidence URL was not found in retrieved sources; downgraded to unknown."
            result["company_fit_note"] = f"{result.get('company_fit_note', '')} ({msg})".strip()
            rejected_reasons.append("company_fit: url_not_in_sources")
        elif not _quote_in_source(c_quote, src["combined_text"], min_len=8):
            result["company_fit_status"] = "unknown"
            result["company_fit_evidence_url"] = None
            result["company_fit_evidence_quote"] = None
            msg = "Evidence quote failed verbatim/PDF verification; downgraded to unknown."
            result["company_fit_note"] = f"{result.get('company_fit_note', '')} ({msg})".strip()
            rejected_reasons.append("company_fit: quote_not_in_source")
        else:
            result["company_fit_evidence_url"] = src["url"]
    else:
        result["company_fit_status"] = "unknown"
        result["company_fit_evidence_url"] = None
        result["company_fit_evidence_quote"] = None

    if rejected_reasons:
        result["verification_warnings"] = rejected_reasons
    return result


def _verify_signals(
    raw_signals: list[dict[str, Any]],
    source_map: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Reject any extracted signal (including tier_4_red_flag) whose URL or quote fails verification."""
    verified: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str]] = set()

    for sig in raw_signals:
        norm_url = normalize_url(sig.get("source_url", ""))
        src = source_map.get(norm_url)
        if not src:
            rejected.append(
                {
                    "headline": sig.get("headline", ""),
                    "source_url": sig.get("source_url", ""),
                    "reason": "URL was not present in retrieved sources",
                }
            )
            continue

        snippet = (sig.get("quoted_snippet") or "").strip()
        if not _quote_in_source(snippet, src["combined_text"], min_len=8):
            rejected.append(
                {
                    "headline": sig.get("headline", ""),
                    "source_url": src["url"],
                    "quoted_snippet": snippet,
                    "reason": "Quoted snippet failed verbatim/PDF verification against source text",
                }
            )
            continue

        dedup_key = (norm_url, normalize_text(snippet))
        if dedup_key in seen_keys:
            rejected.append(
                {
                    "headline": sig.get("headline", ""),
                    "source_url": src["url"],
                    "reason": "Duplicate signal snippet for same source",
                }
            )
            continue
        seen_keys.add(dedup_key)

        pub = parse_date_safe(sig.get("published_date")) or parse_date_safe(src.get("published_date"))
        verified.append(
            {
                **sig,
                "source_url": src["url"],
                "source_domain": src["domain"],
                "published_date": pub.isoformat() if pub else None,
            }
        )

    return verified, rejected


def _verify_claims(
    raw_claims: list[dict[str, Any]],
    winning_signal: dict[str, Any],
    source_text_by_url: dict[str, str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Reject any draft claim whose URL doesn't match the winning signal or quote fails verification."""
    verified: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    win_norm = normalize_url(winning_signal["source_url"])
    grounding_text = " ".join(
        filter(
            None,
            [
                winning_signal.get("quoted_snippet", ""),
                source_text_by_url.get(win_norm, ""),
            ],
        )
    )

    for claim in raw_claims:
        c_url = claim.get("source_url", "")
        c_norm = normalize_url(c_url)
        c_quote = (claim.get("evidence_quote") or "").strip()

        if c_norm != win_norm:
            rejected.append(
                {
                    "claim_text": claim.get("claim_text", ""),
                    "source_url": c_url,
                    "reason": "Claim URL does not match the winning signal source URL",
                }
            )
            continue

        if not _quote_in_source(c_quote, grounding_text, min_len=6):
            rejected.append(
                {
                    "claim_text": claim.get("claim_text", ""),
                    "source_url": winning_signal["source_url"],
                    "evidence_quote": c_quote,
                    "reason": "Evidence quote failed verbatim/PDF verification against winning signal source",
                }
            )
            continue

        verified.append(
            {
                "claim_text": claim.get("claim_text", "").strip(),
                "source_url": winning_signal["source_url"],
                "evidence_quote": c_quote,
            }
        )

    return verified, rejected


# ---------------------------------------------------------------------------
# QA Critic (Deterministic 5 Checks + Max 1 Targeted Rewrite)
# ---------------------------------------------------------------------------


def run_qa_checks(
    subject: str,
    body: str,
    verified_claims: list[dict[str, Any]],
    rejected_claims: list[dict[str, Any]],
) -> dict[str, Any]:
    """Run all 6 deterministic QA checks on a generated draft."""
    checks: list[dict[str, Any]] = []
    body_text = (body or "").strip()
    combined_lower = f"{subject or ''}\n{body_text}".lower()

    # 1. Word count (55–110 acceptable, target 75–100)
    wc = len(body_text.split()) if body_text else 0
    wc_ok = 55 <= wc <= 110
    checks.append(
        {
            "name": "word_count",
            "label": "Target: 75–100 words (QA pass band: 55–110)",
            "passed": wc_ok,
            "detail": f"{wc} words" + ("" if wc_ok else " — Target: 75–100 words (QA pass band: 55–110)"),
        }
    )

    # 2. No banned clichés
    found_cliches = [c for c in BANNED_CLICHES if c in combined_lower]
    checks.append(
        {
            "name": "no_cliches",
            "label": "No Banned Clichés",
            "passed": len(found_cliches) == 0,
            "detail": "Clean" if not found_cliches else f"Found cliché(s): {', '.join(found_cliches)}",
        }
    )

    # 3. No leftover template placeholders
    placeholder_hits: list[str] = []
    if "{{" in body_text or "}}" in body_text or "{{" in subject or "}}" in subject:
        placeholder_hits.append("{{ }}")
    if "<insert" in combined_lower:
        placeholder_hits.append("<insert")
    bracket_matches = re.findall(r"\[[A-Za-z][^\]\n]{0,40}\]", f"{subject}\n{body_text}")
    if bracket_matches:
        placeholder_hits.extend(bracket_matches[:3])
    checks.append(
        {
            "name": "no_placeholders",
            "label": "No Placeholders",
            "passed": len(placeholder_hits) == 0,
            "detail": "Clean" if not placeholder_hits else f"Found placeholder(s): {', '.join(placeholder_hits)}",
        }
    )

    # 4. Plain text & low-friction CTA question
    md_issues: list[str] = []
    if "**" in body_text:
        md_issues.append("bold markdown (**)")
    if "##" in body_text:
        md_issues.append("heading markdown (##)")
    if any(line.lstrip().startswith("- ") for line in body_text.splitlines()):
        md_issues.append("bullet list (- )")
    has_question = "?" in body_text
    if not has_question:
        md_issues.append("missing question mark (?) CTA")
    checks.append(
        {
            "name": "plain_text_and_cta",
            "label": "Plain Text & Question CTA",
            "passed": len(md_issues) == 0,
            "detail": "Plain text with question CTA" if not md_issues else f"Issue(s): {', '.join(md_issues)}",
        }
    )

    # 5. Grounded claims (>= 1 verified and 0 dropped)
    claims_ok = len(verified_claims) >= 1 and len(rejected_claims) == 0
    checks.append(
        {
            "name": "grounded_claims",
            "label": "Grounded Claims",
            "passed": claims_ok,
            "detail": (
                f"{len(verified_claims)} verified, 0 dropped"
                if claims_ok
                else f"{len(verified_claims)} verified, {len(rejected_claims)} dropped (need ≥1 verified and 0 dropped)"
            ),
        }
    )

    # 6. No scraped HR / job-ad boilerplate
    found_hr = [p for p in HR_BOILERPLATE_PHRASES if p in combined_lower]
    checks.append(
        {
            "name": "no_hr_boilerplate",
            "label": "No HR Boilerplate",
            "passed": len(found_hr) == 0,
            "detail": "Clean" if not found_hr else f"Found HR boilerplate: {', '.join(found_hr)}",
        }
    )

    return {
        "passed": all(c["passed"] for c in checks),
        "checks": checks,
    }


def _build_rewrite_prompt(
    run: dict[str, Any],
    profile: SellerProfile,
    winning_signal: dict[str, Any],
    prev_subject: str,
    prev_body: str,
    failed_checks: list[dict[str, Any]],
) -> str:
    failures_txt = "\n".join(f"- {c['name']}: {c['detail']}" for c in failed_checks)
    return f"""Rewrite this cold outreach email to FIX EVERY failed QA check below while remaining 100% strictly grounded in the winning signal snippet.

PROSPECT: {run['prospect_name']} ({run['prospect_title']} at {run['company_name']})
PRODUCT: {profile.product_name} — {profile.value_prop}

WINNING VERIFIED SIGNAL:
- Headline: {winning_signal['headline']}
- Source URL: {winning_signal['source_url']}
- Verbatim Source Snippet: "{winning_signal['quoted_snippet']}"

PREVIOUS DRAFT:
Subject: {prev_subject}
Body:
{prev_body}

FAILED QA CHECKS TO FIX:
{failures_txt}

STRICT RULES:
1. Plain text only — NO markdown (** or ## or "- " bullets), NO placeholders like [Name] or {{company}} or <insert>.
2. Strictly 75 to 95 words for `body`.
3. Zero clichés or HR boilerplate (never use: {', '.join(BANNED_CLICHES + HR_BOILERPLATE_PHRASES)}).
4. Match the prospect's seniority ({run['prospect_title']}): write peer-to-peer, paraphrase naturally in the body, avoid "I noticed [Company] is recruiting a...", and end with ONE clear low-friction question ending with `?`.
5. Do NOT invent any facts outside the Verbatim Source Snippet above.
6. Populate `claims` with 1 to 3 factual claims strictly referencing:
   - `source_url`: "{winning_signal['source_url']}"
   - `evidence_quote`: an EXACT verbatim substring copied character-for-character from the Verbatim Source Snippet above.
"""


async def _run_draft_and_qa_critic(
    run: dict[str, Any],
    profile: SellerProfile,
    winning_signal: dict[str, Any],
    source_text_by_url: dict[str, str],
    cancel_event: Optional[asyncio.Event] = None,
    request: Any = None,
) -> tuple[str, str, list[dict[str, Any]], list[dict[str, Any]], dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Run Stage 5 (Draft Generation) + Stage 6 (QA Critic + max 1 rewrite).

    Returns: (subject, body, verified_claims, rejected_claims, qa_report, stage5_detail, stage6_detail)
    """
    draft_model = config.GEMINI_DRAFT_MODEL
    draft_thinking = "low"

    # Stage 5 generation
    await _check_cancelled(cancel_event, request)
    t5 = time.perf_counter()
    draft_prompt = _build_draft_prompt(run, profile, winning_signal)
    draft_resp: DraftResponse = await _await_with_cancel(
        asyncio.to_thread(
            _call_gemini_structured_sync,
            draft_prompt,
            DraftResponse,
            draft_model,
            draft_thinking,
        ),
        cancel_event,
        request,
        STAGE_5_TIMEOUT_SECONDS,
        "Stage 5 (Draft Generation)",
    )
    await _check_cancelled(cancel_event, request)
    subject = draft_resp.subject.strip()
    body = draft_resp.body.strip()
    raw_claims = [c.model_dump() for c in draft_resp.claims]
    verified_claims, rejected_claims = _verify_claims(raw_claims, winning_signal, source_text_by_url)
    stage5_ms = int((time.perf_counter() - t5) * 1000)

    # Stage 6 QA Critic (deterministic checks + max 1 targeted rewrite)
    await _check_cancelled(cancel_event, request)
    t6 = time.perf_counter()
    qa_eval = run_qa_checks(subject, body, verified_claims, rejected_claims)
    retry_count = 0

    if not qa_eval["passed"]:
        await _check_cancelled(cancel_event, request)
        retry_count = 1
        failed = [c for c in qa_eval["checks"] if not c["passed"]]
        rewrite_prompt = _build_rewrite_prompt(
            run, profile, winning_signal, subject, body, failed
        )
        rewrite_resp: DraftResponse = await _await_with_cancel(
            asyncio.to_thread(
                _call_gemini_structured_sync,
                rewrite_prompt,
                DraftResponse,
                draft_model,
                draft_thinking,
            ),
            cancel_event,
            request,
            STAGE_6_REWRITE_TIMEOUT_SECONDS,
            "Stage 6 (QA Rewrite)",
        )
        await _check_cancelled(cancel_event, request)
        subject = rewrite_resp.subject.strip()
        body = rewrite_resp.body.strip()
        rw_raw_claims = [c.model_dump() for c in rewrite_resp.claims]
        verified_claims, rejected_claims = _verify_claims(rw_raw_claims, winning_signal, source_text_by_url)
        qa_eval = run_qa_checks(subject, body, verified_claims, rejected_claims)

    stage6_ms = int((time.perf_counter() - t6) * 1000)
    qa_report = {
        "passed": qa_eval["passed"],
        "retry_count": retry_count,
        "checks": qa_eval["checks"],
    }

    word_count = len(body.split()) if body else 0
    stage5_detail = {
        "model_used": draft_model,
        "thinking_level": draft_thinking,
        "winning_signal_id": winning_signal["id"],
        "word_count": word_count,
        "verified_claims_count": len(verified_claims),
        "rejected_claims": rejected_claims,
        "duration_ms": stage5_ms,
    }
    stage6_detail = {
        "model_used": draft_model,
        "thinking_level": draft_thinking,
        "qa_report": qa_report,
        "rejected_claims_after_qa": rejected_claims,
        "duration_ms": stage6_ms,
    }
    return subject, body, verified_claims, rejected_claims, qa_report, stage5_detail, stage6_detail


# ---------------------------------------------------------------------------
# External API Wrappers (always run via asyncio.to_thread)
# ---------------------------------------------------------------------------


EXCLUDED_NOISE_DOMAINS = [
    "gurufocus.com",
    "investing.com",
    "in.investing.com",
    "fool.com",
    "stocktitan.net",
    "insidertrades.com",
    "marketbeat.com",
    "tipranks.com",
    "defenseworld.net",
]


def _run_tavily_search_sync(
    query: str,
    max_results: int = 4,
    search_depth: str = "basic",
    exclude_domains: Optional[list[str]] = None,
    chunks_per_source: Optional[int] = None,
) -> dict[str, Any]:
    if not config.TAVILY_API_KEY:
        raise RuntimeError("TAVILY_API_KEY is not configured in .env")
    client = TavilyClient(api_key=config.TAVILY_API_KEY)
    kwargs: dict[str, Any] = {
        "query": query,
        "search_depth": search_depth,
        "max_results": max_results,
        "include_published_date": True,
    }
    if exclude_domains:
        kwargs["exclude_domains"] = exclude_domains
    if chunks_per_source is not None and search_depth == "advanced":
        kwargs["chunks_per_source"] = chunks_per_source
    return client.search(**kwargs)


def _resolve_extract_thinking_level(model_name: str) -> str:
    """Use low thinking level for Stage 3 extraction."""
    return "low"


def _call_gemini_structured_sync(
    prompt: str,
    response_schema: type,
    model: str,
    thinking_level: str,
) -> Any:
    if not config.GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY is not configured in .env")
    # Explicit HTTP timeout + disable automatic SDK retries so cancelled/hung calls terminate cleanly
    client = genai.Client(
        api_key=config.GEMINI_API_KEY,
        http_options=types.HttpOptions(
            retry_options=types.HttpRetryOptions(attempts=1),
            timeout=LLM_HTTP_TIMEOUT_MS,
        ),
    )
    response = client.models.generate_content(
        model=model,
        contents=prompt,
        config=types.GenerateContentConfig(
            response_mime_type="application/json",
            response_schema=response_schema,
            thinking_config=types.ThinkingConfig(thinking_level=thinking_level),
        ),
    )
    if getattr(response, "parsed", None) is not None:
        return response.parsed
    raw_text = (response.text or "").strip()
    if not raw_text:
        raise RuntimeError("Gemini returned an empty response")
    return response_schema.model_validate_json(raw_text)


# ---------------------------------------------------------------------------
# Prompt Builders
# ---------------------------------------------------------------------------


def _build_extraction_prompt(
    run: dict[str, Any],
    profile: SellerProfile,
    sources: list[dict[str, Any]],
) -> str:
    source_blocks = []
    for i, s in enumerate(sources, start=1):
        pub_str = s.get("published_date") or "unknown"
        source_blocks.append(
            f"[SOURCE {i}]\n"
            f"URL: {s['url']}\n"
            f"Domain: {s['domain']}\n"
            f"Title: {s.get('title', '')}\n"
            f"Published Date: {pub_str}\n"
            f"Content:\n{s.get('content', '')}\n"
        )
    formatted_sources = "\n---\n".join(source_blocks)
    today_iso = date.today().isoformat()
    norm_domain = db.normalize_domain_key(run.get("company_domain", ""))
    domain_display = norm_domain or "(not provided — check carefully for entity collision)"

    if norm_domain:
        disambiguation_block = (
            f"1. ENTITY DISAMBIGUATION (`entity_disambiguation`):\n"
            f"   - The user has already anchored the target entity to `{norm_domain}`.\n"
            f"   - Set `entity_disambiguation.status` to `'clear'` and `candidates` to `[]`.\n"
            f"   - Ignore and do NOT extract signals from unrelated companies that merely share a similar name on different domains; only extract identity/signals that pertain to `{run['company_name']}` (`{norm_domain}`)."
        )
    else:
        disambiguation_block = (
            f"1. ENTITY DISAMBIGUATION (`entity_disambiguation`):\n"
            f"   - `Company Domain` is blank. Check whether the retrieved sources clearly refer to ONE target company or MULTIPLE distinct unrelated companies sharing the name \"{run['company_name']}\".\n"
            f"   - If retrieved sources clearly refer to 2+ distinct unrelated companies sharing the name (e.g., Delta Air Lines vs. Delta Faucet vs. Delta Dental), OR if retrieved sources clearly contradict the target company, set `status=\"ambiguous\"`, write a clear `reason`, and populate `candidates` with 2–4 distinct candidates (`company_name`, `domain`, `industry_hint`) observed in the sources above.\n"
            f"   - Otherwise set `status=\"clear\"` and `candidates=[]`."
        )

    return f"""You are a meticulous B2B GTM research analyst. Today's date is {today_iso}.

ACTIVE SELLER PROFILE:
- Preset Name: {profile.name}
- Product: {profile.product_name}
- Product Summary: {profile.product_summary}
- Target Personas: {", ".join(profile.target_personas)}
- Fallback Personas: {", ".join(profile.fallback_personas)}
- Ideal Company Fit: {profile.company_fit}
- Tier 1 Pain Keywords: {", ".join(profile.tier1_keywords)}
- Tier 2 Catalyst Keywords: {", ".join(profile.tier2_keywords)}
- Value Proposition: {profile.value_prop}

TARGET PROSPECT & ACCOUNT:
- Prospect Name: {run['prospect_name']}
- Prospect Title: {run['prospect_title']}
- Company Name: {run['company_name']}
- Company Domain: {domain_display}

RETRIEVED SOURCES:
{formatted_sources}

TASKS:
{disambiguation_block}

2. IDENTITY & COMPANY FIT VERIFICATION (`identity_verification`):
   - Determine `person_role_status`: Set to `"verified"` ONLY if one of the retrieved sources explicitly states or confirms that {run['prospect_name']} currently works at {run['company_name']} in this role (or a closely equivalent executive/operations/supply-chain role). Otherwise set to `"unknown"`. Do NOT guess or rely on outside memory.
   - Valid identity proof sources include SEC filings (Form 4 / 10-K / proxy statements), executive directories, company leadership pages, and press releases.
   - Treat minor name variants (middle names or nicknames such as "Joshua Allen Franks" / "Josh Franks") and closely equivalent titles (e.g., "SVP, Operations" vs. "SVP & Chief Operations Officer") as `"verified"` when the company matches.
   - Determine `company_fit_status`: Set to `"verified"` ONLY if retrieved sources confirm {run['company_name']} fits the seller profile's operational/industry criteria (e.g., physical goods, supply chain, freight, distribution centers, retail/CPG/D2C/wholesale/manufacturing, 3PL, imports). Otherwise set to `"unknown"`.
   - For BOTH `person_role_evidence_quote` and `company_fit_evidence_quote`, you MUST copy a SHORT, EXACT, VERBATIM, character-for-character contiguous substring from that single source's Title or Content above (no paraphrasing, no ellipses, no combining words from different sentences or sources). Every quote is verified by strict code check — if it does not match the provided text, it will be rejected.

3. SIGNAL EXTRACTION (3 to 6 distinct, verifiable signals):
   - Extract ONLY signals supported directly by the retrieved sources above.
   - Every `source_url` MUST be copied EXACTLY from one of the `[SOURCE N]` URLs above.
   - Every `quoted_snippet` MUST be an EXACT, VERBATIM, character-for-character contiguous substring copied from that exact source's Title or Content above (no paraphrasing, no ellipses invented, no merging non-adjacent sentences). Every snippet is checked in code — any altered text or altered number will be rejected.
   - Set `published_date` to `YYYY-MM-DD` only if known from the source metadata or text; otherwise `null`.
   - Classify `signal_tier` carefully:
     - `tier_4_red_flag`: ONLY classify a signal as `tier_4_red_flag` if ALL THREE conditions are true:
       (a) The event directly involves the EXACT target company matching "{run['company_name']}" / "{domain_display}" (strictly reject unrelated companies sharing a product name, e.g., Goal Zero YETI 3000X vs. YETI Holdings).
       (b) The underlying crisis, layoff, closure, bankruptcy, or recall actually occurred or was newly announced within the last 180 days (ignore routine earnings/10-K mentions of multi-year-old recall reserves or historical lawsuits from prior years such as 2020–2024).
       (c) It is an active operational crisis (layoffs/WARN notice, facility closure, bankruptcy, major active safety recall, or major scandal).
       If ANY of (a), (b), or (c) is NOT met, classify it as `tier_3_fluff` (or omit it), NOT `tier_4_red_flag`.
     - `tier_1_pain`: ONLY when the text explicitly shows manual workflows, spreadsheet/Excel tracking, ERP/WMS/3PL reconciliation friction, inventory variance, detention/demurrage, freight exceptions, or OTIF/stockout pain.
     - `tier_2_catalyst`: ONLY when the text explicitly shows a strategic network shift (new or automated distribution center launch, 3PL transition, global carrier/transportation network buildout, rapid SKU/channel expansion, or recent executive appointment < 12 months).
     - `tier_3_fluff`: Generic PR, awards, unrelated news, OR generic floor/shift hiring (e.g., routine warehouse supervisor, shift management, team-culture blurbs, "multicultural team", "exceptional operations") with no explicit system pain or facility expansion.
   - JOB POSTING QUOTE RULE: When quoting from a job posting, select the specific operational or system sentence (tools, ERP/WMS, facility ramp, workflow friction). NEVER quote generic HR culture, diversity blurbs, or people-management boilerplate.
   - Classify `specificity_level` (`high`, `medium`, `low`) and `source_trust` (`high`, `medium`, `low`).
   - Write a crisp 1-sentence `relevance_reason` tied to {profile.product_name} (or explaining why the red flag warrants a sensitivity hold).
"""


def _build_draft_prompt(
    run: dict[str, Any],
    profile: SellerProfile,
    winning_signal: dict[str, Any],
) -> str:
    return f"""You are writing a high-converting, strictly factual cold outreach email.

PROSPECT:
- Name: {run['prospect_name']}
- Title: {run['prospect_title']}
- Company: {run['company_name']}

ACTIVE SELLER PROFILE:
- Product: {profile.product_name}
- Summary: {profile.product_summary}
- Value Proposition: {profile.value_prop}

WINNING VERIFIED SIGNAL (USE ONLY THIS SIGNAL):
- Headline: {winning_signal['headline']}
- Source URL: {winning_signal['source_url']}
- Published Date: {winning_signal.get('published_date') or 'unknown'}
- Verbatim Source Snippet: "{winning_signal['quoted_snippet']}"

STRICT WRITING & EXECUTIVE COPYWRITING RULES:
1. Plain text only (no markdown **, no ## headings, no bullet lists "- ", no HTML, no placeholders like [Name] or [Company] or {{company}} or <insert>). End cleanly after the question.
2. Strictly 75 to 100 words max for `body`.
3. NATURAL PARAPHRASING IN BODY, EXACT QUOTE IN `claims`: Reference the verified operational fact naturally as a sharp peer would. NEVER copy-paste HR jargon, job-ad phrasing, or mission-statement boilerplate into the email body.
4. ALTITUDE MATCH: Calibrate framing to `{run['prospect_title']}`. For C-suite/EVP/SVP prospects, frame facility or hiring signals at the network, rollout, margin-risk, or OTIF level — never pitch an executive on floor-level shift supervision.
5. TIGHT LOGICAL BRIDGE: Only mention the specific {profile.product_name} capability that directly connects to the winning signal. Do NOT force unrelated buzzwords (e.g., do not mention "port delays" on a purely internal WMS or warehouse signal).
6. VARIED NATURAL OPENER: Open directly with the operational observation in sentence 1 — avoid robotic openers like "I noticed {run['company_name']} is recruiting a...".
7. ZERO clichés or HR boilerplate (never use: {', '.join(BANNED_CLICHES + HR_BOILERPLATE_PHRASES)}).
8. End with ONE low-friction question ending with `?`.
9. DO NOT invent ANY facts, numbers, timelines, or claims outside the provided Verbatim Source Snippet above.
10. Populate `claims` by mapping EVERY factual claim about the prospect/company in your email body back to:
   - `claim_text`: the exact factual claim from the email body
   - `source_url`: "{winning_signal['source_url']}"
   - `evidence_quote`: an EXACT verbatim substring copied character-for-character from the Verbatim Source Snippet above.
"""


# ---------------------------------------------------------------------------
# SSE & Trace Helpers
# ---------------------------------------------------------------------------


def _format_sse(event_type: str, payload: dict[str, Any]) -> str:
    return f"event: {event_type}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _upsert_stage(stages: list[dict[str, Any]], event: dict[str, Any]) -> None:
    for idx, existing in enumerate(stages):
        if existing["stage_id"] == event["stage_id"]:
            stages[idx] = event
            return
    stages.append(event)
    stages.sort(key=lambda s: s["stage_id"])


def _extract_source_texts_from_stages(stages: list[dict[str, Any]]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for st in stages:
        if st.get("stage_id") == 2:
            for src in st.get("detail", {}).get("sources", []):
                url = src.get("url", "")
                if url:
                    mapping[normalize_url(url)] = f"{src.get('title', '')} {src.get('content', '')}"
    return mapping


def _make_skipped_stage(stage_id: int, summary: str) -> dict[str, Any]:
    return {
        "stage_id": stage_id,
        "stage_name": STAGE_NAMES[stage_id],
        "status": "skipped",
        "summary": summary,
        "detail": {"skipped": True, "reason": summary},
        "duration_ms": 0,
    }


# ---------------------------------------------------------------------------
# Main 7-Stage Async Generator
# ---------------------------------------------------------------------------


async def execute_run_stream(run_id: str, request: Any = None) -> AsyncGenerator[str, None]:
    """Execute the 7-stage outreach pipeline once per run_id, yielding SSE events.

    Idempotent: if the run already finished, replays the saved stage trace and emits 'complete'.
    """
    run = await asyncio.to_thread(db.get_run, run_id, True)
    if not run:
        yield _format_sse(
            "error",
            {
                "stage_id": 0,
                "stage_name": "Pipeline",
                "status": "error",
                "summary": f"Run '{run_id}' not found.",
                "detail": {"error": "not_found"},
                "duration_ms": 0,
            },
        )
        return

    if run["status"] in TERMINAL_STATUSES:
        for st in run.get("stages", []):
            yield _format_sse("stage", st)
        yield _format_sse("complete", {"run": run, "replayed": True})
        return

    async with _ACTIVE_LOCK:
        if run_id in _ACTIVE_RUNS:
            yield _format_sse(
                "error",
                {
                    "stage_id": 0,
                    "stage_name": "Pipeline",
                    "status": "error",
                    "summary": "This run is already executing in another stream.",
                    "detail": {"error": "already_running"},
                    "duration_ms": 0,
                },
            )
            return
        _ACTIVE_RUNS[run_id] = asyncio.Event()

    cancel_event = _ACTIVE_RUNS[run_id]
    stages: list[dict[str, Any]] = []
    current_stage = 1
    current_t0 = time.perf_counter()

    async def _handle_cancelled(stage_id: int, t0: float) -> Optional[str]:
        """Remove incomplete cancelled run from SQLite and return optional cancelled SSE event."""
        await asyncio.to_thread(db.delete_run, run_id)
        if await _is_disconnected(request):
            return None
        cancel_ev = {
            "stage_id": stage_id,
            "stage_name": STAGE_NAMES.get(stage_id, "Pipeline"),
            "status": "cancelled",
            "summary": "Stopped by user",
            "detail": {"cancelled": True},
            "duration_ms": int((time.perf_counter() - t0) * 1000),
        }
        return _format_sse("cancelled", cancel_ev)

    async def _emit_stage_error(stage_id: int, t0: float, exc: Exception) -> tuple[str, str]:
        err_msg = str(exc) or exc.__class__.__name__
        err_ev = {
            "stage_id": stage_id,
            "stage_name": STAGE_NAMES.get(stage_id, "Pipeline"),
            "status": "error",
            "summary": f"Error: {err_msg}",
            "detail": {"error": err_msg, "exception_type": exc.__class__.__name__},
            "duration_ms": int((time.perf_counter() - t0) * 1000),
        }
        _upsert_stage(stages, err_ev)
        await asyncio.to_thread(
            db.update_run,
            run_id,
            {"status": "Error", "stages_json": json.dumps(stages)},
        )
        return _format_sse("stage", err_ev), _format_sse("error", err_ev)

    async def _finalize_guardrail(
        status: str,
        guardrail_reason: str,
        skipped_stage_ids: list[int],
        skip_summary: str,
        extra_fields: Optional[dict[str, Any]] = None,
    ) -> list[str]:
        emitted: list[str] = []
        for sid in skipped_stage_ids:
            sev = _make_skipped_stage(sid, skip_summary)
            _upsert_stage(stages, sev)
            emitted.append(_format_sse("stage", sev))

        t7 = time.perf_counter()
        s7 = {
            "stage_id": 7,
            "stage_name": STAGE_NAMES[7],
            "status": "done",
            "summary": f"Saved run '{run_id}' → {status}.",
            "detail": {"status": status, "guardrail_reason": guardrail_reason},
            "duration_ms": int((time.perf_counter() - t7) * 1000),
        }
        _upsert_stage(stages, s7)
        emitted.append(_format_sse("stage", s7))

        fields: dict[str, Any] = {
            "status": status,
            "guardrail_reason": guardrail_reason,
            "stages_json": json.dumps(stages),
        }
        if extra_fields:
            fields.update(extra_fields)
        await asyncio.to_thread(db.update_run, run_id, fields)
        final_run = await asyncio.to_thread(db.get_run, run_id, True)
        emitted.append(_format_sse("complete", {"run": final_run, "replayed": False}))
        return emitted

    try:
        # -------------------------------------------------------------------
        # Stage 1: Ingest & CRM Suppression Gate (Edge Case 1)
        # -------------------------------------------------------------------
        current_stage = 1
        current_t0 = time.perf_counter()
        try:
            await _check_cancelled(cancel_event, request)
            ev = {
                "stage_id": 1,
                "stage_name": STAGE_NAMES[1],
                "status": "running",
                "summary": "Loading run record, Seller Profile, and checking CRM suppression list...",
                "detail": {},
                "duration_ms": 0,
            }
            _upsert_stage(stages, ev)
            yield _format_sse("stage", ev)

            profile = await asyncio.to_thread(db.get_profile, run["seller_profile_id"])
            if not profile:
                profiles = await asyncio.to_thread(db.list_profiles)
                if not profiles:
                    raise RuntimeError("No Seller Profile found in database.")
                profile = profiles[0]

            suppression_hit = await asyncio.to_thread(
                db.check_crm_suppression,
                run.get("company_domain", ""),
                run.get("company_name", ""),
            )

            if suppression_hit:
                reason = suppression_hit.get("reason") or "Suppressed account"
                owner = suppression_hit.get("account_owner") or "Unassigned"
                ev = {
                    "stage_id": 1,
                    "stage_name": STAGE_NAMES[1],
                    "status": "done",
                    "summary": f"Suppressed — {reason} ({owner})",
                    "detail": {
                        "crm_gate": "SUPPRESSED",
                        "api_calls_spent": 0,
                        "suppression_record": suppression_hit,
                    },
                    "duration_ms": int((time.perf_counter() - current_t0) * 1000),
                }
                _upsert_stage(stages, ev)
                yield _format_sse("stage", ev)

                for sse_msg in await _finalize_guardrail(
                    status="Suppressed",
                    guardrail_reason=f"{reason} — {owner}",
                    skipped_stage_ids=[2, 3, 4, 5, 6],
                    skip_summary="Skipped — CRM suppression blocked API spend ($0 / 0 calls).",
                ):
                    yield sse_msg
                return

            ev = {
                "stage_id": 1,
                "stage_name": STAGE_NAMES[1],
                "status": "done",
                "summary": "Clear — no CRM suppression match",
                "detail": {
                    "crm_gate": "Clear — no suppression match",
                    "seller_profile_id": profile.id,
                    "seller_profile_name": profile.name,
                    "prospect": f"{run['prospect_name']} — {run['prospect_title']}",
                    "company": f"{run['company_name']} ({run.get('company_domain') or 'no domain provided'})",
                    "has_pasted_context": bool(run.get("pasted_context")),
                },
                "duration_ms": int((time.perf_counter() - current_t0) * 1000),
            }
            _upsert_stage(stages, ev)
            await asyncio.to_thread(db.update_run, run_id, {"stages_json": json.dumps(stages)})
            yield _format_sse("stage", ev)
        except RunCancelledError:
            msg = await _handle_cancelled(1, current_t0)
            if msg:
                yield msg
            return
        except Exception as exc:
            s_sse, e_sse = await _emit_stage_error(1, current_t0, exc)
            yield s_sse
            yield e_sse
            return

        # -------------------------------------------------------------------
        # Stage 2: Multi-Source Signal Harvest (Tavily)
        # -------------------------------------------------------------------
        current_stage = 2
        current_t0 = time.perf_counter()
        try:
            await _check_cancelled(cancel_event, request)
            ev = {
                "stage_id": 2,
                "stage_name": STAGE_NAMES[2],
                "status": "running",
                "summary": "Running 3 live Tavily searches (jobs/pain, expansion & risk, executive role)...",
                "detail": {},
                "duration_ms": 0,
            }
            _upsert_stage(stages, ev)
            yield _format_sse("stage", ev)

            company = run["company_name"]
            domain = db.normalize_domain_key(run.get("company_domain", ""))
            prospect = run["prospect_name"]
            title = run["prospect_title"]

            if domain:
                query_specs = [
                    (
                        "Jobs & Ops Pain",
                        f'{company} {domain} ("supply chain" OR "3PL" OR "distribution center" OR "ERP" OR "WMS" OR "fulfillment" OR "inventory")',
                        {"search_depth": "advanced", "chunks_per_source": 3, "exclude_domains": EXCLUDED_NOISE_DOMAINS},
                    ),
                    (
                        "Expansion & Risk",
                        f'{company} {domain} warehouse OR "distribution center" OR expansion OR layoffs OR closure',
                        {"search_depth": "basic", "exclude_domains": EXCLUDED_NOISE_DOMAINS},
                    ),
                    (
                        "Executive & Role",
                        f"{prospect} {company} {domain} {title}",
                        {"search_depth": "basic", "exclude_domains": None},
                    ),
                ]
            else:
                query_specs = [
                    (
                        "Jobs & Ops Pain",
                        f'{company} ("supply chain" OR "3PL" OR "distribution center" OR "ERP" OR "WMS" OR "fulfillment" OR "inventory")',
                        {"search_depth": "advanced", "chunks_per_source": 3, "exclude_domains": EXCLUDED_NOISE_DOMAINS},
                    ),
                    (
                        "Expansion & Risk",
                        f'{company} warehouse OR "distribution center" OR expansion OR layoffs OR closure',
                        {"search_depth": "basic", "exclude_domains": EXCLUDED_NOISE_DOMAINS},
                    ),
                    (
                        "Executive & Role",
                        f"{prospect} {company} {title}",
                        {"search_depth": "basic", "exclude_domains": None},
                    ),
                ]

            queries = [(lbl, q_txt) for lbl, q_txt, _opts in query_specs]

            await _check_cancelled(cancel_event, request)
            responses = await _await_with_cancel(
                asyncio.gather(
                    *(
                        asyncio.to_thread(
                            _run_tavily_search_sync,
                            q_text,
                            4,
                            opts["search_depth"],
                            opts["exclude_domains"],
                            opts.get("chunks_per_source"),
                        )
                        for _, q_text, opts in query_specs
                    )
                ),
                cancel_event,
                request,
                STAGE_2_TIMEOUT_SECONDS,
                "Stage 2 (Signal Harvest)",
            )

            source_map: dict[str, dict[str, Any]] = {}
            query_counts: dict[str, int] = {}
            for (label, _q_text), resp in zip(queries, responses):
                results = resp.get("results", []) if isinstance(resp, dict) else []
                query_counts[label] = len(results)
                for item in results:
                    url = (item.get("url") or "").strip()
                    if not url:
                        continue
                    nurl = normalize_url(url)
                    title_txt = (item.get("title") or "").strip()
                    content_txt = (item.get("content") or "").strip()[:MAX_TAVILY_CONTENT_CHARS].strip()
                    pub_raw = item.get("published_date")
                    pub_parsed = parse_date_safe(pub_raw)
                    pub_iso = pub_parsed.isoformat() if pub_parsed else None
                    if nurl in source_map:
                        if len(content_txt) > len(source_map[nurl]["content"]):
                            source_map[nurl]["content"] = content_txt
                            source_map[nurl]["combined_text"] = f"{title_txt} {content_txt}"
                        if not source_map[nurl].get("published_date") and pub_iso:
                            source_map[nurl]["published_date"] = pub_iso
                        continue
                    source_map[nurl] = {
                        "url": url,
                        "domain": extract_domain(url),
                        "title": title_txt,
                        "content": content_txt,
                        "combined_text": f"{title_txt} {content_txt}",
                        "published_date": pub_iso,
                        "query_label": label,
                    }

            pasted = (run.get("pasted_context") or "").strip()
            if pasted:
                manual_url = "user://pasted-context"
                source_map[normalize_url(manual_url)] = {
                    "url": manual_url,
                    "domain": "Manual Input",
                    "title": "User Pasted Context",
                    "content": pasted,
                    "combined_text": f"User Pasted Context {pasted}",
                    "published_date": date.today().isoformat(),
                    "query_label": "Manual Input",
                }

            sources_list = list(source_map.values())
            compact_sources = [
                {
                    "url": s["url"],
                    "domain": s["domain"],
                    "title": s["title"],
                    "published_date": s["published_date"],
                    "query_label": s["query_label"],
                    "content": s["content"],
                }
                for s in sources_list
            ]

            ev = {
                "stage_id": 2,
                "stage_name": STAGE_NAMES[2],
                "status": "done",
                "summary": f"Collected {len(sources_list)} unique sources across 3 Tavily queries (trimmed to ≤{MAX_TAVILY_CONTENT_CHARS} chars each)"
                + (" + manual context." if pasted else "."),
                "detail": {
                    "anchored_domain": domain or None,
                    "queries": [{"label": lbl, "query": q, "results": query_counts[lbl]} for lbl, q in queries],
                    "deduplicated_count": len(sources_list),
                    "max_content_chars": MAX_TAVILY_CONTENT_CHARS,
                    "sources": compact_sources,
                },
                "duration_ms": int((time.perf_counter() - current_t0) * 1000),
            }
            _upsert_stage(stages, ev)
            await asyncio.to_thread(db.update_run, run_id, {"stages_json": json.dumps(stages)})
            yield _format_sse("stage", ev)
        except RunCancelledError:
            msg = await _handle_cancelled(2, current_t0)
            if msg:
                yield msg
            return
        except Exception as exc:
            s_sse, e_sse = await _emit_stage_error(2, current_t0, exc)
            yield s_sse
            yield e_sse
            return

        # -------------------------------------------------------------------
        # Stage 3: Structured Signal Extraction & Disambiguation (Edge Case 2)
        # -------------------------------------------------------------------
        current_stage = 3
        current_t0 = time.perf_counter()
        try:
            await _check_cancelled(cancel_event, request)
            extract_model = config.GEMINI_EXTRACT_MODEL
            extract_thinking = _resolve_extract_thinking_level(extract_model)
            ev = {
                "stage_id": 3,
                "stage_name": STAGE_NAMES[3],
                "status": "running",
                "summary": "Extracting verified signals, checking role fit & disambiguating entity...",
                "detail": {
                    "model_used": extract_model,
                    "thinking_level": extract_thinking,
                },
                "duration_ms": 0,
            }
            _upsert_stage(stages, ev)
            yield _format_sse("stage", ev)

            await _check_cancelled(cancel_event, request)
            extraction_prompt = _build_extraction_prompt(run, profile, sources_list)
            extracted: ExtractedSignalsResponse = await _await_with_cancel(
                asyncio.to_thread(
                    _call_gemini_structured_sync,
                    extraction_prompt,
                    ExtractedSignalsResponse,
                    extract_model,
                    extract_thinking,
                ),
                cancel_event,
                request,
                STAGE_3_TIMEOUT_SECONDS,
                "Stage 3 (Signal Extraction)",
            )
            await _check_cancelled(cancel_event, request)

            disambiguation = extracted.entity_disambiguation.model_dump()
            identity = _verify_identity(
                extracted.identity_verification.model_dump(), source_map, run["prospect_name"]
            )
            raw_signals = [s.model_dump() for s in extracted.signals]
            verified_signals, rejected_signals = _verify_signals(raw_signals, source_map)

            normalized_domain = db.normalize_domain_key(run.get("company_domain", ""))
            is_ambiguous = disambiguation.get("status") == "ambiguous"
            if normalized_domain and is_ambiguous:
                disambiguation["status"] = "clear"
                disambiguation["candidates"] = []
                disambiguation["reason"] = (
                    f"Domain anchored to {normalized_domain}; disambiguation bypassed to prevent looping."
                )
                is_ambiguous = False

            ev = {
                "stage_id": 3,
                "stage_name": STAGE_NAMES[3],
                "status": "done",
                "summary": (
                    f"Entity: {disambiguation.get('status', 'clear')} · "
                    f"Role: {identity['person_role_status']} · Fit: {identity['company_fit_status']} · "
                    f"{len(verified_signals)} verified, {len(rejected_signals)} rejected."
                ),
                "detail": {
                    "model_used": extract_model,
                    "thinking_level": extract_thinking,
                    "entity_disambiguation": disambiguation,
                    "identity_verification": identity,
                    "extracted_count": len(raw_signals),
                    "verified_count": len(verified_signals),
                    "rejected_signals": rejected_signals,
                },
                "duration_ms": int((time.perf_counter() - current_t0) * 1000),
            }
            _upsert_stage(stages, ev)
            await asyncio.to_thread(
                db.update_run,
                run_id,
                {
                    "stages_json": json.dumps(stages),
                    "identity_json": json.dumps(identity),
                    "disambiguation_json": json.dumps(disambiguation),
                },
            )
            yield _format_sse("stage", ev)

            if not normalized_domain and is_ambiguous:
                reason = disambiguation.get("reason") or "Multiple distinct companies match this name."
                for sse_msg in await _finalize_guardrail(
                    status="Disambiguation Required",
                    guardrail_reason=reason,
                    skipped_stage_ids=[4, 5, 6],
                    skip_summary="Skipped — select a target company candidate to re-run.",
                    extra_fields={
                        "identity_json": json.dumps(identity),
                        "disambiguation_json": json.dumps(disambiguation),
                    },
                ):
                    yield sse_msg
                return
        except RunCancelledError:
            msg = await _handle_cancelled(3, current_t0)
            if msg:
                yield msg
            return
        except Exception as exc:
            s_sse, e_sse = await _emit_stage_error(3, current_t0, exc)
            yield s_sse
            yield e_sse
            return

        # -------------------------------------------------------------------
        # Stage 4: Deterministic Scoring & Policy Gate (Edge Cases 3 & 4)
        # -------------------------------------------------------------------
        current_stage = 4
        current_t0 = time.perf_counter()
        try:
            await _check_cancelled(cancel_event, request)
            ev = {
                "stage_id": 4,
                "stage_name": STAGE_NAMES[4],
                "status": "running",
                "summary": "Scoring verified signals and evaluating Sensitivity & Low-Signal gates...",
                "detail": {},
                "duration_ms": 0,
            }
            _upsert_stage(stages, ev)
            yield _format_sse("stage", ev)

            scored_signals = score_and_rank_signals(verified_signals, run_id=run_id)

            # Deterministic recency gate on tier_4_red_flag: downgrade stale/historical red flags
            downgraded_red_flags: list[dict[str, Any]] = []
            adjusted_dicts: list[dict[str, Any]] = []
            any_downgraded = False
            for sig in scored_signals:
                d = sig.model_dump()
                if d["signal_tier"] == "tier_4_red_flag":
                    is_stale, stale_reason = is_historical_red_flag(d)
                    if is_stale:
                        any_downgraded = True
                        downgraded_red_flags.append(
                            {
                                "headline": d["headline"],
                                "published_date": d.get("published_date"),
                                "reason": stale_reason,
                            }
                        )
                        d["signal_tier"] = "tier_3_fluff"
                        d["relevance_reason"] = (
                            f"{d['relevance_reason']} [Downgraded from Red Flag: historical — {stale_reason}.]"
                        ).strip()
                adjusted_dicts.append(d)

            if any_downgraded:
                scored_signals = score_and_rank_signals(adjusted_dicts, run_id=run_id)

            await asyncio.to_thread(db.replace_signals_for_run, run_id, scored_signals)

            red_flags = [s for s in scored_signals if s.signal_tier == "tier_4_red_flag"]
            actionable_signals = [
                s for s in scored_signals if s.signal_tier in ("tier_1_pain", "tier_2_catalyst")
            ]
            identity_ok = identity.get("person_role_status") == "verified"
            top_score = actionable_signals[0].total_score if actionable_signals else (scored_signals[0].total_score if scored_signals else 0)

            # Edge Case 3: Sensitivity Hold / Tier 4 Red Flags
            if red_flags:
                top_flag = red_flags[0]
                hold_reason = f"Verified red-flag event detected: {top_flag.headline}"
                ev = {
                    "stage_id": 4,
                    "stage_name": STAGE_NAMES[4],
                    "status": "done",
                    "summary": f"Sensitivity Hold triggered — {top_flag.headline}",
                    "detail": {
                        "policy_gate": "SENSITIVITY_HOLD",
                        "red_flag_count": len(red_flags),
                        "red_flag_signal_id": top_flag.id,
                        "top_score": top_score,
                        "total_scored": len(scored_signals),
                        "ranking": [
                            {
                                "rank": s.rank_order,
                                "headline": s.headline,
                                "tier": s.signal_tier,
                                "total_score": s.total_score,
                            }
                            for s in scored_signals
                        ],
                    },
                    "duration_ms": int((time.perf_counter() - current_t0) * 1000),
                }
                _upsert_stage(stages, ev)
                yield _format_sse("stage", ev)

                for sse_msg in await _finalize_guardrail(
                    status="Sensitivity Hold",
                    guardrail_reason=hold_reason,
                    skipped_stage_ids=[5, 6],
                    skip_summary="Skipped — Sensitivity Hold paused draft generation pending human review.",
                    extra_fields={
                        "top_score": top_score,
                        "winning_signal_id": top_flag.id,
                    },
                ):
                    yield sse_msg
                return

            # Edge Case 4: Low-Signal / Unverified Identity Fallback
            needs_human_reasons: list[str] = []
            if not identity_ok:
                needs_human_reasons.append("Prospect's current role could not be verified from retrieved sources.")
            if not actionable_signals:
                needs_human_reasons.append("No verified Tier 1 (Pain) or Tier 2 (Catalyst) signal survived verification.")

            if needs_human_reasons:
                reason_str = " ".join(needs_human_reasons)
                ev = {
                    "stage_id": 4,
                    "stage_name": STAGE_NAMES[4],
                    "status": "done",
                    "summary": f"Gate triggered → Needs Human Input ({reason_str})",
                    "detail": {
                        "policy_gate": "NEEDS_HUMAN_INPUT",
                        "gate_passed": False,
                        "gate_reasons": needs_human_reasons,
                        "total_scored": len(scored_signals),
                        "actionable_tier1_tier2": len(actionable_signals),
                        "top_score": top_score,
                        "ranking": [
                            {
                                "rank": s.rank_order,
                                "headline": s.headline,
                                "tier": s.signal_tier,
                                "total_score": s.total_score,
                            }
                            for s in scored_signals
                        ],
                    },
                    "duration_ms": int((time.perf_counter() - current_t0) * 1000),
                }
                _upsert_stage(stages, ev)
                yield _format_sse("stage", ev)

                for sse_msg in await _finalize_guardrail(
                    status="Needs Human Input",
                    guardrail_reason=reason_str,
                    skipped_stage_ids=[5, 6],
                    skip_summary="Skipped — insufficient verified signals or unverified identity.",
                    extra_fields={
                        "top_score": top_score,
                        "winning_signal_id": None,
                    },
                ):
                    yield sse_msg
                return

            winning_signal = actionable_signals[0]
            top_score = winning_signal.total_score
            ev = {
                "stage_id": 4,
                "stage_name": STAGE_NAMES[4],
                "status": "done",
                "summary": f"Policy Gate PASSED · Top hook: #{winning_signal.rank_order} ({winning_signal.total_score}/100) — {winning_signal.headline}",
                "detail": {
                    "policy_gate": "PASS",
                    "gate_passed": True,
                    "downgraded_historical_red_flags": downgraded_red_flags,
                    "total_scored": len(scored_signals),
                    "actionable_tier1_tier2": len(actionable_signals),
                    "top_score": top_score,
                    "winning_signal_id": winning_signal.id,
                    "ranking": [
                        {
                            "rank": s.rank_order,
                            "headline": s.headline,
                            "tier": s.signal_tier,
                            "total_score": s.total_score,
                        }
                        for s in scored_signals
                    ],
                },
                "duration_ms": int((time.perf_counter() - current_t0) * 1000),
            }
            _upsert_stage(stages, ev)
            await asyncio.to_thread(
                db.update_run,
                run_id,
                {
                    "stages_json": json.dumps(stages),
                    "top_score": top_score,
                    "winning_signal_id": winning_signal.id,
                },
            )
            yield _format_sse("stage", ev)
        except RunCancelledError:
            msg = await _handle_cancelled(4, current_t0)
            if msg:
                yield msg
            return
        except Exception as exc:
            s_sse, e_sse = await _emit_stage_error(4, current_t0, exc)
            yield s_sse
            yield e_sse
            return

        # -------------------------------------------------------------------
        # Stage 5 (Draft Generation) & Stage 6 (QA Critic + Max 1 Rewrite)
        # -------------------------------------------------------------------
        current_stage = 5
        current_t0 = time.perf_counter()
        draft_model = config.GEMINI_DRAFT_MODEL
        draft_thinking = "low"
        try:
            ev5_run = {
                "stage_id": 5,
                "stage_name": STAGE_NAMES[5],
                "status": "running",
                "summary": "Generating grounded draft from winning signal...",
                "detail": {"model_used": draft_model, "thinking_level": draft_thinking},
                "duration_ms": 0,
            }
            _upsert_stage(stages, ev5_run)
            yield _format_sse("stage", ev5_run)

            await _check_cancelled(cancel_event, request)
            source_text_by_url = {k: v["combined_text"] for k, v in source_map.items()}
            (
                subject,
                body,
                verified_claims,
                _rejected_claims,
                qa_report,
                stage5_detail,
                stage6_detail,
            ) = await _run_draft_and_qa_critic(
                run,
                profile,
                winning_signal.model_dump(),
                source_text_by_url,
                cancel_event=cancel_event,
                request=request,
            )
            await _check_cancelled(cancel_event, request)

            s5_ms = stage5_detail.pop("duration_ms", 0)
            s6_ms = stage6_detail.pop("duration_ms", 0)

            ev5_done = {
                "stage_id": 5,
                "stage_name": STAGE_NAMES[5],
                "status": "done",
                "summary": (
                    f"Draft generated ({stage5_detail['word_count']} words) · "
                    f"{stage5_detail['verified_claims_count']} verified claim(s)."
                ),
                "detail": stage5_detail,
                "duration_ms": s5_ms,
            }
            _upsert_stage(stages, ev5_done)
            yield _format_sse("stage", ev5_done)

            current_stage = 6
            qa_label = "PASS" if qa_report["passed"] else "WARN"
            rw_label = "1 auto-rewrite" if qa_report["retry_count"] else "0 rewrites"
            ev6_done = {
                "stage_id": 6,
                "stage_name": STAGE_NAMES[6],
                "status": "done",
                "summary": f"QA Critic: {qa_label} ({rw_label}) — {sum(1 for c in qa_report['checks'] if c['passed'])}/{len(qa_report['checks'])} checks passed.",
                "detail": stage6_detail,
                "duration_ms": s6_ms,
            }
            _upsert_stage(stages, ev6_done)
            await asyncio.to_thread(
                db.update_run,
                run_id,
                {
                    "stages_json": json.dumps(stages),
                    "subject": subject,
                    "body": body,
                    "claims_json": json.dumps(verified_claims),
                    "qa_report_json": json.dumps(qa_report),
                },
            )
            yield _format_sse("stage", ev6_done)
        except RunCancelledError:
            msg = await _handle_cancelled(current_stage, current_t0)
            if msg:
                yield msg
            return
        except Exception as exc:
            s_sse, e_sse = await _emit_stage_error(current_stage, current_t0, exc)
            yield s_sse
            yield e_sse
            return

        # -------------------------------------------------------------------
        # Stage 7: Save & Queue for Human Review
        # -------------------------------------------------------------------
        current_stage = 7
        current_t0 = time.perf_counter()
        try:
            await _check_cancelled(cancel_event, request)
            ev7 = {
                "stage_id": 7,
                "stage_name": STAGE_NAMES[7],
                "status": "done",
                "summary": f"Saved run '{run_id}' → Ready for Review.",
                "detail": {
                    "status": "Ready for Review",
                    "top_score": top_score,
                    "winning_signal_id": winning_signal.id,
                    "verified_claims": len(verified_claims),
                    "qa_passed": qa_report["passed"],
                },
                "duration_ms": int((time.perf_counter() - current_t0) * 1000),
            }
            _upsert_stage(stages, ev7)
            await asyncio.to_thread(
                db.update_run,
                run_id,
                {
                    "status": "Ready for Review",
                    "guardrail_reason": None,
                    "top_score": top_score,
                    "winning_signal_id": winning_signal.id,
                    "subject": subject,
                    "body": body,
                    "claims_json": json.dumps(verified_claims),
                    "qa_report_json": json.dumps(qa_report),
                    "stages_json": json.dumps(stages),
                    "identity_json": json.dumps(identity),
                },
            )
            yield _format_sse("stage", ev7)

            final_run = await asyncio.to_thread(db.get_run, run_id, True)
            yield _format_sse("complete", {"run": final_run, "replayed": False})
        except RunCancelledError:
            msg = await _handle_cancelled(7, current_t0)
            if msg:
                yield msg
            return
        except Exception as exc:
            s_sse, e_sse = await _emit_stage_error(7, current_t0, exc)
            yield s_sse
            yield e_sse
            return

    except RunCancelledError:
        msg = await _handle_cancelled(current_stage, current_t0)
        if msg:
            yield msg
    except Exception as exc:
        s_sse, e_sse = await _emit_stage_error(current_stage, current_t0, exc)
        yield s_sse
        yield e_sse
    finally:
        async with _ACTIVE_LOCK:
            _ACTIVE_RUNS.pop(run_id, None)


# ---------------------------------------------------------------------------
# Swap Hook Helper (Stage 5 Draft + Stage 6 QA Critic)
# ---------------------------------------------------------------------------


async def regenerate_draft_for_signal(run_id: str, signal_id: str) -> dict[str, Any]:
    """Re-run Stage 5 (Draft) + Stage 6 (QA Critic) using a chosen signal."""
    run = await asyncio.to_thread(db.get_run, run_id, True)
    if not run:
        raise KeyError(f"Run '{run_id}' not found.")

    signal = await asyncio.to_thread(db.get_signal, run_id, signal_id)
    if not signal:
        raise KeyError(f"Signal '{signal_id}' not found for run '{run_id}'.")

    profile = await asyncio.to_thread(db.get_profile, run["seller_profile_id"])
    if not profile:
        profiles = await asyncio.to_thread(db.list_profiles)
        if not profiles:
            raise RuntimeError("No Seller Profile found.")
        profile = profiles[0]

    stages: list[dict[str, Any]] = list(run.get("stages") or [])
    source_text_by_url = _extract_source_texts_from_stages(stages)

    (
        subject,
        body,
        verified_claims,
        _rejected_claims,
        qa_report,
        stage5_detail,
        stage6_detail,
    ) = await _run_draft_and_qa_critic(run, profile, signal, source_text_by_url)

    s5_ms = stage5_detail.pop("duration_ms", 0)
    s6_ms = stage6_detail.pop("duration_ms", 0)
    stage5_detail["swapped_hook"] = True

    _upsert_stage(
        stages,
        {
            "stage_id": 5,
            "stage_name": STAGE_NAMES[5],
            "status": "done",
            "summary": (
                f"Swapped hook to #{signal['rank_order']} ({stage5_detail['word_count']} words) · "
                f"{stage5_detail['verified_claims_count']} verified claim(s)."
            ),
            "detail": stage5_detail,
            "duration_ms": s5_ms,
        },
    )
    qa_label = "PASS" if qa_report["passed"] else "WARN"
    rw_label = "1 auto-rewrite" if qa_report["retry_count"] else "0 rewrites"
    _upsert_stage(
        stages,
        {
            "stage_id": 6,
            "stage_name": STAGE_NAMES[6],
            "status": "done",
            "summary": f"QA Critic: {qa_label} ({rw_label}) — {sum(1 for c in qa_report['checks'] if c['passed'])}/{len(qa_report['checks'])} checks passed.",
            "detail": stage6_detail,
            "duration_ms": s6_ms,
        },
    )

    await asyncio.to_thread(
        db.update_run,
        run_id,
        {
            "winning_signal_id": signal["id"],
            "top_score": signal["total_score"],
            "subject": subject,
            "body": body,
            "claims_json": json.dumps(verified_claims),
            "qa_report_json": json.dumps(qa_report),
            "stages_json": json.dumps(stages),
            "status": "Ready for Review",
            "human_action": None,
        },
    )
    updated = await asyncio.to_thread(db.get_run, run_id, True)
    assert updated is not None
    return updated


# ---------------------------------------------------------------------------
# Sensitivity Hold Override Helper
# ---------------------------------------------------------------------------


async def override_sensitivity_hold(run_id: str) -> dict[str, Any]:
    """Log 'Sensitivity Hold Overridden' and run Stage 5 + Stage 6 on top non-red-flag Tier 1/2 signal."""
    run = await asyncio.to_thread(db.get_run, run_id, True)
    if not run:
        raise KeyError(f"Run '{run_id}' not found.")

    signals = run.get("signals") or []
    candidates = [
        s for s in signals if s.get("signal_tier") in ("tier_1_pain", "tier_2_catalyst")
    ]
    if not candidates:
        raise ValueError(
            "No verified Tier 1 (Pain) or Tier 2 (Catalyst) signal exists to draft from after overriding the hold."
        )

    winning_signal = candidates[0]
    profile = await asyncio.to_thread(db.get_profile, run["seller_profile_id"])
    if not profile:
        profiles = await asyncio.to_thread(db.list_profiles)
        if not profiles:
            raise RuntimeError("No Seller Profile found.")
        profile = profiles[0]

    stages: list[dict[str, Any]] = list(run.get("stages") or [])
    source_text_by_url = _extract_source_texts_from_stages(stages)

    (
        subject,
        body,
        verified_claims,
        _rejected_claims,
        qa_report,
        stage5_detail,
        stage6_detail,
    ) = await _run_draft_and_qa_critic(run, profile, winning_signal, source_text_by_url)

    s5_ms = stage5_detail.pop("duration_ms", 0)
    s6_ms = stage6_detail.pop("duration_ms", 0)
    stage5_detail["override_hold"] = True

    _upsert_stage(
        stages,
        {
            "stage_id": 5,
            "stage_name": STAGE_NAMES[5],
            "status": "done",
            "summary": (
                f"Hold overridden → drafted from #{winning_signal['rank_order']} "
                f"({stage5_detail['word_count']} words)."
            ),
            "detail": stage5_detail,
            "duration_ms": s5_ms,
        },
    )
    qa_label = "PASS" if qa_report["passed"] else "WARN"
    rw_label = "1 auto-rewrite" if qa_report["retry_count"] else "0 rewrites"
    _upsert_stage(
        stages,
        {
            "stage_id": 6,
            "stage_name": STAGE_NAMES[6],
            "status": "done",
            "summary": f"QA Critic: {qa_label} ({rw_label}) — {sum(1 for c in qa_report['checks'] if c['passed'])}/{len(qa_report['checks'])} checks passed.",
            "detail": stage6_detail,
            "duration_ms": s6_ms,
        },
    )
    _upsert_stage(
        stages,
        {
            "stage_id": 7,
            "stage_name": STAGE_NAMES[7],
            "status": "done",
            "summary": f"Sensitivity Hold Overridden → Ready for Review.",
            "detail": {"human_action": "Sensitivity Hold Overridden", "status": "Ready for Review"},
            "duration_ms": 0,
        },
    )

    await asyncio.to_thread(
        db.update_run,
        run_id,
        {
            "status": "Ready for Review",
            "human_action": "Sensitivity Hold Overridden",
            "winning_signal_id": winning_signal["id"],
            "top_score": winning_signal["total_score"],
            "subject": subject,
            "body": body,
            "claims_json": json.dumps(verified_claims),
            "qa_report_json": json.dumps(qa_report),
            "stages_json": json.dumps(stages),
        },
    )
    updated = await asyncio.to_thread(db.get_run, run_id, True)
    assert updated is not None
    return updated
