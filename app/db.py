"""SQLite persistence layer, schema initialization, LaneWatch & CRM suppression seeding, and CRUD helpers."""

from __future__ import annotations

import json
import os
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

from app.config import DB_PATH, DB_PATH_SOURCE
from app.models import ScoredSignal, SellerProfile, SellerProfileUpdate


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def normalize_domain_key(raw: str) -> str:
    """Strip protocol, www., path, query, fragment, whitespace, and lowercase."""
    text = (raw or "").strip().lower()
    if not text:
        return ""
    if "://" in text:
        parsed = urlparse(text)
        host = parsed.netloc
    else:
        parsed = urlparse(f"https://{text}")
        host = parsed.netloc or text.split("/")[0]
    host = host.split("@")[-1].split(":")[0].strip().lower()
    return host.removeprefix("www.").strip(".")


def normalize_company_key(raw: str) -> str:
    """Normalize company name for exact suppression matching."""
    return " ".join((raw or "").strip().lower().split())


def _connect(db_path: Optional[str] = None) -> sqlite3.Connection:
    target = os.path.abspath(str(db_path or DB_PATH))
    parent_dir = os.path.dirname(target)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    conn = sqlite3.connect(target, timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def init_db(db_path: Optional[str] = None) -> None:
    """Create/migrate SQLite tables and seed LaneWatch + CRM suppression records idempotently."""
    resolved_path = os.path.abspath(str(db_path or DB_PATH))
    source_label = "explicit_arg" if db_path else DB_PATH_SOURCE
    parent_dir = os.path.dirname(resolved_path)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    conn = _connect(resolved_path)
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS seller_profiles (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                product_name TEXT NOT NULL,
                product_summary TEXT NOT NULL,
                target_personas_json TEXT NOT NULL,
                fallback_personas_json TEXT NOT NULL DEFAULT '[]',
                company_fit TEXT NOT NULL,
                tier1_keywords_json TEXT NOT NULL,
                tier2_keywords_json TEXT NOT NULL,
                value_prop TEXT NOT NULL,
                is_default INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runs (
                id TEXT PRIMARY KEY,
                created_at TEXT NOT NULL,
                prospect_name TEXT NOT NULL,
                prospect_title TEXT NOT NULL,
                company_name TEXT NOT NULL,
                company_domain TEXT NOT NULL,
                pasted_context TEXT NOT NULL DEFAULT '',
                seller_profile_id TEXT NOT NULL,
                status TEXT NOT NULL,
                top_score INTEGER NOT NULL DEFAULT 0,
                winning_signal_id TEXT,
                subject TEXT NOT NULL DEFAULT '',
                body TEXT NOT NULL DEFAULT '',
                claims_json TEXT NOT NULL DEFAULT '[]',
                stages_json TEXT NOT NULL DEFAULT '[]',
                identity_json TEXT NOT NULL DEFAULT '{}',
                guardrail_reason TEXT,
                disambiguation_json TEXT NOT NULL DEFAULT '{}',
                qa_report_json TEXT NOT NULL DEFAULT '{}',
                human_action TEXT,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS signals (
                id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                headline TEXT NOT NULL,
                source_url TEXT NOT NULL,
                source_domain TEXT NOT NULL,
                published_date TEXT,
                quoted_snippet TEXT NOT NULL,
                signal_tier TEXT NOT NULL,
                specificity_level TEXT NOT NULL,
                source_trust TEXT NOT NULL,
                relevance_reason TEXT NOT NULL,
                score_relevance INTEGER NOT NULL,
                score_specificity INTEGER NOT NULL,
                score_recency INTEGER NOT NULL,
                score_trust INTEGER NOT NULL,
                total_score INTEGER NOT NULL,
                rank_order INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS crm_suppression (
                id TEXT PRIMARY KEY,
                domain TEXT,
                company_name TEXT,
                reason TEXT,
                account_owner TEXT
            );
            """
        )

        # Safe column migrations for pre-existing Milestone 1 DB files
        _ensure_column(conn, "seller_profiles", "fallback_personas_json", "TEXT NOT NULL DEFAULT '[]'")
        _ensure_column(conn, "runs", "identity_json", "TEXT NOT NULL DEFAULT '{}'")
        _ensure_column(conn, "runs", "guardrail_reason", "TEXT")
        _ensure_column(conn, "runs", "disambiguation_json", "TEXT NOT NULL DEFAULT '{}'")
        _ensure_column(conn, "runs", "qa_report_json", "TEXT NOT NULL DEFAULT '{}'")

        # Seed default fictional LaneWatch preset if not already present
        now = utc_now_iso()
        conn.execute(
            """
            INSERT OR IGNORE INTO seller_profiles (
                id, name, product_name, product_summary,
                target_personas_json, fallback_personas_json, company_fit,
                tier1_keywords_json, tier2_keywords_json, value_prop,
                is_default, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "lanewatch-default",
                "LaneWatch (Supply Chain Tracking — Fictional Default Preset)",
                "LaneWatch",
                (
                    "Shipment visibility and exception-alert SaaS for freight, port delays, "
                    "and multi-warehouse inventory. Sits on top of existing ERP/WMS tools to "
                    "prevent stockouts and retail OTIF penalties."
                ),
                json.dumps(
                    [
                        "VP of Supply Chain",
                        "Director of Logistics",
                        "Head of Operations",
                        "Director of Fulfillment",
                    ]
                ),
                json.dumps(["Senior Demand Planner", "Distribution Manager"]),
                (
                    "Mid-market CPG, D2C, wholesale, specialty retail, or light manufacturing "
                    "brands (100–2,500 employees) using 3PLs, cross-border imports, or multiple "
                    "distribution centers."
                ),
                json.dumps(
                    [
                        "manual tracking",
                        "spreadsheet",
                        "3PL reconciliation",
                        "WMS migration",
                        "detention",
                        "demurrage",
                        "Logistics Coordinator",
                        "Supply Chain Analyst",
                        "freight exceptions",
                    ]
                ),
                json.dumps(
                    [
                        "new distribution center",
                        "warehouse opening",
                        "retail expansion",
                        "Target",
                        "Walmart",
                        "OTIF",
                        "Series B",
                        "Series C",
                        "new VP Supply Chain",
                        "international shipping",
                    ]
                ),
                (
                    "Spots late inbound shipments and retail penalty risks early without "
                    "ripping out existing ERP/WMS tools."
                ),
                1,
                now,
            ),
        )

        # Keep default preset employee range aligned for existing SQLite databases
        conn.execute(
            """
            UPDATE seller_profiles
            SET company_fit = REPLACE(REPLACE(company_fit, '100–1,000', '100–2,500'), '100-1,000', '100–2,500')
            WHERE id = 'lanewatch-default'
              AND (company_fit LIKE '%100–1,000%' OR company_fit LIKE '%100-1,000%')
            """
        )

        # Seed 4 realistic CRM suppression records idempotently
        seeded_suppressions = [
            (
                "supp-chewy",
                "chewy.com",
                "Chewy",
                "Existing Customer — Active Enterprise Plan",
                "Account Owner: Priya Nair",
            ),
            (
                "supp-flexport",
                "flexport.com",
                "Flexport",
                "Partner / Competitor Overlap — Do Not Prospect",
                "Account Owner: Partnerships Team",
            ),
            (
                "supp-patagonia",
                "patagonia.com",
                "Patagonia",
                "Open Opportunity (Stage 3) — Active Deal",
                "Account Owner: Marcus Vance",
            ),
            (
                "supp-gymshark",
                "gymshark.com",
                "Gymshark",
                "Opted Out / Do Not Contact",
                "Account Owner: Compliance",
            ),
        ]
        conn.executemany(
            """
            INSERT OR IGNORE INTO crm_suppression (id, domain, company_name, reason, account_owner)
            VALUES (?, ?, ?, ?, ?)
            """,
            seeded_suppressions,
        )

        conn.commit()
        run_count = conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        print(
            f"[DB] SQLite ready at {resolved_path} (source={source_label}, existing_runs={run_count})",
            flush=True,
        )
    finally:
        conn.close()


def _ensure_column(conn: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    cols = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    if column not in cols:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def _row_to_profile(row: sqlite3.Row) -> SellerProfile:
    return SellerProfile(
        id=row["id"],
        name=row["name"],
        product_name=row["product_name"],
        product_summary=row["product_summary"],
        target_personas=json.loads(row["target_personas_json"] or "[]"),
        fallback_personas=json.loads(row["fallback_personas_json"] or "[]"),
        company_fit=row["company_fit"],
        tier1_keywords=json.loads(row["tier1_keywords_json"] or "[]"),
        tier2_keywords=json.loads(row["tier2_keywords_json"] or "[]"),
        value_prop=row["value_prop"],
        is_default=bool(row["is_default"]),
        updated_at=row["updated_at"],
    )


def list_profiles(db_path: Optional[str] = None) -> list[SellerProfile]:
    conn = _connect(db_path)
    try:
        rows = conn.execute(
            "SELECT * FROM seller_profiles ORDER BY is_default DESC, name ASC"
        ).fetchall()
        return [_row_to_profile(r) for r in rows]
    finally:
        conn.close()


def get_profile(profile_id: str, db_path: Optional[str] = None) -> Optional[SellerProfile]:
    conn = _connect(db_path)
    try:
        row = conn.execute(
            "SELECT * FROM seller_profiles WHERE id = ?", (profile_id,)
        ).fetchone()
        return _row_to_profile(row) if row else None
    finally:
        conn.close()


def update_profile(
    profile_id: str, payload: SellerProfileUpdate, db_path: Optional[str] = None
) -> Optional[SellerProfile]:
    conn = _connect(db_path)
    try:
        now = utc_now_iso()
        cur = conn.execute(
            """
            UPDATE seller_profiles
            SET name = ?, product_name = ?, product_summary = ?,
                target_personas_json = ?, fallback_personas_json = ?,
                company_fit = ?, tier1_keywords_json = ?, tier2_keywords_json = ?,
                value_prop = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                payload.name.strip(),
                payload.product_name.strip(),
                payload.product_summary.strip(),
                json.dumps([p.strip() for p in payload.target_personas if p.strip()]),
                json.dumps([p.strip() for p in payload.fallback_personas if p.strip()]),
                payload.company_fit.strip(),
                json.dumps([k.strip() for k in payload.tier1_keywords if k.strip()]),
                json.dumps([k.strip() for k in payload.tier2_keywords if k.strip()]),
                payload.value_prop.strip(),
                now,
                profile_id,
            ),
        )
        conn.commit()
        if cur.rowcount == 0:
            return None
        row = conn.execute(
            "SELECT * FROM seller_profiles WHERE id = ?", (profile_id,)
        ).fetchone()
        return _row_to_profile(row) if row else None
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# CRM Suppression CRUD
# ---------------------------------------------------------------------------


def list_suppressions(db_path: Optional[str] = None) -> list[dict[str, Any]]:
    conn = _connect(db_path)
    try:
        rows = conn.execute(
            "SELECT id, domain, company_name, reason, account_owner FROM crm_suppression ORDER BY LOWER(company_name) ASC"
        ).fetchall()
        return [
            {
                "id": r["id"],
                "domain": r["domain"] or "",
                "company_name": r["company_name"] or "",
                "reason": r["reason"] or "",
                "account_owner": r["account_owner"] or "",
            }
            for r in rows
        ]
    finally:
        conn.close()


def add_suppression(
    domain: str,
    company_name: str,
    reason: str,
    account_owner: str = "Unassigned",
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    norm_dom = normalize_domain_key(domain)
    clean_name = company_name.strip()
    clean_reason = reason.strip()
    clean_owner = (account_owner or "Unassigned").strip()
    supp_id = f"supp-{uuid.uuid4().hex[:8]}"
    conn = _connect(db_path)
    try:
        conn.execute(
            """
            INSERT INTO crm_suppression (id, domain, company_name, reason, account_owner)
            VALUES (?, ?, ?, ?, ?)
            """,
            (supp_id, norm_dom, clean_name, clean_reason, clean_owner),
        )
        conn.commit()
        return {
            "id": supp_id,
            "domain": norm_dom,
            "company_name": clean_name,
            "reason": clean_reason,
            "account_owner": clean_owner,
        }
    finally:
        conn.close()


def delete_suppression(suppression_id: str, db_path: Optional[str] = None) -> bool:
    conn = _connect(db_path)
    try:
        cur = conn.execute("DELETE FROM crm_suppression WHERE id = ?", (suppression_id,))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def check_crm_suppression(
    company_domain: str = "",
    company_name: str = "",
    db_path: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    """Match normalized domain OR exact normalized company name against crm_suppression."""
    norm_dom = normalize_domain_key(company_domain)
    norm_name = normalize_company_key(company_name)
    conn = _connect(db_path)
    try:
        rows = conn.execute(
            "SELECT id, domain, company_name, reason, account_owner FROM crm_suppression"
        ).fetchall()
        for r in rows:
            row_dom = normalize_domain_key(r["domain"] or "")
            row_name = normalize_company_key(r["company_name"] or "")
            if norm_dom and row_dom and norm_dom == row_dom:
                return dict(r)
            if norm_name and row_name and norm_name == row_name:
                return dict(r)
        return None
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Runs & Signals CRUD
# ---------------------------------------------------------------------------


def create_run(
    prospect_name: str,
    prospect_title: str,
    company_name: str,
    company_domain: str = "",
    pasted_context: str = "",
    seller_profile_id: str = "lanewatch-default",
    db_path: Optional[str] = None,
) -> str:
    run_id = uuid.uuid4().hex[:12]
    now = utc_now_iso()
    conn = _connect(db_path)
    try:
        conn.execute(
            """
            INSERT INTO runs (
                id, created_at, prospect_name, prospect_title,
                company_name, company_domain, pasted_context,
                seller_profile_id, status, top_score,
                winning_signal_id, subject, body,
                claims_json, stages_json, identity_json,
                guardrail_reason, disambiguation_json, qa_report_json,
                human_action, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                now,
                prospect_name.strip(),
                prospect_title.strip(),
                company_name.strip(),
                normalize_domain_key(company_domain),
                pasted_context.strip(),
                seller_profile_id,
                "Running",
                0,
                None,
                "",
                "",
                "[]",
                "[]",
                "{}",
                None,
                "{}",
                "{}",
                None,
                now,
            ),
        )
        conn.commit()
        return run_id
    finally:
        conn.close()


def update_run(run_id: str, fields: dict[str, Any], db_path: Optional[str] = None) -> None:
    if not fields:
        return
    allowed = {
        "status",
        "top_score",
        "winning_signal_id",
        "subject",
        "body",
        "claims_json",
        "stages_json",
        "identity_json",
        "guardrail_reason",
        "disambiguation_json",
        "qa_report_json",
        "human_action",
    }
    updates = {k: v for k, v in fields.items() if k in allowed}
    updates["updated_at"] = utc_now_iso()
    set_clause = ", ".join(f"{k} = ?" for k in updates.keys())
    values = list(updates.values()) + [run_id]
    conn = _connect(db_path)
    try:
        conn.execute(f"UPDATE runs SET {set_clause} WHERE id = ?", values)
        conn.commit()
    finally:
        conn.close()


def delete_run(run_id: str, db_path: Optional[str] = None) -> bool:
    """Delete an incomplete/cancelled run and any associated signals."""
    conn = _connect(db_path)
    try:
        conn.execute("DELETE FROM signals WHERE run_id = ?", (run_id,))
        cur = conn.execute("DELETE FROM runs WHERE id = ?", (run_id,))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def delete_error_runs(db_path: Optional[str] = None) -> int:
    """Delete only runs with status='Error' (and their signals), preserving all other runs."""
    conn = _connect(db_path)
    try:
        conn.execute(
            "DELETE FROM signals WHERE run_id IN (SELECT id FROM runs WHERE status = 'Error')"
        )
        cur = conn.execute("DELETE FROM runs WHERE status = 'Error'")
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()


def replace_signals_for_run(
    run_id: str, signals: list[ScoredSignal], db_path: Optional[str] = None
) -> None:
    conn = _connect(db_path)
    try:
        conn.execute("DELETE FROM signals WHERE run_id = ?", (run_id,))
        conn.executemany(
            """
            INSERT INTO signals (
                id, run_id, headline, source_url, source_domain,
                published_date, quoted_snippet, signal_tier, specificity_level,
                source_trust, relevance_reason, score_relevance,
                score_specificity, score_recency, score_trust,
                total_score, rank_order
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    s.id,
                    run_id,
                    s.headline,
                    s.source_url,
                    s.source_domain,
                    s.published_date,
                    s.quoted_snippet,
                    s.signal_tier,
                    s.specificity_level,
                    s.source_trust,
                    s.relevance_reason,
                    s.score_relevance,
                    s.score_specificity,
                    s.score_recency,
                    s.score_trust,
                    s.total_score,
                    s.rank_order,
                )
                for s in signals
            ],
        )
        conn.commit()
    finally:
        conn.close()


def get_signals_for_run(run_id: str, db_path: Optional[str] = None) -> list[dict[str, Any]]:
    conn = _connect(db_path)
    try:
        rows = conn.execute(
            "SELECT * FROM signals WHERE run_id = ? ORDER BY rank_order ASC, total_score DESC",
            (run_id,),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def get_signal(run_id: str, signal_id: str, db_path: Optional[str] = None) -> Optional[dict[str, Any]]:
    conn = _connect(db_path)
    try:
        row = conn.execute(
            "SELECT * FROM signals WHERE run_id = ? AND id = ?",
            (run_id, signal_id),
        ).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def _safe_json_loads(raw: Any, fallback: Any) -> Any:
    if not raw:
        return fallback
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return fallback


def _deserialize_run(
    row: sqlite3.Row, signals: list[dict[str, Any]] | None = None
) -> dict[str, Any]:
    data = dict(row)
    data["claims"] = _safe_json_loads(data.pop("claims_json", "[]"), [])
    data["stages"] = _safe_json_loads(data.pop("stages_json", "[]"), [])
    data["identity"] = _safe_json_loads(data.pop("identity_json", "{}"), {})
    data["disambiguation"] = _safe_json_loads(data.pop("disambiguation_json", "{}"), {})
    data["qa_report"] = _safe_json_loads(data.pop("qa_report_json", "{}"), {})
    data.setdefault("guardrail_reason", None)
    if signals is not None:
        data["signals"] = signals
        winning = next((s for s in signals if s["id"] == data.get("winning_signal_id")), None)
        data["winning_hook"] = winning["headline"] if winning else ""
    else:
        data["signals"] = []
        data["winning_hook"] = ""
    return data


def get_run(run_id: str, include_signals: bool = True, db_path: Optional[str] = None) -> Optional[dict[str, Any]]:
    conn = _connect(db_path)
    try:
        row = conn.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        if not row:
            return None
        signals: list[dict[str, Any]] = []
        if include_signals:
            sig_rows = conn.execute(
                "SELECT * FROM signals WHERE run_id = ? ORDER BY rank_order ASC, total_score DESC",
                (run_id,),
            ).fetchall()
            signals = [dict(r) for r in sig_rows]
        return _deserialize_run(row, signals)
    finally:
        conn.close()


def list_runs(db_path: Optional[str] = None) -> list[dict[str, Any]]:
    conn = _connect(db_path)
    try:
        rows = conn.execute(
            """
            SELECT r.*, s.headline AS winning_hook_headline
            FROM runs r
            LEFT JOIN signals s ON s.id = r.winning_signal_id AND s.run_id = r.id
            ORDER BY r.created_at DESC
            """
        ).fetchall()
        result: list[dict[str, Any]] = []
        for r in rows:
            hook = r["winning_hook_headline"] or ""
            d = dict(r)
            d.pop("winning_hook_headline", None)
            item = {
                "id": d["id"],
                "created_at": d["created_at"],
                "prospect_name": d["prospect_name"],
                "prospect_title": d["prospect_title"],
                "company_name": d["company_name"],
                "company_domain": d["company_domain"],
                "pasted_context": d["pasted_context"],
                "seller_profile_id": d["seller_profile_id"],
                "status": d["status"],
                "top_score": d["top_score"],
                "winning_signal_id": d["winning_signal_id"],
                "subject": d["subject"],
                "body": d["body"],
                "claims": _safe_json_loads(d.get("claims_json"), []),
                "stages": _safe_json_loads(d.get("stages_json"), []),
                "identity": _safe_json_loads(d.get("identity_json"), {}),
                "guardrail_reason": d.get("guardrail_reason"),
                "disambiguation": _safe_json_loads(d.get("disambiguation_json"), {}),
                "qa_report": _safe_json_loads(d.get("qa_report_json"), {}),
                "human_action": d["human_action"],
                "updated_at": d["updated_at"],
                "winning_hook": hook,
            }
            result.append(item)
        return result
    finally:
        conn.close()
