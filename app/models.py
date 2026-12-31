"""Pydantic v2 schemas for requests, responses, database records, and LLM outputs."""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field

SignalTier = Literal["tier_1_pain", "tier_2_catalyst", "tier_3_fluff", "tier_4_red_flag"]
SpecificityLevel = Literal["high", "medium", "low"]
SourceTrust = Literal["high", "medium", "low"]
VerificationStatus = Literal["verified", "unknown"]
DisambiguationStatus = Literal["clear", "ambiguous"]
HumanAction = Literal["Approved", "Skipped", "Sensitivity Hold Overridden"]
StageStatus = Literal["pending", "running", "done", "skipped", "error"]


# ---------------------------------------------------------------------------
# Seller Profile Schemas
# ---------------------------------------------------------------------------


class SellerProfile(BaseModel):
    id: str
    name: str
    product_name: str
    product_summary: str
    target_personas: list[str]
    fallback_personas: list[str] = Field(default_factory=list)
    company_fit: str
    tier1_keywords: list[str]
    tier2_keywords: list[str]
    value_prop: str
    is_default: bool = False
    updated_at: str


class SellerProfileUpdate(BaseModel):
    name: str = Field(..., min_length=1)
    product_name: str = Field(..., min_length=1)
    product_summary: str = Field(..., min_length=1)
    target_personas: list[str] = Field(default_factory=list)
    fallback_personas: list[str] = Field(default_factory=list)
    company_fit: str = Field(..., min_length=1)
    tier1_keywords: list[str] = Field(default_factory=list)
    tier2_keywords: list[str] = Field(default_factory=list)
    value_prop: str = Field(..., min_length=1)


# ---------------------------------------------------------------------------
# CRM Suppression Schemas
# ---------------------------------------------------------------------------


class SuppressionRecord(BaseModel):
    id: str
    domain: str
    company_name: str
    reason: str
    account_owner: str


class CreateSuppressionRequest(BaseModel):
    domain: str = ""
    company_name: str = Field(..., min_length=1)
    reason: str = Field(..., min_length=1)
    account_owner: str = Field(default="Unassigned")


# ---------------------------------------------------------------------------
# API Request Schemas
# ---------------------------------------------------------------------------


class CreateRunRequest(BaseModel):
    prospect_name: str = Field(..., min_length=1)
    prospect_title: str = Field(..., min_length=1)
    company_name: str = Field(..., min_length=1)
    company_domain: str = ""
    pasted_context: str = ""
    seller_profile_id: str = "lanewatch-default"


class SwapHookRequest(BaseModel):
    signal_id: str = Field(..., min_length=1)


class ReviewUpdateRequest(BaseModel):
    subject: str = ""
    body: str = ""
    human_action: Literal["Approved", "Skipped"]


# ---------------------------------------------------------------------------
# LLM Structured Output Schemas (kept flat/strict for Gemini response_schema)
# ---------------------------------------------------------------------------


class DisambiguationCandidate(BaseModel):
    company_name: str = Field(..., description="Official name of the candidate company found in retrieved sources.")
    domain: str = Field(..., description="Primary domain of the candidate company (e.g. 'delta.com'), or empty string if unknown.")
    industry_hint: str = Field(..., description="Short 3-8 word industry description (e.g. 'Commercial airline carrier').")


class EntityDisambiguationLLM(BaseModel):
    status: DisambiguationStatus = Field(
        ...,
        description="'ambiguous' if company_domain is blank AND sources clearly refer to 2+ distinct unrelated companies sharing the name, OR if sources clearly contradict the target company. Otherwise 'clear'.",
    )
    reason: str = Field(
        ...,
        description="Concise explanation of why the entity is clear or ambiguous.",
    )
    candidates: list[DisambiguationCandidate] = Field(
        default_factory=list,
        description="When status is 'ambiguous', 2 to 4 distinct candidate companies found in the retrieved sources. Empty when 'clear'.",
    )


class IdentityVerificationLLM(BaseModel):
    person_role_status: VerificationStatus = Field(
        ...,
        description="'verified' only if retrieved sources explicitly confirm this person currently works at the target company in this or a closely matching supply-chain/operations role; otherwise 'unknown'.",
    )
    person_role_evidence_url: Optional[str] = Field(
        default=None,
        description="Exact source URL from the provided sources confirming the person's role, or null if unknown.",
    )
    person_role_evidence_quote: Optional[str] = Field(
        default=None,
        description="Verbatim short excerpt copied character-for-character from that source proving the person's current role at the company, or null if unknown.",
    )
    person_role_note: str = Field(
        ...,
        description="Concise explanation of why the role is verified or unknown.",
    )
    company_fit_status: VerificationStatus = Field(
        ...,
        description="'verified' only if retrieved sources confirm the company fits the seller profile's industry/operational profile; otherwise 'unknown'.",
    )
    company_fit_evidence_url: Optional[str] = Field(
        default=None,
        description="Exact source URL from the provided sources confirming company fit, or null if unknown.",
    )
    company_fit_evidence_quote: Optional[str] = Field(
        default=None,
        description="Verbatim short excerpt copied character-for-character from that source confirming company fit, or null if unknown.",
    )
    company_fit_note: str = Field(
        ...,
        description="Concise explanation of why company fit is verified or unknown.",
    )


class ExtractedSignalLLM(BaseModel):
    headline: str = Field(..., description="Short, factual headline summarizing the signal.")
    source_url: str = Field(..., description="Exact URL copied verbatim from one of the provided sources.")
    source_domain: str = Field(..., description="Domain name of the source (or 'Manual Input' for pasted context).")
    published_date: Optional[str] = Field(
        default=None,
        description="ISO date YYYY-MM-DD if present in source metadata/text, otherwise null.",
    )
    quoted_snippet: str = Field(
        ...,
        description="Verbatim short excerpt copied character-for-character from the source content supporting this signal.",
    )
    signal_tier: SignalTier = Field(
        ...,
        description="tier_1_pain (active operational pain / manual processes / WMS/3PL friction / hiring ops coordinators), tier_2_catalyst (expansion, DC opening, retail rollout, funding, exec change, shipping scale), tier_3_fluff (generic PR/awards/unrelated news), or tier_4_red_flag (layoffs/WARN notices, warehouse or plant closures, bankruptcy/Chapter 11, major product recalls, workplace fatalities/safety crises, or major lawsuits/scandals).",
    )
    specificity_level: SpecificityLevel = Field(
        ...,
        description="high (concrete fact, role, location, metric, or project), medium (clear initiative without granular details), or low (vague/general statement).",
    )
    source_trust: SourceTrust = Field(
        ...,
        description="high (official press release, company site/careers, SEC/earnings, major trade press), medium (general news, reputable tech/business blogs), or low (aggregators, forums, uncertain source).",
    )
    relevance_reason: str = Field(
        ...,
        description="1 sentence explaining why this signal matters (or flags sensitivity) for the active Seller Profile.",
    )


class ExtractedSignalsResponse(BaseModel):
    entity_disambiguation: EntityDisambiguationLLM
    identity_verification: IdentityVerificationLLM
    signals: list[ExtractedSignalLLM] = Field(
        default_factory=list,
        description="3 to 6 distinct, verifiable signals drawn strictly from the provided sources (include any verified tier_4_red_flag events).",
    )


class ClaimItem(BaseModel):
    claim_text: str = Field(..., description="A specific factual claim made in the email body.")
    source_url: str = Field(..., description="Exact URL from the winning signal supporting this claim.")
    evidence_quote: str = Field(
        ...,
        description="Verbatim short excerpt copied character-for-character from the winning signal snippet/source.",
    )


class DraftResponse(BaseModel):
    subject: str = Field(..., description="Short, specific, non-clickbait plain-text subject line (3-7 words).")
    body: str = Field(
        ...,
        description="Plain-text outreach email, strictly 75-100 words max, opening directly with the verified signal and ending with one low-friction question.",
    )
    claims: list[ClaimItem] = Field(
        default_factory=list,
        description="List mapping every factual claim in the email body back to its exact source URL and verbatim quote.",
    )


# ---------------------------------------------------------------------------
# Scored Signal & Run Schemas
# ---------------------------------------------------------------------------


class ScoredSignal(BaseModel):
    id: str
    run_id: str
    headline: str
    source_url: str
    source_domain: str
    published_date: Optional[str] = None
    quoted_snippet: str
    signal_tier: SignalTier
    specificity_level: SpecificityLevel
    source_trust: SourceTrust
    relevance_reason: str
    score_relevance: int
    score_specificity: int
    score_recency: int
    score_trust: int
    total_score: int
    rank_order: int


class StageEvent(BaseModel):
    stage_id: int
    stage_name: str
    status: StageStatus
    summary: str
    detail: dict[str, Any] = Field(default_factory=dict)
    duration_ms: int = 0


class RunRecord(BaseModel):
    id: str
    created_at: str
    prospect_name: str
    prospect_title: str
    company_name: str
    company_domain: str
    pasted_context: str = ""
    seller_profile_id: str
    status: str
    top_score: int = 0
    winning_signal_id: Optional[str] = None
    subject: str = ""
    body: str = ""
    claims: list[dict[str, Any]] = Field(default_factory=list)
    stages: list[dict[str, Any]] = Field(default_factory=list)
    identity: dict[str, Any] = Field(default_factory=dict)
    guardrail_reason: Optional[str] = None
    disambiguation: dict[str, Any] = Field(default_factory=dict)
    qa_report: dict[str, Any] = Field(default_factory=dict)
    human_action: Optional[str] = None
    updated_at: str
    winning_hook: str = ""
    signals: list[ScoredSignal] = Field(default_factory=list)
