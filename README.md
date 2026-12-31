# SignalReach — Grounded GTM Research & Outreach Engine

SignalReach turns a prospect name and company into a verified, executive-ready outbound email—with zero hallucinated claims, deterministic scoring, production GTM guardrails, and live SSE streaming.

> **Fictional Default Seller Preset:** On first boot, SQLite seeds *LaneWatch* (a fictional supply-chain visibility SaaS) to steer signal extraction and copy generation. Edit personas, keywords, and value propositions anytime in the **Seller Profile** drawer.

## 7-Stage Grounded Pipeline & Dual-Model Routing

Every run executes live searches and structured LLM calls off the FastAPI event loop (`asyncio.to_thread`), streaming progress over idempotent SSE (`/api/runs/{run_id}/stream`):

1. **Ingest & CRM Suppression Gate** — Checks normalized domain and exact company name against `crm_suppression`.
2. **Multi-Source Signal Harvest** — Runs 3 concurrent Tavily searches (jobs/ops pain, expansion/restructuring, executive role) with `include_published_date=True`, trimming each snippet to `≤ 3,500` chars.
3. **Structured Signal Extraction & Disambiguation** — Runs **`gemini-3.6-flash`** (`thinking_level="LOW"`) to verify prospect role, company fit, entity ambiguity, and signals. Python then verifies every URL and quote in two passes: exact normalized match **or** PDF word-split / `SequenceMatcher ≥ 0.92` fallback gated by an exact numeric-token check.
4. **Deterministic Scoring & Policy Gate** — Scores verified signals on a 100-point rubric (`Rel 0–40`, `Spec 0–25`, `Rec 0–20`, `Trust 0–15`), downgrades stale Tier 4 red flags (>180 days or prior years 2020–2024), and applies Sensitivity / Low-Signal gates.
5. **Grounded Draft Generation** — Runs **`gemini-helium`** (`thinking_level="MINIMAL"`) to write a 75–100 word, peer-level plain-text email anchored strictly to the winning signal, mapping each claim back to a verbatim quote.
6. **QA Critic & Grounding Audit** — Runs 6 deterministic checks:
   - `word_count` (55–110 words)
   - `no_cliches`
   - `no_hr_boilerplate`
   - `no_placeholders` (`[Name]`, `{{ }}`, `<insert`)
   - `plain_text_and_cta` (no markdown, clear `?` CTA)
   - `grounded_claims` (≥ 1 verified claim, 0 dropped)
   If any check fails, triggers **at most 1** auto-rewrite on `gemini-helium` (`MINIMAL`) and re-audits.
7. **Save & Queue for Human Review** — Persists full trace, signals, identity check, QA report, and draft to SQLite.

## 4 Implemented GTM Guardrails

| Guardrail | Stage | Behavior |
| :--- | :--- | :--- |
| **CRM Suppression** | Stage 1 | Halts before Tavily/Gemini (`$0 / 0 API calls`), marks Stages 2–6 skipped, status `Suppressed`. Manage records live in the **CRM Suppression** drawer. |
| **Entity Disambiguation** | Stage 3 | When `company_domain` is blank and sources match 2+ unrelated companies, pauses with `Disambiguation Required` and offers one-click **Select & Re-run** candidate cards. |
| **Sensitivity Hold (Tier 4)** | Stage 4 | Active, verified operational crises (<180 days, exact company match) pause drafting with `Sensitivity Hold`. Supports audited **Override Hold & Generate Draft**. |
| **Low-Signal / Unverified Fallback** | Stage 4 | Unverified role or no surviving Tier 1/2 signals halt drafting with `Needs Human Input`, offering clickable Fallback Persona chips and quick-paste context retry. |

## Local Quick Start

```bash
python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

cp .env.example .env             # Fill in GEMINI_API_KEY and TAVILY_API_KEY
uvicorn app.main:app --port 8000 --reload
```

Open `http://localhost:8000`.

## Cloud Deployment (Railway / Render)

- **Start command** (`Procfile`):
  ```text
  web: uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}
  ```
- **Environment variables:** `GEMINI_API_KEY`, `TAVILY_API_KEY`, `GEMINI_EXTRACT_MODEL=gemini-3.6-flash`, `GEMINI_DRAFT_MODEL=gemini-helium`, and `DB_PATH` (e.g., `/data/signalreach.db` when using a mounted volume — parent directories are created automatically on startup).
- **Streaming:** `/api/runs/{run_id}/stream` sends `Cache-Control: no-cache`, `Connection: keep-alive`, and `X-Accel-Buffering: no` so reverse proxies stream SSE events live.
