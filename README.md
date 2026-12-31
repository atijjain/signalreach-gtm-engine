# SignalReach — Grounded GTM Research & Outreach Engine

**Live Deployment:** https://web-production-990a27ed.up.railway.app

SignalReach turns a prospect name and company into a verified, executive-ready outbound email—with strict code-level grounding, deterministic scoring, production GTM guardrails, and live SSE streaming.

> **Fictional Default Seller Preset:** On first boot, SQLite seeds *LaneWatch* (a fictional supply-chain visibility SaaS targeting `100–2,500` employee brands) to steer signal extraction and copy generation. All company fit checks remain 100% dynamic based on the editable **Seller Profile** drawer.

## Recommended Quick-Test Prospects
- **Happy Path:** *Marty Duff* · YETI Holdings (`yeti.com`)
- **CRM Suppression:** *Alex Morgan* · Chewy (`chewy.com`) — halts at Stage 1 with `$0` API spend
- **Sensitivity Hold:** *Operations Leadership* · Saddle Creek Logistics (`sclogistics.com`)
- **Two Companies, Same Name:** *Alex Rivera* · Delta (blank domain)

## Technical Architecture & Dual-Model Pipeline

Every run executes live searches and structured LLM calls off the FastAPI event loop (`asyncio.to_thread`), streaming progress over idempotent SSE (`/api/runs/{run_id}/stream`):

1. **Ingest & CRM Suppression Gate** — Checks normalized domain and exact company name against `crm_suppression`.
2. **Multi-Source Signal Harvest** — Runs 3 concurrent Tavily searches (jobs/ops pain, expansion/restructuring, executive role) with `include_published_date=True`.
3. **Structured Signal Extraction & Disambiguation** — Calls `GEMINI_EXTRACT_MODEL` (default **`gemini-3.6-flash`**, `thinking_level="low"` via `types.ThinkingConfig`) to verify prospect role, dynamic Seller Profile company fit, entity ambiguity, and signals.
   - **Two-Pass Quote Verification & Fuzzy Deduplication:** Pass 1 enforces exact normalized substring matching (Unicode, smart quotes, dashes, whitespace, case). Pass 2 repairs PDF word-splits and OCR quirks using space-stripped alphanumeric matching **or** sliding-window `difflib.SequenceMatcher` (`ratio ≥ 0.92`), strictly gated by an exact numeric-token counter (digits, decimals, percentages, and years must match identically). Duplicate `(url, normalized_snippet)` signals are dropped before scoring.
4. **Deterministic Scoring & Policy Gate** — Scores verified signals on a 100-point rubric (`Rel 0–40`, `Spec 0–25`, `Rec 0–20`, `Trust 0–15`), downgrades stale Tier 4 red flags (`> 180` days or prior event years `2020–2024`) to `tier_3_fluff`, and applies Sensitivity / Low-Signal gates.
5. **Grounded Draft Generation** — Calls `GEMINI_DRAFT_MODEL` (default **`gemini-helium`**, `thinking_level="low"` via `types.ThinkingConfig`) to write a plain-text, peer-level email anchored strictly to the winning signal, mapping every factual claim back to a verbatim quote. No `temperature`, `top_p`, `top_k`, or `thinking_budget` overrides are passed.
6. **QA Critic & Grounding Audit** — Runs 6 deterministic checks:
   - `word_count` — **Target: 75–100 words (QA pass band: 55–110)**
   - `no_cliches`
   - `no_hr_boilerplate`
   - `no_placeholders` (`[Name]`, `{{ }}`, `<insert`)
   - `plain_text_and_cta` (no markdown, clear `?` CTA)
   - `grounded_claims` (`≥ 1` verified claim, `0` dropped)
   If any check fails, triggers **at most 1** auto-rewrite on `GEMINI_DRAFT_MODEL` and re-audits.
7. **Save & Queue for Human Review** — Persists full trace, signals, identity verification, QA report, and draft to SQLite. Each stage's raw audit payload (model name, thinking level, latency, rejected signals/claims) is available inside its collapsed **Details** drawer in the UI.

## Four Production Guardrails

| Guardrail | Stage | Behavior |
| :--- | :--- | :--- |
| **CRM Suppression** | Stage 1 | Halts before external research/AI calls (`$0 / 0 API calls`), marks Stages 2–6 skipped, status `Suppressed`. Manage records live in **CRM Suppression**. |
| **Two Companies, Same Name** | Stage 3 | When `company_domain` is blank and sources match 2+ unrelated companies, pauses with `Disambiguation Required` and offers one-click **Select & Re-run** candidate cards. |
| **Sensitivity Hold (Tier 4)** | Stage 4 | Active, verified operational crises (`< 180` days, exact company match) pause drafting with `Sensitivity Hold`. Supports audited **Override Hold & Generate Draft**. |
| **Low-Signal / Unverified Fallback** | Stage 4 | Unverified role or no surviving Tier 1/2 signals halt drafting with `Needs Human Input`, offering Fallback Persona chips and quick-paste context retry. |

## Environment Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `GEMINI_API_KEY` | *(required)* | Google AI API key for `google-genai` structured outputs |
| `TAVILY_API_KEY` | *(required)* | Tavily Search API key for Stage 2 signal harvesting |
| `GEMINI_MODEL` | `gemini-3.8-flash` | Base fallback model if stage overrides are blank |
| `GEMINI_EXTRACT_MODEL` | `gemini-3.6-flash` | Stage 3 structured extraction & disambiguation model |
| `GEMINI_DRAFT_MODEL` | `gemini-helium` | Stage 5 drafting & Stage 6 auto-rewrite model |
| `DB_PATH` | `./signalreach.db` | SQLite file path (auto-creates parent dirs, e.g., `/data/signalreach.db`) |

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
- **Streaming:** `/api/runs/{run_id}/stream` sends `Cache-Control: no-cache`, `Connection: keep-alive`, and `X-Accel-Buffering: no` so reverse proxies stream SSE events live.
