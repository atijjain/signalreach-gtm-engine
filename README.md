# SignalReach — GTM Outreach Engine

**Live Demo:** [signalreach-atij.up.railway.app](https://signalreach-atij.up.railway.app/)

SignalReach is an automated, signal-based B2B outbound pipeline that turns a prospect and company into a grounded, executive-ready email draft using deterministic 100-point scoring, production guardrails, and an automated QA critic. Every run executes live web research and structured extraction off the event loop, streaming progress over SSE into a human-in-the-loop review workspace.

> **Fictional Default Preset:** On first boot, SQLite seeds *LaneWatch* (a fictional supply-chain visibility SaaS targeting `100–2,500` employees) to steer extraction and copywriting. All company-fit checks are dynamically driven by the editable **Seller Profile** drawer.

---

## Quick Test Cases (Live App)

| Scenario | Sample Prospect | Expected Behavior |
| :--- | :--- | :--- |
| **Happy Path** | **Marty Duff** — YETI Holdings (`yeti.com`) | Verifies executive role & company fit, extracts real supply-chain signals, drafts a grounded email, and runs Stage 6 QA audit |
| **CRM Suppression** | **Alex Morgan** — Chewy (`chewy.com`) | Triggers pre-LLM suppression gate at Stage 1 (`$0` API spend, Stages 2–6 skipped, status `Suppressed`) |
| **Sensitivity Hold** | **Operations Leadership** — Saddle Creek Logistics (`sclogistics.com`) | Detects verified operational red flag and pauses drafting pending human review (with optional audited override) |
| **Two Companies, Same Name** | **Alex Rivera** — Delta *(blank domain)* | Surfaces candidate companies for one-click **Select & Re-run** disambiguation |

Any custom company or contact can also be tested directly against the editable **Seller Profile** (default ICP: `100–2,500` employees).

---

## Architecture & 7-Stage Pipeline

```text
app/
├── config.py     # Env loading, model overrides, Railway-safe DB path resolution
├── db.py         # SQLite init (CREATE TABLE IF NOT EXISTS), seeding, CRUD helpers
├── main.py       # FastAPI REST API, idempotent SSE stream, static UI serving
├── models.py     # Pydantic v2 request/response & structured LLM output schemas
├── pipeline.py   # 7-stage async generator, verification, QA Critic, cancel registry
└── scoring.py    # Deterministic 100-point signal scorer & historical red-flag gate
static/
└── index.html    # Single-page UI (Tailwind CDN + vanilla JS)
```

1. **Ingest & CRM Suppression Gate** — Loads the active Seller Profile and matches normalized domain or exact company name against `crm_suppression` before calling any external API.
2. **Multi-Source Signal Harvest** — Runs 3 concurrent Tavily searches (`jobs/ops pain`, `expansion & restructuring`, `executive role`) with `include_published_date=True`, deduplicates by URL, and appends optional pasted context as a verifiable source.
3. **Structured Signal Extraction & Disambiguation** — Calls `GEMINI_EXTRACT_MODEL` (`google-genai` structured JSON output, `thinking_level="low"`). Verifies every signal URL and quote in code using a two-pass check: exact normalized substring match **or** space-stripped / sliding-window `difflib.SequenceMatcher` (`ratio ≥ 0.92`) gated by an exact numeric-token counter (digits, decimals, percentages, and years must match identically). Duplicate `(url, normalized_snippet)` signals are dropped.
4. **Deterministic Scoring & Policy Gate** — Scores verified signals on a 100-point rubric (`Relevance 0–40`, `Specificity 0–25`, `Recency 0–20` with decay brackets, `Trust 0–15`). Downgrades stale `tier_4_red_flag` items (`> 180` days or prior years `2020–2024`) to `tier_3_fluff`, and applies Sensitivity Hold / Low-Signal gates.
5. **Grounded Draft Generation** — Calls `GEMINI_DRAFT_MODEL` (`thinking_level="low"`) to draft a plain-text, peer-level email anchored strictly to the winning signal, mapping each factual claim back to a verbatim quote.
6. **QA Critic & Grounding Audit** — Runs 6 deterministic checks:
   - `word_count` — **Target: 75–100 words (QA pass band: 55–110)**
   - `no_cliches` and `no_hr_boilerplate`
   - `no_placeholders` (`[Name]`, `{{ }}`, `<insert`)
   - `plain_text_and_cta` (no markdown, clear `?` CTA)
   - `grounded_claims` (`≥ 1` verified claim, `0` dropped)
   If any check fails, triggers **at most 1** auto-rewrite and re-audits.
7. **Save & Queue for Human Review** — Persists full trace, signals, identity check, QA report, and draft to SQLite. Technical metadata (model name, thinking level, latency, rejected items) stays tucked inside each stage's collapsed **Details** drawer.

### Key Engineering Details
- **Dual-Model LLM Config:** Configured via `GEMINI_EXTRACT_MODEL` and `GEMINI_DRAFT_MODEL` (code defaults in `app/config.py`: `gemini-3.5-flash` and `gemini-3.5-flash`; override in `.env` or Railway, e.g., `gemini-3.5-flash-lite` for ultra-low-latency runs). Uses `types.HttpOptions(retry_options=types.HttpRetryOptions(attempts=1), timeout=120_000)` with no `temperature`/`top_p`/`top_k` overrides.
- **Live SSE & Stop Run Kill Switch:** `/api/runs/{run_id}/stream` replays completed runs idempotently and sends `Cache-Control: no-cache`, `Connection: keep-alive`, and `X-Accel-Buffering: no`. Active runs register an `asyncio.Event` wrapped via `asyncio.wait(..., FIRST_COMPLETED)` with a `120s` per-stage safety timeout; `POST /api/runs/{run_id}/cancel` or client disconnect halts immediately and deletes the incomplete run from SQLite so cancelled runs never clutter the Dashboard.
- **Persistent SQLite on Railway:** `resolve_db_path()` resolves in priority order: `DB_PATH` → `DATABASE_PATH` → `RAILWAY_VOLUME_MOUNT_PATH/signalreach.db` → `./data/signalreach.db`. Auto-creates parent directories, uses `CREATE TABLE IF NOT EXISTS` (never drops existing runs), and logs the resolved absolute path and run count on boot.

### API Surface
- `GET /` · `GET /api/health`
- `GET /api/profiles` · `PUT /api/profiles/{profile_id}`
- `GET /api/suppressions` · `POST /api/suppressions` · `DELETE /api/suppressions/{suppression_id}`
- `POST /api/runs` · `GET /api/runs` · `GET /api/runs/{run_id}` · `DELETE /api/runs/errors`
- `GET /api/runs/{run_id}/stream` · `POST /api/runs/{run_id}/cancel`
- `POST /api/runs/{run_id}/swap-hook` · `POST /api/runs/{run_id}/override-hold` · `PATCH /api/runs/{run_id}/review`

---

## Local Setup & Environment Variables

```bash
python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

cp .env.example .env             # Add your GEMINI_API_KEY and TAVILY_API_KEY
uvicorn app.main:app --port 8000 --reload
```

Production start command ([Procfile](Procfile)):
```text
web: uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}
```

| Variable | Required | Default | Purpose |
| :--- | :--- | :--- | :--- |
| `GEMINI_API_KEY` | Yes | — | Google AI API key for `google-genai` structured outputs |
| `TAVILY_API_KEY` | Yes | — | Tavily Search API key for Stage 2 live web retrieval |
| `GEMINI_EXTRACT_MODEL` | No | `gemini-3.6-flash` | Stage 3 extraction & disambiguation model (falls back to `GEMINI_MODEL` if blank) |
| `GEMINI_DRAFT_MODEL` | No | `gemini-helium` | Stage 5 drafting & Stage 6 auto-rewrite model (falls back to `GEMINI_MODEL` if blank) |
| `RAILWAY_VOLUME_MOUNT_PATH` | No | — | Automatically set by Railway volumes (e.g., `/data`); stores DB at `<mount>/signalreach.db` when `DB_PATH`/`DATABASE_PATH` are unset |

*(Additional optional overrides in `app/config.py`: `GEMINI_MODEL`, `DB_PATH`, and `DATABASE_PATH`.)*

---

## Guardrails & Design Tradeoffs

- **Pre-LLM CRM Suppression:** Blocks customers, partners, open opportunities, and opted-out accounts at Stage 1 before calling Tavily or Gemini (`$0` wasted spend).
- **Sensitivity Holds:** Verified active operational crises pause drafting automatically instead of firing tone-deaf outreach, while allowing an audited human override when a separate Tier 1/2 signal exists.
- **Two Companies, Same Name Disambiguation:** Blank domains with colliding entities pause before scoring and let reviewers pick the intended company cleanly; anchored domains bypass disambiguation to prevent looping.
- **Recency-Weighted Scoring vs. Evergreen Facts:** Recency decay penalizes stale news (`≤ 30d` = 20, `31–90d` = 14, `91–180d` = 6, `> 180d`/unknown = 2) so timely catalysts win, without discarding durable ERP/WMS stack facts from company fit checks or runner-up hooks.
- **Public Dashboard Hygiene (`Clear Errors`):** `Error` runs display `—` instead of partial scores and are excluded from `Average Top Score`. The **Clear Errors** button (`DELETE /api/runs/errors`) only removes failed `Error` rows—never `Approved`, `Ready for Review`, `Suppressed`, or `Sensitivity Hold` demo runs.
