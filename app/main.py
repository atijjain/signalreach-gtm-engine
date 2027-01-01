"""FastAPI application entry point for SignalReach — GTM Outreach Engine (Milestone 2)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, StreamingResponse

from app import db
from app.models import (
    CreateRunRequest,
    CreateSuppressionRequest,
    ReviewUpdateRequest,
    SellerProfile,
    SellerProfileUpdate,
    SuppressionRecord,
    SwapHookRequest,
)
from app.pipeline import (
    execute_run_stream,
    override_sensitivity_hold,
    regenerate_draft_for_signal,
    request_cancel_run,
)

BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_INDEX = BASE_DIR / "static" / "index.html"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(db.init_db)
    yield


app = FastAPI(
    title="SignalReach — GTM Outreach Engine",
    version="0.2.0",
    lifespan=lifespan,
)


@app.get("/")
async def serve_index() -> FileResponse:
    if not STATIC_INDEX.exists():
        raise HTTPException(status_code=404, detail="static/index.html not found")
    return FileResponse(STATIC_INDEX)


@app.get("/api/health")
async def health_check() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/profiles", response_model=list[SellerProfile])
async def get_profiles() -> list[SellerProfile]:
    return await asyncio.to_thread(db.list_profiles)


@app.put("/api/profiles/{profile_id}", response_model=SellerProfile)
async def put_profile(profile_id: str, payload: SellerProfileUpdate) -> SellerProfile:
    updated = await asyncio.to_thread(db.update_profile, profile_id, payload)
    if not updated:
        raise HTTPException(status_code=404, detail=f"Profile '{profile_id}' not found")
    return updated


@app.get("/api/suppressions", response_model=list[SuppressionRecord])
async def get_suppressions() -> list[dict]:
    return await asyncio.to_thread(db.list_suppressions)


@app.post("/api/suppressions", response_model=SuppressionRecord)
async def post_suppression(payload: CreateSuppressionRequest) -> dict:
    return await asyncio.to_thread(
        db.add_suppression,
        domain=payload.domain,
        company_name=payload.company_name,
        reason=payload.reason,
        account_owner=payload.account_owner,
    )


@app.delete("/api/suppressions/{suppression_id}")
async def delete_suppression_endpoint(suppression_id: str) -> dict[str, bool]:
    deleted = await asyncio.to_thread(db.delete_suppression, suppression_id)
    if not deleted:
        raise HTTPException(status_code=404, detail=f"Suppression '{suppression_id}' not found")
    return {"deleted": True}


@app.post("/api/runs")
async def create_run_endpoint(payload: CreateRunRequest) -> dict[str, str]:
    profile = await asyncio.to_thread(db.get_profile, payload.seller_profile_id)
    if not profile:
        raise HTTPException(
            status_code=404,
            detail=f"Seller profile '{payload.seller_profile_id}' not found",
        )
    run_id = await asyncio.to_thread(
        db.create_run,
        prospect_name=payload.prospect_name,
        prospect_title=payload.prospect_title,
        company_name=payload.company_name,
        company_domain=payload.company_domain,
        pasted_context=payload.pasted_context,
        seller_profile_id=payload.seller_profile_id,
    )
    return {"run_id": run_id}


@app.post("/api/runs/{run_id}/cancel")
async def cancel_run_endpoint(run_id: str) -> dict[str, str]:
    request_cancel_run(run_id)
    return {"status": "cancelling"}


@app.get("/api/runs/{run_id}/stream")
async def stream_run(run_id: str, request: Request) -> StreamingResponse:
    return StreamingResponse(
        execute_run_stream(run_id, request=request),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/runs")
async def list_runs_endpoint() -> list[dict]:
    return await asyncio.to_thread(db.list_runs)


@app.delete("/api/runs/errors")
async def delete_error_runs_endpoint() -> dict[str, int]:
    deleted = await asyncio.to_thread(db.delete_error_runs)
    return {"deleted": deleted}


@app.get("/api/runs/{run_id}")
async def get_run_endpoint(run_id: str) -> dict:
    run = await asyncio.to_thread(db.get_run, run_id, True)
    if not run:
        raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")
    return run


@app.post("/api/runs/{run_id}/swap-hook")
async def swap_hook_endpoint(run_id: str, payload: SwapHookRequest) -> dict:
    try:
        return await regenerate_draft_for_signal(run_id, payload.signal_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/runs/{run_id}/override-hold")
async def override_hold_endpoint(run_id: str) -> dict:
    try:
        return await override_sensitivity_hold(run_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.patch("/api/runs/{run_id}/review")
async def review_run_endpoint(run_id: str, payload: ReviewUpdateRequest) -> dict:
    existing = await asyncio.to_thread(db.get_run, run_id, False)
    if not existing:
        raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")
    fields = {
        "subject": payload.subject.strip(),
        "body": payload.body.strip(),
        "human_action": payload.human_action,
        "status": payload.human_action,
    }
    await asyncio.to_thread(db.update_run, run_id, fields)
    updated = await asyncio.to_thread(db.get_run, run_id, True)
    assert updated is not None
    return updated
