"""Control-plane HTTP API.

POST /jobs                       create (Idempotency-Key header or body.idempotency_key)
GET  /jobs/{id}                  status (+ approval request when WAITING_EVENT)
GET  /jobs/{id}/history          transitions, step runs, events, calls
POST /jobs/{id}/events           submit an external event {event_id, type, payload}
POST /jobs/{id}/approve|reject   convenience wrappers producing approval events
POST /jobs/{id}/cancel           cancellation (an event of type job.cancel)
PUT  /tenants/{id}               weight / per-tenant limits
GET  /stats                      queue length, active steps, per-tenant counts
"""
from __future__ import annotations

import uuid
from typing import Any, Literal

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from . import db, engine
from .log import set_component

set_component("api")
app = FastAPI(title="durable agent harness")
_pool = None


@app.on_event("startup")
async def startup() -> None:
    global _pool
    _pool = await db.connect_pool(2, 30)
    async with _pool.acquire() as c:
        await db.init_schema(c)


class JobRequest(BaseModel):
    tenant_id: str
    idempotency_key: str | None = None
    topic: str = "Quarterly operations report"
    collection: str = "q3-ops"
    priority: int = Field(5, ge=0, le=9)
    deadline_s: float | None = Field(None, gt=0)
    job_class: str = "default"
    approval: Literal["required", "none", "auto"] = "required"
    llm: Literal["real", "sim"] = "sim"
    max_docs: int = 5
    sim: dict[str, Any] = {}
    faults: dict[str, Any] = {}


@app.post("/jobs")
async def create_job(req: JobRequest, idempotency_key: str | None = Header(default=None)):
    body = req.model_dump()
    body["idempotency_key"] = idempotency_key or req.idempotency_key
    async with _pool.acquire() as c:
        adm = await engine.create_job(c, body)
    if adm.outcome == "accepted":
        return JSONResponse({"job_id": adm.job_id, "status": adm.status, "created": True}, status_code=201)
    if adm.outcome == "duplicate":
        return JSONResponse({"job_id": adm.job_id, "status": adm.status, "created": False}, status_code=200)
    if adm.outcome == "conflict":
        raise HTTPException(409, adm.detail)
    return JSONResponse({"error": adm.outcome, "detail": adm.detail}, status_code=429, headers={"Retry-After": "2"})


def _job_view(r) -> dict:
    d = {k: (v.isoformat() if hasattr(v, "isoformat") else (str(v) if isinstance(v, uuid.UUID) else v))
         for k, v in dict(r).items() if k not in ("context", "request_hash")}
    ctx = r["context"] or {}
    if r["status"] == "WAITING_EVENT":
        d["approval_request"] = {"approval_id": str(r["approval_id"]), "draft": ctx.get("draft"),
                                 "draft_version": ctx.get("draft_version")}
    if "publication" in ctx:
        d["publication"] = ctx["publication"]
    d["decisions"] = ctx.get("decisions")
    return d


@app.get("/jobs/{job_id}")
async def get_job(job_id: uuid.UUID):
    async with _pool.acquire() as c:
        r = await c.fetchrow("SELECT * FROM jobs WHERE job_id=$1", job_id)
    if not r:
        raise HTTPException(404, "unknown job")
    return _job_view(r)


@app.get("/jobs/{job_id}/history")
async def history(job_id: uuid.UUID):
    def ser(rows):
        return [{k: (v.isoformat() if hasattr(v, "isoformat") else (str(v) if isinstance(v, uuid.UUID) else v))
                 for k, v in dict(r).items()} for r in rows]
    async with _pool.acquire() as c:
        return {
            "transitions": ser(await c.fetch("SELECT * FROM transitions WHERE job_id=$1 ORDER BY id", job_id)),
            "step_runs": ser(await c.fetch("SELECT * FROM step_runs WHERE job_id=$1 ORDER BY id", job_id)),
            "events": ser(await c.fetch("SELECT * FROM events WHERE job_id=$1 ORDER BY received_at", job_id)),
            "calls": ser(await c.fetch("SELECT * FROM calls WHERE job_id=$1 ORDER BY id", job_id)),
        }


class EventIn(BaseModel):
    event_id: str
    job_id: uuid.UUID | None = None      # optional in the body; must match the URL when given
    type: str
    payload: dict[str, Any] = {}


async def _submit(job_id: uuid.UUID, ev: EventIn):
    if ev.job_id is not None and ev.job_id != job_id:
        raise HTTPException(400, "job_id in body does not match the URL")
    async with _pool.acquire() as c:
        res = await engine.submit_event(c, job_id, ev.event_id, ev.type, ev.payload)
    if not res["accepted"]:
        raise HTTPException(409 if res.get("conflict") else 404, res["error"])
    return JSONResponse(res, status_code=200 if res["duplicate"] else 202)


@app.post("/jobs/{job_id}/events")
async def post_event(job_id: uuid.UUID, ev: EventIn):
    return await _submit(job_id, ev)


class Decision(BaseModel):
    approval_id: str
    event_id: str | None = None
    comment: str | None = None
    by: str | None = None


@app.post("/jobs/{job_id}/approve")
async def approve(job_id: uuid.UUID, d: Decision):
    return await _submit(job_id, EventIn(event_id=d.event_id or f"approve:{d.approval_id}", type="approval.granted",
                                         payload={"approval_id": d.approval_id, "by": d.by}))


@app.post("/jobs/{job_id}/reject")
async def reject(job_id: uuid.UUID, d: Decision):
    return await _submit(job_id, EventIn(event_id=d.event_id or f"reject:{d.approval_id}", type="approval.rejected",
                                         payload={"approval_id": d.approval_id, "comment": d.comment, "by": d.by}))


class CancelIn(BaseModel):
    event_id: str | None = None
    reason: str | None = None


@app.post("/jobs/{job_id}/cancel")
async def cancel(job_id: uuid.UUID, body: CancelIn | None = None):
    body = body or CancelIn()
    return await _submit(job_id, EventIn(event_id=body.event_id or f"cancel:{uuid.uuid4()}", type="job.cancel",
                                         payload={"reason": body.reason}))


class TenantIn(BaseModel):
    weight: float | None = None
    max_active: int | None = None
    max_queued: int | None = None


@app.put("/tenants/{tenant_id}")
async def put_tenant(tenant_id: str, t: TenantIn):
    async with _pool.acquire() as c:
        await engine.ensure_tenant(c, tenant_id, t.weight, t.max_active, t.max_queued)
    return {"ok": True}


@app.get("/stats")
async def stats():
    async with _pool.acquire() as c:
        rows = await c.fetch("SELECT tenant_id, status, count(*) n FROM jobs GROUP BY 1,2 ORDER BY 1,2")
    out: dict = {"by_status": {}, "by_tenant": {}}
    for r in rows:
        out["by_status"][r["status"]] = out["by_status"].get(r["status"], 0) + r["n"]
        out["by_tenant"].setdefault(r["tenant_id"], {})[r["status"]] = r["n"]
    return out


@app.get("/health")
async def health():
    return {"ok": True}
