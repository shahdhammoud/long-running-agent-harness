"""Test publication service: an *external* system with an observable side effect.

POST /publications   body {job_id, report_sha256, title}
  Idempotency-Key: <key>   -> the first request creates the publication; any later request with
                              the same key and same body returns the SAME publication (replayed=true);
                              same key with a different body -> 409.
  (no key)                 -> every request creates a new publication (used only for the
                              counterfactual experiment PUBLISH_IDEMPOTENCY=0).
  X-Sim-Fault: error_503   -> fail BEFORE the side effect (clean transient error)
  X-Sim-Fault: drop_ack    -> commit the side effect, then never answer in time (lost acknowledgement)
GET /publications?job_id=...   list publications (for verification)
"""
from __future__ import annotations

import asyncio
import uuid

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from . import db
from .log import log, set_component

set_component("pubsvc")
app = FastAPI(title="publication test service")
_pool = None


@app.on_event("startup")
async def startup() -> None:
    global _pool
    _pool = await db.connect_pool(2, 20)
    async with _pool.acquire() as c:
        await db.init_schema(c)


@app.post("/publications")
async def create(req: Request, idempotency_key: str | None = Header(default=None),
                 x_sim_fault: str | None = Header(default=None)):
    body = await req.json()
    job_id, sha, title = uuid.UUID(body["job_id"]), body["report_sha256"], body.get("title")
    async with _pool.acquire() as c:
        if x_sim_fault == "error_503":
            await c.execute("INSERT INTO pub.requests (idempotency_key, job_id, result, fault) VALUES ($1,$2,'fault_503',$3)",
                            idempotency_key, job_id, x_sim_fault)
            log("fault: 503 before side effect", job_id=job_id, idem=idempotency_key)
            return JSONResponse({"error": "unavailable"}, status_code=503)
        async with c.transaction():
            row = None
            if idempotency_key:
                row = await c.fetchrow(
                    """INSERT INTO pub.publications (publication_id, idempotency_key, job_id, report_sha256, title)
                       VALUES ($1,$2,$3,$4,$5) ON CONFLICT (idempotency_key) DO NOTHING
                       RETURNING publication_id, created_at""", uuid.uuid4(), idempotency_key, job_id, sha, title)
                replayed = row is None
                if replayed:
                    row = await c.fetchrow("SELECT * FROM pub.publications WHERE idempotency_key=$1", idempotency_key)
                    if row["report_sha256"] != sha or row["job_id"] != job_id:
                        await c.execute("INSERT INTO pub.requests (idempotency_key, job_id, result) VALUES ($1,$2,'conflict')",
                                        idempotency_key, job_id)
                        raise HTTPException(409, "idempotency key reused with a different payload")
            else:
                replayed = False
                row = await c.fetchrow(
                    """INSERT INTO pub.publications (publication_id, idempotency_key, job_id, report_sha256, title)
                       VALUES ($1,NULL,$2,$3,$4) RETURNING publication_id, created_at""", uuid.uuid4(), job_id, sha, title)
            await c.execute("INSERT INTO pub.requests (idempotency_key, job_id, result, fault) VALUES ($1,$2,$3,$4)",
                            idempotency_key, job_id, "replayed" if replayed else "created", x_sim_fault)
    log("publication " + ("replayed" if replayed else "created"), job_id=job_id, idem=idempotency_key,
        publication_id=row["publication_id"], fault=x_sim_fault)
    if x_sim_fault == "drop_ack":
        # Side effect is committed; the acknowledgement never reaches the client in time.
        await asyncio.sleep(60)
        return JSONResponse({"error": "too late"}, status_code=504)
    return {"publication_id": str(row["publication_id"]), "replayed": replayed,
            "created_at": row["created_at"].isoformat()}


@app.get("/publications")
async def list_pubs(job_id: str | None = None):
    async with _pool.acquire() as c:
        if job_id:
            rows = await c.fetch("SELECT * FROM pub.publications WHERE job_id=$1 ORDER BY created_at", uuid.UUID(job_id))
        else:
            rows = await c.fetch("SELECT * FROM pub.publications ORDER BY created_at")
    return [{k: str(v) for k, v in dict(r).items()} for r in rows]


@app.get("/health")
async def health():
    return {"ok": True}
