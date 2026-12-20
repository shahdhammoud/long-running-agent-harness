"""Tools: a document store (read-only, safe to repeat) and the publication client
(side-effecting, protected by an idempotency key)."""
from __future__ import annotations

import asyncio
import hashlib
import random
from pathlib import Path

import httpx

from .config import ROOT, settings
from .llm import PermanentError, TransientError, classify_http

DOCS = ROOT / "data" / "docs"


async def _sim_delay(sim: dict, seed: str, key: str = "tool_delay_s", default: float = 0.05) -> None:
    rng = random.Random(hashlib.sha256(seed.encode()).hexdigest())
    d = float(sim.get(key, default))
    j = float(sim.get("jitter", 0.2))
    await asyncio.sleep(max(0.0, d * (1 + j * (2 * rng.random() - 1))))
    if rng.random() < float(sim.get("tool_error_rate", 0.0)):
        raise TransientError("sim: document store unavailable")


async def list_documents(collection: str, sim: dict, seed: str) -> list[dict]:
    await _sim_delay(sim, seed)
    folder = DOCS / collection
    if not folder.is_dir():
        raise PermanentError(f"unknown collection {collection!r}")
    out = []
    for p in sorted(folder.glob("*.md")):
        first = p.read_text().splitlines()[0].lstrip("# ").strip()
        out.append({"doc_id": p.stem, "title": first})
    return out


async def get_document(collection: str, doc_id: str, sim: dict, seed: str) -> str:
    await _sim_delay(sim, seed)
    p = DOCS / collection / f"{doc_id}.md"
    if not p.is_file():
        raise PermanentError(f"unknown document {doc_id!r}")
    return p.read_text()


_client: httpx.AsyncClient | None = None


async def publish(job_id: str, report_sha: str, title: str, timeout_s: float, fault: str | None) -> dict:
    """Register a report publication. The idempotency key is the *logical* identity of the
    publication (one per job), so every retry of this step carries the same key."""
    global _client
    if _client is None:
        _client = httpx.AsyncClient(base_url=settings().pubsvc_url, trust_env=False)
    headers = {}
    if settings().publish_idempotency:
        headers["Idempotency-Key"] = f"publish:{job_id}"
    if fault:
        headers["X-Sim-Fault"] = fault
    try:
        r = await _client.post("/publications", json={"job_id": job_id, "report_sha256": report_sha,
                                                       "title": title},
                               headers=headers, timeout=timeout_s)
        r.raise_for_status()
        return r.json()
    except Exception as e:  # noqa: BLE001
        raise classify_http(e) from e


async def find_publication(job_id: str, report_sha: str, timeout_s: float) -> dict | None:
    """Ask the service whether this job's publication exists (resolves a lost acknowledgement)."""
    async with httpx.AsyncClient(base_url=settings().pubsvc_url, trust_env=False) as c:
        r = await c.get("/publications", params={"job_id": job_id}, timeout=timeout_s)
        r.raise_for_status()
    for p in r.json():
        if p["idempotency_key"] == f"publish:{job_id}" and p["report_sha256"] == report_sha:
            return {"publication_id": p["publication_id"], "replayed": True, "reconciled": True,
                    "created_at": p["created_at"]}
    return None
