"""The report-writing agent, expressed as resumable steps.

Each step is a pure function of (persisted job context, attempt) plus external calls. Its
output (result + new context + next action) is committed atomically by the worker. A step
whose result is in `step_results` is never executed again.

    fetch_docs -> agent_decide <-> read_doc
                       |
                       v
                     draft -> review_decide -> [WAITING_EVENT approval] -> publish -> SUCCEEDED
                       ^                               | rejected (<= MAX_REVISIONS)
                       +-------------------------------+

Agent decision points (bounded):
  * agent_decide  : LLM chooses `read_doc(doc_id)` (tool call) or `write_draft`.
                    Forced to `write_draft` after MAX_AGENT_STEPS decisions or when the token budget is spent.
  * review_decide : chooses `request_approval` or `complete` (LLM in approval=auto mode;
                    approval=required|none are deterministic policies).
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from . import tools
from .config import settings
from .llm import PermanentError, TransientError, get_llm


@dataclass
class Outcome:
    result: dict
    context: dict
    next: str                       # step | wait_approval | succeed | fail
    next_step: str | None = None
    reason: str | None = None


@dataclass
class StepContext:
    job_id: str
    tenant_id: str
    step_name: str
    step_seq: int
    attempt: int
    params: dict
    context: dict
    tokens_used: int
    agent_steps: int
    call: Callable[..., Awaitable[Any]]     # (kind, name, backend, factory) -> result
    save_report: Callable[[str, str], Awaitable[None]]
    timeout_s: float = 60.0
    extra: dict = field(default_factory=dict)

    @property
    def sim(self) -> dict:
        return self.params.get("sim", {})

    @property
    def llm_kind(self) -> str:
        return self.params.get("llm", "sim")

    def seed(self, tag: str = "") -> str:
        return f"{self.sim.get('seed', 0)}:{self.job_id}:{self.step_seq}:{self.attempt}:{tag}"

    async def inject_faults(self) -> None:
        f = self.params.get("faults", {})
        if self.attempt <= int(f.get("transient", {}).get(self.step_name, 0)):
            raise TransientError(f"injected transient error (attempt {self.attempt})")
        if self.attempt <= int(f.get("permanent", {}).get(self.step_name, 0)):
            raise PermanentError("injected permanent error")
        if self.attempt <= int(f.get("hang", {}).get(self.step_name, 0)):
            await asyncio.sleep(3600)  # exceeds the step timeout -> TimeoutError -> transient

    async def llm(self, purpose: str, system: str, user: str, max_tokens: int) -> str:
        # Hard resource bound: no LLM call once the job's token budget is spent.
        budget = settings().max_job_tokens
        if self.tokens_used >= budget:
            raise PermanentError(f"token budget exhausted ({self.tokens_used}/{budget} tokens)")
        llm = get_llm(self.llm_kind)
        delay_key = {"draft": "draft_delay_s"}.get(purpose)
        sim = dict(self.sim)
        if delay_key and delay_key in sim:
            sim["llm_delay_s"] = sim[delay_key]
        # The request nonce defeats response caching at the model proxy, so every attempt is a real call
        # (and a retry after a crash really costs tokens, as it would without a cache).
        nonce = f"[request {self.job_id[:8]}/{self.step_seq}/{self.attempt}]"
        msgs = [{"role": "system", "content": f"{system} {nonce}"}, {"role": "user", "content": user}]
        async def attempt():
            await self.inject_faults()   # injected faults behave like a failing model endpoint
            return await llm.complete(purpose, msgs, max_tokens, sim, self.seed(purpose))
        return await self.call("llm", purpose, llm.backend, attempt)


def _parse_json(text: str) -> dict | None:
    m = re.search(r"\{.*\}", text, re.S)
    if not m:
        return None
    try:
        return json.loads(m.group(0))
    except json.JSONDecodeError:
        return None


SYSTEM = "You are a careful analyst agent that writes concise, factual business reports."


async def fetch_docs(sc: StepContext) -> Outcome:
    await sc.inject_faults()
    col = sc.params["collection"]
    docs = await sc.call("tool", "list_documents", "local",
                         lambda: tools.list_documents(col, sc.sim, sc.seed("list")))
    limit = int(sc.params.get("max_docs", 5))
    docs = docs[:limit]
    ctx = dict(sc.context, docs=docs, notes={}, decisions=[])
    return Outcome({"docs": docs}, ctx, "step", "agent_decide")


async def agent_decide(sc: StepContext) -> Outcome:
    s = settings()
    ctx = dict(sc.context)
    docs, notes = ctx["docs"], ctx.get("notes", {})
    unread = [d["doc_id"] for d in docs if d["doc_id"] not in notes]
    forced = None
    if sc.agent_steps >= s.max_agent_steps:
        forced = "max_agent_steps reached"
    elif sc.tokens_used >= s.max_job_tokens * 0.7:
        forced = "token budget nearly exhausted"
    elif not unread:
        forced = "all documents read"
    if forced:
        decision = {"action": "write_draft", "forced": forced}
    else:
        listing = "\n".join(f"- [{'x' if d['doc_id'] in notes else ' '}] {d['doc_id']}: {d['title']}" for d in docs)
        prompt = (f"Task: write a report on: {sc.params['topic']}\n\nDocuments ([x] = already read):\n{listing}\n\n"
                  f"Notes collected so far: {sum(len(v) for v in notes.values())} chars from {len(notes)} documents.\n"
                  "Choose the next action. Read a document only if it is likely relevant and unread; "
                  "write the draft when you have enough information.\n"
                  'Reply with JSON only: {"action": "read_doc", "doc_id": "<id>"} or {"action": "write_draft"}')
        text = await sc.llm("decide", SYSTEM, prompt, 80)
        decision = _parse_json(text) or {}
        if decision.get("action") == "read_doc" and decision.get("doc_id") not in unread:
            decision = {"action": "read_doc", "doc_id": unread[0], "fallback": f"invalid choice: {text[:80]}"}
        elif decision.get("action") not in ("read_doc", "write_draft"):
            decision = {"action": "read_doc", "doc_id": unread[0], "fallback": f"unparseable: {text[:80]}"}
    ctx["decisions"] = ctx.get("decisions", []) + [decision]
    if decision["action"] == "read_doc":
        ctx["pending_doc"] = decision["doc_id"]
        return Outcome({"decision": decision}, ctx, "step", "read_doc")
    return Outcome({"decision": decision}, ctx, "step", "draft")


async def read_doc(sc: StepContext) -> Outcome:
    ctx = dict(sc.context)
    doc_id = ctx["pending_doc"]
    col = sc.params["collection"]
    await sc.inject_faults()
    text = await sc.call("tool", "get_document", "local",
                         lambda: tools.get_document(col, doc_id, sc.sim, sc.seed("get")))
    prompt = (f"Topic: {sc.params['topic']}\nExtract at most 5 bullet points with facts (numbers, dates, causes) "
              f"relevant to the topic. Use only the document.\n\nDOCUMENT:\n{text}")
    facts = await sc.llm("extract", SYSTEM, prompt, 300)
    ctx["notes"] = dict(ctx.get("notes", {}), **{doc_id: facts.strip()})
    ctx.pop("pending_doc", None)
    return Outcome({"doc_id": doc_id, "facts": facts.strip()}, ctx, "step", "agent_decide")


async def draft(sc: StepContext) -> Outcome:
    ctx = dict(sc.context)
    notes = "\n\n".join(f"[{k}]\n{v}" for k, v in ctx.get("notes", {}).items())
    feedback = ctx.get("feedback")
    fb = f"\nA reviewer rejected the previous draft with this feedback; address it:\n{feedback}\n" if feedback else ""
    prompt = (f"Write a short markdown report (max ~300 words) titled for: {sc.params['topic']}.\n"
              "Sections: Summary, Key findings, Risks, Recommendations. Cite source ids in brackets. "
              f"Use only the notes.{fb}\n\nNOTES:\n{notes}")
    text = await sc.llm("draft", SYSTEM, prompt, 700)
    ctx["draft"] = text.strip()
    ctx["draft_version"] = int(ctx.get("draft_version", 0)) + 1
    return Outcome({"draft_version": ctx["draft_version"], "chars": len(text)}, ctx, "step", "review_decide")


async def review_decide(sc: StepContext) -> Outcome:
    ctx = dict(sc.context)
    mode = sc.params.get("approval", "required")
    if mode == "required":
        decision = {"action": "request_approval", "reason": "policy: approval required"}
    elif mode == "none":
        decision = {"action": "complete", "reason": "policy: no approval"}
    else:
        prompt = ("Decide whether this draft report needs human approval before publication. Request approval if "
                  "it contains financial figures, customer data or forward-looking commitments.\n"
                  'Reply with JSON only: {"action": "request_approval"|"complete", "reason": "<short>"}\n\n'
                  f"DRAFT:\n{ctx['draft']}")
        text = await sc.llm("review", SYSTEM, prompt, 80)
        decision = _parse_json(text) or {}
        if decision.get("action") not in ("request_approval", "complete"):
            decision = {"action": "request_approval", "reason": f"fallback (unparseable: {text[:60]})"}
    ctx["review_decision"] = decision
    if decision["action"] == "request_approval":
        return Outcome({"decision": decision}, ctx, "wait_approval")
    return Outcome({"decision": decision}, ctx, "step", "publish")


async def publish(sc: StepContext) -> Outcome:
    ctx = dict(sc.context)
    report = ctx["draft"]
    sha = hashlib.sha256(report.encode()).hexdigest()
    await sc.save_report(report, sha)        # idempotent upsert keyed by job_id
    await sc.inject_faults()
    fault = sc.params.get("faults", {}).get("publish", {}).get(str(sc.attempt))
    title = (report.splitlines() or ["report"])[0].lstrip("# ")[:120]
    pub = await sc.call("publish", "register_publication", "pubsvc",
                        lambda: tools.publish(sc.job_id, sha, title, sc.timeout_s, fault))
    ctx["publication"] = pub
    return Outcome({"publication_id": pub["publication_id"], "replayed": pub.get("replayed", False),
                    "sha256": sha}, ctx, "succeed")


async def reconcile_publish(sc: StepContext) -> Outcome | None:
    """Last resort once every publish attempt has failed: look the publication up by its key. If an
    attempt did register it and only the acknowledgements were lost, the job has in fact succeeded."""
    ctx = dict(sc.context)
    sha = hashlib.sha256(ctx["draft"].encode()).hexdigest()
    pub = await sc.call("publish", "find_publication", "pubsvc",
                        lambda: tools.find_publication(sc.job_id, sha, 2.0))
    if pub is None:
        return None
    ctx["publication"] = pub
    return Outcome({"publication_id": pub["publication_id"], "replayed": True, "reconciled": True,
                    "sha256": sha}, ctx, "succeed")


STEPS = {f.__name__: f for f in (fetch_docs, agent_decide, read_doc, draft, review_decide, publish)}
