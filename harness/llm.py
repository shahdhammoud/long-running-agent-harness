"""LLM backends: a real OpenAI-compatible client and a deterministic simulator.

Error classification (used by the retry policy):
  transient: timeouts, connection errors, HTTP 408/409(lock)/425/429/5xx, malformed body
  permanent: other HTTP 4xx (bad request, auth, model not found)
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import random
import re

import httpx

from .config import settings


class TransientError(Exception):
    pass


class PermanentError(Exception):
    pass


def classify_http(exc: Exception) -> Exception:
    if isinstance(exc, (TransientError, PermanentError)):
        return exc
    if isinstance(exc, (httpx.TimeoutException, httpx.TransportError, asyncio.TimeoutError)):
        return TransientError(f"{type(exc).__name__}: {exc}")
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        if code in (408, 425, 429) or code >= 500:
            return TransientError(f"HTTP {code}")
        return PermanentError(f"HTTP {code}: {exc.response.text[:200]}")
    return TransientError(f"{type(exc).__name__}: {exc}")


def approx_tokens(text: str) -> int:
    return max(1, len(text) // 4)


class RealLLM:
    backend = "real"

    def __init__(self) -> None:
        s = settings()
        self.s = s
        self.client = httpx.AsyncClient(base_url=s.llm_base_url, timeout=httpx.Timeout(180, connect=10),
                                        headers={"Authorization": f"Bearer {s.llm_api_key}"}, trust_env=False)

    async def complete(self, purpose: str, messages: list[dict], max_tokens: int, sim: dict, seed: str):
        body = {"model": self.s.llm_model, "messages": messages, "max_tokens": max_tokens, "temperature": 0.2}
        if self.s.llm_disable_thinking:
            body["chat_template_kwargs"] = {"enable_thinking": False}
        try:
            r = await self.client.post("/chat/completions", json=body)
            r.raise_for_status()
            data = r.json()
            text = data["choices"][0]["message"].get("content") or ""
            u = data.get("usage") or {}
            return text, int(u.get("prompt_tokens", 0)), int(u.get("completion_tokens", 0))
        except Exception as e:  # noqa: BLE001
            raise classify_http(e) from e


class SimLLM:
    """Deterministic simulator. Delay/jitter come from the job's `sim` params; outputs are
    produced from the prompt so the agent loop behaves like the real one."""
    backend = "sim"

    async def complete(self, purpose: str, messages: list[dict], max_tokens: int, sim: dict, seed: str):
        rng = random.Random(hashlib.sha256(seed.encode()).hexdigest())
        delay = float(sim.get("llm_delay_s", 0.2))
        jitter = float(sim.get("jitter", 0.2))
        await asyncio.sleep(max(0.0, delay * (1 + jitter * (2 * rng.random() - 1))))
        if rng.random() < float(sim.get("llm_error_rate", 0.0)):
            raise TransientError("sim: injected HTTP 503")
        prompt = messages[-1]["content"]
        if purpose == "decide":
            unread = re.findall(r"^- \[ \] (\S+)", prompt, re.M)
            text = json.dumps({"action": "read_doc", "doc_id": unread[0]} if unread else {"action": "write_draft"})
        elif purpose == "extract":
            body = prompt.split("DOCUMENT:", 1)[-1].strip().splitlines()
            facts = [ln.strip("-* ").strip() for ln in body if len(ln.strip()) > 30][:4]
            text = "\n".join(f"- {f[:160]}" for f in facts) or "- (no relevant facts)"
        elif purpose == "draft":
            notes = prompt.split("NOTES:", 1)[-1].strip()
            text = "# Report\n\n## Summary\nSimulated report built from the collected notes.\n\n## Findings\n" + notes[:2000]
        elif purpose == "review":
            text = json.dumps({"action": "request_approval", "reason": "sim: default to human review"})
        else:
            text = "ok"
        return text, sum(approx_tokens(m["content"]) for m in messages), approx_tokens(text)


_real: RealLLM | None = None
_sim = SimLLM()


def get_llm(kind: str):
    global _real
    if kind == "real":
        if _real is None:
            _real = RealLLM()
        return _real
    return _sim
