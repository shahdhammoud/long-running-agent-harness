"""Configuration. Every knob has a documented default and can be overridden by env vars."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env", override=False)


def _f(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _i(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class RetryPolicy:
    timeout_s: float
    max_attempts: int
    backoff_base_s: float = 0.5
    backoff_max_s: float = 8.0

    def backoff(self, attempt: int, jitter: float) -> float:
        """Exponential backoff after attempt `attempt` (1-based), +/-20% jitter (jitter in [0,1))."""
        base = min(self.backoff_max_s, self.backoff_base_s * (2 ** (attempt - 1)))
        return base * (0.8 + 0.4 * jitter)


def _policy(step: str, timeout: float, attempts: int, base: float = 0.5, cap: float = 8.0) -> RetryPolicy:
    s = step.upper()
    return RetryPolicy(
        timeout_s=_f(f"STEP_{s}_TIMEOUT_S", timeout),
        max_attempts=_i(f"STEP_{s}_MAX_ATTEMPTS", attempts),
        backoff_base_s=_f(f"STEP_{s}_BACKOFF_BASE_S", _f("BACKOFF_BASE_S", base)),
        backoff_max_s=_f(f"STEP_{s}_BACKOFF_MAX_S", cap),
    )


@dataclass(frozen=True)
class Settings:
    database_url: str = os.environ.get("DATABASE_URL", "postgresql://harness:harness@127.0.0.1:55432/harness")
    pubsvc_url: str = os.environ.get("PUBSVC_URL", "http://127.0.0.1:8090")
    api_port: int = _i("API_PORT", 8080)

    # --- leases / failure detection
    lease_ttl_s: float = _f("LEASE_TTL_S", 5.0)
    heartbeat_s: float = _f("HEARTBEAT_S", 1.0)
    sweep_interval_s: float = _f("SWEEP_INTERVAL_S", 0.25)
    poll_interval_s: float = _f("POLL_INTERVAL_S", 0.2)

    # --- workload control
    max_active_steps: int = _i("MAX_ACTIVE_STEPS", 4)          # global concurrently executing steps
    max_active_per_tenant: int = _i("MAX_ACTIVE_PER_TENANT", 2)  # per-tenant concurrently executing steps
    max_queued: int = _i("MAX_QUEUED", 200)                      # admitted, not finished, not waiting jobs
    max_queued_per_tenant: int = _i("MAX_QUEUED_PER_TENANT", 100)
    max_waiting: int = _i("MAX_WAITING", 500)                    # jobs waiting for approval (no slot, but bounded)
    sched_policy: str = os.environ.get("SCHED_POLICY", "fair")  # fair | fifo
    aging_s_per_priority: float = _f("AGING_S_PER_PRIORITY", 10.0)  # +1 priority per 10 s of waiting
    worker_slots: int = _i("WORKER_SLOTS", 4)                    # executor tasks per worker process

    # --- job defaults
    default_deadline_s: float = _f("DEFAULT_DEADLINE_S", 600.0)
    default_priority: int = _i("DEFAULT_PRIORITY", 5)
    max_agent_steps: int = _i("MAX_AGENT_STEPS", 8)        # agent decisions per job
    max_job_tokens: int = _i("MAX_JOB_TOKENS", 60000)      # token budget per job
    max_revisions: int = _i("MAX_REVISIONS", 1)            # re-drafts after rejection

    # --- LLM
    llm_base_url: str = os.environ.get("LLM_BASE_URL", "")
    llm_api_key: str = os.environ.get("LLM_API_KEY", "")
    llm_model: str = os.environ.get("LLM_MODEL", "qwen3.8")
    llm_disable_thinking: bool = os.environ.get("LLM_DISABLE_THINKING", "1") == "1"
    llm_price_in: float = _f("LLM_PRICE_IN", 0.0)    # USD per 1M tokens
    llm_price_out: float = _f("LLM_PRICE_OUT", 0.0)

    publish_idempotency: bool = os.environ.get("PUBLISH_IDEMPOTENCY", "1") == "1"

    policies: dict = field(default_factory=lambda: {
        "fetch_docs": _policy("fetch_docs", 10, 4),
        "agent_decide": _policy("agent_decide", 60, 3),
        "read_doc": _policy("read_doc", 60, 3),
        "draft": _policy("draft", 120, 3),
        "review_decide": _policy("review_decide", 60, 3),
        "publish": _policy("publish", 3, 6),
    })


TERMINAL = ("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT")
NON_TERMINAL = ("QUEUED", "RUNNING", "WAITING_EVENT")


def settings() -> Settings:
    return Settings()
