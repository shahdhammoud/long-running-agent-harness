"""Launch / kill the harness processes locally (used by experiments and tests).

    python -m harness.devstack up        # pubsvc + api + 1 worker, logs in runs/logs/
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import httpx

from .config import ROOT

PY = sys.executable
LOGS = ROOT / "runs" / "logs"


class Stack:
    def __init__(self, env: dict | None = None, tag: str = "dev", api_port: int = 8080, pub_port: int = 8090):
        self.base_env = {**os.environ, **(env or {})}
        self.base_env["PUBSVC_URL"] = f"http://127.0.0.1:{pub_port}"
        self.base_env.setdefault("PYTHONUNBUFFERED", "1")
        self.api_port, self.pub_port = api_port, pub_port
        self.tag = tag
        self.procs: dict[str, subprocess.Popen] = {}
        LOGS.mkdir(parents=True, exist_ok=True)

    @property
    def api(self) -> str:
        return f"http://127.0.0.1:{self.api_port}"

    @property
    def pub(self) -> str:
        return f"http://127.0.0.1:{self.pub_port}"

    def _spawn(self, name: str, args: list[str], env: dict | None = None) -> subprocess.Popen:
        log = open(LOGS / f"{self.tag}-{name}.log", "ab")
        p = subprocess.Popen(args, cwd=ROOT, env={**self.base_env, **(env or {})}, stdout=log,
                             stderr=subprocess.STDOUT, start_new_session=True)
        self.procs[name] = p
        return p

    def start_pubsvc(self) -> None:
        self._spawn("pubsvc", [PY, "-m", "uvicorn", "harness.pubsvc:app", "--port", str(self.pub_port),
                               "--log-level", "warning"])
        self._wait_http(f"{self.pub}/health")

    def start_api(self) -> None:
        self._spawn("api", [PY, "-m", "uvicorn", "harness.api:app", "--port", str(self.api_port),
                            "--log-level", "warning"])
        self._wait_http(f"{self.api}/health")

    def start_worker(self, worker_id: str = "w1", env: dict | None = None, wait_ready: bool = True) -> float:
        """Start a worker; returns wall time at spawn. Waits for *this* incarnation's ready line."""
        t = time.time()
        f = LOGS / f"{self.tag}-{worker_id}.log"
        offset = f.stat().st_size if f.exists() else 0
        self._spawn(worker_id, [PY, "-m", "harness.worker"], {"WORKER_ID": worker_id, **(env or {})})
        if wait_ready:
            self.wait_log(worker_id, "worker ready", offset=offset)
        return t

    def wait_log(self, name: str, needle: str, timeout: float = 20, offset: int = 0) -> None:
        f = LOGS / f"{self.tag}-{name}.log"
        start_size = offset
        end = time.time() + timeout
        while time.time() < end:
            if f.exists() and needle in f.read_bytes()[start_size:].decode(errors="ignore"):
                return
            time.sleep(0.05)
        raise TimeoutError(f"{name}: '{needle}' not seen")

    def kill(self, name: str, sig: int = signal.SIGKILL) -> None:
        p = self.procs.pop(name, None)
        if p and p.poll() is None:
            os.killpg(p.pid, sig)
            p.wait(10)

    def alive(self, name: str) -> bool:
        p = self.procs.get(name)
        return p is not None and p.poll() is None

    def down(self) -> None:
        for n in list(self.procs):
            self.kill(n, signal.SIGKILL)

    @staticmethod
    def _wait_http(url: str, timeout: float = 20) -> None:
        end = time.time() + timeout
        while time.time() < end:
            try:
                if httpx.get(url, timeout=1, trust_env=False).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(0.1)
        raise TimeoutError(url)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.down()


def reset_db() -> None:
    import asyncio

    from . import db

    async def _r():
        c = await db.connect()
        await db.reset_all(c)
        await c.close()
    asyncio.run(_r())


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "up"
    if cmd == "reset":
        reset_db()
    elif cmd == "up":
        st = Stack(tag="dev")
        st.start_pubsvc()
        st.start_api()
        st.start_worker("w1")
        print(f"api {st.api}  pubsvc {st.pub}  logs {LOGS}  (Ctrl-C to stop)")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            st.down()
