"""Optional quality check of the reports produced by the real-LLM runs, scored by a *different*
model (JUDGE_* in .env, OpenRouter). LLM output quality is not the focus of the assignment; this
only shows that the real-model path produces grounded output, and that the cost is tracked.

    PYTHONPATH=. .venv/bin/python experiments/judge_reports.py
"""
from __future__ import annotations

import json
import os
import re

import httpx

from experiments.common import RESULTS, save
from harness.config import ROOT

DOCS = "\n\n".join(p.read_text() for p in sorted((ROOT / "data/docs/q3-ops").glob("*.md")))
PROMPT = """You are grading a business report written by another model from the SOURCE documents.
Score 1-5 for: faithfulness (no claims absent from the sources; numbers correct), coverage (main issues covered),
structure (requested sections: Summary, Key findings, Risks, Recommendations). List any unsupported claims.
Reply with JSON only: {{"faithfulness": n, "coverage": n, "structure": n, "unsupported_claims": ["..."]}}

SOURCE:
{docs}

REPORT:
{report}"""


def main() -> None:
    d = json.loads((RESULTS / "real_llm_run.json").read_text())
    pin, pout = float(os.environ.get("JUDGE_PRICE_IN", 0)), float(os.environ.get("JUDGE_PRICE_OUT", 0))
    out = []
    with httpx.Client(base_url=os.environ["JUDGE_BASE_URL"], timeout=120,
                      headers={"Authorization": f"Bearer {os.environ['JUDGE_API_KEY']}"}) as c:
        for r in d["runs"]:
            report = r.get("report") or json.dumps(r.get("report"))
            if not r.get("report"):
                continue
            resp = c.post("/chat/completions", json={
                "model": os.environ["JUDGE_MODEL"], "temperature": 0,
                "messages": [{"role": "user", "content": PROMPT.format(docs=DOCS, report=report)}]})
            resp.raise_for_status()
            data = resp.json()
            text = data["choices"][0]["message"]["content"]
            u = data.get("usage", {})
            m = re.search(r"\{.*\}", text, re.S)
            out.append({"run": r["name"], "job_id": r["job_id"], "scores": json.loads(m.group(0)) if m else text,
                        "judge_tokens_in": u.get("prompt_tokens"), "judge_tokens_out": u.get("completion_tokens"),
                        "judge_cost_usd": (u.get("prompt_tokens", 0) * pin + u.get("completion_tokens", 0) * pout) / 1e6})
            print(out[-1])
    save("judge_reports", {"judge_model": os.environ["JUDGE_MODEL"], "results": out})


if __name__ == "__main__":
    main()
