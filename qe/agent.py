"""Only categorical evidence leaves the process when inference is enabled."""

import json
import os
import sqlite3
from collections import Counter, defaultdict
from typing import TypedDict

import httpx
from langgraph.graph import END, START, StateGraph

from .rules import Batch, check

GUIDE = {
    "empty": "Check upstream extraction and window boundaries",
    "schema": "Compare producer schema with the ingestion contract",
    "duplicate": "Inspect replay offsets and idempotency keys",
    "account": "Verify account snapshot and foreign keys",
    "parent": "Trace the payment reference, timestamp, account and currency",
    "freshness": "Check consumer lag and clock drift",
    "missing": "Check posting retries and dead-letter queue",
    "unexpected": "Check source filtering and duplicate consumers",
    "over_refund": "Recompute cumulative refunds and inspect concurrent updates",
    "mismatch": "Compare posting transformations and amount units",
}


class State(TypedDict, total=False):
    batch: Batch
    issues: list
    evidence: dict
    report: dict


def connect():
    db = sqlite3.connect(os.getenv("QE_DB", "quality.db"), timeout=10)
    db.execute(
        "CREATE TABLE IF NOT EXISTS defects (case_id TEXT, rule TEXT, cause TEXT, PRIMARY KEY(case_id,rule))"
    )
    return db


def remember(case_id, rule, cause):
    if rule not in GUIDE or not cause.strip():
        raise ValueError("Unknown rule or empty cause")
    with connect() as db:
        db.execute(
            "INSERT OR REPLACE INTO defects VALUES(?,?,?)", (case_id, rule, cause)
        )


def correlate(s):
    signals = defaultdict(Counter)
    for issue in s["issues"]:
        signals[issue["rule"]].update(s["batch"].logs.get(issue["key"], []))
    evidence = {}
    with connect() as db:
        for rule, events in signals.items():
            prior = db.execute(
                "SELECT cause FROM defects WHERE rule=? ORDER BY rowid DESC LIMIT 3",
                (rule,),
            ).fetchall()
            evidence[rule] = {
                "events": dict(events),
                "prior": [r[0] for r in prior],
                "next_check": GUIDE[rule],
            }
    return {"evidence": evidence}


def infer(evidence):
    payload = {
        rule: {"events": v["events"], "previous_cases": len(v["prior"])}
        for rule, v in evidence.items()
    }
    headers = {}
    if key := os.getenv("QE_API_KEY"):
        headers["Authorization"] = "Bearer " + key
    response = httpx.post(
        os.environ["QE_CHAT_URL"],
        headers=headers,
        timeout=12,
        json={
            "model": os.environ["QE_MODEL"],
            "temperature": 0,
            "messages": [
                {
                    "role": "system",
                    "content": "Investigate payment validation failures. Return only a JSON object mapping each supplied rule to one short hypothesis and a verification step. Distinguish correlation from proof. Never approve a release.",
                },
                {"role": "user", "content": json.dumps(payload)},
            ],
        },
    )
    response.raise_for_status()
    result = json.loads(response.json()["choices"][0]["message"]["content"])
    if (
        not isinstance(result, dict)
        or result.keys() != payload.keys()
        or not all(isinstance(x, str) and x.strip() for x in result.values())
    ):
        raise ValueError("Invalid model response")
    return {k: v[:600] for k, v in result.items()}


def diagnose(s):
    issues = s["issues"]
    evidence = s["evidence"]
    mode = "local"
    if evidence and os.getenv("QE_CHAT_URL"):
        try:
            hypotheses = infer(evidence)
            for rule, value in hypotheses.items():
                evidence[rule]["hypothesis"] = value
            mode = "model"
        except (httpx.HTTPError, ValueError, KeyError, TypeError, IndexError):
            mode = "local_fallback"
    return {
        "report": {
            "status": "FAIL" if issues else "PASS",
            "issues": issues,
            "counts": dict(Counter(i["rule"] for i in issues)),
            "investigation": evidence,
            "mode": mode,
        }
    }


flow = StateGraph(State)
flow.add_node("validate", lambda s: {"issues": check(s["batch"])})
flow.add_node("retrieve", correlate)
flow.add_node("investigate", diagnose)
flow.add_edge(START, "validate")
flow.add_edge("validate", "retrieve")
flow.add_edge("retrieve", "investigate")
flow.add_edge("investigate", END)
agent = flow.compile()


def run(batch):
    return agent.invoke({"batch": batch})["report"]
