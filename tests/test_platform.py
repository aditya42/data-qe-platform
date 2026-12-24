import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pytest
from fastapi.testclient import TestClient

from qe.agent import remember, run
from qe.api import app
from qe.rules import Batch, check
from qe.sources import kafka, postgres


@pytest.fixture(autouse=True)
def local(tmp_path, monkeypatch):
    monkeypatch.setenv("QE_DB", str(tmp_path / "test.db"))
    monkeypatch.delenv("QE_CHAT_URL", raising=False)


@pytest.fixture
def data():
    return json.loads(Path("examples/valid.json").read_text())


def test_clean(data):
    assert run(Batch(**data))["status"] == "PASS"


@pytest.mark.parametrize(
    "field,value,rule",
    [
        ("cents", True, "schema"),
        ("cents", 0, "schema"),
        ("cents", 1.5, "schema"),
        ("currency", "usd", "schema"),
        ("time", "2026-01-10T10:31:00Z", "freshness"),
        ("time", "2026-01-09T00:00:00Z", "freshness"),
        ("time", "2026-01-10T10:00:00", "schema"),
        ("account", "unknown", "account"),
        ("id", "r1", "duplicate"),
        ("currency", "EUR", "parent"),
        ("parent", "r1", "parent"),
        ("parent", None, "parent"),
        ("cents", 401, "over_refund"),
    ],
)
def test_rules(data, field, value, rule):
    data["transactions"][2][field] = value
    assert rule in {i["rule"] for i in check(Batch(**data))}


def test_empty(data):
    data["transactions"] = []
    assert {i["rule"] for i in check(Batch(**data))} == {"unexpected", "empty"}


def test_ledger(data):
    data["ledger"].append(data["ledger"][0])
    data["ledger"][1]["id"] = "other"
    assert {i["rule"] for i in check(Batch(**data))} == {
        "duplicate",
        "missing",
        "unexpected",
    }


def test_api():
    c = TestClient(app)
    assert c.get("/").status_code == 200
    assert c.post("/validate", json={}).status_code == 422
    result = c.post("/validate", json=c.get("/examples/incident").json()).json()
    assert result["counts"] == {"missing": 1, "mismatch": 1, "over_refund": 1}
    assert result["investigation"]["missing"]["events"]["timeout"] == 1


@pytest.mark.parametrize("file", sorted(Path("regressions").glob("*.json")))
def test_replay(file):
    case = json.loads(file.read_text())
    assert case["expected"]
    assert check(Batch(**case["batch"])) == case["expected"]


@pytest.mark.parametrize(
    "reply,mode",
    [
        ('{"over_refund":"Check race"}', "model"),
        ("{}", "local_fallback"),
        ("bad", "local_fallback"),
    ],
)
def test_inference(data, monkeypatch, reply, mode):
    data["transactions"][2]["cents"] = 401
    data["ledger"][2]["cents"] = 401
    remember("1", "over_refund", "private finding")
    monkeypatch.setenv("QE_MODEL", "test")
    monkeypatch.setenv("QE_CHAT_URL", "http://localhost/mock")
    response = httpx.Response(
        200,
        request=httpx.Request("POST", "http://localhost"),
        json={"choices": [{"message": {"content": reply}}]},
    )
    with patch("qe.agent.httpx.post", return_value=response) as post:
        result = run(Batch(**data))
    assert result["mode"] == mode and result["status"] == "FAIL"
    assert result["investigation"]["over_refund"]["prior"] == ["private finding"]
    body = str(post.call_args.kwargs["json"])
    assert "private finding" not in body and "p1" not in body


def test_sources(data, monkeypatch):
    monkeypatch.setenv("QE_DSN", "test")
    monkeypatch.setenv("QE_BROKERS", "test")
    with patch("psycopg.connect") as db:
        db.return_value.__enter__.return_value.execute.return_value.fetchone.return_value = (
            data,
        )
        assert postgres("w") == Batch(**data)
    with patch("kafka.KafkaConsumer") as consumer:
        consumer.return_value.__iter__.return_value = [
            MagicMock(value=json.dumps(data).encode())
        ]
        assert list(kafka("topic")) == [Batch(**data)]
        consumer.return_value.close.assert_called_once()
