"""Validate a closed settlement window. Amounts are integer minor units."""

from collections import Counter
from typing import Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    ValidationError,
)


class Schema(BaseModel):
    model_config = ConfigDict(extra="forbid", str_min_length=1)


class Entry(Schema):
    id: str
    account: str
    cents: StrictInt = Field(gt=0)
    currency: str = Field(pattern="^[A-Z]{3}$")
    kind: Literal["payment", "refund"]
    parent: str | None = None


class Transaction(Entry):
    time: AwareDatetime


class Batch(Schema):
    as_of: AwareDatetime
    max_age_seconds: StrictInt = Field(default=3600, gt=0)
    accounts: list[str]
    transactions: list[dict] = Field(max_length=10000)
    ledger: list[dict] = Field(max_length=10000)
    logs: dict[
        str, list[Literal["retry", "timeout", "mapping_error", "consumer_lag"]]
    ] = Field(default_factory=dict)


def check(batch: Batch):
    issues = []

    def fail(rule, key, detail):
        issues.append({"rule": rule, "key": key, "detail": detail})

    def index(rows, model, source):
        result = {}
        if not rows:
            fail("empty", source, "Expected a non-empty settlement window")
        for i, row in enumerate(rows):
            try:
                if model is Transaction and not isinstance(row.get("time"), str):
                    fail("schema", f"{source}[{i}]", "Expected ISO timestamp")
                    continue
                item = model.model_validate(row)
            except ValidationError as exc:
                fail("schema", f"{source}[{i}]", str(exc.errors()[0]["loc"])[:120])
                continue
            if item.id in result:
                fail("duplicate", item.id, source)
            else:
                result[item.id] = item
        return result

    accounts = set(batch.accounts)
    tx = index(batch.transactions, Transaction, "transactions")
    ledger = index(batch.ledger, Entry, "ledger")
    refunds = Counter()
    for key, row in tx.items():
        if row.account not in accounts:
            fail("account", key, "Unknown account")
        age = (batch.as_of - row.time).total_seconds()
        if age < 0 or age > batch.max_age_seconds:
            fail("freshness", key, f"Age {age:g}s outside window")
        if row.kind == "payment":
            if row.parent is not None:
                fail("parent", key, "Payment cannot reference another payment")
        else:
            original = tx.get(row.parent)
            if (
                not original
                or original.kind != "payment"
                or original.account != row.account
                or original.currency != row.currency
                or original.time > row.time
            ):
                fail("parent", key, "Missing or incompatible original payment")
            else:
                refunds[original.id] += row.cents
        if key not in ledger:
            fail("missing", key, "Absent from ledger")
        else:
            fields = [
                f
                for f in Entry.model_fields
                if getattr(row, f) != getattr(ledger[key], f)
            ]
            if fields:
                fail("mismatch", key, ", ".join(fields))
    for key, total in refunds.items():
        if total > tx[key].cents:
            fail("over_refund", key, "Combined refunds exceed original payment")
    for key in sorted(ledger.keys() - tx.keys()):
        fail("unexpected", key, "Ledger entry without source")
    return issues
