# Data QE Platform

Reconcile payment events with ledger postings, investigate discrepancies and turn confirmed incidents into regression tests. The demo uses synthetic data and works without cloud credentials.

## Run locally

Use Python 3.12 from the repository root.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-sources.txt
python -m pytest -q
uvicorn qe.api:app --reload
```

Open [the dashboard](http://127.0.0.1:8000) or [OpenAPI docs](http://127.0.0.1:8000/docs). The posting incident has three findings. Select **Balanced ledger** for a passing run. In **Excess refund**, change both 401 values to 400 and validate again. Two refunds of 600 and 400 now match a payment of 1,000 cents.

Docker alternative (local demo only)

```bash
docker build -t data-qe .
docker run --rm -p 127.0.0.1:8000:8000 data-qe
```

## Quality gates

```bash
python -m qe examples/valid.json
python -m qe examples/incident.json
curl -s -H 'Content-Type: application/json' --data-binary @examples/incident.json http://127.0.0.1:8000/validate
```

The CLI exits 0 for a pass and nonzero on findings or input errors. HTTP 200 returns a report with PASS or FAIL. Invalid envelopes return 422. CI replays reviewed fixtures and validates the clean example on pushes and pull requests. Connect the CLI to a real snapshot in your own pipeline to gate live data.

## Contract and assumptions

Each batch is a closed window with its own account list, all original payments and related refunds, and exactly one ledger posting per source ID. Include historical refunds to enforce lifetime limits. An empty window fails. This example models a single posting per event, not double-entry accounting.

| Check | Failure condition |
|---|---|
| Schema | Invalid fields, nonpositive or fractional minor units, invalid currency format or missing timezone |
| Completeness and uniqueness | Empty dataset, missing posting, extra posting or repeated ID |
| Account integrity | Source account absent from the supplied snapshot |
| Refund rules | Invalid original, wrong account or currency, reversed chronology or cumulative excess |
| Reconciliation | Different account, amount, currency, kind or parent |
| Freshness | Future event or age above max_age_seconds relative to as_of (default 3,600) |

See [the sample contract](examples/incident.json). Supply a trustworthy as_of for live checks. Invalid rows are excluded from matching and can also produce downstream findings. The first valid row for a duplicate ID is used for comparisons. Each side accepts up to 10,000 rows.

## Investigation

LangGraph runs validation → evidence retrieval → investigation. Local mode groups failures, correlates event tags by ID and retrieves the three most recent confirmed causes per rule from SQLite. These are investigation leads. A shared rule does not establish a shared cause.

To enable model hypotheses, set QE_CHAT_URL to a trusted OpenAI-compatible chat completions endpoint and QE_MODEL to its model name. Set QE_API_KEY only when required. Only rule names, event counts and prior-case counts enter the model prompt. Keep external tracing disabled for sensitive runs. Model errors or invalid responses fall back to local guidance. Model output never changes the gate or executes code.

After independently confirming a cause, record it locally. Each filename stem and rule identify a case. Use unique filenames. QE_DB defaults to quality.db.

```bash
python -m qe examples/over_refund.json --confirm over_refund "Second refund ignored the earlier partial refund"
python -m qe examples/incident.json
```

## Prevent recurrence

1. Reproduce a confirmed incident with synthetic data. Run the command below. Exit 1 is expected.
2. Inspect the generated JSON. Verify the exact findings against the business requirement. Add a rule and a failing test first if the defect was missed.
3. Copy the reviewed file into regressions/ under a unique name and submit it for code review. Pytest automatically discovers each fixture. A missing or changed finding breaks CI.

```bash
python -m qe examples/incident.json --draft artifacts/incident.json
```

Drafts include full input snapshots. Never commit production data or secrets. Regression replay checks detector behavior. To verify the upstream repair, validate the corrected snapshot separately.

## Optional source adapters

Install requirements-sources.txt. Both adapters take the same complete batch as the HTTP endpoint.

- **PostgreSQL** — Set QE_DSN to a read-only connection. Use a table created with `CREATE TABLE qe_windows (window_id text PRIMARY KEY, payload jsonb NOT NULL);`. Run `python -m qe.sources postgres window-1`.
- **Kafka** — Set QE_BROKERS to comma-separated local brokers. Run `python -m qe.sources kafka settlement-windows`. Each value is a UTF-8 JSON snapshot. The diagnostic reader replays retained messages from earliest without committing offsets, stops after five idle seconds and exits 2 if empty. Use a dedicated test topic.

## Deployment boundaries

This is a local reference implementation. The HTTP service has no authentication and returns prior case notes. Keep it private. Add authorization, request limits, data retention controls and broker transport security before shared deployment. Docker history is ephemeral unless QE_DB points to a mounted writable volume.
