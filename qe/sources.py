"""Read a complete JSON settlement snapshot per row or message."""

import os

from .rules import Batch


def postgres(window_id):
    import psycopg

    with psycopg.connect(os.environ["QE_DSN"]) as conn:
        row = conn.execute(
            "SELECT payload FROM qe_windows WHERE window_id=%s", (window_id,)
        ).fetchone()
        if not row:
            raise LookupError(window_id)
        return Batch.model_validate(row[0])


def kafka(topic):
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=os.environ["QE_BROKERS"].split(","),
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        consumer_timeout_ms=5000,
    )
    try:
        for record in consumer:
            yield Batch.model_validate_json(record.value)
    finally:
        consumer.close()


if __name__ == "__main__":
    import argparse
    import json

    from .agent import run

    parser = argparse.ArgumentParser()
    parser.add_argument("source", choices=["postgres", "kafka"])
    parser.add_argument("name")
    args = parser.parse_args()
    windows = [postgres(args.name)] if args.source == "postgres" else kafka(args.name)
    status = 2
    for batch in windows:
        report = run(batch)
        print(json.dumps(report), flush=True)
        status = int(status == 1 or report["status"] == "FAIL")
    raise SystemExit(status)
