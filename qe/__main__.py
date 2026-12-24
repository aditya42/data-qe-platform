import argparse
import json
import sys
from pathlib import Path

from .agent import remember, run
from .rules import Batch, check


def main():
    parser = argparse.ArgumentParser(
        description="Validate a settlement window or capture a confirmed regression"
    )
    parser.add_argument("file", type=Path)
    parser.add_argument(
        "--draft", type=Path, help="Write a local replay fixture for review"
    )
    parser.add_argument("--confirm", nargs=2, metavar=("RULE", "CAUSE"))
    args = parser.parse_args()
    batch = Batch.model_validate_json(args.file.read_bytes())
    if args.confirm:
        rule, cause = args.confirm
        if rule not in {i["rule"] for i in check(batch)}:
            parser.error("Rule did not fire")
        remember(args.file.stem, rule, cause)
        return 0
    report = run(batch)
    if args.draft:
        if not report["issues"]:
            parser.error("No failures to capture")
        fixture = {"batch": batch.model_dump(mode="json"), "expected": report["issues"]}
        args.draft.parent.mkdir(parents=True, exist_ok=True)
        with args.draft.open("x") as output:
            json.dump(fixture, output, indent=2)
    print(json.dumps(report, indent=2))
    return int(bool(report["issues"]))


if __name__ == "__main__":
    sys.exit(main())
