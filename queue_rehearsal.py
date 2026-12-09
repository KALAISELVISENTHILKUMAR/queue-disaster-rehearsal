"""Replay synthetic work receipts. No connection to a task broker."""
import argparse
import json
import sys

from rehearsal import replay


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", help="JSON timeline")
    parser.add_argument("--fail-on-dead-letter", action="store_true")
    args = parser.parse_args(argv)
    try:
        with open(args.scenario, encoding="utf-8") as file:
            result = replay(json.load(file))
    except (OSError, ValueError) as exc:
        print(f"Invalid scenario: {exc}", file=sys.stderr)
        return 2
    except RuntimeError as exc:
        print(f"Invariant violation: {exc}", file=sys.stderr)
        return 3
    print(json.dumps(result, sort_keys=True, indent=2))
    return int(args.fail_on_dead_letter and any(row["state"] == "dead_letter" for row in result["jobs"].values()))


if __name__ == "__main__":
    sys.exit(main())
