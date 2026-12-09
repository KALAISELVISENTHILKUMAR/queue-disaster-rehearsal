"""Evaluate one bounded local model per input line. No network or system changes."""
import argparse
import hashlib
import json
import re
import sys

from rehearsal import replay

LIMIT = 128 * 1024  # Includes JSONL newline.
ID = re.compile(r"[a-zA-Z0-9_.-]{1,64}\Z")


def obj(pairs):
    result = {}
    for k, v in pairs:
        if k in result:
            raise ValueError("duplicate field")
        result[k] = v
    return result


def nonfinite(_value):
    raise ValueError("non-finite number")


def invalid(request_id, reason):
    return {"request_id": request_id, "decision": "invalid", "reason": reason}


def run(source, sink, options):
    worst, received = 0, False
    while raw := source.readline(LIMIT + 1):
        received = True
        request_id = None
        if len(raw) > LIMIT:
            while raw and not raw.endswith(b"\n"):
                raw = source.readline(LIMIT + 1)
            response = invalid(None, "record exceeds 128 KiB")
        else:
            try:
                value = json.loads(raw.decode("utf-8"), object_pairs_hook=obj, parse_constant=nonfinite)
                if isinstance(value, dict) and isinstance(value.get("request_id"), str) and ID.fullmatch(value["request_id"]):
                    request_id = value["request_id"]
                if request_id is None or set(value) != {"request_id", "model"}:
                    raise ValueError("request shape")
                model = value["model"]
                if not isinstance(model, dict):
                    raise ValueError("model must be object")
                pin = hashlib.sha256(json.dumps(model, sort_keys=True, separators=(",", ":"),
                                                ensure_ascii=True, allow_nan=False).encode("ascii")).hexdigest()
                report, blocked = evaluate(model, options)
                response = {"request_id": request_id, "decision": "block" if blocked else "pass",
                            "model_sha256": pin, "report": report}
            except (ValueError, TypeError, KeyError, OverflowError, RecursionError) as exc:
                response = invalid(request_id, type(exc).__name__ + ": request or model rejected")
            except RuntimeError:
                response = invalid(request_id, "model invariant violation")
        worst = max(worst, {"pass": 0, "block": 1, "invalid": 2}[response["decision"]])
        print(json.dumps(response, sort_keys=True, allow_nan=False), file=sink, flush=True)
    return worst if received else 2


def evaluate(model, options):
    result = replay(model)
    return result, any(row["state"] == "dead_letter" for row in result["jobs"].values())

def main():
    parser = argparse.ArgumentParser(description=__doc__)

    try:
        return run(sys.stdin.buffer, sys.stdout, parser.parse_args())
    except BrokenPipeError:
        return 2


if __name__ == "__main__":
    sys.exit(main())
