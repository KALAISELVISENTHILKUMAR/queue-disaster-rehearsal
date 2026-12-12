"""Run the trusted synthetic gate matrix via both supported entry points."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent
MATRIX = (("recovery", 0, "pass"), ("dead-letter", 1, "block"),
          ("malformed", 2, "invalid"))


def check(ok, reason):
    if not ok:
        raise SystemExit(reason)


def execute(entry, *args, payload=None):
    return subprocess.run([sys.executable, "-B", entry, *map(str, args)], cwd=ROOT,
                          input=payload, text=True, capture_output=True, timeout=8, check=False)


def main():
    blocked = json.loads((ROOT / "fixtures/crash-retry.json").read_text(encoding="utf-8"))
    recovery = {**blocked, "events": [row for row in blocked["events"] if row["key"] == "receipt"]}
    models = (recovery, blocked, {"max_attempts": 2, "events": []})
    summary = ["## Queue recovery fixture gate", "",
               "| Synthetic fixture | File CLI exit | Stream exit | Decision |",
               "| --- | ---: | ---: | --- |"]
    with tempfile.TemporaryDirectory() as tmp:
        for (name, expected_exit, decision), model in zip(MATRIX, models):
            path = Path(tmp) / f"{name}.json"
            path.write_text(json.dumps(model), encoding="utf-8")
            cli = execute("queue_rehearsal.py", path, "--fail-on-dead-letter")
            stream = execute("stream.py", payload=json.dumps({"request_id": name, "model": model}) + "\n")
            check((cli.returncode, stream.returncode) == (expected_exit, expected_exit),
                  f"{name}: CLI/stream exits {cli.returncode}/{stream.returncode}, expected {expected_exit}")
            observed = json.loads(stream.stdout)
            check(observed.get("decision") == decision and observed.get("request_id") == name,
                  f"{name}: unexpected stream decision or correlation")
            if decision != "invalid":
                expected = json.loads(cli.stdout)
                check(expected == observed.get("report") and expected["invariants"] == "pass",
                      f"{name}: report parity or queue invariants failed")
                job = expected["jobs"]["receipt"]
                trace = expected["trace"]
                check(job["state"] == "succeeded" and job["attempts"] == 2
                      and job["receipt"]["applied_on_attempt"] == 1
                      and sum(e["event"] == "effect_applied" and e["key"] == "receipt" for e in trace) == 1
                      and sum(e["event"] == "effect_reused" and e["key"] == "receipt" for e in trace) == 1,
                      f"{name}: receipt recovery did not show one simulated effect and a replay")
            summary.append(f"| {name} | {cli.returncode} | {stream.returncode} | {decision} |")
    summary += ["", "Success means expected outcomes matched. No broker, tasks, secrets, or real effects were accessed."]
    result = "\n".join(summary) + "\n"
    print(result, end="")
    if target := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(target, "a", encoding="utf-8") as log:
            log.write(result)


if __name__ == "__main__":
    main()
