"""Deterministic offline task queue, lease, retry, and receipt model."""
from dataclasses import dataclass
import hashlib
import json


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def fingerprint(payload):
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False,
                         separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


@dataclass
class Job:
    key: str
    payload_hash: str
    state: str = "ready"
    attempts: int = 0
    token: str | None = None
    expires: int | None = None


class Queue:
    def __init__(self, max_attempts):
        require(type(max_attempts) is int and max_attempts > 0, "max_attempts must be a positive integer")
        self.max_attempts = max_attempts
        self.jobs, self.receipts, self.effect_count, self.trace = {}, {}, {}, []
        self.clock = -1

    def emit(self, event, **details):
        self.trace.append({"at": self.clock, "event": event, **details})

    def release(self, job, cause):
        token = job.token
        job.token = job.expires = None
        job.state = "dead_letter" if job.attempts == self.max_attempts else "ready"
        self.emit(cause, key=job.key, token=token, state=job.state, attempts=job.attempts)

    def process(self, event):
        require(isinstance(event, dict), "each event must be an object")
        fields = {"submit": {"payload"}, "claim": {"lease"}, "effect": {"token"},
                  "ack": {"token"}, "fail": {"token"}}
        action = event.get("op")
        require(isinstance(action, str) and action in fields, "unknown operation")
        require(set(event) == {"at", "op", "key"} | fields[action], "wrong event field set")
        timestamp, key = event["at"], event["key"]
        require(type(timestamp) is int and timestamp >= max(0, self.clock), "event timestamps must be nonnegative and nondecreasing")
        require(isinstance(key, str) and bool(key) and len(key) <= 80, "key must contain 1–80 characters")
        if action == "submit":
            require(isinstance(event["payload"], dict), "payload must be an object")
        if action == "claim":
            require(type(event["lease"]) is int and event["lease"] > 0, "lease must be a positive integer")
        if action in {"effect", "ack", "fail"}:
            require(isinstance(event["token"], str) and bool(event["token"]), "token must be a nonempty string")
        self.clock = timestamp
        for active in sorted(self.jobs.values(), key=lambda state: state.key):
            if active.state == "leased" and active.expires <= timestamp:
                self.release(active, "lease_expired")
        if action == "submit":
            return self.submit(key, event["payload"])
        require(key in self.jobs, f"unknown job key: {key}")
        job = self.jobs[key]
        if action == "claim":
            if job.state != "ready":
                self.emit("claim_skipped", key=key, state=job.state)
                return
            job.state = "leased"
            job.attempts += 1
            job.token = f"{key}@{job.attempts}"
            job.expires = self.clock + event["lease"]
            self.emit("claimed", key=key, token=job.token, expires=job.expires)
            return
        if job.state != "leased" or event["token"] != job.token:
            self.emit("stale_lease_rejected", key=key, op=action, token=event["token"], state=job.state)
            return
        if action == "fail":
            self.release(job, "failed")
        elif action == "effect":
            if key in self.receipts:
                self.emit("effect_reused", key=key, receipt=self.receipts[key]["id"], token=job.token)
                return
            receipt = {"id": fingerprint({"key": key, "payload_hash": job.payload_hash}),
                       "payload_hash": job.payload_hash, "applied_on_attempt": job.attempts}
            self.receipts[key] = receipt
            self.effect_count[key] = self.effect_count.get(key, 0) + 1
            self.emit("effect_applied", key=key, receipt=receipt["id"], token=job.token)
        elif key not in self.receipts:
            self.emit("ack_without_receipt_rejected", key=key, token=job.token)
        else:
            token = job.token
            job.state = "succeeded"
            job.token = job.expires = None
            self.emit("acknowledged", key=key, token=token, receipt=self.receipts[key]["id"])

    def submit(self, key, payload):
        signature = fingerprint(payload)
        if key in self.jobs:
            require(self.jobs[key].payload_hash == signature, f"conflicting payload for idempotency key: {key}")
            self.emit("duplicate_submit", key=key, state=self.jobs[key].state)
            return
        self.jobs[key] = Job(key, signature)
        self.emit("submitted", key=key)

    def audit(self):
        for key, job in self.jobs.items():
            receipt = self.receipts.get(key)
            if not 0 <= job.attempts <= self.max_attempts:
                raise RuntimeError(f"{key}: attempt bounds violated")
            if job.state == "dead_letter" and job.attempts != self.max_attempts:
                raise RuntimeError(f"{key}: dead letter before final attempt")
            if (job.state == "leased") != (job.expires is not None and job.token is not None):
                raise RuntimeError(f"{key}: inconsistent lease")
            if job.state == "succeeded" and receipt is None:
                raise RuntimeError(f"{key}: success without receipt")
            if self.effect_count.get(key, 0) != int(receipt is not None):
                raise RuntimeError(f"{key}: effect applied more than once or missing receipt")
            if receipt and (receipt["payload_hash"] != job.payload_hash
                            or not 1 <= receipt["applied_on_attempt"] <= job.attempts
                            or receipt["id"] != fingerprint({"key": key, "payload_hash": job.payload_hash})):
                raise RuntimeError(f"{key}: invalid receipt provenance")

    def report(self):
        return {"invariants": "pass", "clock": self.clock, "max_attempts": self.max_attempts,
                "jobs": {key: {"state": job.state, "attempts": job.attempts,
                               "lease_until": job.expires, "receipt": self.receipts.get(key)}
                         for key, job in sorted(self.jobs.items())},
                "trace": self.trace}


def replay(config):
    require(isinstance(config, dict) and set(config) == {"max_attempts", "events"}, "expected max_attempts and events")
    require(isinstance(config["events"], list) and bool(config["events"]), "events must be a nonempty list")
    queue = Queue(config["max_attempts"])
    for index, event in enumerate(config["events"], start=1):
        try:
            queue.process(event)
        except ValueError as error:
            raise ValueError(f"event {index}: {error}") from error
        queue.audit()
    return queue.report()
