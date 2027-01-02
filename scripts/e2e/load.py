#!/usr/bin/env python3
"""Exam-shaped load against a running engine, with Redis and Postgres restarted underneath it.

The claim under test is not throughput. It is that every submission a caller starts reaches a
terminal state with the verdict its program deserves, even when the cache and the database
both go away mid-run and come back.

Each worker keeps submitting until the deadline, so a submission started during an outage must
either be accepted after the client's own retry or fail with a 5xx the caller can see. Nothing
is allowed to hang: a submission with no terminal state by the deadline is a loss, and is
counted as one.
"""

import json
import os
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

BASE = os.environ["AC_LOAD_URL"].rstrip("/")
KEY = os.environ["AC_LOAD_KEY"]
CONCURRENCY = int(os.environ.get("AC_LOAD_CONCURRENCY", "400"))
DURATION = float(os.environ.get("AC_LOAD_DURATION", "180"))
SETTLE = float(os.environ.get("AC_LOAD_SETTLE", "240"))
HEADERS = {"X-API-Key": KEY, "Content-Type": "application/json"}

# Half the submissions are right and half are wrong, so a verdict that arrives is checkable.
# C is in the mix on purpose: compilation has its own cache, its own queue and its own failure
# modes, and a load test that only runs interpreted code never touches any of them.
CASES = [
    ("python", 'print(6 * 7)', "42", "accepted"),
    ("python", 'print(6 * 7 + 1)', "42", "wrong_answer"),
    ("c", '#include <stdio.h>\nint main(void){printf("42\\n");return 0;}', "42", "accepted"),
    ("c", '#include <stdio.h>\nint main(void){printf("41\\n");return 0;}', "42", "wrong_answer"),
]

lock = threading.Lock()
counts = {}
# Every submit attempt's status, so a refusal says what refused it. Without this the only
# number for a refused attempt is "client error", which cannot tell a 429 from the rate limiter
# apart from a 500 from the engine, and that is the difference between a limiter doing its job
# and the engine dropping load under it.
attempts = {}
reasons = {}
polls = {}
retries = 0
mismatched = []
lost = []
client_errors = 0
submitted = 0
stop = threading.Event()
pending = []


def call(method, path, body=None, timeout=20):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(BASE + path, data=data, headers=HEADERS, method=method)
    try:
        with urlopen(req, timeout=timeout) as response:
            raw = response.read()
            return response.status, (json.loads(raw) if raw else {})
    except HTTPError as error:
        # The body carries the reason: "rate limit exceeded" is the key limiter, "server is busy"
        # is the ingest guard, and the admission cap has its own wording. Three different guards
        # answer 429 before the engine runs, and which one refused is the difference between a
        # limiter doing its job and the gateway refusing exam traffic it should have taken.
        try:
            return error.code, json.loads(error.read() or b"{}")
        except (ValueError, OSError):
            return error.code, {}
    except (URLError, TimeoutError, ConnectionError):
        return 0, {}


def note_status(status, reason=None):
    global retries
    with lock:
        attempts[status] = attempts.get(status, 0) + 1
        if status != 201:
            retries += 1
            if reason:
                reasons[reason] = reasons.get(reason, 0) + 1


def note_poll(status):
    """Only the polls that did not come back 200 are kept; the total is counted separately."""
    if status == 200:
        return
    with lock:
        polls[status] = polls.get(status, 0) + 1


def submit_with_retry(body, deadline):
    """A caller that sees a 5xx, a 429 or a dropped connection retries, as the platform does."""
    while time.time() < deadline:
        status, created = call("POST", "/api/v1/execute", body)
        note_status(status, created.get("error") if isinstance(created, dict) else None)
        if status == 201:
            return created
        if status == 429:
            # Backing off is what the platform does with a 429, and what the limiter is for.
            time.sleep(1.0)
            continue
        if status in (0, 502, 503, 504):
            time.sleep(0.25)
            continue
        return None
    return None


def worker(index, deadline):
    global client_errors, submitted
    n = index
    while not stop.is_set() and time.time() < deadline:
        language, source, expected, want = CASES[n % len(CASES)]
        n += 1
        body = {"language": language, "source_code": source,
                "tests": [{"input": "", "expected_output": expected}]}
        created = submit_with_retry(body, deadline)
        if created is None:
            with lock:
                client_errors += 1
            continue
        with lock:
            submitted += 1
            pending.append((created["job_id"], created["stream_token"], want))
        time.sleep(0.02)


def drain(deadline):
    """Polls everything outstanding until it is terminal or the settle window closes."""
    while time.time() < deadline:
        with lock:
            outstanding = list(pending)
        if not outstanding:
            return
        still = []
        for job_id, token, want in outstanding:
            query = urlencode({"stream_token": token})
            status, body = call("GET", f"/api/v1/submissions/{job_id}?{query}")
            note_poll(status)
            if status != 200 or body.get("status") not in {"completed", "failed"}:
                still.append((job_id, token, want))
                continue
            got = body.get("verdict")
            with lock:
                counts[got] = counts.get(got, 0) + 1
                if got != want:
                    mismatched.append({"job_id": job_id, "want": want, "got": got})
        with lock:
            pending[:] = still
        time.sleep(0.5)
    with lock:
        for job_id, _, want in pending:
            lost.append({"job_id": job_id, "want": want})


def main():
    for _ in range(60):
        try:
            with urlopen(BASE + "/readyz", timeout=2):
                break
        except (URLError, TimeoutError):
            time.sleep(1)
    else:
        raise SystemExit("gateway never became ready")

    deadline = time.time() + DURATION
    threads = [threading.Thread(target=worker, args=(i, deadline), daemon=True)
               for i in range(CONCURRENCY)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=DURATION + 15)
    stop.set()
    print(f"submitted {submitted} with {CONCURRENCY} concurrent callers", flush=True)
    drain(time.time() + SETTLE)

    summary = {
        "concurrency_requested": CONCURRENCY,
        "submit_attempts": sum(attempts.values()),
        "submit_status_counts": {str(k): v for k, v in sorted(attempts.items())},
        "submit_retries": retries,
        # A 429 is the rate limiter answering instead of the handler, so the engine never saw
        # the request. 0 is no answer at all: the connection was refused, dropped or timed out.
        # Anything 5xx is a server-side failure; 500 is the code the handler itself uses when
        # something it called failed, the others come from the gateway or a backend in front.
        "refused_by_the_limiter": attempts.get(429, 0),
        "no_answer": attempts.get(0, 0),
        "server_errors": {str(k): v for k, v in sorted(attempts.items()) if k >= 500},
        "refusal_reasons": dict(sorted(reasons.items(), key=lambda kv: -kv[1])),
        "poll_status_counts": {str(k): v for k, v in sorted(polls.items())},
        "languages": sorted({case[0] for case in CASES}),
        "submitted": submitted,
        "verdicts": counts,
        "mismatched_count": len(mismatched),
        "mismatched": mismatched[:20],
        "never_terminal_count": len(lost),
        "never_terminal": lost[:20],
        "client_errors": client_errors,
    }
    print(json.dumps(summary, indent=2), flush=True)
    # Written before the fixture is torn down so the shell can ask Postgres what became of each
    # one. A lost submission is five different bugs depending on the row it left behind: never
    # written, written and never dispatched, dispatched with a dead lease, finished with the
    # terminal write lost, or finished and the client never saw it. The row says which.
    if lost:
        with open("lost_ids.txt", "w", encoding="utf-8") as f:
            for entry in lost:
                f.write(entry["job_id"] + "\n")
    if submitted == 0:
        raise SystemExit("no submission was accepted")
    if lost or mismatched:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
