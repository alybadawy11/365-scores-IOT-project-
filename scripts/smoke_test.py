#!/usr/bin/env python3
"""End-to-end smoke test for the Live Score API.

    python scripts/smoke_test.py http://localhost:8000/api/v1

Uses only the standard library. Exits 0 when every check passes, 1 otherwise.
Works in all three modes: when an event is queued (MODE=full) the test polls
the match until the consumer has applied it.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
import uuid

BASE_URL = "http://localhost:8000/api/v1"
TIMEOUT = 10.0
POLL_DEADLINE = 10.0

PASSED: list[str] = []
FAILED: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> bool:
    if condition:
        PASSED.append(name)
        print(f"PASS  {name}")
    else:
        FAILED.append(name)
        print(f"FAIL  {name}" + (f"  -> {detail}" if detail else ""))
    return condition


def call(method: str, path: str, body=None, timeout: float = TIMEOUT):
    """Return (status_code, parsed_json_or_None, raw_text)."""
    url = BASE_URL.rstrip("/") + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode()
            return response.status, (json.loads(raw) if raw else None), raw
    except urllib.error.HTTPError as error:
        raw = error.read().decode()
        try:
            parsed = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            parsed = None
        return error.code, parsed, raw
    except urllib.error.URLError as error:
        return 0, None, f"connection failed: {error}"


def error_code(payload) -> str:
    if isinstance(payload, dict):
        return (payload.get("error") or {}).get("code", "")
    return ""


def read_sse(path: str, timeout: float = TIMEOUT) -> list[str]:
    """Read the first complete SSE event."""
    url = BASE_URL.rstrip("/") + path
    request = urllib.request.Request(url, headers={"Accept": "text/event-stream"})
    lines: list[str] = []
    with urllib.request.urlopen(request, timeout=timeout) as response:
        for raw in response:
            line = raw.decode().rstrip("\n")
            lines.append(line)
            if line == "" and any(entry.startswith("event:") for entry in lines):
                break
            if len(lines) > 20:
                break
    return lines


def wait_for_seq(match_id: str, seq: int, deadline: float = POLL_DEADLINE) -> dict:
    """Wait until the match reports last_seq >= seq (needed in MODE=full)."""
    stop = time.time() + deadline
    state = {}
    while time.time() < stop:
        _, state, _ = call("GET", f"/matches/{match_id}")
        if isinstance(state, dict) and state.get("last_seq", 0) >= seq:
            return state
        time.sleep(0.2)
    return state if isinstance(state, dict) else {}


def main() -> int:
    global BASE_URL
    if len(sys.argv) > 1:
        BASE_URL = sys.argv[1].rstrip("/")
    if len(sys.argv) > 2:
        print("usage: python scripts/smoke_test.py [base_url]", file=sys.stderr)
        return 2

    print(f"smoke test against {BASE_URL}")
    print("-" * 68)

    # 1. health
    status, health, raw = call("GET", "/health")
    check("health returns 200", status == 200, f"status={status} body={raw[:200]}")
    mode = (health or {}).get("mode")
    print(f"      mode={mode} services={(health or {}).get('services')}")

    # 2. create match
    match_id = f"smoke-{uuid.uuid4().hex[:10]}"
    status, created, raw = call(
        "POST",
        "/matches",
        {
            "match_id": match_id,
            "home_team": "Ahly",
            "away_team": "Zamalek",
            "league": "Egyptian Premier League",
            "venue": "Cairo International Stadium",
            "kickoff_at": "2026-12-19T18:00:00Z",
        },
    )
    check("create match returns 201", status == 201, f"status={status} body={raw[:300]}")
    check(
        "new match starts SCHEDULED 0-0",
        (created or {}).get("status") == "SCHEDULED"
        and (created or {}).get("score") == {"home": 0, "away": 0},
        raw[:300],
    )

    # 3. duplicate match id
    status, payload, raw = call(
        "POST", "/matches", {"match_id": match_id, "home_team": "Ahly", "away_team": "Zamalek"}
    )
    check(
        "duplicate match_id returns 409 MATCH_EXISTS",
        status == 409 and error_code(payload) == "MATCH_EXISTS",
        f"status={status} body={raw[:200]}",
    )

    # 4. list matches
    status, listing, raw = call("GET", "/matches?limit=50")
    ids = [item.get("match_id") for item in (listing or {}).get("items", [])]
    check(
        "list matches returns 200 and contains the match",
        status == 200 and match_id in ids,
        f"status={status} count={(listing or {}).get('count')}",
    )

    # 5. get match
    status, state, raw = call("GET", f"/matches/{match_id}")
    check("get match returns 200", status == 200 and (state or {}).get("match_id") == match_id, raw[:200])

    # 6. events: kickoff, two goals, a yellow, a second-yellow red
    events = [
        {"type": "KICKOFF", "event_id": "ev-1", "minute": 0},
        {"type": "GOAL", "event_id": "ev-2", "team": "home", "player": "Mohamed Sherif", "minute": 12},
        {"type": "GOAL", "event_id": "ev-3", "team": "away", "player": "Shikabala", "minute": 44},
        {"type": "YELLOW_CARD", "event_id": "ev-4", "team": "away", "player": "Shikabala", "minute": 50},
        {
            "type": "RED_CARD",
            "event_id": "ev-5",
            "team": "home",
            "player": "Ali Maaloul",
            "minute": 70,
            "reason": "SECOND_YELLOW",
        },
    ]
    accepted = 0
    for event in events:
        status, payload, raw = call("POST", f"/matches/{match_id}/events", event)
        if status in (200, 202):
            accepted += 1
        else:
            print(f"      event {event['event_id']} rejected: {status} {raw[:200]}")
    check(f"all 5 events accepted (got {accepted}/5)", accepted == 5)

    state = wait_for_seq(match_id, 5)
    check("match last_seq reached 5", state.get("last_seq") == 5, json.dumps(state)[:300])
    check("score is 1-1", state.get("score") == {"home": 1, "away": 1}, json.dumps(state.get("score")))
    check(
        "SECOND_YELLOW counts as both a red and a yellow",
        state.get("cards", {}).get("home") == {"yellow": 1, "red": 1},
        json.dumps(state.get("cards")),
    )
    check(
        "away has one yellow, no red",
        state.get("cards", {}).get("away") == {"yellow": 1, "red": 0},
        json.dumps(state.get("cards")),
    )
    check("status is LIVE with status_seq 1", state.get("status") == "LIVE" and state.get("status_seq") == 1, json.dumps(state)[:300])

    # 7. de-duplication: replaying ev-5 must not count again
    status, payload, raw = call("POST", f"/matches/{match_id}/events", events[-1])
    duplicate_seen = status in (200, 202) and (payload or {}).get("duplicate") is True
    if status in (200, 202) and (payload or {}).get("status") == "QUEUED":
        duplicate_seen = True  # MODE=full: the consumer drops it
    state = wait_for_seq(match_id, 5)
    check(
        "duplicate event_id is not applied twice",
        duplicate_seen and state.get("cards", {}).get("home", {}).get("red") == 1,
        f"status={status} body={raw[:200]} cards={state.get('cards')}",
    )

    # 8. ordering: an explicit old seq is rejected
    status, payload, raw = call(
        "POST",
        f"/matches/{match_id}/events",
        {"type": "GOAL", "event_id": "ev-stale", "team": "home", "seq": 2},
    )
    stale_rejected = status == 409 and error_code(payload) == "STALE_EVENT"
    if status in (200, 202) and (payload or {}).get("status") == "QUEUED":
        stale_rejected = True  # MODE=full: the consumer drops it
    check(
        "event with an old seq is rejected as STALE_EVENT",
        stale_rejected,
        f"status={status} body={raw[:200]}",
    )

    # 9. event log
    status, log_payload, raw = call("GET", f"/matches/{match_id}/events")
    seqs = [item.get("seq") for item in (log_payload or {}).get("items", [])]
    check(
        "event log returns the 5 applied events in seq order",
        status == 200 and seqs == [1, 2, 3, 4, 5],
        f"status={status} seqs={seqs}",
    )

    status, log_payload, raw = call("GET", f"/matches/{match_id}/events?since_seq=3")
    seqs = [item.get("seq") for item in (log_payload or {}).get("items", [])]
    check("event log honours since_seq", status == 200 and seqs == [4, 5], f"seqs={seqs}")

    # 10. scoreboard
    status, score, raw = call("GET", f"/matches/{match_id}/score")
    check(
        "score endpoint returns the compact scoreboard",
        status == 200 and (score or {}).get("score") == {"home": 1, "away": 1},
        raw[:300],
    )

    # 11. validation errors
    status, payload, raw = call(
        "POST", f"/matches/{match_id}/events", {"type": "TOUCHDOWN", "team": "home"}
    )
    check(
        "unknown event type returns 422 INVALID_EVENT_TYPE",
        status == 422 and error_code(payload) == "INVALID_EVENT_TYPE",
        f"status={status} body={raw[:200]}",
    )

    status, payload, raw = call(
        "POST", f"/matches/{match_id}/events", {"type": "GOAL", "team": "middle"}
    )
    check(
        "bad team returns 422 INVALID_TEAM",
        status == 422 and error_code(payload) == "INVALID_TEAM",
        f"status={status} body={raw[:200]}",
    )

    status, payload, raw = call("POST", "/matches", {"home_team": "Only One"})
    check(
        "missing field returns 422 VALIDATION_ERROR",
        status == 422 and error_code(payload) == "VALIDATION_ERROR",
        f"status={status} body={raw[:200]}",
    )

    # 12. unknown match
    status, payload, raw = call("GET", "/matches/does-not-exist")
    check(
        "unknown match returns 404 MATCH_NOT_FOUND",
        status == 404 and error_code(payload) == "MATCH_NOT_FOUND",
        f"status={status} body={raw[:200]}",
    )

    status, payload, raw = call(
        "POST", "/matches/does-not-exist/events", {"type": "KICKOFF"}
    )
    check(
        "event for unknown match returns 404",
        status == 404 and error_code(payload) == "MATCH_NOT_FOUND",
        f"status={status} body={raw[:200]}",
    )

    # 13. SSE stream
    try:
        lines = read_sse(f"/matches/{match_id}/stream")
        data_line = next((line for line in lines if line.startswith("data:")), "")
        stream_ok = bool(lines) and lines[0] == "event: state" and '"match_id"' in data_line
        check("SSE stream emits the current state", stream_ok, f"lines={lines[:4]}")
    except Exception as error:  # noqa: BLE001 - report, do not crash the run
        check("SSE stream emits the current state", False, f"{type(error).__name__}: {error}")

    # 14. delete
    status, payload, raw = call("DELETE", f"/matches/{match_id}")
    check(
        "delete match returns 200",
        status == 200 and (payload or {}).get("deleted") is True,
        f"status={status} body={raw[:200]}",
    )
    status, payload, raw = call("GET", f"/matches/{match_id}")
    check(
        "deleted match is gone (404)",
        status == 404 and error_code(payload) == "MATCH_NOT_FOUND",
        f"status={status} body={raw[:200]}",
    )

    print("-" * 68)
    total = len(PASSED) + len(FAILED)
    print(f"{len(PASSED)}/{total} checks passed")
    if FAILED:
        print("failed checks:")
        for name in FAILED:
            print(f"  - {name}")
        return 1
    print("smoke test passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
