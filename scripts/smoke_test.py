#!/usr/bin/env python3
"""Conformance smoke test for the Live Score API contract.

Exercises every route and every processing rule with nothing but the standard
library, and prints one PASS/FAIL line per check.

    python scripts/smoke_test.py [base_url]

``base_url`` defaults to ``http://localhost:8000/api/v1``. Exit code 0 means
every check passed.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request

BASE = "http://localhost:8000/api/v1"
TIMEOUT = 10.0

passed = 0
failed: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    global passed
    if ok:
        passed += 1
        print(f"PASS  {name}")
    else:
        failed.append(name)
        print(f"FAIL  {name}" + (f"  -> {detail}" if detail else ""))
    return ok


def call(method: str, path: str, body=None, raw: bytes | None = None) -> tuple[int, object]:
    url = BASE + path
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    request = urllib.request.Request(url, data=data, method=method)
    request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            payload = response.read()
            return response.status, json.loads(payload) if payload else None
    except urllib.error.HTTPError as exc:
        payload = exc.read()
        try:
            return exc.code, json.loads(payload) if payload else None
        except json.JSONDecodeError:
            return exc.code, payload.decode(errors="replace")


def wait_for(path: str, predicate, label: str, timeout: float = 10.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        status, body = call("GET", path)
        last = body
        if status == 200 and predicate(body):
            return body
        time.sleep(0.1)
    return last


def envelope_ok(status: int, body, want_status: int, want_code: str) -> bool:
    return (
        status == want_status
        and isinstance(body, dict)
        and body.get("status") == "error"
        and body.get("code") == want_code
        and isinstance(body.get("message"), str)
        and set(body) == {"status", "code", "message"}
    )


def main() -> int:
    global BASE
    if len(sys.argv) > 1:
        BASE = sys.argv[1].rstrip("/")

    # -- 8. health ---------------------------------------------------------
    status, body = call("GET", "/health")
    check("health 200 {status: ok, time}", status == 200 and body.get("status") == "ok" and "time" in body, body)

    # -- 9. stats ----------------------------------------------------------
    status, body = call("GET", "/stats")
    stats_keys = {
        "events_received",
        "events_applied",
        "events_duplicate",
        "events_stale",
        "events_rejected",
        "events_per_sec",
        "requests",
        "matches",
        "uptime_sec",
    }
    check("stats 200 with the nine counters", status == 200 and stats_keys <= set(body or {}), body)

    # -- 1. create match ---------------------------------------------------
    create = {
        "match_id": 1001,
        "home_team": "Barcelona",
        "away_team": "Real Madrid",
        "start_time": "2025-02-01T20:00:00",
    }
    status, body = call("POST", "/matches", create)
    check("POST /matches -> 201 {status: created, match_id}", status == 201 and body == {"status": "created", "match_id": 1001}, (status, body))

    status, body = call("POST", "/matches", create)
    check("POST /matches duplicate -> 409 MATCH_ALREADY_EXISTS", envelope_ok(status, body, 409, "MATCH_ALREADY_EXISTS"), (status, body))

    status, body = call("POST", "/matches", {"home_team": "A", "away_team": "B"})
    check("POST /matches without match_id -> 400 VALIDATION_ERROR", envelope_ok(status, body, 400, "VALIDATION_ERROR"), (status, body))

    status, body = call("POST", "/matches", raw=b"{not json")
    check("POST /matches malformed json -> 400 INVALID_JSON", envelope_ok(status, body, 400, "INVALID_JSON"), (status, body))

    for match_id, home, away in ((1002, "Liverpool", "Everton"), (1003, "Arsenal", "Chelsea"), (1004, "Ajax", "PSV")):
        call("POST", "/matches", {"match_id": match_id, "home_team": home, "away_team": away, "start_time": "2025-02-02T18:00:00"})

    # -- 3. get match ------------------------------------------------------
    status, body = call("GET", "/matches/1001")
    wanted = {"match_id", "home_team", "away_team", "score", "minute", "status", "start_time", "cards", "updated_at"}
    check(
        "GET /matches/1001 -> 200 MatchView with start_time, cards, updated_at",
        status == 200
        and set(body) == wanted
        and body["score"] == "0-0"
        and body["minute"] == 0
        and body["status"] == "SCHEDULED"
        and body["start_time"] == "2025-02-01T20:00:00"
        and body["cards"] == {"home": {"yellow": 0, "red": 0}, "away": {"yellow": 0, "red": 0}}
        and body["updated_at"].endswith("Z"),
        (status, body),
    )

    status, body = call("GET", "/matches/999999")
    check("GET /matches/999999 -> 404 MATCH_NOT_FOUND", envelope_ok(status, body, 404, "MATCH_NOT_FOUND"), (status, body))

    # -- 4. live score -----------------------------------------------------
    status, body = call("GET", "/matches/1001/score")
    check(
        "GET /matches/1001/score -> 200 ScoreView {match_id, home_team, away_team, score, minute, status}",
        status == 200
        and set(body) == {"match_id", "home_team", "away_team", "score", "minute", "status"}
        and body["score"] == "0-0"
        and isinstance(body["minute"], int),
        (status, body),
    )

    status, body = call("GET", "/matches/999999/score")
    check("GET /matches/999999/score -> 404 MATCH_NOT_FOUND", envelope_ok(status, body, 404, "MATCH_NOT_FOUND"), (status, body))

    # -- 2. list matches ---------------------------------------------------
    status, body = call("GET", "/matches")
    ids = [m["match_id"] for m in (body or {}).get("matches", [])]
    check(
        "GET /matches -> 200 {total, limit, offset, matches} sorted by match_id",
        status == 200
        and set(body) == {"total", "limit", "offset", "matches"}
        and body["limit"] == 50
        and body["offset"] == 0
        and ids == sorted(ids)
        and body["total"] >= 4,
        (status, body),
    )

    status, page = call("GET", "/matches?limit=2&offset=1")
    check(
        "GET /matches?limit=2&offset=1 paginates",
        status == 200 and page["limit"] == 2 and page["offset"] == 1 and len(page["matches"]) == 2,
        (status, page),
    )

    status, body = call("GET", "/matches?status=scheduled")
    check(
        "GET /matches?status=scheduled filters",
        status == 200 and all(m["status"] == "SCHEDULED" for m in body["matches"]),
        (status, body),
    )

    status, body = call("GET", "/matches?status=nonsense")
    check("GET /matches?status=nonsense -> 400 VALIDATION_ERROR", envelope_ok(status, body, 400, "VALIDATION_ERROR"), (status, body))

    status, body = call("GET", "/matches?limit=999")
    check("GET /matches?limit=999 -> 400 VALIDATION_ERROR", envelope_ok(status, body, 400, "VALIDATION_ERROR"), (status, body))

    # -- 6. one event: KICKOFF --------------------------------------------
    status, body = call(
        "POST",
        "/events",
        {"event_id": "a1-1001-1", "match_id": 1001, "seq": 1, "type": "KICKOFF", "minute": 0, "score": "0-0"},
    )
    check("POST /events -> 202 {status: accepted}", status == 202 and body == {"status": "accepted"}, (status, body))

    view = wait_for("/matches/1001/score", lambda b: b["status"] == "LIVE", "kickoff")
    check("KICKOFF moves status to LIVE", view["status"] == "LIVE", view)

    # -- GOAL --------------------------------------------------------------
    status, body = call(
        "POST",
        "/events",
        {
            "event_id": "a1-1001-14",
            "match_id": 1001,
            "seq": 14,
            "type": "GOAL",
            "minute": 12,
            "team": "home",
            "player": "R. Silva",
            "score": "1-0",
        },
    )
    view = wait_for("/matches/1001/score", lambda b: b["score"] == "1-0", "goal")
    check("GOAL updates score and minute", view["score"] == "1-0" and view["minute"] == 12, view)

    # -- rule 1: a late GOAL with a lower seq must not move the match back --
    status, body = call(
        "POST",
        "/events",
        {"event_id": "a1-1001-9", "match_id": 1001, "seq": 9, "type": "GOAL", "minute": 99, "team": "away", "player": "Late", "score": "9-9"},
    )
    time.sleep(1.5)
    status, view = call("GET", "/matches/1001/score")
    check("rule 1: stale seq does not move score/minute backwards", view["score"] == "1-0" and view["minute"] == 12, view)

    # -- rule 1b: the status group has its own seq ------------------------
    call("POST", "/events", {"event_id": "a1-1001-30", "match_id": 1001, "seq": 30, "type": "HALF_TIME", "minute": 45, "score": "1-0"})
    view = wait_for("/matches/1001/score", lambda b: b["status"] == "HALF_TIME", "half time")
    check("HALF_TIME moves status to HALF_TIME", view["status"] == "HALF_TIME", view)

    call("POST", "/events", {"event_id": "a1-1001-2", "match_id": 1001, "seq": 2, "type": "KICKOFF", "minute": 0, "score": "0-0"})
    time.sleep(1.5)
    status, view = call("GET", "/matches/1001/score")
    check("rule 1: stale KICKOFF does not undo HALF_TIME", view["status"] == "HALF_TIME", view)

    # -- rule 2: idempotent timeline events -------------------------------
    card = {
        "event_id": "a1-1001-20",
        "match_id": 1001,
        "seq": 20,
        "type": "YELLOW_CARD",
        "minute": 33,
        "team": "home",
        "player": "J. Silva",
        "score": "1-0",
    }
    call("POST", "/events", card)
    view = wait_for("/matches/1001", lambda b: b["cards"]["home"]["yellow"] == 1, "first yellow")
    check("YELLOW_CARD increments cards.home.yellow", view["cards"]["home"]["yellow"] == 1, view["cards"])

    call("POST", "/events", card)
    call("POST", "/events", card)
    time.sleep(1.5)
    status, view = call("GET", "/matches/1001")
    check("rule 2: a repeated event_id is counted once", view["cards"]["home"]["yellow"] == 1, view["cards"])

    # -- rule 3: a late card still counts ---------------------------------
    call(
        "POST",
        "/events",
        {"event_id": "a1-1001-10", "match_id": 1001, "seq": 10, "type": "YELLOW_CARD", "minute": 8, "team": "home", "player": "Late Card", "score": "0-0"},
    )
    view = wait_for("/matches/1001", lambda b: b["cards"]["home"]["yellow"] == 2, "late card")
    check("rule 3: a card with a stale seq is still counted", view["cards"]["home"]["yellow"] == 2, view["cards"])
    check("rule 3: the late card left score/minute alone", view["score"] == "1-0" and view["minute"] == 12, view)

    # -- second yellow counts as yellow + red ------------------------------
    call(
        "POST",
        "/events",
        {
            "event_id": "a1-1001-25",
            "match_id": 1001,
            "seq": 25,
            "type": "RED_CARD",
            "minute": 40,
            "team": "home",
            "player": "J. Silva",
            "reason": "SECOND_YELLOW",
            "score": "1-0",
        },
    )
    call(
        "POST",
        "/events",
        {"event_id": "a1-1001-26", "match_id": 1001, "seq": 26, "type": "RED_CARD", "minute": 41, "team": "away", "player": "K. Torres", "reason": "STRAIGHT_RED", "score": "1-0"},
    )
    view = wait_for(
        "/matches/1001",
        lambda b: b["cards"]["home"]["red"] == 1 and b["cards"]["away"]["red"] == 1,
        "red cards",
    )
    check(
        "SECOND_YELLOW adds a yellow and a red; STRAIGHT_RED adds only a red",
        view["cards"]["home"] == {"yellow": 3, "red": 1} and view["cards"]["away"] == {"yellow": 0, "red": 1},
        view["cards"],
    )

    # -- 5. timeline -------------------------------------------------------
    status, body = call("GET", "/matches/1001/events")
    seqs = [event["seq"] for event in body["events"]]
    types = [event["type"] for event in body["events"]]
    kickoff = next((event for event in body["events"] if event["type"] == "KICKOFF"), {})
    check(
        "GET /matches/1001/events -> 200 {match_id, events} ordered by seq",
        status == 200 and body["match_id"] == 1001 and seqs == sorted(seqs) and len(seqs) >= 6,
        (status, body),
    )
    check(
        "timeline carries event_id, seq, type, minute, score, ts; team/player only when present",
        {"event_id", "seq", "type", "minute", "score", "ts"} <= set(kickoff)
        and "team" not in kickoff
        and any("team" in event for event in body["events"]),
        kickoff,
    )
    check("timeline types are the seven non-snapshot types", "SCORE_UPDATE" not in types, types)

    status, body = call("GET", "/matches/1001/events?after_seq=20")
    check(
        "timeline after_seq cursor returns only later events",
        status == 200 and all(event["seq"] > 20 for event in body["events"]) and body["events"],
        (status, body),
    )

    status, body = call("GET", "/matches/999999/events")
    check("GET /matches/999999/events -> 404 MATCH_NOT_FOUND", envelope_ok(status, body, 404, "MATCH_NOT_FOUND"), (status, body))

    # -- 6. validation of one event ---------------------------------------
    status, body = call("POST", "/events", {"match_id": 1001, "score": "2-1", "minute": 999})
    check("minute 999 -> 422 INVALID_MINUTE", envelope_ok(status, body, 422, "INVALID_MINUTE"), (status, body))

    status, body = call("POST", "/events", {"match_id": 1001, "score": "3:1", "minute": 10})
    check("score '3:1' -> 422 INVALID_SCORE", envelope_ok(status, body, 422, "INVALID_SCORE"), (status, body))

    status, body = call("POST", "/events", {"match_id": 1001, "score": "2-1", "minute": 10, "type": "GOAL", "team": "bench"})
    check("team 'bench' -> 422 INVALID_TEAM", envelope_ok(status, body, 422, "INVALID_TEAM"), (status, body))

    status, body = call("POST", "/events", {"match_id": 1001, "score": "2-1", "minute": 10, "seq": 0})
    check("seq 0 -> 422 INVALID_SEQ", envelope_ok(status, body, 422, "INVALID_SEQ"), (status, body))

    status, body = call("POST", "/events", {"match_id": 1001, "score": "2-1", "minute": 10, "type": "BANANA"})
    check("unknown type -> 422 INVALID_EVENT", envelope_ok(status, body, 422, "INVALID_EVENT"), (status, body))

    status, body = call("POST", "/events", {"score": "2-1", "minute": 10})
    check("missing match_id -> 422 INVALID_EVENT", envelope_ok(status, body, 422, "INVALID_EVENT"), (status, body))

    status, body = call("POST", "/events", raw=b"not json at all")
    check("malformed json -> 400 INVALID_JSON", envelope_ok(status, body, 400, "INVALID_JSON"), (status, body))

    status, body = call("POST", "/events", raw=b"[]")
    check("non-object body -> 400 INVALID_BODY", envelope_ok(status, body, 400, "INVALID_BODY"), (status, body))

    status, body = call("POST", "/events", {"match_id": 999999, "score": "1-0", "minute": 10})
    check("unknown match -> 404 MATCH_NOT_FOUND", envelope_ok(status, body, 404, "MATCH_NOT_FOUND"), (status, body))

    # -- legacy body: no type, no seq, no event_id -------------------------
    status, body = call("POST", "/events", {"match_id": 1004, "score": "3-1", "minute": 86})
    view = wait_for("/matches/1004/score", lambda b: b["score"] == "3-1", "legacy snapshot")
    check("legacy body {match_id, score, minute} is a SCORE_UPDATE", status == 202 and view["score"] == "3-1" and view["minute"] == 86, (status, view))

    status, body = call("GET", "/matches/1004/events")
    check("SCORE_UPDATE is not stored in the timeline", body["events"] == [], body)

    # -- an event without seq or event_id gets a server-assigned seq ------
    call("POST", "/matches", {"match_id": 1005, "home_team": "NoSeq", "away_team": "Club", "start_time": "2025-02-03T18:00:00"})
    call("POST", "/events", {"match_id": 1005, "type": "YELLOW_CARD", "minute": 12, "team": "home", "player": "Nobody", "score": "0-0"})
    time.sleep(1.5)
    status, body = call("GET", "/matches/1005/events")
    assigned = (body or {}).get("events") or [{}]
    check(
        "an event without seq/event_id gets a numeric seq and a server event_id",
        status == 200
        and assigned[0].get("seq") == 1
        and isinstance(assigned[0].get("seq"), int)
        and str(assigned[0].get("event_id", "")).startswith("srv-1005-"),
        assigned,
    )

    # -- 7. batch ----------------------------------------------------------
    batch = {
        "events": [
            {"event_id": "b-1003-1", "match_id": 1003, "seq": 1, "type": "KICKOFF", "minute": 0, "score": "0-0"},
            {"event_id": "b-1003-2", "match_id": 1003, "seq": 2, "type": "GOAL", "minute": 3, "team": "home", "player": "Saka", "score": "1-0"},
            {"event_id": "b-1003-3", "match_id": 1003, "seq": 3, "type": "GOAL", "minute": 9, "team": "away", "player": "Palmer", "score": "1-1"},
            {"event_id": "b-999999-1", "match_id": 999999, "seq": 1, "type": "KICKOFF", "minute": 0, "score": "0-0"},
            {"event_id": "b-1003-5", "match_id": 1003, "seq": 5, "type": "GOAL", "minute": 11, "team": "home", "score": "3:1"},
        ]
    }
    status, body = call("POST", "/events/batch", batch)
    check(
        "POST /events/batch -> 202 {status, accepted, rejected, errors}",
        status == 202 and body.get("status") == "accepted" and body.get("accepted") == 3 and body.get("rejected") == 2,
        (status, body),
    )
    check(
        "batch errors carry {index, code} for the two bad events",
        body.get("errors") == [{"index": 3, "code": "MATCH_NOT_FOUND"}, {"index": 4, "code": "INVALID_SCORE"}],
        body.get("errors"),
    )
    view = wait_for("/matches/1003/score", lambda b: b["score"] == "1-1", "batch applied")
    check("the good events of a partly bad batch are published", view["score"] == "1-1" and view["status"] == "LIVE", view)

    status, body = call("POST", "/events/batch", {"events": [{"match_id": 1003, "score": "0-0", "minute": 0}] * 5001})
    check("batch of 5001 -> 413 BATCH_TOO_LARGE", envelope_ok(status, body, 413, "BATCH_TOO_LARGE"), (status, body))

    status, body = call("POST", "/events/batch", {"events": "nope"})
    check("batch without a list -> 400 INVALID_BODY", envelope_ok(status, body, 400, "INVALID_BODY"), (status, body))

    status, body = call("POST", "/events/batch", {"events": []})
    check(
        "empty batch -> 202 with zero counts",
        status == 202 and body == {"status": "accepted", "accepted": 0, "rejected": 0, "errors": []},
        (status, body),
    )

    # -- FULL_TIME, filters, TTL ------------------------------------------
    call("POST", "/events", {"event_id": "a1-1001-90", "match_id": 1001, "seq": 90, "type": "FULL_TIME", "minute": 90, "score": "1-0"})
    view = wait_for("/matches/1001/score", lambda b: b["status"] == "FINISHED", "full time")
    check("FULL_TIME moves status to FINISHED", view["status"] == "FINISHED", view)

    status, body = call("GET", "/matches?status=finished")
    check("GET /matches?status=finished includes the finished match", 1001 in [m["match_id"] for m in body["matches"]], body)

    status, body = call("GET", "/matches?status=live")
    check("GET /matches?status=live means LIVE or HALF_TIME", 1001 not in [m["match_id"] for m in body["matches"]] and 1003 in [m["match_id"] for m in body["matches"]], body)

    # -- counters ----------------------------------------------------------
    time.sleep(0.5)
    status, body = call("GET", "/stats")
    check(
        "stats counters moved (received, applied, stale, duplicate, rejected)",
        body["events_received"] > 0
        and body["events_applied"] > 0
        and body["events_stale"] >= 2
        and body["events_duplicate"] >= 1
        and body["events_rejected"] >= 4
        and body["matches"] >= 4,
        body,
    )

    # -- unknown route / method keep the envelope --------------------------
    status, body = call("GET", "/nope")
    check("unknown path -> 404 with the error envelope", envelope_ok(status, body, 404, "NOT_FOUND"), (status, body))

    status, body = call("DELETE", "/matches/1001")
    check("wrong method -> 405 with the error envelope", envelope_ok(status, body, 405, "METHOD_NOT_ALLOWED"), (status, body))

    print()
    print(f"{passed} passed, {len(failed)} failed")
    if failed:
        for name in failed:
            print(f"  failed: {name}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
