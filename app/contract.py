"""The HTTP contract, in one place.

The assignment spec (365_scores_description.md) was not available when this
code was written, so the route table, payload shapes and domain vocabulary
below were derived from the README. When the spec arrives, this is the only
module that should need to change: paths, methods, status codes, field names,
event types and status names all live here, and app/main.py registers whatever
this module declares.
"""

from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, ConfigDict

# --------------------------------------------------------------------------
# Version and prefix
# --------------------------------------------------------------------------

API_PREFIX = "/api/v1"
CONTRACT_VERSION = "readme-derived-v1"

# --------------------------------------------------------------------------
# Route table: (name, method, path, success status)
# Paths are relative to API_PREFIX. main.py maps "name" to a handler.
# --------------------------------------------------------------------------

ROUTES: tuple[dict[str, Any], ...] = (
    {
        "name": "health",
        "method": "GET",
        "path": "/health",
        "status_code": 200,
        "summary": "Liveness plus the state of Redis, PostgreSQL and Kafka",
    },
    {
        "name": "create_match",
        "method": "POST",
        "path": "/matches",
        "status_code": 201,
        "summary": "Create a match",
    },
    {
        "name": "list_matches",
        "method": "GET",
        "path": "/matches",
        "status_code": 200,
        "summary": "List matches, optionally filtered by status",
    },
    {
        "name": "get_match",
        "method": "GET",
        "path": "/matches/{match_id}",
        "status_code": 200,
        "summary": "Full state of one match",
    },
    {
        "name": "delete_match",
        "method": "DELETE",
        "path": "/matches/{match_id}",
        "status_code": 200,
        "summary": "Delete a match and its events",
    },
    {
        "name": "create_event",
        "method": "POST",
        "path": "/matches/{match_id}/events",
        "status_code": 202,
        "summary": "Submit one match event",
    },
    {
        "name": "list_events",
        "method": "GET",
        "path": "/matches/{match_id}/events",
        "status_code": 200,
        "summary": "Applied event log, ordered by seq",
    },
    {
        "name": "get_score",
        "method": "GET",
        "path": "/matches/{match_id}/score",
        "status_code": 200,
        "summary": "Compact scoreboard: score, cards, status",
    },
    {
        "name": "stream_match",
        "method": "GET",
        "path": "/matches/{match_id}/stream",
        "status_code": 200,
        "summary": "Server-Sent Events stream of match state changes",
    },
)

# --------------------------------------------------------------------------
# Domain vocabulary
# --------------------------------------------------------------------------

TEAM_HOME = "home"
TEAM_AWAY = "away"
TEAMS: tuple[str, ...] = (TEAM_HOME, TEAM_AWAY)

STATUS_SCHEDULED = "SCHEDULED"
STATUS_LIVE = "LIVE"
STATUS_HALF_TIME = "HALF_TIME"
STATUS_FULL_TIME = "FULL_TIME"
STATUS_ABANDONED = "ABANDONED"
STATUSES: tuple[str, ...] = (
    STATUS_SCHEDULED,
    STATUS_LIVE,
    STATUS_HALF_TIME,
    STATUS_FULL_TIME,
    STATUS_ABANDONED,
)

EVENT_KICKOFF = "KICKOFF"
EVENT_GOAL = "GOAL"
EVENT_OWN_GOAL = "OWN_GOAL"
EVENT_PENALTY_GOAL = "PENALTY_GOAL"
EVENT_PENALTY_MISSED = "PENALTY_MISSED"
EVENT_YELLOW_CARD = "YELLOW_CARD"
EVENT_RED_CARD = "RED_CARD"
EVENT_SUBSTITUTION = "SUBSTITUTION"
EVENT_HALF_TIME = "HALF_TIME"
EVENT_FULL_TIME = "FULL_TIME"
EVENT_ABANDONED = "ABANDONED"

EVENT_TYPES: tuple[str, ...] = (
    EVENT_KICKOFF,
    EVENT_GOAL,
    EVENT_OWN_GOAL,
    EVENT_PENALTY_GOAL,
    EVENT_PENALTY_MISSED,
    EVENT_YELLOW_CARD,
    EVENT_RED_CARD,
    EVENT_SUBSTITUTION,
    EVENT_HALF_TIME,
    EVENT_FULL_TIME,
    EVENT_ABANDONED,
)

# Events that must name the team they belong to.
TEAM_REQUIRED_EVENTS: tuple[str, ...] = (
    EVENT_GOAL,
    EVENT_OWN_GOAL,
    EVENT_PENALTY_GOAL,
    EVENT_PENALTY_MISSED,
    EVENT_YELLOW_CARD,
    EVENT_RED_CARD,
    EVENT_SUBSTITUTION,
)

# Events that move the match status, and the status they move it to.
STATUS_FOR_EVENT: dict[str, str] = {
    EVENT_KICKOFF: STATUS_LIVE,
    EVENT_HALF_TIME: STATUS_HALF_TIME,
    EVENT_FULL_TIME: STATUS_FULL_TIME,
    EVENT_ABANDONED: STATUS_ABANDONED,
}

# Period (1 first half, 2 second half, 3 after the whistle) for each status.
PERIOD_FOR_STATUS: dict[str, int] = {
    STATUS_LIVE: 1,
    STATUS_HALF_TIME: 2,
    STATUS_FULL_TIME: 3,
}

RED_CARD_REASON_STRAIGHT = "STRAIGHT_RED"
RED_CARD_REASON_SECOND_YELLOW = "SECOND_YELLOW"
RED_CARD_REASON_SERIOUS_FOUL = "SERIOUS_FOUL"
RED_CARD_REASON_DENYING_GOAL = "DENYING_GOAL"
RED_CARD_REASONS: tuple[str, ...] = (
    RED_CARD_REASON_STRAIGHT,
    RED_CARD_REASON_SECOND_YELLOW,
    RED_CARD_REASON_SERIOUS_FOUL,
    RED_CARD_REASON_DENYING_GOAL,
)

# Limits used by request validation.
MATCH_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$"
EVENT_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$"
TEAM_NAME_MAX = 64
MIN_MINUTE = 0
MAX_MINUTE = 130

# --------------------------------------------------------------------------
# Request payloads
# --------------------------------------------------------------------------


class MatchCreate(BaseModel):
    """Body of POST /matches."""

    model_config = ConfigDict(extra="forbid")

    match_id: Optional[str] = None
    home_team: str
    away_team: str
    league: Optional[str] = None
    venue: Optional[str] = None
    kickoff_at: Optional[str] = None


class EventIn(BaseModel):
    """Body of POST /matches/{match_id}/events."""

    model_config = ConfigDict(extra="forbid")

    type: str
    event_id: Optional[str] = None
    seq: Optional[int] = None
    team: Optional[str] = None
    player: Optional[str] = None
    player_out: Optional[str] = None
    minute: Optional[int] = None
    reason: Optional[str] = None
    note: Optional[str] = None
    occurred_at: Optional[str] = None


# --------------------------------------------------------------------------
# Response payloads (built from the normalised state dict that store.py returns)
# --------------------------------------------------------------------------


def match_payload(state: dict[str, Any]) -> dict[str, Any]:
    """Full match representation."""
    return {
        "match_id": state["match_id"],
        "home_team": state["home_team"],
        "away_team": state["away_team"],
        "league": state["league"],
        "venue": state["venue"],
        "kickoff_at": state["kickoff_at"],
        "status": state["status"],
        "status_seq": state["status_seq"],
        "last_seq": state["last_seq"],
        "period": state["period"],
        "score": {"home": state["home_score"], "away": state["away_score"]},
        "cards": {
            "home": {"yellow": state["home_yellow"], "red": state["home_red"]},
            "away": {"yellow": state["away_yellow"], "red": state["away_red"]},
        },
        "event_count": state["event_count"],
        "created_at": state["created_at"],
        "updated_at": state["updated_at"],
    }


def score_payload(state: dict[str, Any]) -> dict[str, Any]:
    """Compact scoreboard representation."""
    return {
        "match_id": state["match_id"],
        "status": state["status"],
        "status_seq": state["status_seq"],
        "period": state["period"],
        "last_seq": state["last_seq"],
        "score": {"home": state["home_score"], "away": state["away_score"]},
        "cards": {
            "home": {"yellow": state["home_yellow"], "red": state["home_red"]},
            "away": {"yellow": state["away_yellow"], "red": state["away_red"]},
        },
        "updated_at": state["updated_at"],
    }


def event_payload(event: dict[str, Any]) -> dict[str, Any]:
    """Event representation used by the event log and the SSE stream."""
    return {
        "event_id": event.get("event_id"),
        "seq": event.get("seq"),
        "type": event.get("type"),
        "team": event.get("team"),
        "player": event.get("player"),
        "player_out": event.get("player_out"),
        "minute": event.get("minute"),
        "reason": event.get("reason"),
        "note": event.get("note"),
        "occurred_at": event.get("occurred_at"),
        "applied_at": event.get("applied_at"),
    }


def contract_document() -> dict[str, Any]:
    """Machine-readable summary for tooling and the smoke test (not a route)."""
    return {
        "contract_version": CONTRACT_VERSION,
        "prefix": API_PREFIX,
        "routes": [
            {"method": r["method"], "path": API_PREFIX + r["path"], "summary": r["summary"]}
            for r in ROUTES
        ],
        "event_types": list(EVENT_TYPES),
        "statuses": list(STATUSES),
        "teams": list(TEAMS),
        "red_card_reasons": list(RED_CARD_REASONS),
    }
