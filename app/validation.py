"""Event and match validation, plus the error vocabulary.

Every rejection raises ApiError. main.py turns an ApiError into the single
error body shape used by the whole API:

    {"error": {"code": "...", "message": "...", "details": {...}}}
"""

from __future__ import annotations

import re
import uuid
from typing import Any, Optional

from . import contract

# code -> (HTTP status, default message)
ERROR_CODES: dict[str, tuple[int, str]] = {
    "VALIDATION_ERROR": (422, "Request body failed validation"),
    "INVALID_EVENT_TYPE": (422, "Unknown event type"),
    "INVALID_TEAM": (422, "team must be 'home' or 'away'"),
    "INVALID_MINUTE": (422, "minute is out of range"),
    "INVALID_REASON": (422, "Unknown red card reason"),
    "INVALID_EVENT_ID": (422, "event_id is not a valid identifier"),
    "INVALID_SEQ": (422, "seq must be a positive integer"),
    "INVALID_MATCH_ID": (422, "match_id is not a valid identifier"),
    "INVALID_TEAMS": (422, "home_team and away_team must be set and different"),
    "INVALID_KICKOFF_AT": (422, "kickoff_at must be an ISO-8601 timestamp"),
    "MATCH_NOT_FOUND": (404, "No such match"),
    "MATCH_EXISTS": (409, "A match with this match_id already exists"),
    "STALE_EVENT": (409, "seq is not newer than the last applied event"),
    "DUPLICATE_EVENT": (409, "This event_id was already applied"),
    "NOT_FOUND": (404, "No such resource"),
    "METHOD_NOT_ALLOWED": (405, "Method not allowed for this route"),
    "SERVICE_UNAVAILABLE": (503, "A backing service is unavailable"),
    "INTERNAL_ERROR": (500, "Unexpected server error"),
}

_MATCH_ID_RE = re.compile(contract.MATCH_ID_PATTERN)
_EVENT_ID_RE = re.compile(contract.EVENT_ID_PATTERN)
_ISO_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?$"
)


class ApiError(Exception):
    """An error the API knows how to render."""

    def __init__(
        self,
        code: str,
        message: Optional[str] = None,
        details: Optional[dict[str, Any]] = None,
        status: Optional[int] = None,
    ) -> None:
        default_status, default_message = ERROR_CODES.get(code, (500, "Unexpected server error"))
        self.code = code if code in ERROR_CODES else "INTERNAL_ERROR"
        self.status = status or default_status
        self.message = message or default_message
        self.details = details or {}
        super().__init__(f"{self.code}: {self.message}")


def error_body(
    code: str, message: Optional[str] = None, details: Optional[dict[str, Any]] = None
) -> dict:
    """The one error shape every route returns."""
    body: dict[str, Any] = {
        "error": {"code": code, "message": message or ERROR_CODES.get(code, (500, ""))[1]}
    }
    if details:
        body["error"]["details"] = details
    return body


def _clean(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    value = value.strip()
    return value or None


def validate_match_create(payload: contract.MatchCreate) -> dict[str, Any]:
    """Validate POST /matches and return the fields to store."""
    match_id = _clean(payload.match_id)
    if match_id is not None and not _MATCH_ID_RE.match(match_id):
        raise ApiError(
            "INVALID_MATCH_ID",
            details={"match_id": match_id, "pattern": contract.MATCH_ID_PATTERN},
        )

    home = _clean(payload.home_team)
    away = _clean(payload.away_team)
    if not home or not away:
        raise ApiError("INVALID_TEAMS", message="home_team and away_team are required")
    if len(home) > contract.TEAM_NAME_MAX or len(away) > contract.TEAM_NAME_MAX:
        raise ApiError(
            "INVALID_TEAMS",
            message=f"team names are limited to {contract.TEAM_NAME_MAX} characters",
            details={"home_team": len(home), "away_team": len(away)},
        )
    if home.casefold() == away.casefold():
        raise ApiError("INVALID_TEAMS", message="home_team and away_team must differ")

    league = _clean(payload.league)
    venue = _clean(payload.venue)
    if league and len(league) > contract.TEAM_NAME_MAX:
        raise ApiError("VALIDATION_ERROR", message="league is too long", details={"field": "league"})
    if venue and len(venue) > contract.TEAM_NAME_MAX:
        raise ApiError("VALIDATION_ERROR", message="venue is too long", details={"field": "venue"})

    kickoff_at = _clean(payload.kickoff_at)
    if kickoff_at is not None and not _ISO_RE.match(kickoff_at):
        raise ApiError("INVALID_KICKOFF_AT", details={"kickoff_at": kickoff_at})

    return {
        "match_id": match_id,
        "home_team": home,
        "away_team": away,
        "league": league,
        "venue": venue,
        "kickoff_at": kickoff_at,
    }


def validate_event(payload: contract.EventIn) -> dict[str, Any]:
    """Validate POST /matches/{match_id}/events and return the event to apply.

    The returned dict never contains None values, so it can be handed to the
    Redis Lua script as JSON without nulls.
    """
    event_type = (payload.type or "").strip().upper()
    if event_type not in contract.EVENT_TYPES:
        raise ApiError(
            "INVALID_EVENT_TYPE",
            details={"type": payload.type, "allowed": list(contract.EVENT_TYPES)},
        )

    event_id = _clean(payload.event_id)
    if event_id is None:
        event_id = uuid.uuid4().hex
    elif not _EVENT_ID_RE.match(event_id):
        raise ApiError("INVALID_EVENT_ID", details={"event_id": event_id})

    seq = payload.seq
    if seq is not None and (not isinstance(seq, int) or isinstance(seq, bool) or seq < 1):
        raise ApiError("INVALID_SEQ", details={"seq": seq})

    team = _clean(payload.team)
    if team is not None:
        team = team.lower()
    if event_type in contract.TEAM_REQUIRED_EVENTS:
        if team not in contract.TEAMS:
            raise ApiError(
                "INVALID_TEAM",
                message=f"team is required for {event_type} and must be 'home' or 'away'",
                details={"type": event_type, "team": payload.team},
            )
    elif team is not None and team not in contract.TEAMS:
        raise ApiError("INVALID_TEAM", details={"team": payload.team})

    minute = payload.minute
    if minute is not None and not (contract.MIN_MINUTE <= minute <= contract.MAX_MINUTE):
        raise ApiError(
            "INVALID_MINUTE",
            details={"minute": minute, "min": contract.MIN_MINUTE, "max": contract.MAX_MINUTE},
        )

    reason = _clean(payload.reason)
    if reason is not None:
        reason = reason.upper()
        if event_type != contract.EVENT_RED_CARD:
            raise ApiError(
                "INVALID_REASON",
                message=f"reason only applies to {contract.EVENT_RED_CARD}",
                details={"type": event_type},
            )
        if reason not in contract.RED_CARD_REASONS:
            raise ApiError(
                "INVALID_REASON",
                details={"reason": payload.reason, "allowed": list(contract.RED_CARD_REASONS)},
            )
    elif event_type == contract.EVENT_RED_CARD:
        reason = contract.RED_CARD_REASON_STRAIGHT

    event: dict[str, Any] = {
        "event_id": event_id,
        "type": event_type,
        "team": team,
        "player": _clean(payload.player),
        "player_out": _clean(payload.player_out),
        "minute": minute,
        "reason": reason,
        "note": _clean(payload.note),
        "occurred_at": _clean(payload.occurred_at),
    }
    if seq is not None:
        event["seq"] = seq
    return {key: value for key, value in event.items() if value is not None}
