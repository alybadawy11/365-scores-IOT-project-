"""Request validation for matches and events.

Every rejection raises :class:`app.errors.ApiError` with one of the codes from the
contract: ``INVALID_EVENT`` / ``INVALID_SCORE`` / ``INVALID_MINUTE`` / ``INVALID_TEAM``
/ ``INVALID_SEQ`` for a bad event (422), ``VALIDATION_ERROR`` for a bad match body (400).
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Optional

from .errors import ApiError

# --- event vocabulary -------------------------------------------------------

SCORE_UPDATE = "SCORE_UPDATE"

EVENT_TYPES: tuple[str, ...] = (
    "KICKOFF",
    "GOAL",
    "YELLOW_CARD",
    "RED_CARD",
    "HALF_TIME",
    "SECOND_HALF",
    "FULL_TIME",
    SCORE_UPDATE,
)

STATUS_FOR_TYPE: dict[str, str] = {
    "KICKOFF": "LIVE",
    "HALF_TIME": "HALF_TIME",
    "SECOND_HALF": "LIVE",
    "FULL_TIME": "FINISHED",
}
STATUS_EVENT_TYPES = frozenset(STATUS_FOR_TYPE)
SCORE_EVENT_TYPES = frozenset({"GOAL", SCORE_UPDATE})
CARD_EVENT_TYPES = frozenset({"YELLOW_CARD", "RED_CARD"})
TEAM_EVENT_TYPES = frozenset({"GOAL", "YELLOW_CARD", "RED_CARD"})
# Everything except SCORE_UPDATE goes to the timeline (route 5).
TIMELINE_EVENT_TYPES = frozenset(EVENT_TYPES) - {SCORE_UPDATE}

TEAMS = ("home", "away")
STATUSES = ("SCHEDULED", "LIVE", "HALF_TIME", "FINISHED")
LIVE_STATUSES = ("LIVE", "HALF_TIME")
MINUTE_MIN, MINUTE_MAX = 0, 150

SCORE_RE = re.compile(r"^\d{1,2}-\d{1,2}$")
MAX_BATCH = 5000


def now_iso() -> str:
    """UTC timestamp in the contract's format: ``2025-02-01T20:48:31Z``."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_timestamp(value: Any, suffix: str = "Z") -> str:
    """Parse an ISO 8601 time into ``YYYY-MM-DDTHH:MM:SS`` + ``suffix``.

    A missing timezone suffix is treated as UTC. Raises ``INVALID_EVENT``.
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        raw = value.strip()
        candidate = raw[:-1] + "+00:00" if raw[-1] in ("Z", "z") else raw
        try:
            parsed = datetime.fromisoformat(candidate)
        except ValueError:
            raise ApiError("INVALID_EVENT", "invalid ts")
    else:
        raise ApiError("INVALID_EVENT", "invalid ts")

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + suffix


def _as_int(value: Any) -> Optional[int]:
    """int, or None when the value is not an integer."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str) and re.fullmatch(r"-?\d+", value.strip() or "x"):
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def _as_str(value: Any) -> Optional[str]:
    if isinstance(value, str):
        return value
    return None


# --- match creation ---------------------------------------------------------


def validate_match_create(raw: Any) -> dict:
    """Validate the body of ``POST /matches`` (400 VALIDATION_ERROR on failure)."""
    if not isinstance(raw, dict):
        raise ApiError("VALIDATION_ERROR", "body must be a json object")

    match_id = _as_int(raw.get("match_id"))
    if match_id is None or match_id <= 0:
        raise ApiError("VALIDATION_ERROR", "match_id must be a positive integer")

    home = _as_str(raw.get("home_team"))
    away = _as_str(raw.get("away_team"))
    if not home or not away:
        raise ApiError("VALIDATION_ERROR", "home_team and away_team are required")
    if len(home) > 80 or len(away) > 80:
        raise ApiError("VALIDATION_ERROR", "team name too long")

    start_raw = raw.get("start_time")
    if start_raw is None:
        # The contract's body carries start_time; when it is missing we keep the
        # row insertable by defaulting to "now" rather than rejecting.
        start_time = now_iso()
    else:
        try:
            # MatchView shows start_time without a zone suffix in the contract's
            # example, while event ts and updated_at carry the "Z".
            start_time = parse_timestamp(start_raw, suffix="")
        except ApiError:
            raise ApiError("VALIDATION_ERROR", "invalid start_time")

    return {
        "match_id": match_id,
        "home_team": home,
        "away_team": away,
        "start_time": start_time,
    }


# --- events -----------------------------------------------------------------


def validate_event(raw: Any) -> dict:
    """Validate and normalize one event.

    Raises ApiError with INVALID_EVENT / INVALID_SCORE / INVALID_MINUTE /
    INVALID_TEAM / INVALID_SEQ.
    """
    if not isinstance(raw, dict):
        raise ApiError("INVALID_EVENT", "event must be a json object")

    match_id = _as_int(raw.get("match_id"))
    if match_id is None or match_id <= 0:
        raise ApiError("INVALID_EVENT", "match_id is required")

    type_raw = raw.get("type")
    if type_raw is None:
        event_type = SCORE_UPDATE  # legacy messages omit type
    else:
        name = _as_str(type_raw)
        if name is None:
            raise ApiError("INVALID_EVENT", "type must be a string")
        name = name.strip().upper()
        if name not in EVENT_TYPES:
            raise ApiError("INVALID_EVENT", f"unknown event type: {type_raw}")
        event_type = name

    if "score" not in raw or raw.get("score") is None:
        raise ApiError("INVALID_EVENT", "score is required")
    score = raw.get("score")
    if not isinstance(score, str) or not SCORE_RE.match(score.strip()):
        raise ApiError("INVALID_SCORE", 'score must look like "2-1"')
    score = score.strip()

    if "minute" not in raw or raw.get("minute") is None:
        raise ApiError("INVALID_EVENT", "minute is required")
    minute = _as_int(raw.get("minute"))
    if minute is None:
        raise ApiError("INVALID_MINUTE", "minute must be an integer")
    if minute < MINUTE_MIN or minute > MINUTE_MAX:
        raise ApiError("INVALID_MINUTE", f"minute must be {MINUTE_MIN}-{MINUTE_MAX}")

    seq_raw = raw.get("seq")
    seq: Optional[int]
    if seq_raw is None:
        seq = None  # server uses arrival order
    else:
        seq = _as_int(seq_raw)
        if seq is None or seq < 1:
            raise ApiError("INVALID_SEQ", "seq must be a positive integer")

    team_raw = raw.get("team")
    team: Optional[str] = None
    if team_raw is not None:
        name = _as_str(team_raw)
        if name is None or name.strip().lower() not in TEAMS:
            raise ApiError("INVALID_TEAM", 'team must be "home" or "away"')
        team = name.strip().lower()
    elif event_type in TEAM_EVENT_TYPES:
        raise ApiError("INVALID_TEAM", f"team is required for {event_type}")

    player = raw.get("player")
    if player is not None:
        player = _as_str(player)
        if player is None or len(player) > 80:
            raise ApiError("INVALID_EVENT", "invalid player")
        player = player or None

    reason = raw.get("reason")
    if reason is not None:
        reason = _as_str(reason)
        if reason is None or len(reason) > 24:
            raise ApiError("INVALID_EVENT", "invalid reason")
        reason = reason.upper() if reason else None

    event_id = raw.get("event_id")
    if event_id is not None:
        event_id = _as_str(event_id)
        if not event_id or len(event_id) > 64:
            raise ApiError("INVALID_EVENT", "invalid event_id")
        event_id = event_id.strip()

    ts_raw = raw.get("ts")
    ts = parse_timestamp(ts_raw) if ts_raw is not None else now_iso()

    return {
        "match_id": match_id,
        "type": event_type,
        "score": score,
        "minute": minute,
        "seq": seq,
        "event_id": event_id,
        "team": team,
        "player": player,
        "reason": reason,
        "ts": ts,
    }


def timeline_payload(event: dict) -> str:
    """The JSON stored in the timeline (and returned by route 5)."""
    body: dict[str, Any] = {
        "event_id": event.get("event_id"),
        "seq": event.get("seq"),
        "type": event["type"],
        "minute": event["minute"],
        "score": event["score"],
        "ts": event["ts"],
    }
    if event.get("team"):
        body["team"] = event["team"]
    if event.get("player"):
        body["player"] = event["player"]
    if event.get("reason"):
        body["reason"] = event["reason"]
    return body
