"""Error envelope and codes.

Every non-2xx response body is::

    {"status": "error", "code": "<CODE>", "message": "<human readable>"}
"""

from __future__ import annotations

from typing import Any

# code -> (http status, default message)
CODES: dict[str, tuple[int, str]] = {
    "VALIDATION_ERROR": (400, "validation error"),
    "INVALID_JSON": (400, "invalid json body"),
    "INVALID_BODY": (400, "invalid body"),
    "MATCH_NOT_FOUND": (404, "match not found"),
    "MATCH_ALREADY_EXISTS": (409, "match already exists"),
    "BATCH_TOO_LARGE": (413, "batch too large"),
    "INVALID_EVENT": (422, "invalid event"),
    "INVALID_SCORE": (422, "invalid score"),
    "INVALID_MINUTE": (422, "invalid minute"),
    "INVALID_TEAM": (422, "invalid team"),
    "INVALID_SEQ": (422, "invalid seq"),
    "UNAVAILABLE": (503, "unavailable"),
    # Not part of the contract's table, but every non-2xx keeps the envelope.
    "NOT_FOUND": (404, "not found"),
    "METHOD_NOT_ALLOWED": (405, "method not allowed"),
    "INTERNAL_ERROR": (500, "internal error"),
}


class ApiError(Exception):
    """Raised anywhere in the app; rendered as the contract's error envelope."""

    def __init__(self, code: str, message: str | None = None, status: int | None = None) -> None:
        default_status, default_message = CODES.get(code, (500, "internal error"))
        self.code = code
        self.status = status if status is not None else default_status
        self.message = message if message is not None else default_message
        super().__init__(f"{self.status} {self.code}: {self.message}")

    def body(self) -> dict[str, Any]:
        return {"status": "error", "code": self.code, "message": self.message}


def error_body(code: str, message: str | None = None) -> dict[str, Any]:
    default_status, default_message = CODES.get(code, (500, "internal error"))
    return {"status": "error", "code": code, "message": message or default_message}
