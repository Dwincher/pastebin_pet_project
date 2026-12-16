from typing import Any

from pastebin.core.errors import error_envelope


def _example(code: str, message: str) -> dict[str, Any]:
    return {
        "description": message,
        "content": {"application/json": {"example": error_envelope(code, message)}},
    }


COMMON_ERROR_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: _example("not_authenticated", "Missing or invalid bearer token."),
    403: _example("permission_denied", "Authenticated, but not the resource owner."),
    404: _example("paste_not_found", "Missing, expired, or private-and-not-owner."),
    409: _example("conflict", "Unique constraint conflict."),
    413: _example("payload_too_large", "Request body exceeds 1 MiB."),
    429: _example("rate_limited", "Rate limit exceeded; see Retry-After header."),
    500: _example("internal_error", "Unexpected server error; details only in logs."),
}
