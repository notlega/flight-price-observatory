# Minimal type stub for `fli.search.exceptions`.

from typing import Any


class SearchClientError(Exception):
    """Base class for errors talking to the Google Flights backend."""

    def __init__(self, *args: Any) -> None: ...


class SearchBackendError(SearchClientError):
    """Google answered HTTP 200 with an error envelope instead of results."""

    def __init__(
        self,
        message: str,
        *,
        error_code: int | None = None,
        error_detail: str | None = None,
    ) -> None:
        self.error_code = error_code
        self.error_detail = error_detail


class SearchRejectedError(SearchClientError):
    """Google declined the request (gRPC status on an error envelope)."""

    def __init__(self, code: int | None = None, *, detail: str | None = None) -> None:
        self.code = code
        self.detail = detail


class SearchHTTPError(SearchClientError):
    """Google Flights returned a non-2xx HTTP response."""

    status_code: int | None

    def __init__(self, message: str, *, status_code: int | None = None) -> None: ...


class SearchTimeoutError(SearchClientError):
    """The request to Google Flights timed out before any data arrived."""


class SearchConnectionError(SearchClientError):
    """A network/DNS issue prevented reaching Google Flights."""


class SearchParseError(SearchClientError):
    """A successful HTTP response could not be parsed into flights."""


class SearchUnsupportedError(SearchClientError):
    """The requested search cannot be served by the current transport."""
