"""Access to the ElevenReader API: errors, access token and the shared HTTP client."""

import json
import os
import threading
import time
from contextlib import contextmanager
from urllib.parse import quote

import httpx

BASE_URL = "https://api.elevenlabs.io"
FIREBASE_KEY = "AIzaSyDSJy4Xs8dz8NNlAImw1CKWbWl23JTf-F0"
MAX_ERROR_DETAIL = 300  # characters of the API's own error text to include in a message

_token_cache = {"access_token": None, "expires_at": 0}
_token_lock = threading.Lock()
_http_client: httpx.Client | None = None
_http_client_lock = threading.Lock()


# --- Errors ---

class ApiError(RuntimeError):
    """A failed request, with a message meant for the user. status is None if there was no response."""

    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class AuthError(ApiError):
    """The credentials do not work, so every other request would fail too."""


def _redact(text: str, *secrets: str | None) -> str:
    """Remove the credentials from a text that will be shown or saved."""
    known = [FIREBASE_KEY, os.environ.get("ELEVEN_REFRESH_TOKEN"), _token_cache["access_token"], *secrets]
    for secret in known:
        secret = (secret or "").strip()
        if secret:
            text = text.replace(secret, "[hidden]").replace(quote(secret, safe=""), "[hidden]")
    return text


def _short(text: str, *secrets: str | None) -> str:
    """Text on a single line, without credentials, cut to MAX_ERROR_DETAIL."""
    text = " ".join(_redact(text, *secrets).split())  # redacted first, or the cut could leave part of a secret
    return text if len(text) <= MAX_ERROR_DETAIL else text[:MAX_ERROR_DETAIL] + "..."


def _error_detail(r: httpx.Response) -> str:
    """The API's own explanation: "detail", "message" or "error" from the JSON, or the body text."""
    try:
        r.read()  # the response to an upload is streamed
    except httpx.HTTPError:
        return ""
    try:
        detail = r.json()
    except ValueError:
        return r.text
    while isinstance(detail, dict):
        inner = next((detail[key] for key in ("detail", "message", "error") if detail.get(key)), None)
        if inner is None:
            break
        detail = inner
    if not detail:
        return ""
    return detail if isinstance(detail, str) else json.dumps(detail, ensure_ascii=False)


def _request_name(request: httpx.Request) -> str:
    """Method and path. The query is left out: for the token endpoint it has the key."""
    return f"{request.method} {request.url.raw_path.split(b'?')[0].decode('ascii')}"


def _status_message(r: httpx.Response, explanation: str, *secrets: str | None) -> str:
    message = f"{explanation} (HTTP {r.status_code}, {_redact(_request_name(r.request), *secrets)})."
    detail = _short(_error_detail(r), *secrets)
    return f"{message} The API said: {detail}" if detail else message


UNAUTHORIZED = "ElevenReader did not accept the access token. It was cleared, so the next call will get a new one"
UNAUTHORIZED_AGAIN = (
    "ElevenReader did not accept the access token, and a new one did not work either. ELEVEN_REFRESH_TOKEN may need "
    "to be replaced (see \"Get refresh token\" in the README)"
)


def _check(r: httpx.Response):
    """Raise an ApiError with a readable message unless the request succeeded."""
    if r.is_success:
        return
    token = r.request.headers.get("Authorization", "").removeprefix("Bearer ")
    if r.status_code == 401:
        with _token_lock:
            if _token_cache["access_token"] == token:  # another thread may have renewed it already
                _token_cache.update(access_token=None, expires_at=0)
        explanation = UNAUTHORIZED
    elif r.status_code == 403:
        explanation = "ElevenReader refused this operation for your account"
    elif r.status_code == 404:
        explanation = "Not found in ElevenReader. Check the id, the item may have been deleted"
    elif r.status_code == 429:
        explanation = "Too many requests to ElevenReader. Wait a minute and try again"
    elif r.status_code >= 500:
        explanation = "ElevenReader had an internal error. Try again later"
    else:
        explanation = "ElevenReader did not complete the request"
    raise ApiError(_status_message(r, explanation, token), r.status_code)


# Failures that happen before anything is sent
NOT_SENT_ERRORS = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout, httpx.UnsupportedProtocol)


def _network_error(e: httpx.RequestError, operation: str | None = None) -> ApiError:
    """Readable version of a request that got no complete response."""
    may_have_been_applied = False
    if operation is None:
        try:
            operation = _redact(_request_name(e.request))
            may_have_been_applied = e.request.method != "GET" and not isinstance(e, NOT_SENT_ERRORS)
        except RuntimeError:  # httpx did not say which request it was
            operation = "the request"
    problem = "Timed out" if isinstance(e, httpx.TimeoutException) else "Network error"
    message = f"{problem} during {operation}: {_short(str(e)) or type(e).__name__}."
    if may_have_been_applied:
        message += " The change may have been applied, so check before trying again."
    return ApiError(message)


# --- Auth ---

def _get_access_token() -> str:
    refresh_token = os.environ.get("ELEVEN_REFRESH_TOKEN")
    if not refresh_token:
        raise AuthError(
            "ELEVEN_REFRESH_TOKEN env var is not set. See \"Get refresh token\" in the README for how to get one."
        )

    with _token_lock:
        if _token_cache["access_token"] and _token_cache["expires_at"] > time.time() + 60:
            return _token_cache["access_token"]

        try:
            r = _shared_client().post(
                f"https://securetoken.googleapis.com/v1/token?key={FIREBASE_KEY}",
                data={"grant_type": "refresh_token", "refresh_token": refresh_token},
                auth=None,  # the default would ask for an access token again
                timeout=5,
            )
        except httpx.RequestError as e:
            raise _network_error(e, "the access token renewal (POST /v1/token)") from None
        if r.status_code in (400, 401, 403):
            explanation = (
                "ELEVEN_REFRESH_TOKEN is no longer valid. Get a new one (see \"Get refresh token\" in the README), "
                "put it in the MCP server configuration and restart the server"
            )
            raise AuthError(_status_message(r, explanation, refresh_token), r.status_code)
        if not r.is_success:
            explanation = "Could not renew the access token. Try again later"
            raise ApiError(_status_message(r, explanation, refresh_token), r.status_code)
        resp = r.json()

        _token_cache["access_token"] = resp["id_token"]
        _token_cache["expires_at"] = time.time() + int(resp["expires_in"])
        return _token_cache["access_token"]


class _BearerAuth(httpx.Auth):
    """Sets the access token on each request, since it is renewed while the client stays open."""

    def auth_flow(self, request):
        request.headers["Authorization"] = f"Bearer {_get_access_token()}"
        yield request


def _shared_client() -> httpx.Client:
    """The only client of the process, so that connections are reused."""
    global _http_client
    with _http_client_lock:
        if _http_client is None:
            _http_client = httpx.Client(base_url=BASE_URL, auth=_BearerAuth(), timeout=60)
        return _http_client


@contextmanager
def _client():
    """The shared client, left open afterwards. Network errors inside the block become readable ones."""
    try:
        yield _shared_client()
    except httpx.RequestError as e:
        raise _network_error(e) from None


def _encode_read_id(read_id: str) -> str:
    return quote(read_id, safe="")
