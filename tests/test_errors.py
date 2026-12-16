import asyncio
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from conftest import API
from mcp.server.fastmcp.exceptions import ToolError

from mcp_elevenreader import account, client, library, server, uploads

SECRETS = ["fake-refresh-token", "fake-access-token", client.FIREBASE_KEY]
EVERY_SECRET = " ".join(SECRETS)


def assert_no_secrets(text):
    assert not [secret for secret in SECRETS if secret in text]


def error_of(call, *args, **kwargs):
    with pytest.raises(client.ApiError) as caught:
        call(*args, **kwargs)
    assert_no_secrets(str(caught.value))
    assert_no_secrets(repr(caught.value))
    return caught.value


# --- Errors from the API ---

@pytest.mark.parametrize("status, text", [
    (401, "next call will get a new one"),
    (403, "refused this operation"),
    (404, "Not found"),
    (429, "Too many requests"),
    (500, "internal error"),
    (503, "internal error"),
    (302, "did not complete"),
    (422, "did not complete"),
])
def test_message_has_the_status_method_path_and_detail(api, status, text):
    api.router.delete(f"{API}/v1/reader/reads/a").respond(status, json={"detail": "the reason"})
    error = error_of(library.delete_read, "a")
    assert error.status == status
    assert text in str(error)
    assert f"(HTTP {status}, DELETE /v1/reader/reads/a)" in str(error)
    assert "the reason" in str(error)


@pytest.mark.parametrize("response, detail", [
    ({"json": {"detail": "plain"}}, "The API said: plain"),
    ({"json": {"message": "plain"}}, "The API said: plain"),
    ({"json": {"error": "plain"}}, "The API said: plain"),
    ({"json": {"detail": {"status": "quota", "message": "nested"}}}, "The API said: nested"),
    ({"json": {"detail": [{"loc": ["x"], "msg": "required"}]}}, '"msg": "required"'),
    ({"json": ["odd"]}, '["odd"]'),
    ({"text": "<h1>Bad\n  gateway</h1>"}, "The API said: <h1>Bad gateway</h1>"),
    ({"text": ""}, "(HTTP 500, GET /v1/reader/voices)."),
    ({"json": {}}, "(HTTP 500, GET /v1/reader/voices)."),
])
def test_detail_formats(api, response, detail):
    api.router.get(f"{API}/v1/reader/voices").respond(500, **response)
    message = str(error_of(account.list_voices))
    assert detail in message
    if detail.endswith(")."):
        assert message.endswith(detail)


def test_long_detail_is_cut(api):
    api.router.get(f"{API}/v1/reader/voices").respond(500, text="x" * 5000)
    message = str(error_of(account.list_voices))
    assert "x" * 300 + "..." in message
    assert "x" * 301 not in message


def test_detail_of_a_streamed_upload_is_read(api, books, write_state, read_state):
    write_state(books("a.epub"))
    api.upload.side_effect = lambda r: httpx.Response(422, json={"detail": f"bad file {EVERY_SECRET}"})
    uploads._upload_worker()
    error = read_state()["failed"][0]["error"]
    assert "bad file" in error
    assert_no_secrets(error)


def test_401_clears_the_token_so_the_next_call_gets_a_new_one(api):
    tokens = iter(["first", "second"])
    api.token.side_effect = lambda r: httpx.Response(200, json={"id_token": next(tokens), "expires_in": "3600"})
    route = api.router.get(f"{API}/v1/reader/voices")
    route.side_effect = [httpx.Response(401, json={"detail": "token first expired"}), httpx.Response(200, json={})]

    message = str(error_of(account.list_voices))
    assert "first" not in message
    account.list_voices()

    assert [c.request.headers["Authorization"] for c in route.calls] == ["Bearer first", "Bearer second"]


def test_401_does_not_clear_a_token_renewed_meanwhile(api):
    def renewed_by_another_thread(request):
        client._token_cache["access_token"] = "newer"
        return httpx.Response(401)

    api.router.get(f"{API}/v1/reader/voices").side_effect = renewed_by_another_thread
    error_of(account.list_voices)
    assert client._token_cache["access_token"] == "newer"


# --- Errors from the token endpoint ---

@pytest.mark.parametrize("status, code", [
    (400, "TOKEN_EXPIRED"), (400, "INVALID_REFRESH_TOKEN"), (403, "USER_DISABLED"), (401, "X"),
])
def test_rejected_refresh_token(api, status, code):
    api.token.return_value = httpx.Response(status, json={"error": {"code": status, "message": code}})
    error = error_of(account.list_voices)
    assert isinstance(error, client.AuthError)
    request = f"HTTP {status}, POST /v1/token"
    for text in ("ELEVEN_REFRESH_TOKEN is no longer valid", "Get refresh token", code, request):
        assert text in str(error)


def test_missing_refresh_token(monkeypatch):
    monkeypatch.delenv("ELEVEN_REFRESH_TOKEN")
    error = error_of(account.list_voices)
    assert isinstance(error, client.AuthError)
    assert "is not set" in str(error)


@pytest.mark.parametrize("response", [429, 500, httpx.ConnectError("down"), httpx.ReadTimeout("slow")])
def test_temporary_token_failure_does_not_blame_the_token(api, response):
    api.token.side_effect = [httpx.Response(response) if isinstance(response, int) else response]
    error = error_of(uploads.add_url, "https://example.com")
    assert not isinstance(error, client.AuthError)
    assert "no longer valid" not in str(error)
    assert "renew" in str(error)
    assert "may have been applied" not in str(error)  # the write itself was never sent
    assert api.upload.call_count == 0


# --- Network errors ---

def test_network_error_names_the_operation(api):
    api.router.get(f"{API}/v1/reader/voices").side_effect = httpx.ConnectError("no route")
    message = str(error_of(account.list_voices))
    assert "Network error during GET /v1/reader/voices: no route" in message


@pytest.mark.parametrize("failure, applied", [
    (httpx.ReadTimeout("slow"), True),
    (httpx.WriteTimeout("slow"), True),
    (httpx.RemoteProtocolError("disconnected"), True),
    (httpx.ConnectTimeout("slow"), False),
    (httpx.ConnectError("down"), False),
])
def test_write_without_a_response_may_have_been_applied(api, failure, applied):
    api.upload.side_effect = failure
    message = str(error_of(uploads.add_url, "https://example.com"))
    assert "POST /v1/reader/reads/add/v2" in message
    assert ("may have been applied" in message) is applied


def test_read_that_timed_out_says_nothing_about_changes(api):
    api.router.get(f"{API}/v1/reader/voices").side_effect = httpx.ReadTimeout("")
    message = str(error_of(account.list_voices))
    assert message == "Timed out during GET /v1/reader/voices: ReadTimeout."


# --- Credentials ---

@pytest.fixture
def expired_token():
    """The server has already used an access token, which needs to be renewed."""
    client._token_cache.update(access_token="fake-access-token", expires_at=0)


@pytest.mark.parametrize("status", [400, 401, 403, 404, 429, 500])
@pytest.mark.parametrize("endpoint", ["token", "api"])
@pytest.mark.parametrize("padding", [0, 290])  # with 290, the cut falls in the middle of a secret
def test_no_secret_in_any_status_error(api, expired_token, status, endpoint, padding):
    response = httpx.Response(status, json={"error": {"message": "x" * padding + EVERY_SECRET}})
    api.router.get(f"{API}/v1/reader/voices").return_value = response
    if endpoint == "token":
        api.token.return_value = response

    message = str(error_of(account.list_voices))
    assert "[hid" in message
    assert "fake" not in message and client.FIREBASE_KEY[:6] not in message

    with pytest.raises(ToolError) as caught:
        asyncio.run(server.mcp.call_tool("list_voices", {}))
    assert_no_secrets(str(caught.value))


@pytest.mark.parametrize("endpoint", ["token", "api"])
def test_no_secret_in_network_errors(api, expired_token, endpoint):
    route = api.token if endpoint == "token" else api.router.get(f"{API}/v1/reader/voices")
    route.side_effect = httpx.ConnectError(f"failed: {EVERY_SECRET}")
    error = error_of(account.list_voices)
    assert "[hidden]" in str(error)
    assert error.__suppress_context__


def test_no_secret_in_the_state_file(api, expired_token, books, write_state):
    write_state(books("a.epub"))
    api.token.return_value = httpx.Response(400, json={"error": {"message": f"INVALID {EVERY_SECRET}"}})
    uploads._upload_worker()
    assert "INVALID" in uploads.upload_status()["error"]
    assert_no_secrets(uploads.STATE_FILE.read_text(encoding="utf-8"))


# --- Shared client ---

def test_client_is_shared_and_stays_open(api):
    api.router.get(f"{API}/v1/reader/voices").respond(200, json={})
    with client._client() as first:
        pass
    account.list_voices()
    with client._client() as second:
        assert second is first
    assert not first.is_closed


def test_only_one_client_is_created_by_concurrent_calls():
    with ThreadPoolExecutor(8) as pool:
        clients = list(pool.map(lambda _: client._shared_client(), range(50)))
    assert len({id(c) for c in clients}) == 1


def test_each_request_uses_the_current_token(api):
    route = api.router.get(f"{API}/v1/reader/voices").respond(200, json={})
    with client._client() as c:
        c.get("/v1/reader/voices")
        client._token_cache["access_token"] = "renewed"
        c.get("/v1/reader/voices")
    assert [r.request.headers["Authorization"] for r in route.calls] == ["Bearer fake-access-token", "Bearer renewed"]


def test_the_access_token_is_not_sent_to_the_token_endpoint(api):
    api.router.get(f"{API}/v1/reader/voices").respond(200, json={})
    account.list_voices()
    assert "Authorization" not in api.token.calls.last.request.headers
