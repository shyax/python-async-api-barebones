"""Credential isolation, credential storage, and shutdown guarantees."""

from __future__ import annotations

import asyncio

import aiohttp
import pytest
from aiohttp import web

from async_hardened_client import (
    AsyncHardenedClient,
    ClientConfig,
    ClientStoppedError,
    DeadLetterError,
    RateLimitConfig,
    Request,
    RetryPolicy,
)
from async_hardened_client.dead_letter import replay_all
from async_hardened_client.storage import Storage

SECRET = "Bearer super-secret-token"


@pytest.fixture
async def echo_server():
    """Returns the Authorization header it received, after a short delay."""

    async def whoami(request: web.Request) -> web.Response:
        await asyncio.sleep(0.05)
        return web.json_response({"auth": request.headers.get("Authorization")})

    app = web.Application()
    app.router.add_get("/whoami", whoami)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    yield f"http://127.0.0.1:{port}/whoami"
    await runner.cleanup()


def _config(tmp_path, **overrides) -> ClientConfig:
    return ClientConfig(
        db_path=str(tmp_path / "ahc.db"),
        rate_limit=RateLimitConfig(rate_per_second=200.0, burst=50),
        **{"retry": RetryPolicy(max_retries=2, base_delay=0.2, jitter=False), **overrides},
    )


async def test_concurrent_callers_never_share_a_response_across_credentials(tmp_path, echo_server):
    async with AsyncHardenedClient(_config(tmp_path)) as client:
        a, b = await asyncio.gather(
            client.request("GET", echo_server, headers={"Authorization": "Bearer a"}),
            client.request("GET", echo_server, headers={"Authorization": "Bearer b"}),
        )
    assert a.data["auth"] == "Bearer a"
    assert b.data["auth"] == "Bearer b"


def test_header_name_case_does_not_change_the_key():
    a = Request(method="GET", url="https://e.com/", headers={"Accept": "x"})
    b = Request(method="GET", url="https://e.com/", headers={"accept": "x"})
    assert a.idempotency_key == b.idempotency_key


async def test_credentials_are_not_written_to_disk(tmp_path):
    req = Request(method="GET", url="https://e.com/", headers={"Authorization": SECRET, "Accept": "x"})
    async with Storage(tmp_path / "ahc.db") as s:
        await s.upsert_inflight(req)
        await s.push_dead_letter(req, error="boom", retry_count=0)
        [inflight] = await s.list_inflight()
        [dead] = await s.list_dead_letter()
        on_disk = b"".join(p.read_bytes() for p in tmp_path.iterdir())

    assert b"super-secret-token" not in on_disk
    for row in (inflight, dead):
        assert row.request.headers == {"Accept": "x"}
        assert row.request.redacted_headers == ("Authorization",)
        assert row.request.idempotency_key == req.idempotency_key


async def test_recovery_reattaches_credentials_and_clears_the_row(tmp_path, echo_server):
    async with Storage(tmp_path / "ahc.db") as s:
        await s.upsert_inflight(Request(method="GET", url=echo_server, headers={"Authorization": SECRET}))

    seen = []

    async def hook(_req, resp):
        seen.append(resp.data["auth"])

    client = AsyncHardenedClient(_config(tmp_path, header_provider=lambda _req: {"authorization": SECRET}))
    client.set_response_hook(hook)
    async with client:
        await asyncio.wait_for(client.drain(), timeout=5)
        assert await client._storage.list_inflight() == []
    assert seen == [SECRET]


async def test_recovery_without_credentials_dead_letters_and_replay_keeps_the_row(tmp_path, echo_server):
    async with Storage(tmp_path / "ahc.db") as s:
        await s.upsert_inflight(Request(method="GET", url=echo_server, headers={"Authorization": SECRET}))

    async with AsyncHardenedClient(_config(tmp_path)) as client:
        assert await client._storage.list_inflight() == []
        [row] = await client._storage.list_dead_letter()
        assert "header_provider" in row.error

        [result] = await replay_all(client)
        assert not result.succeeded
        assert len(await client._storage.list_dead_letter()) == 1


async def test_stop_resolves_a_caller_waiting_on_a_retry(tmp_path, mock_server):
    async with aiohttp.ClientSession() as s:
        await s.post(f"{mock_server.base_url}/admin/profile", json={"p_500": 1.0})

    client = AsyncHardenedClient(_config(tmp_path))
    await client.start()
    caller = asyncio.create_task(client.request("GET", f"{mock_server.base_url}/flaky"))
    while not client._reschedules:  # wait until the first retry is scheduled
        await asyncio.sleep(0.01)

    stopping = asyncio.create_task(client.stop())
    await asyncio.sleep(0)
    with pytest.raises(ClientStoppedError):
        await client.request("GET", f"{mock_server.base_url}/other")

    await asyncio.wait_for(stopping, timeout=5)
    with pytest.raises(DeadLetterError):
        await asyncio.wait_for(caller, timeout=1)
