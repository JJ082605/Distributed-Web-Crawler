"""
End-to-end tests against a tiny in-process aiohttp site on 127.0.0.1.

Redis is replaced with fakeredis, so no Redis server is needed.
"""
from __future__ import annotations

import asyncio
import time

import fakeredis
import pytest
from aiohttp import web

from webcrawler import CrawlerConfig, CrawlerPool, InMemoryStorage, engine

ROBOTS = "User-agent: *\nDisallow: /private/\nCrawl-delay: 0.3\n"

PAGES = {
    "/": '<a href="/a.html">a</a> <a href="/b.html">b</a> <a href="/private/x.html">x</a>',
    "/a.html": '<a href="/c.html">c</a> <a href="/">home</a>',
    "/b.html": '<a href="/a.html">a</a>',
    "/c.html": "leaf",
    "/private/x.html": "secret",
}


async def _start_site(request_log: list[tuple[str, float]]):
    async def handler(request: web.Request) -> web.Response:
        if request.path == "/robots.txt":
            return web.Response(text=ROBOTS, content_type="text/plain")
        request_log.append((request.path, time.monotonic()))
        if request.path not in PAGES:
            raise web.HTTPNotFound()
        return web.Response(text=f"<html><body>{PAGES[request.path]}</body></html>",
                            content_type="text/html")

    app = web.Application()
    app.router.add_get("/{tail:.*}", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    return runner, f"http://127.0.0.1:{port}"


@pytest.fixture(autouse=True)
def fake_redis(monkeypatch):
    monkeypatch.setattr(
        engine.aioredis, "from_url", lambda url, **kw: fakeredis.FakeAsyncRedis(**kw)
    )


def _config(store: InMemoryStorage, **overrides) -> CrawlerConfig:
    kw = dict(
        allowed_domains=["127.0.0.1"], num_workers=2, max_concurrent_requests=4,
        max_depth=3, default_crawl_delay=0.0, bloom_persist=False,
        bloom_capacity=10_000, user_agent="WebCrawler/1.0 (test)",
        storage_fn=store.save,
    )
    kw.update(overrides)
    return CrawlerConfig(**kw)


@pytest.mark.parametrize("num_workers", [1, 2, 3, 4])
def test_crawl_terminates_with_expected_pages(num_workers):
    async def main():
        log: list[tuple[str, float]] = []
        runner, base = await _start_site(log)
        try:
            store = InMemoryStorage()
            # Staggered per-request delay (as in the original run) desynchronises
            # the workers' idle timeouts.
            pool = CrawlerPool(
                _config(store, num_workers=num_workers, default_crawl_delay=0.3),
                [base + "/"],
            )
            await asyncio.wait_for(pool.run(), timeout=10)
            return store, log
        finally:
            await runner.cleanup()

    store, log = asyncio.run(main())
    paths = sorted(p for p, _ in log)
    assert paths == ["/", "/a.html", "/b.html", "/c.html"]
    assert len(store.pages) == 4
