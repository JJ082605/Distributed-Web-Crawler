"""
End-to-end tests against a tiny in-process aiohttp site on 127.0.0.1.

Redis is replaced with fakeredis, so no Redis server is needed.
"""
from __future__ import annotations

import asyncio
import time

import aiohttp
import fakeredis
import pytest
from aiohttp import web

from webcrawler import CrawlerConfig, CrawlerPool, InMemoryStorage, engine
from webcrawler.politeness import RobotsCache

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
    server = fakeredis.FakeServer()
    monkeypatch.setattr(
        engine.aioredis,
        "from_url",
        lambda url, **kw: fakeredis.FakeAsyncRedis(server=server, **kw),
    )
    return server


def _pending_after_run(server: fakeredis.FakeServer) -> int:
    async def get():
        redis = fakeredis.FakeAsyncRedis(server=server)
        try:
            return int(await redis.get(CrawlerConfig().redis_pending_key) or 0)
        finally:
            await redis.aclose()

    return asyncio.run(get())


def _config(store: InMemoryStorage, **overrides) -> CrawlerConfig:
    kw = dict(
        allowed_domains=["127.0.0.1"], num_workers=2, max_concurrent_requests=4,
        max_depth=3, default_crawl_delay=0.0, bloom_persist=False,
        bloom_capacity=10_000, user_agent="WebCrawler/1.0 (test)",
        storage_fn=store.save,
    )
    kw.update(overrides)
    return CrawlerConfig(**kw)


# 1-2 workers happened to terminate under the old active-workers logic;
# 3-4 reproduced the hang. All are kept as regression cases.
@pytest.mark.parametrize("num_workers", [1, 2, 3, 4])
def test_crawl_terminates_with_expected_pages(num_workers, fake_redis):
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
    assert _pending_after_run(fake_redis) == 0


def test_crawl_finishes_when_storage_fn_raises(fake_redis):
    def flaky_storage(url, body, metadata):
        if url.endswith("/a.html"):
            raise RuntimeError("disk full")
        store.save(url, body, metadata)

    store = InMemoryStorage()

    async def main():
        runner, base = await _start_site([])
        try:
            pool = CrawlerPool(
                _config(store, num_workers=2, storage_fn=flaky_storage), [base + "/"]
            )
            await asyncio.wait_for(pool.run(), timeout=10)
        finally:
            await runner.cleanup()

    asyncio.run(main())
    # a.html failed to store (so its child c.html is never discovered); the
    # crawl must still finish rather than wait forever on the leaked job.
    assert sorted(p["url"].rsplit("/", 1)[1] for p in store.pages) == ["", "b.html"]
    assert _pending_after_run(fake_redis) == 0


def test_robots_crawl_delay_float_is_parsed():
    async def main():
        runner, base = await _start_site([])
        try:
            robots = RobotsCache(user_agent="WebCrawler/1.0 (test)")
            async with aiohttp.ClientSession() as session:
                return await robots.get_crawl_delay(session, base + "/")
        finally:
            await runner.cleanup()

    assert asyncio.run(main()) == pytest.approx(0.3)


@pytest.mark.parametrize(
    "robots_txt, expected",
    [
        ("User-agent: *\nCrawl-delay: 0.3\n", 0.3),
        ("User-agent: *\nCrawl-delay: 2\n", 2.0),
        ("User-agent: *\nCrawl-delay: 5\n\nUser-agent: WebCrawler\nCrawl-delay: 0.5\n", 0.5),
        ("User-agent: OtherBot\nCrawl-delay: 9\n", None),
        ("User-agent: *\nCrawl-delay: soon\n", None),
        ("User-agent: WebCrawler\n\nCrawl-delay: 5\n", None),
        ("User-agent: WebCrawler\nSitemap: /s.xml\nUser-agent: OtherBot\nCrawl-delay: 4\n", 4.0),
    ],
)
def test_parse_crawl_delay_groups(robots_txt, expected):
    robots = RobotsCache(user_agent="WebCrawler/1.0 (test)")
    assert robots._parse_crawl_delay(robots_txt) == expected


def test_robots_crawl_delay_is_applied_between_requests():
    async def main():
        log: list[tuple[str, float]] = []
        runner, base = await _start_site(log)
        try:
            store = InMemoryStorage()
            # Config default is 0, so any spacing must come from robots.txt.
            pool = CrawlerPool(_config(store, max_pages=3), [base + "/"])
            await asyncio.wait_for(pool.run(), timeout=10)
            return log
        finally:
            await runner.cleanup()

    log = asyncio.run(main())
    times = sorted(t for _, t in log)
    assert len(times) >= 3
    gaps = [b - a for a, b in zip(times, times[1:])]
    assert min(gaps) >= 0.28, gaps
