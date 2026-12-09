<div align="center">

# WebCrawler

**An async web crawler in Python, with a Redis queue and a Redis bloom filter for resumable crawls.**

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![aiohttp](https://img.shields.io/badge/aiohttp-asyncio-2C5BB4?logo=aiohttp&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-queue%20%2B%20bloom%20filter-DC382D?logo=redis&logoColor=white)
![BeautifulSoup](https://img.shields.io/badge/BeautifulSoup4-lxml-4B8BBE)
![pytest](https://img.shields.io/badge/tests-pytest%20%2B%20fakeredis-0A9EDC?logo=pytest&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

[Features](#-features) · [How it works](#%EF%B8%8F-how-it-works) · [Getting started](#-getting-started) · [Configuration](#-configuration-reference) · [Project layout](#-project-layout)

</div>

---

WebCrawler runs several `asyncio` worker coroutines that share one Redis job queue. A bloom filter stored as a Redis bit array keeps track of which URLs have already been seen, so the workers never fetch the same page twice and a stopped crawl can pick up where it left off. It follows robots.txt, waits between requests to the same domain, and can be limited to a list of domains. You decide which pages are worth keeping and where they go by passing in your own `relevancy_fn` and `storage_fn`.

## ✨ Features

- **Async workers**: N concurrent `asyncio` coroutines pull jobs from one Redis list, with a global semaphore capping open requests.
- **Redis bloom filter**: URL deduplication shared by all workers. Check-and-set happens in a single pipeline round trip.
- **Resumable crawls**: with `bloom_persist=True` (the default) the bloom filter and queue stay in Redis, so you can stop with `Ctrl+C` and re-run the same script.
- **robots.txt**: fetched once per domain and cached in memory. Disallow/Allow rules use Python's `RobotFileParser`; `Crawl-delay` is parsed separately so fractional values like `0.5` work, and `Request-rate` is used as a fallback.
- **Per-domain rate limiting**: requests to the same host are spaced out by the robots.txt delay, or by `default_crawl_delay` if there isn't one.
- **Domain closure**: restrict the crawl to a list of hostnames (subdomains match too, so `example.com` allows `www.example.com`).
- **Pluggable filtering and storage**: `relevancy_fn(url, body, metadata) -> bool` and `storage_fn(url, body, metadata)`.
- **PDF links**: clickable hyperlinks inside PDFs are followed using `pypdf`.
- **Safe termination**: a Redis "pending jobs" counter means the crawl ends only when the queue is empty *and* no worker is still processing a page. A job that raises is logged and the worker keeps going.
- **Limits**: `max_pages` and `max_depth` stop a crawl from running away.

## ⚙️ How it works

```
            seed URLs
                │
                ▼
   ┌─────────────────────────┐        ┌─────────────────────────┐
   │  Redis list             │        │  Redis bit array        │
   │  crawler:queue          │        │  crawler:bloom          │
   │  + crawler:pending      │        │  (seen URLs)            │
   └───────────┬─────────────┘        └────────────▲────────────┘
               │ BLPOP                             │ add_if_not_exists
               ▼                                   │
   ┌──────────────────────────────────────────────┴──────────────┐
   │  CrawlWorker × num_workers  (asyncio coroutines)             │
   │                                                              │
   │  1. skip if depth > max_depth or URL already in bloom filter │
   │  2. skip if domain not in allowed_domains                    │
   │  3. skip if robots.txt disallows it        (RobotsCache)     │
   │  4. wait for the per-domain crawl delay                      │
   │  5. fetch with aiohttp (text/* and PDF only)                 │
   │  6. relevancy_fn ─ yes ─▶ storage_fn  (run in a thread pool) │
   │  7. extract links (BeautifulSoup / pypdf) and RPUSH them     │
   └──────────────────────────────────────────────────────────────┘
```

`CrawlerPool` (in `engine.py`) connects to Redis, seeds the queue, starts the workers and waits for them. When the queue is empty and the pending counter reaches 0, or `max_pages` is hit, a shared shutdown event stops every worker and the pool prints a summary.

Links are extracted from every fetched page, relevant or not, so the whole site graph is explored even if you only store a few pages.

## 🚀 Getting started

**Requirements:** Python 3.10+ and a Redis server (local, or any Redis URL you can reach).

```bash
git clone https://github.com/JJ082605/Distributed-Web-Crawler.git
cd Distributed-Web-Crawler
pip install -r requirements.txt
```

Make sure Redis is running, then try one of the examples:

```bash
python examples/python_docs.py   # crawl docs.python.org, keep pages that mention asyncio
python examples/arxiv.py         # crawl arXiv listing pages, store abstract pages
```

Run the tests (no Redis server needed, they use `fakeredis`):

```bash
pip install -r requirements-dev.txt
pytest
```

### Using it in your own script

```python
import asyncio
from webcrawler import CrawlerConfig, CrawlerPool, make_jsonl_storage

config = CrawlerConfig(
    allowed_domains=["docs.python.org"],
    max_pages=200,
    max_depth=4,
    default_crawl_delay=1.0,
    relevancy_fn=lambda url, body, meta: b"asyncio" in body.lower(),
    storage_fn=make_jsonl_storage("output.jsonl"),
)

asyncio.run(CrawlerPool(config, seed_urls=["https://docs.python.org/3/"]).run())
```

### Storage options

Three built-in options in [webcrawler/writers.py](webcrawler/writers.py):

```python
from webcrawler import make_jsonl_storage, make_jsonl_storage_with_content, InMemoryStorage

# Metadata only (URL, status, content type, depth, length, sha256 hash, timestamp)
storage_fn = make_jsonl_storage("output.jsonl")

# Metadata + raw HTML
storage_fn = make_jsonl_storage_with_content("output_full.jsonl")

# In memory (for tests and small crawls)
store = InMemoryStorage()
storage_fn = store.save
# After the crawl: store.pages is a list of dicts
```

### Resuming a crawl

`bloom_persist=True` (the default) keeps the bloom filter and queue in Redis. Stop with `Ctrl+C` at any time and re-run the same script; already-visited URLs are skipped. To start fresh, set `bloom_persist=False` for one run, which clears the bloom key and queue on startup.

## 🔧 Configuration reference

All options live in `CrawlerConfig` ([webcrawler/settings.py](webcrawler/settings.py)).

| Parameter | Default | Description |
|---|---|---|
| `redis_url` | `None` | Full Redis URL (overrides host/port/db/password) |
| `redis_host` | `"localhost"` | Redis host |
| `redis_port` | `6379` | Redis port |
| `redis_db` | `0` | Redis DB index |
| `redis_password` | `None` | Redis password |
| `redis_queue_key` | `"crawler:queue"` | Redis key for the job queue |
| `redis_pending_key` | `"crawler:pending"` | Redis key for the pending-jobs counter |
| `bloom_redis_key` | `"crawler:bloom"` | Redis key for the bloom filter |
| `num_workers` | `4` | Number of concurrent crawl coroutines |
| `max_concurrent_requests` | `16` | Global asyncio semaphore cap |
| `max_pages` | `None` | Stop after N pages (unlimited if `None`) |
| `max_depth` | `None` | Max link depth from the seed URLs |
| `default_crawl_delay` | `3.0` | Seconds between requests to the same domain when robots.txt gives none |
| `respect_robots` | `True` | Honour robots.txt Disallow rules |
| `allowed_domains` | `None` | Hostname whitelist; `None` = open crawl |
| `bloom_persist` | `True` | Reuse the bloom filter across runs |
| `bloom_capacity` | `1_000_000` | Expected number of unique URLs |
| `bloom_error_rate` | `0.01` | Target false-positive rate |
| `bloom_ttl_seconds` | `604800` | Redis key TTL (7 days) |
| `user_agent` | `"GeneralCrawler/1.0 ..."` | HTTP User-Agent header |
| `request_timeout` | `10.0` | Per-request timeout in seconds |
| `max_redirects` | `5` | Redirect limit (used on aiohttp 3.10+) |
| `verify_ssl` | `True` | Verify TLS certificates |
| `relevancy_fn` | `None` | `fn(url, body_bytes, metadata) -> bool` |
| `storage_fn` | `None` | `fn(url, body_bytes, metadata) -> None` |

## 📁 Project layout

```
Distributed-Web-Crawler/
├── webcrawler/
│   ├── __init__.py        # Public API re-exports
│   ├── settings.py        # CrawlerConfig dataclass: every tunable parameter
│   ├── engine.py          # CrawlerPool: Redis setup, seeding, worker lifecycle, summary
│   ├── worker.py          # CrawlWorker: fetch, filter, store, extract and enqueue links
│   ├── url_filter.py      # BloomFilter: Redis bit-array deduplication
│   ├── politeness.py      # RobotsCache: robots.txt fetching, rules and Crawl-delay
│   └── writers.py         # Storage helpers: JSONL, JSONL with HTML, InMemoryStorage
├── examples/
│   ├── python_docs.py     # Crawl docs.python.org, keep pages mentioning asyncio
│   └── arxiv.py           # Crawl arXiv listing pages, store abstract pages
├── tests/
│   └── test_crawl.py      # Termination, error handling and Crawl-delay tests (fakeredis)
├── requirements.txt       # Runtime dependencies
├── requirements-dev.txt   # pytest + fakeredis
└── LICENSE                # MIT
```

## 📄 License

MIT. See [LICENSE](LICENSE).
