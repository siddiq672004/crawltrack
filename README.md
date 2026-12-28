# CrawlTrack

**An asynchronous, incremental web crawling and change-detection engine built with Python and PostgreSQL.**

CrawlTrack discovers and fetches web pages, extracts useful HTML metadata, detects content changes, and stores historical snapshots. It uses an asynchronous worker pool and a persistent PostgreSQL-backed queue to manage crawl jobs.

## Features

- Asynchronous HTTP crawling using HTTPX and asyncio
- Persistent crawl jobs and URL queue using PostgreSQL
- URL normalization and deduplication
- Same-origin crawling restrictions
- Robots.txt compliance using Protego
- Per-origin request rate limiting
- Retry handling with exponential backoff
- Worker leases, heartbeat renewal, and expired-lease recovery
- Concurrent queue claiming using PostgreSQL row-level locking
- Crawl job pause and resume
- Graceful worker shutdown
- SSRF mitigation through public-IP validation
- Maximum HTTP response size of 5 MiB
- Contextual logging for crawl and worker operations
- Redirect validation and scope enforcement
- HTML title, description, heading, and link extraction
- SHA-256-based content change detection
- Historical page snapshots
- REST API built with FastAPI
- Command-line interface
- Automated unit and integration tests
- Static analysis and formatting with Ruff and mypy

## Technology Stack

| Area | Technology |
|---|---|
| Language | Python 3.12 |
| Database | PostgreSQL 17 |
| ORM | SQLAlchemy 2.x |
| Database migrations | Alembic |
| HTTP client | HTTPX |
| HTML parsing | BeautifulSoup |
| Robots.txt | Protego |
| API | FastAPI |
| CLI | argparse |
| Testing | Pytest |
| Linting | Ruff |
| Type checking | mypy |
| Containers | Docker |

## Architecture

CrawlTrack follows a modular monolith architecture.

```text
             CLI / REST API
                    |
                    v
               Job Service
                    |
                    v
             PostgreSQL Queue <---------+
                    |                    |
                    v                    |
               Worker Pool               |
                    |                    |
                    v                    |
          URL Scope Validation           |
                    |                    |
                    v                    |
             Robots Checker              |
                    |                    |
                    v                    |
          Rate-Limited HTTP Fetcher      |
                    |                    |
                    v                    |
               HTML Parser               |
                  /     \                |
                 /       \               |
                v         v              |
 Change Detection  Discovered Links -----+
                  |
                  v
           PostgreSQL Storage
           (Pages & Snapshots)
```

Links discovered during parsing are normalized and added to the PostgreSQL queue, where workers can claim them for processing.

### Main components

- **API:** Creates, starts, pauses, resumes, and inspects crawl jobs through REST endpoints.
- **CLI:** Provides terminal commands for job management.
- **Queue:** Manages URL states, retry scheduling, and worker leases.
- **Workers:** Process URLs concurrently and coordinate crawling.
- **Crawler:** Handles HTTP requests, redirects, robots rules, and rate limits.
- **Parser:** Extracts metadata and discovers links.
- **Storage:** Persists jobs, URLs, pages, and historical snapshots.

### URL Processing Lifecycle

A crawl job starts with a seed URL. CrawlTrack normalizes the URL and creates a persistent queue entry. An available worker atomically claims the entry from PostgreSQL and receives a lease that establishes ownership.

Each worker follows this process:

1. **Claim:** The worker claims the next eligible URL from PostgreSQL using row-level locking with `FOR UPDATE SKIP LOCKED`. A lease identifies the worker that owns the URL.
2. **Validate:** The crawler checks the URL's scope and robots.txt rules before making an HTTP request.
3. **Fetch:** HTTPX retrieves the page through a safety-checked transport. Redirects are validated, and response size is limited.
4. **Parse:** BeautifulSoup extracts page metadata and discovers links within the allowed origin.
5. **Detect changes:** CrawlTrack calculates a SHA-256 content hash and compares it with the previously stored page content.
6. **Persist:** Page information, newly discovered URLs, and historical snapshots are saved to PostgreSQL.
7. **Recover failures:** Temporary failures are retried with exponential backoff. Worker leases allow expired work to be recovered if a worker stops unexpectedly.

Workers process multiple URLs asynchronously. Completed URLs are not fetched again merely because a paused job is resumed; the remaining pending URLs are processed.

## Getting Started

### Prerequisites

- Python 3.12 (can be installed using uv)
- uv for Python dependency and environment management
- Docker Desktop with WSL2 integration, or Docker Engine
- Docker Compose v2
- Git

### 1. Clone the repository

```bash
git clone https://github.com/siddiq672004/crawltrack.git
cd crawltrack
```

### 2. Create the Python environment

Install `uv` if it is not already installed, then run:

```bash
uv python install 3.12
uv sync
```

### 3. Configure the database

Create a `.env` file in the project root:

```dotenv
CRAWLTRACK_DATABASE_URL=postgresql+psycopg://crawltrack:your_password@localhost:5432/crawltrack
POSTGRES_PASSWORD=your_password
```

| Variable | Purpose |
|---|---|
| `CRAWLTRACK_DATABASE_URL` | PostgreSQL connection URL used by the application and Alembic migrations. |
| `POSTGRES_PASSWORD` | Password used to initialize the PostgreSQL container. |

Replace `your_password` with the same password in both variables.

Never commit the `.env` file or database credentials to version control.

### 4. Start PostgreSQL

```bash
docker compose up -d
```

Check that the database is healthy:

```bash
docker compose ps
```

### 5. Apply database migrations

```bash
uv run alembic upgrade head
```

## Usage

### Command-line interface

Create a crawl job:

```bash
uv run crawltrack create https://example.com
```

Check its status:

```bash
uv run crawltrack status <JOB_ID>
```

List URLs associated with the job:

```bash
uv run crawltrack urls <JOB_ID>
```

Start the crawl:

```bash
uv run crawltrack run <JOB_ID>
```

Replace `<JOB_ID>` with the UUID returned by the create command.

### REST API

Start the API server:

```bash
uv run uvicorn crawltrack.api.app:app --reload
```

The API is available at:

```text
http://127.0.0.1:8000
```

Interactive API documentation:

```text
http://127.0.0.1:8000/docs
```

Available endpoints:

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | Health check |
| POST | `/jobs` | Create a crawl job |
| GET | `/jobs/{job_id}` | Retrieve job details |
| POST | `/jobs/{job_id}/run` | Start a pending crawl job |
| POST | `/jobs/{job_id}/pause` | Pause a running crawl job |
| POST | `/jobs/{job_id}/resume` | Resume a paused crawl job |
| GET | `/jobs/{job_id}/urls` | List URLs associated with a job |

Crawl jobs can be paused and resumed without restarting completed work. When a job is paused, workers stop claiming new URLs while already-running URL processing is allowed to finish. Resuming the job processes the remaining pending URLs.

Example request:

```bash
curl -X POST http://127.0.0.1:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"seed_url": "https://example.com"}'
```

## Running Tests

Run the complete test suite:

```bash
uv run pytest -q
```

Run linting:

```bash
uv run ruff check src tests migrations benchmarks
```

Check formatting:

```bash
uv run ruff format --check src tests migrations benchmarks
```

Run static type checking:

```bash
uv run mypy src
```

## Performance Benchmarking

CrawlTrack includes a worker-throughput benchmark that measures URL processing performance using a real PostgreSQL-backed queue. It supports two HTTP transport modes.

Run the synthetic benchmark using HTTPX `MockTransport`:

```bash
uv run python benchmarks/benchmark_workers.py --urls 1000 --workers 1 2 3 5 --runs 3
```

Run the local TCP benchmark using a controlled HTTP server on loopback:

```bash
uv run python benchmarks/benchmark_workers.py --urls 100 --workers 1 2 3 5 --runs 3 --transport local
```

The benchmark measures:

- **Throughput:** Successfully completed URLs per second.
- **Average processing latency:** Mean duration of successful URL-processing operations, including queue claiming, robots checks, HTTP fetching, HTML parsing, database persistence, and lease coordination.
- **P50 processing latency:** Median duration of successful URL-processing operations.
- **P95 processing latency:** 95th-percentile duration of successful URL-processing operations.

### Synthetic Benchmark Results

Results from a local synthetic benchmark using 1,000 URLs and 3 repetitions per worker configuration. Values represent the median across the three runs.

| Workers | Throughput (URLs/sec) | Average processing latency (ms) | P50 processing latency (ms) | P95 processing latency (ms) |
|---:|---:|---:|---:|---:|
| 1 | 56.05 | 17.83 | 17.48 | 19.90 |
| 2 | 72.98 | 27.39 | 26.23 | 37.21 |
| 3 | 70.58 | 39.45 | 37.68 | 52.22 |
| 5 | 74.66 | 61.86 | 61.29 | 79.96 |

### Local TCP Benchmark Results

Results from a controlled local HTTP server using real TCP connections, PostgreSQL queue operations, 100 URLs, and 3 repetitions per worker configuration. Values represent the median across the three runs.

| Workers | Throughput (URLs/sec) | Average processing latency (ms) | P50 processing latency (ms) | P95 processing latency (ms) |
|---:|---:|---:|---:|---:|
| 1 | 52.54 | 18.98 | 18.27 | 22.47 |
| 2 | 75.28 | 26.38 | 26.18 | 30.25 |
| 3 | 42.69 | 39.71 | 38.11 | 46.26 |
| 5 | 45.26 | 59.11 | 58.17 | 66.85 |

### Methodology and Limitations

- Uses PostgreSQL for actual queue operations, worker coordination, and persistence.
- The synthetic mode uses HTTPX `MockTransport` and does not establish real TCP connections.
- The local mode uses a controlled HTTP server bound to loopback and establishes real TCP connections. A test-only resolver permits this local destination without weakening the production SSRF protections.
- Both modes disable per-origin request delays for benchmarking.
- Excludes job setup and cleanup time from crawl duration.
- Reports the median of three benchmark runs for each worker configuration.
- Uses only three repetitions per worker configuration; results are indicative and may vary between runs.

Neither benchmark represents production internet-crawling performance. The local TCP benchmark measures local networking and database-backed worker processing, not external network latency or real target-server behaviour. Actual throughput depends on network latency, target-server response times, database resources, and rate limits. Increasing worker count can improve throughput while also increasing processing latency.

## Database Migrations

Create a migration after changing database models:

```bash
uv run alembic revision --autogenerate -m "describe your change"
```

Apply migrations:

```bash
uv run alembic upgrade head
```

Check the current migration:

```bash
uv run alembic current
```

## Queue Reliability

CrawlTrack uses a persistent PostgreSQL-backed queue with the following mechanisms:

- **Atomic claiming:** `FOR UPDATE SKIP LOCKED` allows concurrent workers to claim different queue entries.
- **Worker leases:** Each claimed URL receives a unique lease token with a 120-second expiration.
- **Heartbeat renewal:** Active workers renew their leases every 40 seconds.
- **Retry handling:** Retryable failures use exponential backoff with an initial delay of 5 seconds and a maximum of 3 attempts.
- **Expired-lease recovery:** Abandoned queue entries become eligible for recovery.
- **Ownership validation:** Workers cannot update queue entries using stale or expired lease tokens.
- **Database integrity:** PostgreSQL check constraints prevent negative attempt counts and require lease tokens and expiration timestamps to be populated or cleared together.

These mechanisms support concurrent processing and failure recovery without guaranteeing exactly-once execution.

## Crawler Security

CrawlTrack processes potentially untrusted URLs and implements several safeguards:

- **SSRF mitigation:** Rejects connections to non-public IP addresses, including private and loopback addresses.
- **Scope enforcement:** Restricts crawling to the seed URL's exact origin.
- **Redirect validation:** Checks redirect destinations before following them.
- **Response-size limits:** Restricts HTTP response bodies to 5 MiB.
- **Robots.txt compliance:** Checks crawling permissions before fetching pages.
- **Rate limiting:** Controls request frequency per origin.

These safeguards reduce crawling risks but do not constitute a comprehensive security audit.

## Current Limitations

- Worker execution through FastAPI background tasks is in-process and is not a durable external job system.
- Active-job tracking is process-local and does not coordinate multiple application instances.
- Rate limiting is process-local rather than shared across multiple application instances.
- Crawl scope is intentionally restricted to the seed URL's exact origin.
- Production deployment and large-scale performance benchmarking remain future work.
- The REST API does not implement authentication or API-level rate limiting and should not be exposed directly to the public internet.
- URL listing endpoints do not support pagination.
- Crawl jobs do not enforce a maximum URL count or overall storage quota.

## Development Status

CrawlTrack is a functional engineering project with an implemented crawling engine, persistent PostgreSQL queue, worker orchestration, REST API, CLI, automated tests, continuous integration, and controlled performance benchmarks.

The current version is intended for local development and demonstration rather than production-scale deployment.
