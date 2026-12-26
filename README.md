# CrawlTrack

**An asynchronous, incremental web crawling and change-detection engine built with Python and PostgreSQL.**

CrawlTrack discovers and fetches web pages, extracts useful HTML metadata, detects content changes, and stores historical snapshots. It uses an asynchronous worker pool and a persistent PostgreSQL-backed queue to manage crawl jobs.

## Features

- Asynchronous HTTP crawling using HTTPX and asyncio
- Persistent crawl jobs and URL queue using PostgreSQL
- URL normalization and deduplication
- Same-origin crawling restrictions
- Robots.txt compliance using Protego
- Per-domain request rate limiting
- Retry handling with exponential backoff
- Worker leases and expired-lease recovery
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
                PostgreSQL Queue
                       |
                       v
                 Worker Pool
                       |
             +---------+---------+
             |         |         |
             v         v         v
          HTTP      Robots    Rate Limiter
          Fetcher   Checker
             |
             v
         HTML Parser
             |
             v
      Change Detection
             |
             v
       Page Snapshots
             |
             v
         PostgreSQL
```

### Main components

- **API:** Creates, starts, and inspects crawl jobs.
- **CLI:** Provides terminal commands for job management.
- **Queue:** Manages URL states, retry scheduling, and worker leases.
- **Workers:** Process URLs concurrently and coordinate crawling.
- **Crawler:** Handles HTTP requests, redirects, robots rules, and rate limits.
- **Parser:** Extracts metadata and discovers links.
- **Storage:** Persists jobs, URLs, pages, and historical snapshots.

## Getting Started

### Prerequisites

- Python 3.12
- Docker Desktop with WSL2 integration, or Docker Engine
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
| POST | `/jobs/{job_id}/run` | Start a crawl job |
| GET | `/jobs/{job_id}/urls` | List job URLs |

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
uv run ruff check src tests
```

Check formatting:

```bash
uv run ruff format --check src tests
```

Run static type checking:

```bash
uv run mypy src/crawltrack
```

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

## Design Considerations

- **Concurrency:** PostgreSQL row-level locking and worker leases help prevent multiple workers from processing the same queue entry simultaneously.
- **Reliability:** Retry scheduling and expired-lease recovery help recover work after temporary failures or worker interruptions.
- **Change detection:** SHA-256 hashes identify changes in fetched page content.
- **Crawl scope:** Crawling is restricted to the seed URL's origin, and robots.txt rules are checked before fetching.
- **Persistence:** Crawl jobs, queue entries, pages, and snapshots are stored in PostgreSQL.

## Current Limitations

- Worker execution through FastAPI background tasks is in-process and is not a durable external job system.
- Worker leases do not currently have heartbeat renewal.
- Rate limiting is process-local rather than shared across multiple application instances.
- Crawl scope is intentionally restricted to the seed URL's exact origin.
- Production deployment, distributed worker coordination, and large-scale performance benchmarking remain future work.

## Development Status

CrawlTrack is an actively developed engineering project. Its current implementation includes the crawling engine, persistent queue, worker orchestration, API, CLI, and automated test coverage.