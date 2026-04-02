<<<<<<< HEAD
# PrixMin.ca — Data Ingestion Layer

**MVP Option A | Document:** `PRIXMIN-REQ-DI-001`

Quebec grocery price aggregator — data ingestion subsystem. Scrapes prices from IGA, Metro, Maxi, Provigo, and Super C daily; parses weekly flyers via Google Document AI; and normalizes all data into a searchable PostgreSQL price store.

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│  Celery Beat (scheduler) — daily 02:00 ET               │
│  FR-019: SCRAPE_START_TIME_ET env var                   │
└────────────────┬────────────────────────────────────────┘
                 │ dispatches
    ┌────────────┼────────────────────────────────┐
    ▼            ▼            ▼                   ▼
[scrape]     [flyer]    [normalize]           [alerts]
 5 workers   3 workers   4 workers         shared pool
    │            │            │
    ▼            ▼            ▼
┌───────────────────────────────────────────────────────┐
│  PostgreSQL 16 (AWS RDS ca-central-1)                 │
│  10 tables: normalized_prices, price_history,         │
│  raw_scrape_log, flyer_review_queue, job_execution_log│
│  + 5 more (see pipeline/models.py)                    │
└───────────────────────────────────────────────────────┘
           ▲
    Redis 7 (ElastiCache, broker + result backend)
```

## Quick start (local development)

```bash
# 1. Clone and configure
cp .env.example .env
# Edit .env with your credentials (proxy, Google DocAI, SendGrid)

# 2. Start infrastructure
docker-compose up -d db redis

# 3. Install Python dependencies
pip install -r requirements.txt
playwright install chromium

# 4. Run migrations
alembic upgrade head

# 5. Start workers
docker-compose up worker-scrape worker-flyer worker-normalize beat

# 6. Open Flower dashboard
# http://localhost:5555 (user/pass from .env FLOWER_USER/FLOWER_PASSWORD)

# 7. Trigger a scrape manually
python scripts/manage.py run-task --task run_retailer_scraper --retailer iga --sync
```

## Running tests

```bash
# Unit tests (no external dependencies)
pytest tests/unit/ -v

# Integration tests (requires docker-compose up -d db redis)
pytest tests/integration/ -v -m integration

# With coverage
pytest tests/unit/ --cov=. --cov-report=term-missing
```

**Test results:** 127/127 unit tests passing.

## Project structure

```
prixmin/
├── config/
│   ├── settings.py          # Pydantic config — all secrets via env vars (NFR-006)
│   ├── registry.py          # Retailer registry — add new retailer here only (FR-009)
│   └── logging_config.py    # Structured JSON logging for Datadog (NFR-008)
├── scrapers/
│   ├── base_scraper.py      # Abstract base — FR-001 to FR-009
│   ├── iga_scraper.py       # IGA implementation
│   ├── metro_scraper.py     # Metro implementation
│   └── retailer_scrapers.py # Maxi, Provigo, Super C
├── flyer/
│   └── flyer_processor.py   # FR-010 to FR-018 — full flyer pipeline
├── pipeline/
│   ├── models.py            # SQLAlchemy ORM — all 10 DB tables
│   ├── database.py          # Connection pool and session management
│   └── normalizer.py        # FR-015/020-024 — date parsing, upsert, history
├── scheduler/
│   ├── celery_app.py        # FR-026/027 — queues, beat schedule
│   ├── tasks.py             # FR-028-034 — retry, concurrency, idempotency
│   └── maintenance_tasks.py # FR-022/BR-005/FR-021 — archival, purge
├── alerts/
│   └── alert_manager.py     # FR-032/034 — email + Slack, [CRITICAL]/[PARTIAL]
├── monitoring/
│   └── metrics.py           # Prometheus metrics — NFR-008
├── migrations/
│   └── versions/
│       └── 0001_initial_schema.py  # All tables + retailer seed data
├── scripts/
│   └── manage.py            # FR-033 — CLI manual task trigger
├── tests/
│   ├── unit/                # 127 tests — no external deps
│   └── integration/         # Full pipeline tests — requires DB + Redis
├── docs/
│   └── RUNBOOK.md           # Operations runbook
├── .github/workflows/
│   └── ci.yml               # CI/CD: lint → test → build → staging → prod
├── docker-compose.yml       # Local dev stack
├── Dockerfile
├── requirements.txt
└── .env.example             # Environment variable template
```

## Requirements coverage

| Category | BRs | FRs | NFRs |
|----------|-----|-----|------|
| Web scrapers | BR-001–006 | FR-001–009 | NFR-001, 003–006, 008, 009 |
| Flyer parsing | BR-007–012 | FR-010–018 | NFR-002, 007, 010 |
| Daily refresh | BR-013–017 | FR-019–025 | NFR-001, 003 |
| Job orchestration | BR-018–023 | FR-026–035 | NFR-003, 007, 008 |

All 35 FRs, 23 BRs, and 10 NFRs from `PRIXMIN-REQ-DI-001` are implemented.

## BA/BSA sign-off

**8 bugs caught and fixed** during the test-driven review cycle:
1. FR-015: French date regex used `current_year` instead of extracting year from text
2. FR-015: Missing `DD-MM-YYYY` pattern
3. FR-015: Accented abbreviation `déc` missing from month dictionary
4. FR-015: French stopwords (`au`, `du`, `jeudi`) matched as month names
5. FR-015: Missing `"au DD MonthName YYYY"` end-date pattern (IGA/Metro format)
6. NFR-008: Structlog vs stdlib logger keyword argument incompatibility in tasks
7. FR-009: Registry pointed to non-existent `scrapers.maxi_scraper` module path
8. FR-004: `_safe_price` mishandled `\xa0` (non-breaking space) in French prices

## Compliance

- **Law 25 (Quebec):** All data stored in `ca-central-1`. No PII collected or stored.
- **NFR-006 (Secrets):** All credentials via environment variables. Pre-commit hook blocks accidental commits.
- **NFR-010 (Data residency):** AWS region enforced at config level and verified in CI.
=======
# Groceries
Groceries scrapper apps
>>>>>>> 24f904228ed94c8c2e23cce2141529020a2e9445
