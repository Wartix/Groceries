# PrixMin.ca — Data Ingestion Operational Runbook
**Document ID:** PRIXMIN-OPS-DI-001  
**Version:** 1.0  
**Audience:** DevOps engineers, on-call operators  
**Last updated:** March 2026

---

## 1. System overview

The data ingestion layer runs as four Celery worker pools on AWS ECS (Fargate) in `ca-central-1`. It writes to an RDS PostgreSQL 16 instance and uses ElastiCache Redis as the message broker.

```
Celery Beat (scheduler)
    ↓ dispatches tasks
scrape queue  →  worker-scrape  (max 5 concurrent scrapers — FR-029)
flyer queue   →  worker-flyer   (3 concurrent)
normalize queue → worker-normalize (4 concurrent)
alerts queue  →  worker-normalize (shared pool)
    ↓ all write to
PostgreSQL 16 (RDS, Multi-AZ, ca-central-1)
    ↑ cache layer
Redis 7 (ElastiCache, replicated)
```

---

## 2. First-time deployment

### 2.1 Prerequisites

- AWS CLI configured for `ca-central-1`
- ECR repository `prixmin-ingestion` created
- RDS PostgreSQL 16 instance running (Multi-AZ for production)
- ElastiCache Redis cluster running (primary + replica)
- GitHub repository secrets configured (see §2.2)

### 2.2 Required GitHub Secrets

```
AWS_ACCESS_KEY_ID          — IAM key for ECS/ECR deploys
AWS_SECRET_ACCESS_KEY      — IAM secret
STAGING_DATABASE_URL       — postgresql://user:pass@staging-rds/prixmin
PROD_DATABASE_URL          — postgresql://user:pass@prod-rds/prixmin
SLACK_WEBHOOK_URL          — deployment notifications
```

### 2.3 Initial database setup

```bash
# Set DATABASE_URL in your shell
export DATABASE_URL="postgresql://prixmin:password@your-rds-endpoint/prixmin"

# Run migrations (creates all 10 tables + seeds retailer master data)
alembic upgrade head

# Verify tables created
psql $DATABASE_URL -c "\dt"
# Should show: retailers, normalized_prices, price_history, raw_scrape_log,
#              price_conflict_log, flyer_sources, processed_flyers,
#              flyer_raw_items, flyer_review_queue, job_execution_log
```

### 2.4 Environment variables (production)

All secrets are stored in **AWS Secrets Manager** and injected into ECS task definitions as environment variables. Never hardcode. See `.env.example` for the full list.

Critical values to set before first deploy:
```
DATABASE_URL
REDIS_URL
PROXY_USERNAME / PROXY_PASSWORD / PROXY_HOST
GOOGLE_APPLICATION_CREDENTIALS (path to mounted secret)
SENDGRID_API_KEY
SLACK_WEBHOOK_URL
FLOWER_USER / FLOWER_PASSWORD
```

### 2.5 Deploy via CI/CD (normal path)

```bash
# Push to main triggers: lint → unit tests → security scan → build → integration → staging → [manual gate] → prod
git push origin main
```

### 2.6 Deploy manually (emergency path)

```bash
# Build and push image
docker build -t prixmin-ingestion:emergency .
docker tag prixmin-ingestion:emergency \
  123456789.dkr.ecr.ca-central-1.amazonaws.com/prixmin-ingestion:emergency
aws ecr get-login-password --region ca-central-1 | docker login --username AWS --password-stdin \
  123456789.dkr.ecr.ca-central-1.amazonaws.com
docker push 123456789.dkr.ecr.ca-central-1.amazonaws.com/prixmin-ingestion:emergency

# Force ECS rolling deploy
for SERVICE in prixmin-worker-scrape prixmin-worker-flyer prixmin-worker-normalize prixmin-beat; do
  aws ecs update-service --cluster prixmin-prod --service $SERVICE \
    --force-new-deployment --region ca-central-1
done
```

---

## 3. Routine operations

### 3.1 Check nightly scrape status

```bash
# Via CLI — shows last 24h of job execution (FR-031)
python scripts/manage.py status

# Filter by retailer
python scripts/manage.py status --retailer iga

# Check price freshness
python scripts/manage.py price-summary
```

### 3.2 Manually trigger a scraper (FR-033)

```bash
# Trigger IGA scraper immediately (async — returns task ID)
python scripts/manage.py run-task --task run_retailer_scraper --retailer iga

# Trigger synchronously (blocks — useful for debugging)
python scripts/manage.py run-task --task run_retailer_scraper --retailer metro --sync

# Trigger with incremental mode (FR-008)
python scripts/manage.py run-task --task run_retailer_scraper --retailer maxi --incremental

# Trigger flyer processing
python scripts/manage.py run-task --task process_retailer_flyer --retailer iga
```

### 3.3 Flower monitoring dashboard (FR-035)

Access at: `https://ops.prixmin.ca/ops/flower`  
Auth: `FLOWER_USER` / `FLOWER_PASSWORD` (HTTP Basic)

The dashboard shows:
- Active, queued, completed, and failed tasks in real time
- Per-queue worker pool status
- Task retry history
- Redis broker stats

### 3.4 Datadog dashboards (NFR-008)

Key dashboards:
- **Ingestion Overview** — scrape completion rate, products/min, stale count by retailer
- **Flyer Pipeline** — OCR confidence distribution, review queue depth, processing time
- **Celery Health** — queue depths, worker saturation, retry rates
- **Data Quality** — completeness ratio, conflict rate, delta-skip rate

Key alerts configured:
- Scraper fail → PagerDuty P2 (within 15 min — FR-032)
- Stale price count > 500 for any retailer → Slack #ops-alerts
- Completeness ratio < 0.95 → Slack #ops-alerts (NFR-003)
- Redis memory > 80% → PagerDuty P3

---

## 4. Incident response playbook

### INC-001: Scraper FULL_FAILURE — retailer entirely unreachable

**Symptoms:** `[CRITICAL]` alert received. `job_execution_log` shows `FAILED` status. All prices for retailer marked `is_stale=TRUE`.

**Steps:**
1. Check Flower dashboard — is the worker-scrape pool running?
2. Check if retailer website is up: `curl -I https://www.iga.net`
3. Check if proxy is responding: `python -c "from config.settings import get_settings; print(get_settings().proxy_url)"`
4. Review Datadog logs: filter `retailer_id=iga status=failed`
5. If site is up: inspect for CAPTCHA or new anti-bot measures in the raw logs:
   ```sql
   SELECT error_code, raw_payload->>'count' AS products, scraped_at
   FROM raw_scrape_log WHERE retailer_id='iga'
   ORDER BY scraped_at DESC LIMIT 5;
   ```
6. If STRUCTURE_CHANGED: update selectors in `scrapers/iga_scraper.py`, re-run tests, deploy
7. If proxy blocked: rotate proxy credentials in AWS Secrets Manager, redeploy
8. Once resolved, manually trigger: `python scripts/manage.py run-task --task run_retailer_scraper --retailer iga --sync`

**SLA:** Resolve within 4 hours (aligns with FR-032 15-min alert + NFR-001 95% completeness).

---

### INC-002: Scraper PARTIAL_FAILURE — categories missing

**Symptoms:** `[PARTIAL]` alert received. Some product categories missing from normalized prices.

**Steps:**
1. Check alert body — which categories failed?
2. Query raw log for the failed run:
   ```sql
   SELECT error_code, product_url, scraped_at
   FROM raw_scrape_log WHERE retailer_id='metro' AND error_code IS NOT NULL
   ORDER BY scraped_at DESC LIMIT 20;
   ```
3. If STRUCTURE_CHANGED for a specific category: update that category's selector
4. If temporary network error: re-run the scraper (will pick up missed categories)
5. Monitor next nightly run to confirm recovery

**SLA:** Partial failures are acceptable until the next nightly cycle (02:00 ET).

---

### INC-003: Flyer OCR failing or accuracy degraded

**Symptoms:** High volume in `flyer_review_queue` (> 40% of items). Alerts about OCR failures.

**Check review queue volume:**
```sql
SELECT retailer_id, COUNT(*) AS pending
FROM flyer_review_queue WHERE status = 'PENDING_REVIEW'
GROUP BY retailer_id ORDER BY pending DESC;
```

**Steps:**
1. Check Google Document AI API quota in GCP Console — may need quota increase
2. If confidence threshold issue: temporarily lower `OCR_CONFIDENCE_THRESHOLD` to 0.75 in Secrets Manager and redeploy
3. If retailer changed flyer format (e.g., switched from PDF to image): update `flyer_format` in `config/registry.py`
4. For manual review of queued items, use the review endpoint (Phase 2 feature — manually update status in DB for MVP):
   ```sql
   UPDATE flyer_review_queue SET status = 'APPROVED' WHERE id = <id>;
   ```

---

### INC-004: Redis broker unavailable

**Symptoms:** All Celery workers disconnecting. No tasks processing. Beat scheduler not dispatching.

**Steps:**
1. Check ElastiCache console — is the primary node available?
2. If primary failed: verify replica has been promoted (automatic with ElastiCache failover)
3. Check worker logs in Datadog for reconnection attempts
4. Workers reconnect automatically within 60 seconds of Redis recovery (NFR-003 — verified in tests)
5. If manual intervention needed: restart ECS services:
   ```bash
   for SERVICE in prixmin-worker-scrape prixmin-worker-flyer prixmin-worker-normalize prixmin-beat; do
     aws ecs update-service --cluster prixmin-prod --service $SERVICE \
       --force-new-deployment --region ca-central-1
   done
   ```

---

### INC-005: Database disk / connection exhaustion

**Symptoms:** SQLAlchemy connection errors in logs. RDS CPU/storage alerts.

**Steps:**
1. Check RDS CloudWatch — connections, IOPS, free storage
2. If connections exhausted: check for connection leaks with:
   ```sql
   SELECT count(*), state FROM pg_stat_activity GROUP BY state;
   ```
3. If storage: trigger manual RDS storage autoscaling or increase allocated storage
4. Emergency: restart worker pools to release dangling connections

---

## 5. Maintenance procedures

### 5.1 Adding a new retailer scraper (FR-009)

This is designed to require zero pipeline changes:

1. Create `scrapers/newretailer_scraper.py` implementing `BaseRetailerScraper`
2. Add entry to `config/registry.py` `RETAILER_REGISTRY`
3. Write ≥ 10 unit tests in `tests/unit/test_newretailer_scraper.py`
4. Run tests: `pytest tests/unit/ -v`
5. Deploy via normal CI/CD path
6. Trigger manually to verify: `python scripts/manage.py run-task --task run_retailer_scraper --retailer newretailer --sync`

### 5.2 Updating a broken scraper selector

When a retailer changes their page layout (STRUCTURE_CHANGED alert):

1. Open `scrapers/<retailer>_scraper.py`
2. Update `REQUIRED_SELECTORS` and the extraction logic to match new DOM
3. Update unit tests to match new selectors
4. Run: `pytest tests/unit/test_scrapers.py -v -k "retailer_name"`
5. Deploy and manually trigger the scraper to verify

### 5.3 Database migration

```bash
# Create a new migration
alembic revision --autogenerate -m "add_new_column"

# Review generated migration in migrations/versions/
# Then apply
alembic upgrade head

# Roll back one revision
alembic downgrade -1
```

### 5.4 Rotating credentials (NFR-006)

1. Update the value in AWS Secrets Manager
2. Force ECS task restart to pick up new values:
   ```bash
   aws ecs update-service --cluster prixmin-prod --service prixmin-worker-scrape \
     --force-new-deployment --region ca-central-1
   ```
3. Verify new credentials are active in Datadog logs within 5 minutes

### 5.5 Manual price history archival (FR-022)

Runs automatically nightly at 05:30 ET. To run manually:
```bash
python scripts/manage.py run-task --task archive_price_history --sync
```

### 5.6 Manual raw log purge (BR-005)

Runs automatically nightly at 05:45 ET. To run manually:
```bash
python scripts/manage.py run-task --task purge_raw_logs --sync
```

---

## 6. Monitoring thresholds reference

| Metric | Warning | Critical | Action |
|--------|---------|----------|--------|
| Stale prices per retailer | > 100 | > 1,000 | Check scraper, trigger manually |
| OCR review queue depth | > 50 items | > 200 items | Check confidence threshold, GCP quota |
| Celery scrape queue depth | > 10 | > 50 | Scale worker-scrape ECS tasks |
| Data completeness ratio | < 0.97 | < 0.95 | Investigate failed scrapers |
| Redis memory usage | > 70% | > 85% | Flush old results, scale ElastiCache |
| RDS CPU | > 60% | > 80% | Check query plans, scale instance |
| Failed tasks (24h) | > 5 | > 20 | Review job_execution_log |

---

## 7. Law 25 compliance checklist (NFR-010)

Run before every production deployment:

- [ ] All RDS instances are in `ca-central-1` — verify in AWS Console
- [ ] No S3 cross-region replication rules — verify bucket policies
- [ ] No PII fields in `normalized_prices` or `raw_scrape_log` — verify schema
- [ ] SendGrid email data processed via Canadian endpoint — verify SendGrid region settings
- [ ] Google Document AI processor in `us` region — acceptable (flyer PDFs are public documents, not personal data)
- [ ] No user analytics or tracking data written to any database table
- [ ] Datadog data retention configured to 30 days

---

## 8. Contact and escalation

| Level | Contact | When |
|-------|---------|------|
| L1 On-call | ops@prixmin.ca | Any [CRITICAL] alert |
| L2 Tech Lead | Paged via PagerDuty | Unresolved after 30 min |
| L3 IT Consulting Group | Contracted support SLA | Architecture changes, new retailer integration |
| Legal/Compliance | Client designee | Any Law 25 concern |
