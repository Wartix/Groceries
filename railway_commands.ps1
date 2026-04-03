# ══════════════════════════════════════════════════════════════════════════════
#  PrixMin.ca — Railway Deployment & API Testing Commands
#  Run these in PowerShell (Windows) or Terminal (macOS/Linux)
#  Replace YOUR_RAILWAY_URL with your actual Railway public URL
# ══════════════════════════════════════════════════════════════════════════════

# ─────────────────────────────────────────────────────────────────────────────
#  PART 1 — PUSH CODE TO GITHUB AND DEPLOY ON RAILWAY
# ─────────────────────────────────────────────────────────────────────────────

# Step 1: Initialise git repo (run once from inside the prixmin/ folder)
cd prixmin
git init
git add .
git commit -m "feat: PrixMin data ingestion MVP v1.0"

# Step 2: Create repo on GitHub and push
# First create a new EMPTY repo at github.com (no README, no .gitignore)
# Then come back here and run:
git remote add origin https://github.com/YOUR_USERNAME/prixmin.git
git branch -M main
git push -u origin main

# Step 3: Install Railway CLI
# Windows (PowerShell):
iwr https://railway.app/install.ps1 | iex
# macOS / Linux:
# curl -fsSL cli.new | sh

# Step 4: Log in to Railway
railway login

# Step 5: Link this folder to your Railway project
railway init      # Creates a new project, or:
# railway link    # Links to an existing Railway project

# Step 6: Add PostgreSQL and Redis via Railway dashboard
# Go to railway.app → your project → "+ New" → Database → PostgreSQL
# Go to railway.app → your project → "+ New" → Database → Redis
# Railway automatically injects DATABASE_URL and REDIS_URL into your services

# Step 7: Set required environment variables in Railway dashboard
# Project → your service → Variables tab → Add these:
#
#   ENVIRONMENT          = production
#   LOG_LEVEL            = INFO
#   OCR_CONFIDENCE_THRESHOLD = 0.80
#   PRICE_CHANGE_MIN_DELTA   = 0.005
#   PRICE_HISTORY_DAYS       = 28
#   STALE_HOURS_THRESHOLD    = 26
#   RAW_LOG_RETENTION_DAYS   = 30
#   FLOWER_USER              = ops
#   FLOWER_PASSWORD          = your_secure_password
#
# Optional (for live scraping):
#   PROXY_USERNAME       = your_proxy_user
#   PROXY_PASSWORD       = your_proxy_password
#   PROXY_HOST           = brd.superproxy.io
#   PROXY_PORT           = 22225
#
# Optional (for flyer OCR):
#   GOOGLE_PROJECT_ID         = your_gcp_project
#   GOOGLE_DOCAI_PROCESSOR_ID = your_processor_id

# Step 8: Deploy!
railway up

# Step 9: Get your public URL
railway domain
# → e.g. https://prixmin-production.up.railway.app

# To watch deploy logs in real time:
railway logs --tail

# ─────────────────────────────────────────────────────────────────────────────
#  PART 2 — CALL THE API FROM POWERSHELL
#  Replace $BASE with your actual Railway URL
# ─────────────────────────────────────────────────────────────────────────────

$BASE = "https://prixmin-production.up.railway.app"   # <-- CHANGE THIS

# ── Health check ─────────────────────────────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/health" | ConvertTo-Json -Depth 5

# ── List all retailers ────────────────────────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/retailers" | ConvertTo-Json -Depth 5

# ── Trigger IGA scraper ───────────────────────────────────────────────────────
$body = @{ retailer_id = "iga"; incremental = $false } | ConvertTo-Json
$result = Invoke-RestMethod -Uri "$BASE/scrape/trigger" -Method POST `
    -Body $body -ContentType "application/json"
$result | ConvertTo-Json

# Save the task_id to check status
$taskId = $result.task_id
Write-Host "Task ID: $taskId"

# ── Poll job status (run repeatedly until status is SUCCESS or FAILED) ────────
Invoke-RestMethod -Uri "$BASE/jobs/$taskId" | ConvertTo-Json

# ── Trigger Metro scraper ─────────────────────────────────────────────────────
$body = @{ retailer_id = "metro"; incremental = $false } | ConvertTo-Json
Invoke-RestMethod -Uri "$BASE/scrape/trigger" -Method POST `
    -Body $body -ContentType "application/json" | ConvertTo-Json

# ── Trigger ALL 5 retailers at once ──────────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/scrape/trigger-all" -Method POST | ConvertTo-Json

# ── View today's job history ──────────────────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/jobs" | ConvertTo-Json -Depth 5

# ── View jobs for specific retailer on a specific date ───────────────────────
Invoke-RestMethod -Uri "$BASE/jobs?retailer_id=iga&run_date=2026-04-03" | ConvertTo-Json -Depth 5

# ── Price summary (counts per retailer) ──────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/prices/summary" | ConvertTo-Json -Depth 5

# ── Search prices (French product name) ──────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/prices?q=lait&limit=20" | ConvertTo-Json -Depth 5

# ── Search prices (English) ───────────────────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/prices?q=chicken&limit=20" | ConvertTo-Json -Depth 5

# ── Filter by retailer ────────────────────────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/prices?retailer_id=iga&limit=50" | ConvertTo-Json -Depth 5

# ── Show only promotional prices ─────────────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/prices?on_sale_only=true&limit=50" | ConvertTo-Json -Depth 5

# ── Best deals across all retailers ──────────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/prices/deals?limit=20" | ConvertTo-Json -Depth 5

# ── Best deals at Metro only ──────────────────────────────────────────────────
Invoke-RestMethod -Uri "$BASE/prices/deals?retailer_id=metro&limit=20" | ConvertTo-Json -Depth 5

# ── Price history for a specific SKU ──────────────────────────────────────────
# (replace IGA-12345 with a real SKU from your price search results)
Invoke-RestMethod -Uri "$BASE/prices/history/iga/IGA-12345?days=28" | ConvertTo-Json -Depth 5

# ── OCR review queue (low-confidence flyer items) ────────────────────────────
Invoke-RestMethod -Uri "$BASE/flyer/review-queue" | ConvertTo-Json -Depth 5

# ── Trigger flyer parser for IGA ─────────────────────────────────────────────
$body = @{ retailer_id = "iga" } | ConvertTo-Json
Invoke-RestMethod -Uri "$BASE/flyer/trigger" -Method POST `
    -Body $body -ContentType "application/json" | ConvertTo-Json

# ── Open interactive API docs in browser ──────────────────────────────────────
Start-Process "$BASE/docs"

# ── Open dashboard UI in browser ─────────────────────────────────────────────
Start-Process "$BASE/"

# ─────────────────────────────────────────────────────────────────────────────
#  PART 3 — USEFUL RAILWAY CLI COMMANDS
# ─────────────────────────────────────────────────────────────────────────────

# Stream live logs
railway logs --tail

# Open Railway dashboard for this project
railway open

# Run a one-off command in your Railway environment (e.g. check DB)
railway run python scripts/manage.py check-db
railway run python scripts/manage.py price-summary
railway run alembic upgrade head

# See all environment variables set in Railway
railway variables

# Redeploy after pushing new code
git add .
git commit -m "fix: update selector for IGA"
git push origin main
# Railway auto-deploys on git push if connected to GitHub

# Rollback to previous deploy
railway rollback

# ─────────────────────────────────────────────────────────────────────────────
#  PART 4 — LOOP: POLL UNTIL JOB COMPLETES (PowerShell script)
# ─────────────────────────────────────────────────────────────────────────────

function Wait-PrixMinJob {
    param($BaseUrl, $TaskId, $PollSeconds = 10, $MaxAttempts = 60)
    Write-Host "Polling job $TaskId every ${PollSeconds}s..."
    for ($i = 1; $i -le $MaxAttempts; $i++) {
        Start-Sleep -Seconds $PollSeconds
        $job = Invoke-RestMethod -Uri "$BaseUrl/jobs/$TaskId"
        $status = $job.status
        Write-Host "  [$i] Status: $status  |  Records: $($job.records_processed)"
        if ($status -in @("SUCCESS","FAILED","PARTIAL_FAILURE","TIMEOUT","DUPLICATE_LOCK")) {
            Write-Host "Job finished: $status"
            $job | ConvertTo-Json
            return
        }
    }
    Write-Host "Max attempts reached. Check Railway logs."
}

# Usage:
# $r = Invoke-RestMethod -Uri "$BASE/scrape/trigger" -Method POST -Body '{"retailer_id":"iga"}' -ContentType "application/json"
# Wait-PrixMinJob -BaseUrl $BASE -TaskId $r.task_id
