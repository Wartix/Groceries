FROM python:3.12-slim

# NFR-010: ca-central-1 runtime — locale set for French Quebec support
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    LANG=fr_CA.UTF-8 \
    TZ=America/Toronto

WORKDIR /app

# System deps for Playwright + psycopg2
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev curl wget gnupg \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Install Playwright browsers
RUN playwright install chromium --with-deps

COPY . .

# Pre-commit hook to block credential commits (NFR-006)
RUN pip install detect-secrets --no-cache-dir

EXPOSE 5555

CMD ["celery", "-A", "scheduler.celery_app", "worker", "--loglevel=info"]
