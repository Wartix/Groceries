FROM python:3.12-slim

# NFR-010: ca-central-1 runtime
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    LANG=fr_CA.UTF-8 \
    TZ=America/Toronto \
    PATH="/usr/local/bin:/root/.local/bin:$PATH" 

WORKDIR /app

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev curl wget gnupg \
    && rm -rf /var/lib/apt/lists/*

# Upgrade pip first to ensure clean installs
RUN pip install --no-cache-dir --upgrade pip

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Install Playwright browsers
RUN playwright install chromium --with-deps

COPY . .

# Pre-commit hook
RUN pip install detect-secrets --no-cache-dir

# This port should match what you set in Railway (e.g., 8080)
EXPOSE 8080

# This is the DEFAULT command if no Start Command is set in Railway
CMD ["python", "-m", "uvicorn", "api.server:app", "--host", "0.0.0.0", "--port", "8080"]