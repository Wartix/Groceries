"""
api/server.py
──────────────
Entry point that serves the FastAPI app + the dashboard HTML.
Run with: uvicorn api.server:app --host 0.0.0.0 --port $PORT
"""

from pathlib import Path
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse

from api.main import app   # Import all routes

DASHBOARD_HTML = (Path(__file__).parent / "dashboard.html").read_text()


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def dashboard():
    """Serve the ops dashboard UI."""
    return DASHBOARD_HTML


@app.on_event("startup")
async def on_startup():
    """Run DB migrations on startup if needed."""
    import subprocess, sys
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        capture_output=True, text=True
    )
    if result.returncode != 0:
        print("Alembic warning:", result.stderr[:500])
    else:
        print("DB migrations: OK")
