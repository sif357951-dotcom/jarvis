# Jarvis 24/7 Auto-Pilot container (works on Render Docker Web Services, Hugging
# Face Spaces Docker SDK and any cheap/free Docker host). A lightweight Flask
# keep-alive/health server runs in a daemon thread on 0.0.0.0:$PORT while
# Telegram long-polling + the Auto-Pilot scheduler run in the background.
# On Render, RENDER=true is injected and PORT defaults to 10000 (Render's
# PORT env overrides the 7860 default below).
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PORT=7860

WORKDIR /app

# Install Python dependencies and Playwright's Chromium + its system libraries
# in one layer so the lead hunter can run headless inside the container.
# Playwright's bundled Node driver needs libatomic1, which python:3.11-slim
# (Debian trixie) does not include, so install it before invoking Playwright.
COPY requirements.txt ./
RUN apt-get update \
    && apt-get install -y --no-install-recommends libatomic1 \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir -r requirements.txt \
    && python -m playwright install --with-deps chromium \
    && rm -rf /var/lib/apt/lists/*

# Copy the app. Secrets (.env) and live databases are excluded by .dockerignore;
# provide ACCOUNTS, LLM_API_KEY, TELEGRAM_BOT_TOKEN, ... as Space secrets/env.
COPY . .

# Optional persistent storage (Hugging Face persistent storage mounts at /data).
# To keep the database across restarts set DB_PATH=/data/jarvis_leads.db.
RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 7860

# Container-level liveness check: GET / always returns 200 "Jarvis is alive"
# while the process is up. On Render the bind defaults to 0.0.0.0 and the port
# comes from Render's PORT env var. For other public container platforms set
# HEALTH_HOST=0.0.0.0; detailed status on /health additionally requires
# HEALTH_AUTH_TOKEN (this probe sends the token automatically when configured).
HEALTHCHECK --interval=60s --timeout=5s --start-period=30s --retries=3 \
    CMD python -c "import os, urllib.request; token=os.environ.get('HEALTH_AUTH_TOKEN','').strip(); req=urllib.request.Request('http://127.0.0.1:%s/' % os.environ.get('PORT', '7860'), headers=({'X-Health-Token': token} if token else {})); urllib.request.urlopen(req, timeout=4)"

CMD ["python", "jarvis_bot.py"]
