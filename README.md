---
title: Jarvis Auto-Pilot
emoji: 🤖
colorFrom: indigo
colorTo: blue
sdk: docker
app_port: 7860
pinned: false
---

# Jarvis — 24/7 Outbound Auto-Pilot

Jarvis is a Telegram-controlled B2B outreach assistant that hunts local-business
leads, writes personalized cold emails with an LLM, sends warm-up + cold emails
from multiple Gmail accounts, and now runs **unattended 24/7** via the built-in
Auto-Pilot scheduler.

## What runs in the container

`python jarvis_bot.py` starts three things:

1. **Telegram bot** (long polling) — commands such as `/hunt`, `/send`,
   `/followup`, `/status`, `/calls`, `/autopilot on|off`, `/backup`, `/restore`,
   plus natural chat and voice notes (voice replies with edge-tts, or Groq
   Whisper transcription).
2. **Auto-Pilot background thread** (`scheduler.py`):
   - **Off-hours (outside Mon–Fri 8 AM–5 PM US Eastern):** auto-hunts leads when
     fewer than `AUTO_PILOT_HUNT_THRESHOLD` (20) `new` leads are waiting, at most
     `AUTO_PILOT_HUNTS_PER_DAY` (2) hunts per day, spaced by
     `AUTO_PILOT_HUNT_INTERVAL_SECONDS` (3h).
   - **Business hours (Mon–Fri 8 AM–5 PM ET):** every 30s tick asks for work,
     but each Gmail account has its own durable schedule in SQLite
     (`account_schedule`: last accepted send, next eligible time, cooldown,
     reserved slot). A 7–18 minute deterministic interval per account is set
     from `ACCOUNT_NORMAL_MIN/MAX_INTERVAL_SECONDS` and survives restarts.
     **Due follow-ups always go first**; warm-ups/cold emails only run when an
     eligible account has no due follow-up, up to its AI-decided daily limit.
     One account's send, cooldown or failure never blocks or resets another
     account's timer. `/status` shows each inbox's state and `/send` or
     `/followup` reports waiting accounts with the ET time they become eligible.
   - **Weekend Light Mode (Sat–Sun 9 AM–4 PM ET, `WEEKEND_LIGHT_MODE=true`):**
     keeps sending alive on weekends without burning Gmail reputation: due
     follow-ups still go first, daily cold/follow-up caps are scaled to about
     **35%** of weekday limits (`WEEKEND_SCALE_FACTOR`), healthy accounts send
     at most ~6–10 cold emails/day, accounts **under 7 days old get 0 cold
     emails** (warm-up only), warm-up volume stays normal, and pacing relaxes
     to a deterministic **12–25 minute** gap (`ACCOUNT_WEEKEND_MIN/MAX_INTERVAL_SECONDS`,
     defaulting to `WEEKEND_MIN/MAX_SEND_DELAY_SECONDS`).
     Outside that weekend window (evening/night/early morning) auto-hunting
     stays active so Monday starts with fresh leads. `/status` and the daily
     digest show a clear **Weekend Light Mode active** badge.
   - **3-stage follow-up sequence (max 3 per lead):** sent from the exact same
     Gmail account that sent the cold email, as a proper threaded reply (`Re:` +
     `In-Reply-To`/`References` the original Message-ID), with Mon–Fri business
     day delays:
     1. **Stage 1 (3 business days after the cold email) — Busy Technician
        Angle:** acknowledges owners/techs are on job sites or driving, offers a
        10-second live demo of the AI receptionist answering missed calls.
     2. **Stage 2 (4 business days after Stage 1) — Missed Revenue / Ad Spend
        Angle:** every missed after-hours/peak call is ad spend that never books
        a job; one simple yes/no test question.
     3. **Stage 3 (5 business days after Stage 2) — Polite Break-Up Email:**
        closes the file to stop cluttering the inbox and leaves the door open.

     Every stage's copy is LLM-written from company context (company name,
     owner first name, city/state, Meta ads activity, BBB rating, scraped
     website text) in 2–3 short natural sentences with stage-specific strong
     fallbacks. Before any follow-up is sent, a strict guard re-reads SQLite: the lead must still be
     `status='sent'` (unreplied), have no bounce or unsubscribe, use the same
     Gmail account, have `followup_count < 3`, and not already have a follow-up
     today. Unsubscribe requests in replies mark the lead `unsubscribed`; bounce
     DSNs mark the matching lead `bounced`. Caps: `FOLLOWUP_MAX_PER_DAY` and
     `FOLLOWUP_ACCOUNT_DAILY_LIMIT`.
   - **IMAP reply watcher (every 10–15 min):** checks every Gmail inbox, ignores
     auto-replies, vacation replies, bounces, list mail and warm-up threads, and
     for a genuine lead reply marks the lead `replied`, updates reply stats, and
     immediately sends the owner an urgent Telegram text with company, owner,
     phone and the exact reply text.
   - **5:15 PM Eastern daily digest:** Telegram text with leads hunted, cold
     emails, warm-ups, follow-ups **broken down by stage (Stage 1/2/3)**,
     replies, new leads waiting and per-account health, plus an automatic
     snapshot of `jarvis_leads.db` sent as a Telegram document.
3. **Flask keep-alive + health server** (daemon thread, never blocks the bot or
   Auto-Pilot). `GET /` always returns `200` with the plain-text liveness page
   `Jarvis is alive` (no auth, no internal details) — use it for Render's
   health check path and an external uptime monitor (UptimeRobot every 10 min)
   to keep free web services awake. Every other path (`GET /health`) returns
   `200` while the worker, heartbeat and SQLite are healthy and `503` when
   degraded; it requires `HEALTH_AUTH_TOKEN` when configured or when bound
   publicly on Render. Default bind: `0.0.0.0:$PORT` on Render
   (`RENDER=true`, Render sets `PORT`, default 10000), otherwise loopback
   `127.0.0.1:8080`. Outside Render a non-loopback bind without a token is refused.

Secrets and databases are never baked into the image (see `.dockerignore`).

### One-shot / batch mode (`--once` or `RUN_ONCE=true`)

For scheduled runners that start a fresh process per tick (GitHub Actions cron,
Cloud Scheduler, …), `python jarvis_bot.py --once` does **not** start the
infinite polling loop or the health server. Instead it:

1. Fetches pending Telegram updates **once** (a short-poll `getUpdates` pass,
   ≤1 s server wait — never the 25 s long poll), dispatches commands/text/voice
   notes synchronously and acknowledges them so a command is never replayed on
   the next run.
2. Waits (inside the same time budget) for any command job started by those
   updates (`/hunt`, `/send`, `/followup`) to finish.
3. Runs **one bounded Auto-Pilot batch**: an IMAP reply check + due bounce/digest/
   backup, due follow-ups, a small off-hours hunt when the queue is low, and due
   outreach emails — repeating the normal tick while more accounts are eligible,
   up to `RUN_ONCE_MAX_SECONDS` (default **420 s = 7 minutes**, capped at 600 s).
   Per-account pacing and daily caps still apply, so it never sends faster than
   the normal scheduler.
4. Flushes SQLite's WAL (`database.checkpoint_database()`) and exits with code
   **0** (errors are logged, never fatal) so the database cache is saved.

`RUN_ONCE=true` in the environment is equivalent to `--once`. Everything else
(the Docker/Render server, `/health`, Telegram long polling) is unchanged.

## Run locally

```powershell
python -m pip install -r requirements.txt
python -m playwright install chromium
Copy-Item .env.example .env   # fill in real values
python jarvis_bot.py --check  # config + wiring sanity check
python jarvis_bot.py          # start bot + Auto-Pilot + health server
```

## Configuration

All settings live in `.env` (locally) or environment variables / Space secrets
(in the cloud). See `.env.example` for every option; the Phase 4 keys are:

| Variable | Default | Purpose |
| --- | --- | --- |
| `AUTO_PILOT` | `true` | Boot Auto-Pilot enabled or paused |
| `AUTO_PILOT_TICK_SECONDS` | `30` | Scheduler tick interval |
| `AUTO_PILOT_HUNT_THRESHOLD` | `20` | Hunt when fewer `new` leads wait |
| `AUTO_PILOT_HUNTS_PER_DAY` | `2` | Daily off-hours hunt cap |
| `AUTO_PILOT_HUNT_INTERVAL_SECONDS` | `10800` | Min spacing between hunts |
| `AUTO_PILOT_HUNT_LIMIT` | `10` | Max leads saved per auto-hunt |
| `AUTO_PILOT_DIGEST_TIME` | `17:15` | Daily digest + backup time (ET) |
| `IMAP_REPLY_CHECK_INTERVAL_SECONDS` | `720` | Inbox scan interval |
| `IMAP_REPLY_SCAN_DAYS` | `7` | How far back to look for replies |
| `IMAP_REPLY_MAX_MESSAGES` | `100` | Batch size for UID scanning; every UID in the scan window is examined (no truncation) |
| `PRECHECK_INBOX_BEFORE_FOLLOWUP` | `true` | Live IMAP check right before each follow-up (fail-closed) |
| `FOLLOWUP_DELAY_BUSINESS_DAYS` | `3` | Business days after cold email before Stage 1 |
| `FOLLOWUP_STAGE2_DELAY_BUSINESS_DAYS` | `4` | Business days after Stage 1 before Stage 2 |
| `FOLLOWUP_STAGE3_DELAY_BUSINESS_DAYS` | `5` | Business days after Stage 2 before Stage 3 |
| `FOLLOWUP_MAX_PER_DAY` | `10` | Global daily follow-up cap across accounts |
| `FOLLOWUP_ACCOUNT_DAILY_LIMIT` | `10` | Per-account daily follow-up cap |
| `TELEGRAM_FOLLOWUP_MAX_PER_RUN` | `5` | Max follow-ups one manual `/followup` run sends (1–10) |
| `RESTORE_MAX_BYTES` | `20971520` | Max `.db` upload size accepted by `/restore` (20 MB) |
| `RESTORE_PENDING_SECONDS` | `600` | How long a pending `/restore` waits for the upload |
| `SCRAPER_BATCH_SIZE` | `10` | Leads scraped/saved per batch (clamped 10–15) before closing and `gc.collect()` |
| `SCRAPER_MAX_WEBSITE_TEXT_CHARS` | `2500` | Clean plain website text cap stored/sent to Gemini (max 2500) |
| `SCRAPER_HIGH_VOLUME_MODE` | `true` | Three-stage discovery (save first, verify later); `false` = legacy full pipeline |
| `SCRAPER_DISCOVERY_FETCH_HOMEPAGE` | `true` | One best-effort homepage GET per discovery candidate for contacts |
| `SCRAPER_DISCOVERY_HOMEPAGE_TIMEOUT_SECONDS` | `3` | Timeout for that single homepage GET |
| `SCRAPER_DISCOVERY_META_SCROLLS` | `1` | Shallow Ad Library scrolls in discovery mode (legacy uses `SCRAPER_META_SCROLLS`) |
| `WEEKEND_LIGHT_MODE` | `true` | Enable Sat–Sun 9 AM–4 PM ET light sending window |
| `WEEKEND_SCALE_FACTOR` | `0.35` | Weekend cold/follow-up daily cap multiplier (~35%) |
| `WEEKEND_MIN_SEND_DELAY_SECONDS` | `720` | Weekend min gap between sends (12 min) |
| `WEEKEND_MAX_SEND_DELAY_SECONDS` | `1500` | Weekend max gap between sends (25 min) |
| `ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS` | `420` | Per-account minimum weekday pacing interval |
| `ACCOUNT_NORMAL_MAX_INTERVAL_SECONDS` | `1080` | Per-account maximum weekday pacing interval |
| `ACCOUNT_WEEKEND_MIN_INTERVAL_SECONDS` | `720` | Per-account minimum weekend light interval |
| `ACCOUNT_WEEKEND_MAX_INTERVAL_SECONDS` | `1500` | Per-account maximum weekend light interval |
| `HEALTH_HOST` | auto (`0.0.0.0` on Render, `127.0.0.1` elsewhere) | Keep-alive/health bind address |
| `HEALTH_PORT` | `8080` | Local web server port (`PORT` wins; Render injects `PORT`) |
| `HEALTH_AUTH_TOKEN` | empty | Protects detailed status on `/health`; checked as `Authorization: Bearer` or `X-Health-Token`. Required for non-loopback binds outside Render |
| `HEALTH_MAX_HEARTBEAT_AGE` | `180` | Seconds before a stale Auto-Pilot heartbeat makes `/health` return `503` |

## Lead discovery: three-stage pipeline

Discovery is **high-volume by default** (`SCRAPER_HIGH_VOLUME_MODE=true`). It
separates *finding US HVAC companies* (fast, few hard requirements) from
*making them sendable* (strict, evidence-backed), so verification never blocks
discovery:

- **Stage 1 — Discovery (`python scraper.py --query "HVAC" --limit 15`):**
  qualifies US HVAC companies straight from Meta Ad Library `active_status=active`,
  `country=US` results and saves each one immediately with
  `status='discovered'`. Minimum qualification: HVAC trade signals, a US
  location hint (state/zip/phone; explicit foreign markers are rejected), and
  real-business evidence (page id, ad ids, website, phone…). At most **one
  best-effort homepage GET** per company collects quickly available contacts
  (email, owner, phone, city/state) with a 3 s timeout. Missing website, email,
  owner, phone, BBB record or Meta verification is never a rejection.
  Every discovered lead stores a Meta ads status: `VERIFIED_ACTIVE` (only when
  the active-only US search returned the advertiser's ads — evidence URL +
  archive ids are persisted in `lead_context.verification`), `NOT_VERIFIED`, or
  `NO_ACTIVE_ADS_FOUND` (an explicit check found no matching active ads — not a
  rejection). Discovered leads are invisible to the sender, follow-ups and the
  Auto-Pilot `new`-lead threshold until promoted.
- **Stage 2 — Enrichment (`python scraper.py --enrich-discovered 25`):** one
  homepage fetch per oldest `discovered` lead to fill missing contact fields.
  Never verifies, never promotes; failures leave the lead untouched.
- **Stage 3 — Verify & promote (`python scraper.py --verify-discovered 25`):**
  builds ranked decision-maker email candidates (published owner-matched
  addresses first), verifies them (MX + SMTP RCPT, or MX-only fallback), and
  promotes a lead to `status='new'` **only** when a deliverable
  decision-maker email exists *and* at least 100 clean characters of website
  text are stored for grounded personalization. Everything else stays
  `discovered` with the reason recorded in `lead_context.verification`.
  `python scraper.py --verify-lead-meta <id>`-style explicit Meta re-checks are
  available per lead via `scraper.verify_lead_meta_ads(...)`.

The legacy slow pipeline (BBB enrichment + 4-page crawl + verified email
required per lead) remains available with `SCRAPER_HIGH_VOLUME_MODE=false` or
`--full-pipeline`. Sender, follow-up, scheduling and reporting behavior are
unchanged: `get_next_lead()` still only returns `status='new'` leads with a
non-empty email, and follow-up copy may only describe Meta advertising as
active when the lead's ads status is `VERIFIED_ACTIVE` (captured ad copy
otherwise stays neutral background research).

Measured mock benchmark (faked homepage GETs, no real network — see
`audit_evidence/discovery_mode_20261226/`): ~0.05 s per company Stage-1
processing, 20% duplicate rate with dedup-before-network, 75% website/email/owner
coverage on the fixture mix, 100% state coverage and 100% `VERIFIED_ACTIVE`
where evidence was attached. Real-world throughput depends on Meta page-load
times and is measured per run in the hunt summary
(`avg_seconds_per_company`, `companies_per_hour`, `duplicate_rate`,
`website_pct`, `email_pct`, `verified_active_meta_ads_pct`).

### Strict grounding & 512 MB-safe scraping

- Every cold-email and follow-up Gemini call is a **stateless one-shot request**
  (system instruction + single user payload) at a low controlled temperature
  (`0.35`). The system instruction requires relying exclusively on provided
  company data and forbids inventing services, reviews, locations, or facts.
- Company websites are stripped of HTML/JS/CSS into clean plain text, capped at
  `SCRAPER_MAX_WEBSITE_TEXT_CHARS` (2500) and persisted in
  `lead_context.website_text`. In discovery mode a company whose site fails to
  load or is empty is still saved as `discovered`, but it can never be promoted
  to `new` (and therefore never emailed) until Stage 3 verifies a deliverable
  decision-maker email *and* at least 100 clean characters of website text —
  no email/follow-up is ever generated from missing data. Existing leads
  without enough website text are skipped safely instead of falling back to
  invented copy.
- Scraping runs in small batches (`SCRAPER_BATCH_SIZE`, 10–15 leads per batch)
  with `gc.collect()` after every batch; scraping, SMTP sending, and IMAP
  checking are mutually exclusive process-wide across Telegram jobs and the
  Auto-Pilot thread. All requests sessions, SMTP connections, and IMAP sessions
  are closed via context managers/`close()`/`logout()`, and IMAP cycles also
  release memory with `gc.collect()`.

## Deploy to Render (Free Web Service)

Render sets `RENDER=true` and injects `PORT` (default `10000`); the app
automatically binds the Flask keep-alive server on `0.0.0.0:$PORT` in a daemon
thread. The root `/` returns `200 Jarvis is alive` without auth so Render and
UptimeRobot can keep the free instance from spinning down after 15 minutes idle.

**Option A — Docker (recommended: Playwright Chromium is preinstalled):**
1. Push this repo to GitHub (never commit `.env`; `.dockerignore` excludes it).
2. Render: **New → Web Service** → connect the repo → **Runtime: Docker**,
   Dockerfile path `./Dockerfile`, **Health Check Path: `/`**, plan **Free**.
   Alternatively use **New → Blueprint** with the included `render.yaml`.
3. Add the environment variables from the list below in **Environment**.
4. Deploy; then on UptimeRobot add an HTTP(s) monitor for
   `https://<service>.onrender.com/` every 10 minutes (expect HTTP 200).
   Optionally set `HEALTH_AUTH_TOKEN` and monitor `/health` for readiness.

**Option B — Native Python runtime:**
- **Build Command:** `pip install -r requirements.txt && python -m playwright install chromium`
  (Playwright Chromium is optional; without it hunting fails soft — installed
  via Docker is the reliable path on Render).
- **Start Command:** `python jarvis_bot.py`
- **Health Check Path:** `/`  ·  **Python version:** `3.11.9` recommended
  (set env `PYTHON_VERSION=3.11.9`; the code also runs on 3.14).

**Environment variables to add in Render → Environment:**

| Key | Required | Notes |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | yes | @BotFather token |
| `ALLOWED_TELEGRAM_USER_ID` | yes | Your numeric Telegram user ID |
| `ACCOUNTS` | yes | `email:app_password,email:app_password` (Gmail app passwords) |
| `LLM_API_KEY` | yes | Gemini (`AIza…`/`AQ.…`) or Groq (`gsk_…`) key |
| `LLM_PROVIDER` | recommended | `gemini` (default) or `groq` |
| `GROQ_API_KEY` | for voice | Groq key for Telegram voice transcription |
| `SENDER_NAME`, `COMPANY_NAME`, `COMPANY_PHONE`, `PHYSICAL_ADDRESS` | yes for cold email | CAN-SPAM footer identity |
| `DB_PATH` | optional | e.g. `/var/data/jarvis_leads.db` when a persistent disk is mounted |
| `HEALTH_HOST` | optional | leave unset/empty on Render (auto `0.0.0.0`) |
| `HEALTH_AUTH_TOKEN` | optional | enables authenticated detailed `/health` |
| `PYTHON_VERSION` | optional (native) | `3.11.9` |
| Other `.env.example` keys | optional | volumes, pacing, scraper, digest, soft-bounce settings, `TELEGRAM_VOICE_REPLIES`, `LOG_LEVEL`, etc. |

> **Render free-tier storage:** the filesystem is ephemeral — `jarvis_leads.db`
> is lost on every deploy/restart/spin-down. Attach a Persistent Disk (paid) at
> e.g. `/var/data` and set `DB_PATH=/var/data/jarvis_leads.db`, or rely on the
> daily/`/backup` Telegram snapshot and `/restore`. Also note the free instance
> has 0.1 CPU / 512 MB RAM: keep Playwright hunts small and monitor logs.

## Run 24/7 free on GitHub Actions (cron one-shot mode)

`.github/workflows/jarvis_cron.yml` runs Jarvis as a **batch job** every 15
minutes on a public repository (no credit card, no always-on server):

- **Trigger:** `schedule: */15 * * * *` (UTC; GitHub may delay scheduled runs by
  a few minutes) plus `workflow_dispatch` (manual run / webhook via the API).
- **Runner:** `ubuntu-latest`, Python 3.11, `pip install -r requirements.txt`,
  `python -m playwright install --with-deps chromium`.
- **Secret:** add **one** repository secret under **Settings → Secrets and
  variables → Actions → New repository secret** named `ENV_FILE`, whose value is
  the complete contents of your local `.env` (all keys from `.env.example`:
  `TELEGRAM_BOT_TOKEN`, `ALLOWED_TELEGRAM_USER_ID`, `ACCOUNTS`, `LLM_API_KEY`,
  optional LLM/voice, sender identity, pacing and scraper tuning). The workflow
  writes it to `.env` at the start of each run; `python-dotenv` loads it
  automatically and an `if: always()` step deletes `.env` before caching.
  Nothing secret is in git.
- **One-shot run:** the job executes `python jarvis_bot.py --once`
  (`RUN_ONCE=true` is also set): one short-poll fetch of pending Telegram
  commands (≤1 s server wait) → one bounded
  Auto-Pilot batch (IMAP replies, follow-ups, small off-hours hunt if due, due
  outreach emails) within `RUN_ONCE_MAX_SECONDS` (default 420 s = 7 min) → exit
  0. No `/health` server or long polling is started in this mode.
- **Database persistence:** SQLite (`jarvis_leads.db` in the repo root) is
  restored by `actions/cache/restore` (prefix `jarvis-db-`) before the run and
  saved under a fresh key by `actions/cache/save` afterwards — even if the batch
  failed. The WAL/shm sidecars are cached too and a checkpoint step flushes
  them into the main file. Keep `DB_PATH` at its default `jarvis_leads.db` if
  you rely on this workflow (a custom path is not cached automatically).
- **No overlap:** `concurrency: {group: jarvis-autopilot-cron,
  cancel-in-progress: false}` queues at most one pending run, and the job has
  `timeout-minutes: 12` (under the 15-minute schedule).
- **Notes:** scheduled workflows only run from the **default branch** of a
  public repo, and GitHub disables schedules after 60 days without repository
  activity (push a commit or use `workflow_dispatch` to re-enable). GitHub
  caches created by this workflow are evicted after 7 days unused / when the
  repo's 10 GB cache limit is exceeded; use `/backup` + `/restore` on Telegram
  for an independent off-GitHub copy. The free runner is slower than Render
  (Chromium + deps install each run), so keep hunts small; the job's own time
  budget protects the 15-minute cadence.

## Deploy to Hugging Face Spaces (free Docker tier)

1. Create a new Space at <https://huggingface.co/new-space>:
   - **SDK:** Docker
   - **Template:** Blank
   - **Hardware:** CPU basic (free)
   - **Visibility:** Private is recommended (the bot is controlled only by your
     Telegram user ID, but private keeps the Space metadata hidden).
2. Push the contents of this folder (without `.env`, `*.db` and `__pycache__`)
   to the Space repo. This `README.md` already contains the required
   `sdk: docker` / `app_port: 7860` front matter, and `Dockerfile` builds the
   image and installs Playwright Chromium.
3. In **Settings → Variables and secrets**, add every value from your `.env`
   as a secret (never commit `.env`):
   `TELEGRAM_BOT_TOKEN`, `ALLOWED_TELEGRAM_USER_ID`, `ACCOUNTS` (JSON list),
   `LLM_API_KEY`, `LLM_PROVIDER`, and any other keys you use
   (`GROQ_API_KEY`, `TELEGRAM_VOICE_REPLIES`, …).
4. (Optional, persistent data) Free Spaces have an ephemeral filesystem, so the
   SQLite database resets whenever the Space restarts or rebuilds. With
   persistent storage mounted at `/data`, set the variable
   `DB_PATH=/data/jarvis_leads.db` and your leads, replies, stats and account
   plans survive restarts. Use Telegram `/backup` (or the daily automatic backup)
   to keep off-site snapshots of the database even on the free tier.
5. Restart the Space. The health check on `/` should return `200 OK` and the
   bot should answer `/autopilot` in Telegram.

> **Free tier note:** free CPU Spaces sleep after 48 hours without traffic. Open
> the Space occasionally, or set up any uptime monitor to ping the Space URL
> (the health server answers `200 OK` while the worker, heartbeat and database
> are healthy, and `503` otherwise) to keep the Auto-Pilot awake.

## Bot commands (owner only)

| Command | Action |
| --- | --- |
| `/hunt …` | Run a lead hunt in a category/location |
| `/send` | Send cold emails now (within daily limits) |
| `/followup` | Send due follow-ups now (Stage 1/2/3, same Gmail account + same thread, paced and capped) |
| `/status` | Today's numbers, follow-ups by stage (Stage 1/2/3) and account health |
| `/calls` | List callable leads (text reply) |
| `/stop` | Cancel the running job/sender **and** turn Auto-Pilot off (persisted across restarts) |
| `/autopilot on\|off` | Toggle the Auto-Pilot scheduler (persisted in SQLite) |
| `/autopilot` | Show Auto-Pilot state |
| `/backup` | Send a consistent snapshot of `jarvis_leads.db` to the owner chat |
| `/restore` | Then upload a `.db` backup file to safely restore the database (current DB is backed up first and sent to you) |
| `/help` | Feature overview |

### `/restore` flow

1. Send `/restore` to the bot (or put `/restore` in the upload caption).
2. Upload the `.db` backup file within `RESTORE_PENDING_SECONDS` (default 10 min).
3. Jarvis validates the file with SQLite `integrity_check` plus the required
   Jarvis tables/columns, snapshots the current database to a timestamped
   `*.pre_restore_*.db` file, atomically replaces the live DB, runs `init_db()`
   migrations, and confirms in plain text.
4. The previous database is also sent back to the owner chat as a document so
   nothing is lost. An invalid file is rejected and the live DB is untouched.

Sequence safety: a replied, bounced, unsubscribed, capped, wrong-account or
already-followed-up-today lead is never sent another sequence email. Bounce DSNs
and unsubscribe replies (read or unread) update the lead and add it to the
`suppressions` table so both the scheduler and manual `/followup` runs skip it.

## Reliability, safety & recovery model

- **Durable send ledger (`send_jobs`).** Every cold email and follow-up first
  claims a unique `(lead_id, stage)` row in SQLite (`claimed` → `sending` →
  `accepted` / `failed` / `unknown` / `reconciliation_required`). Claims,
  per-account daily quotas and completion/lead updates happen inside single
  `BEGIN IMMEDIATE` transactions, so two workers, two Telegram jobs, or two
  container instances can never send the same stage twice. A deterministic
  `Message-ID` is reserved at claim time.
- **Failure classification:**
  - SMTP auth failure, recipient refusal, or invalid message → job `failed`
    (safe to retry later; auth failures cool the account down for an hour, the
    cooldown is persisted in SQLite).
  - Socket drop/timeout after `DATA` was handed to Gmail → job `unknown` (the
    message may have been accepted); it is **never retried automatically**.
  - DB write failure after SMTP acceptance → the completion is retried once; if
    SQLite is still unavailable the job stays in flight and startup
    reconciliation turns it into `reconciliation_required`, again never
    resending automatically.
  - Process crash between claim and SMTP → stale `claimed` lease becomes
    `failed` on the next startup/periodic reconcile and the lead is retried
    safely; a crash after `sending` became ambiguous is not retried.
- **Inbox scanning by UID.** Reply and bounce scans look at *all* recent Inbox
  mail (read or unread), keep persistent per-UID processed markers and record
  the mailbox `UIDVALIDITY`. If Gmail changes `UIDVALIDITY`, the cache is reset
  and recent mail is rescanned; replies are deduplicated by Message-ID so
  counters are never double-counted.
- **Pre-send and pre-follow-up checks.** Before each follow-up, Jarvis re-reads
  the lead from SQLite and runs a live IMAP pre-check (`PRECHECK_INBOX_BEFORE_FOLLOWUP`,
  default on). The check is **fail-closed**: if IMAP cannot be reached, the
  follow-up is deferred to a later tick rather than risking an email to someone
  who already replied or opted out.
- **Persistent runtime state.** Auto-Pilot on/off, daily digest/backup/hunt
  markers, account cooldowns, IMAP scan state, task claims and suppressions all
  live in SQLite, so a restart does not reset them. The container keeps one
  shared `SenderEngine` while running so rotation/warm-up state is reused.
- **Scheduler single-execution.** Scheduled digest, backup and hunt tasks take
  short-lived DB leases (`task_claims`), and each tick is non-overlapping inside
  a process, so two instances cannot send the same daily digest or backup.
- **`/stop` emergency brake.** `/stop` cancels a running hunt or sender and
  turns Auto-Pilot **off persistently**; an in-flight send checks the stop flag
  before the SMTP handoff and releases its claim instead of sending.
- **Restore quiescing.** `/restore` stops any running job, waits for the
  Auto-Pilot tick to finish, replaces the database under a maintenance window,
  and restores the previous Auto-Pilot on/off state afterwards.
- **Untrusted content.** Scraped website text and ad copy are stripped of HTML
  and prompt-injection instructions (e.g. "ignore previous instructions",
  `SYSTEM:` role prefixes, fake instruction blocks) before being placed into
  LLM prompts; system prompts mark that data as untrusted. Malformed scraper
  payloads (non-dict ads, bad categories, odd advertiser objects) are skipped
  per candidate without aborting the batch.

### Manual follow-up for ambiguous sends

Rows in `send_jobs` with status `unknown` or `reconciliation_required` are
intentionally blocked from automatic retries. To resolve one, open Gmail's Sent
folder for the account in `account_email` and search for the lead's address
(the reserved `message_id` is in the row):

```sql
SELECT id, lead_id, stage, status, account_email, message_id, last_error
FROM send_jobs
WHERE status IN ('unknown', 'reconciliation_required');
```

If the email is in Sent, mark the lead as contacted manually in SQLite (or
leave it blocked); if it is definitely not in Sent, only then reset the row
status to `failed` so the next cycle may retry it safely.

## Monitoring & health checks

The Flask web server runs on `HEALTH_HOST:HEALTH_PORT` (default
`127.0.0.1:8080`; on Render `0.0.0.0:$PORT`). `GET /` is an unauthenticated
**liveness** page that always returns `200 Jarvis is alive` — use it for Render,
UptimeRobot and other keep-awake pings. Every other path (`/health`, …) is a
**readiness** endpoint and never exposes exception classes, SQL, paths or
secrets. Detailed status requires `Authorization: Bearer <token>` or
`X-Health-Token: <token>` when `HEALTH_AUTH_TOKEN` is configured, or when bound
on a public address on Render; loopback without a token keeps it open for local
checks. Outside Render, binding a non-loopback address without a token is
refused.

- `200 OK: Jarvis Auto-Pilot is running (autopilot=enabled|disabled)` — the
  process is not shutting down, SQLite answers `SELECT 1`, and (when Auto-Pilot
  is enabled) the worker thread is alive and its heartbeat
  (`settings['heartbeat:autopilot']`, written at the start of every tick) is
  newer than `HEALTH_MAX_HEARTBEAT_AGE` seconds (default 180).
- `503 DEGRADED: ...` — shutting down, database unavailable, Auto-Pilot worker
  thread dead, or heartbeat stale. Platforms that probe the port will mark the
  instance unhealthy and can restart it.

Operational checklist:

1. Point the platform health check (or an uptime monitor) at the Space URL; a
   non-2xx response means the bot needs attention or a restart.
2. Alert on `CRITICAL`/`ERROR` log lines containing `reconciliation_required`,
   `Send-job reconciliation`, `Pre-send inbox check failed`, `Auto-Pilot tick`,
   or `Database restore`.
3. Review `send_jobs` for `unknown` / `reconciliation_required` rows after any
   crash or SMTP/DB outage (query above).
4. Keep off-site copies: Telegram `/backup` or the daily 17:15 ET automatic
   backup. For container hosts set `DB_PATH=/data/jarvis_leads.db` on a
   persistent volume, otherwise the SQLite file (and all recovery state) is lost
   when the container is replaced.
5. Graceful shutdown/restart: stop the container or send SIGTERM; the Telegram
   long-poll loop, Auto-Pilot thread and health server are daemon threads, and a
   restart reconciles stale send claims automatically.

### Reproducible verification

The audit/regression suite runs fully isolated (temp SQLite files, fake
SMTP/IMAP, stubbed LLM, dummy secrets; no production DB or `.env` access):

```powershell
$env:PYTHONPATH='E:\jarvis_work;E:\jarvis_work\tests\audit'
& 'C:\Python314\python.exe' -m unittest discover -s tests\audit -p "test_*.py"
& 'C:\Python314\python.exe' tests\perf\benchmarks.py   # scale + worker stress
```

Plain chat works too: ask for stats, the call list, a hunt, follow-ups
("send the follow-ups" / "ابعت المتابعات"), or to stop in Arabic or English and
the LLM router maps it to the right action. Daily digest, urgent reply alerts,
Auto-Pilot/anomaly messages, command confirmations, `/followup` reports and
database backups are **always plain text or documents** — they never use voice
notes. Voice notes are only used for normal chat replies when enabled.
