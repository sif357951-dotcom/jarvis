"""
Central configuration for Jarvis Phase 1 + Phase 2 + Phase 3.

Everything that another module (scraper, Telegram interface, scheduler) may need
to know about the runtime lives here:

* Gmail accounts parsed from ``ACCOUNTS``
* LLM provider credentials and model selection (Groq or Gemini)
* US Eastern business-hours helpers
* Human-like sending delays
* Cold-email template + CAN-SPAM compliance footer
* Lightweight limits and IMAP maintenance intervals
* Lead-hunter browser pacing, timeouts, and email-verification settings
* Telegram bot token, owner-only access control, and voice settings

The module deliberately has no database or network side effects. Importing it is
safe even when ``.env`` is missing, so tooling can inspect defaults. Use
``require_accounts()`` when an operation actually needs credentials.
"""

from __future__ import annotations

import hashlib
import logging
import os
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path

import pytz
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Paths and environment
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

log = logging.getLogger(__name__)


def _env(name: str, default: str = "") -> str:
    """Return a stripped environment variable, or *default* when unset."""
    value = os.getenv(name)
    return value.strip() if value is not None else default


def _env_int(name: str, default: int, minimum: int = 0) -> int:
    """Read an integer environment variable with a safe fallback."""
    raw = _env(name)
    if not raw:
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        log.warning("Invalid integer for %s=%r; using %s", name, raw, default)
        return default


def _env_bool(name: str, default: bool) -> bool:
    """Read a boolean environment variable (1/true/yes/on or 0/false/no/off)."""
    raw = _env(name)
    if not raw:
        return default
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    log.warning("Invalid boolean for %s=%r; using %s", name, raw, default)
    return default


def _env_time(name: str, default: time) -> time:
    """Read an HH:MM 24-hour time environment variable with a safe fallback."""
    raw = _env(name)
    if not raw:
        return default
    try:
        hour_text, minute_text = raw.split(":", 1)
        return time(int(hour_text), int(minute_text))
    except (ValueError, TypeError):
        log.warning(
            "Invalid time for %s=%r; using %s",
            name,
            raw,
            default.strftime("%H:%M"),
        )
        return default


# ---------------------------------------------------------------------------
# Gmail accounts
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, repr=False)
class Account:
    """A single Gmail sending identity."""

    email: str
    app_password: str

    def __repr__(self) -> str:  # never leak app passwords into logs/tracebacks
        return f"Account(email={self.email!r}, app_password='***')"


def _parse_accounts(raw: str) -> list[Account]:
    """
    Parse ``email:app_password,email:app_password`` into Account objects.

    Gmail app passwords are commonly displayed as four groups of four
    characters. All whitespace is removed from the password so both
    ``abcd efgh ijkl mnop`` and ``abcdefghijklmnop`` work.
    """
    accounts: list[Account] = []
    seen: set[str] = set()

    for chunk in raw.split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        if ":" not in chunk:
            log.warning("Ignoring malformed ACCOUNTS entry (missing ':'): %s", chunk)
            continue

        email, password = chunk.split(":", 1)
        email = email.strip().lower()
        password = "".join(password.split())  # Gmail app passwords never contain spaces

        if "@" not in email or "." not in email.split("@", 1)[-1]:
            log.warning("Ignoring invalid account email: %r", email)
            continue
        if not password:
            log.warning("Ignoring account %s: empty app password", email)
            continue
        if email in seen:
            log.warning("Ignoring duplicate account: %s", email)
            continue

        seen.add(email)
        accounts.append(Account(email=email, app_password=password))

    return accounts


ACCOUNTS: list[Account] = _parse_accounts(_env("ACCOUNTS"))
ACCOUNT_EMAILS: list[str] = [account.email for account in ACCOUNTS]


def require_accounts() -> list[Account]:
    """Return configured accounts or raise a helpful, user-facing error."""
    if not ACCOUNTS:
        raise RuntimeError(
            "No Gmail accounts configured. Copy .env.example to .env and set "
            "ACCOUNTS=email1:app_password1,email2:app_password2"
        )
    return list(ACCOUNTS)


def get_account(email: str) -> Account:
    """Look up a configured account by email (case-insensitive)."""
    normalized = email.strip().lower()
    for account in ACCOUNTS:
        if account.email == normalized:
            return account
    raise KeyError(f"Account is not configured: {email}")


# ---------------------------------------------------------------------------
# LLM brain (Gemini main brain; Groq used for Whisper voice transcription)
# ---------------------------------------------------------------------------

LLM_API_KEY = _env("LLM_API_KEY")
# Groq key for voice -> text (Whisper) only. Falls back to LLM_API_KEY when
# empty, which is handy if your main brain key is itself a Groq key.
GROQ_API_KEY = _env("GROQ_API_KEY")
_RAW_PROVIDER = _env("LLM_PROVIDER").lower()

if _RAW_PROVIDER in {"groq", "gemini"}:
    LLM_PROVIDER = _RAW_PROVIDER
elif LLM_API_KEY.startswith("gsk_"):
    LLM_PROVIDER = "groq"
elif LLM_API_KEY.startswith(("AIza", "AQ.")):
    LLM_PROVIDER = "gemini"
else:
    LLM_PROVIDER = "gemini"  # default brain; brain.py falls back if key is absent

_DEFAULT_MODELS = {
    "groq": "openai/gpt-oss-120b",
    "gemini": "gemini-3.5-flash-lite",
}
LLM_MODEL = _env("LLM_MODEL") or _DEFAULT_MODELS[LLM_PROVIDER]
LLM_TIMEOUT_SECONDS = _env_int("LLM_TIMEOUT_SECONDS", 30, minimum=5)
LLM_MAX_RETRIES = _env_int("LLM_MAX_RETRIES", 3, minimum=1)
LLM_TEMPERATURE = 0.35
# Low, controlled temperature for grounded cold/follow-up email generation.
EMAIL_GENERATION_TEMPERATURE = 0.35

GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"
GEMINI_API_URL = (
    "https://generativelanguage.googleapis.com/v1beta/models/"
    "{model}:generateContent"
)


def groq_api_key() -> str:
    """API key for Groq Whisper transcription: GROQ_API_KEY, else LLM_API_KEY."""
    return GROQ_API_KEY or LLM_API_KEY


# ---------------------------------------------------------------------------
# US Eastern business hours (Mon-Fri, 8:00 AM - 5:00 PM EST/EDT)
# ---------------------------------------------------------------------------

EASTERN_TZ = pytz.timezone("US/Eastern")
BUSINESS_START = time(8, 0)   # 8:00 AM Eastern
BUSINESS_END = time(17, 0)    # 5:00 PM Eastern (exclusive)
BUSINESS_WEEKDAYS = frozenset({0, 1, 2, 3, 4})  # Monday=0 ... Friday=4

# Weekend Light Mode: dedicated lighter window on Sat/Sun
WEEKEND_LIGHT_MODE = _env_bool("WEEKEND_LIGHT_MODE", True)
WEEKEND_START = time(9, 0)    # 9:00 AM Eastern
WEEKEND_END = time(16, 0)     # 4:00 PM Eastern (exclusive)
WEEKEND_WEEKDAYS = frozenset({5, 6})  # Saturday=5, Sunday=6
# Weekend pacing scale factor: 0.35 = ~35% of weekday volume (cold/follow-up caps)
WEEKEND_SCALE_FACTOR = min(
    1.0, max(0.1, float(_env("WEEKEND_SCALE_FACTOR", "0.35")))
)
# Hard ceilings in Weekend Light Mode: healthy accounts send at most ~10
# cold emails/day and the global follow-up cap is scaled by WEEKEND_SCALE_FACTOR.
WEEKEND_MAX_COLD_EMAILS_PER_DAY = 10
# Accounts younger than this (calendar days) get 0 cold email on weekends;
# they keep running normal warm-up only.
WEEKEND_NEW_ACCOUNT_MIN_AGE_DAYS = 7


def eastern_now() -> datetime:
    """Current timezone-aware time in US Eastern (EST or EDT automatically)."""
    return datetime.now(EASTERN_TZ)


def as_eastern(when: datetime | None = None) -> datetime:
    """
    Normalize a datetime to US Eastern.

    Naive datetimes are interpreted as Eastern wall-clock time, which keeps
    scheduler callers simple. Aware datetimes are converted correctly.
    """
    if when is None:
        when = eastern_now()
    if when.tzinfo is None:
        return EASTERN_TZ.localize(when)
    return when.astimezone(EASTERN_TZ)


def is_weekend(when: datetime | date | None = None) -> bool:
    """True on Saturday/Sunday (Eastern time for datetimes). Accepts a date."""
    if when is None:
        when = eastern_now()
    if isinstance(when, datetime):
        return as_eastern(when).weekday() in WEEKEND_WEEKDAYS
    return when.weekday() in WEEKEND_WEEKDAYS


def is_weekend_light_active(when: datetime | date | None = None) -> bool:
    """True when Weekend Light Mode is enabled and *when* falls on Sat/Sun."""
    return bool(WEEKEND_LIGHT_MODE and is_weekend(when))


def is_business_hours(when: datetime | None = None) -> bool:
    """True only Mon-Fri, 08:00 <= Eastern time < 17:00."""
    local = as_eastern(when)
    return (
        local.weekday() in BUSINESS_WEEKDAYS
        and BUSINESS_START <= local.time() < BUSINESS_END
    )


def is_weekend_light_hours(when: datetime | None = None) -> bool:
    """True only Sat-Sun, 09:00 <= Eastern time < 16:00, when WEEKEND_LIGHT_MODE is enabled."""
    if not WEEKEND_LIGHT_MODE:
        return False
    local = as_eastern(when)
    return (
        local.weekday() in WEEKEND_WEEKDAYS
        and WEEKEND_START <= local.time() < WEEKEND_END
    )


def is_active_hours(when: datetime | None = None) -> bool:
    """True during either weekday business hours or weekend light hours."""
    return is_business_hours(when) or is_weekend_light_hours(when)


def next_business_open(when: datetime | None = None) -> datetime:
    """Return the next weekday business-hours opening (or *when* if already inside it)."""
    local = as_eastern(when)
    if is_business_hours(local):
        return local

    day = local.date()
    for _ in range(14):  # two weeks is plenty, even across holidays/weekends
        if day.weekday() in BUSINESS_WEEKDAYS:
            start = EASTERN_TZ.localize(datetime.combine(day, BUSINESS_START))
            end = EASTERN_TZ.localize(datetime.combine(day, BUSINESS_END))
            if local < start:
                return start
            if start <= local < end:
                return local
        day += timedelta(days=1)

    return local + timedelta(days=1)


def seconds_until_business_open(when: datetime | None = None) -> int:
    """Seconds until the next business-hours window opens (0 when open)."""
    local = as_eastern(when)
    if is_business_hours(local):
        return 0
    return max(0, int((next_business_open(local) - local).total_seconds()))


def seconds_until_next_active_window(when: datetime | None = None) -> int:
    """Seconds until the next active window (business or weekend light) opens (0 when open)."""
    local = as_eastern(when)
    if is_active_hours(local):
        return 0
    # Find the next active window
    day = local.date()
    for _ in range(14):
        if day.weekday() in BUSINESS_WEEKDAYS:
            start = EASTERN_TZ.localize(datetime.combine(day, BUSINESS_START))
            end = EASTERN_TZ.localize(datetime.combine(day, BUSINESS_END))
            if local < start:
                return max(0, int((start - local).total_seconds()))
            if start <= local < end:
                return 0
        elif day.weekday() in WEEKEND_WEEKDAYS and WEEKEND_LIGHT_MODE:
            start = EASTERN_TZ.localize(datetime.combine(day, WEEKEND_START))
            end = EASTERN_TZ.localize(datetime.combine(day, WEEKEND_END))
            if local < start:
                return max(0, int((start - local).total_seconds()))
            if start <= local < end:
                return 0
        day += timedelta(days=1)
    return max(0, int((EASTERN_TZ.localize(datetime.combine(day, BUSINESS_START)) - local).total_seconds()))


# ---------------------------------------------------------------------------
# Human-like sending behaviour
# ---------------------------------------------------------------------------

MIN_SEND_DELAY_SECONDS = _env_int("MIN_SEND_DELAY_SECONDS", 420, minimum=60)   # 7 min
MAX_SEND_DELAY_SECONDS = _env_int("MAX_SEND_DELAY_SECONDS", 1080, minimum=60)  # 18 min
if MAX_SEND_DELAY_SECONDS < MIN_SEND_DELAY_SECONDS:
    log.warning("MAX_SEND_DELAY_SECONDS < MIN_SEND_DELAY_SECONDS; swapping values")
    MIN_SEND_DELAY_SECONDS, MAX_SEND_DELAY_SECONDS = (
        MAX_SEND_DELAY_SECONDS,
        MIN_SEND_DELAY_SECONDS,
    )

# Weekend Light Mode: relaxed pacing (12-25 min)
WEEKEND_MIN_SEND_DELAY_SECONDS = _env_int(
    "WEEKEND_MIN_SEND_DELAY_SECONDS", 720, minimum=120
)  # 12 min
WEEKEND_MAX_SEND_DELAY_SECONDS = _env_int(
    "WEEKEND_MAX_SEND_DELAY_SECONDS", 1500, minimum=120
)  # 25 min
if WEEKEND_MAX_SEND_DELAY_SECONDS < WEEKEND_MIN_SEND_DELAY_SECONDS:
    log.warning(
        "WEEKEND_MAX_SEND_DELAY_SECONDS < WEEKEND_MIN_SEND_DELAY_SECONDS; swapping values"
    )
    WEEKEND_MIN_SEND_DELAY_SECONDS, WEEKEND_MAX_SEND_DELAY_SECONDS = (
        WEEKEND_MAX_SEND_DELAY_SECONDS,
        WEEKEND_MIN_SEND_DELAY_SECONDS,
    )


def get_send_delays(when: datetime | None = None) -> tuple[int, int]:
    """Return (min_delay, max_delay) appropriate for the current time (weekday vs weekend)."""
    if is_weekend_light_hours(when):
        return WEEKEND_MIN_SEND_DELAY_SECONDS, WEEKEND_MAX_SEND_DELAY_SECONDS
    return MIN_SEND_DELAY_SECONDS, MAX_SEND_DELAY_SECONDS


# Per-account pacing (the durable scheduler in database.account_schedule). Each
# Gmail account gets its own next-eligible timestamp, so one account's send,
# cooldown or failure never blocks or resets another account's timer. The
# normal interval defaults to the established human-like MIN/MAX_SEND_DELAY
# window; weekend light hours use the relaxed weekend window. Operators can
# tune the per-account ranges independently without editing code.
ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS = _env_int(
    "ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS", MIN_SEND_DELAY_SECONDS, minimum=60
)
ACCOUNT_NORMAL_MAX_INTERVAL_SECONDS = _env_int(
    "ACCOUNT_NORMAL_MAX_INTERVAL_SECONDS", MAX_SEND_DELAY_SECONDS, minimum=60
)
if ACCOUNT_NORMAL_MAX_INTERVAL_SECONDS < ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS:
    log.warning(
        "ACCOUNT_NORMAL_MAX_INTERVAL_SECONDS < ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS; "
        "swapping values"
    )
    ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS, ACCOUNT_NORMAL_MAX_INTERVAL_SECONDS = (
        ACCOUNT_NORMAL_MAX_INTERVAL_SECONDS,
        ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS,
    )

ACCOUNT_WEEKEND_MIN_INTERVAL_SECONDS = _env_int(
    "ACCOUNT_WEEKEND_MIN_INTERVAL_SECONDS", WEEKEND_MIN_SEND_DELAY_SECONDS, minimum=120
)
ACCOUNT_WEEKEND_MAX_INTERVAL_SECONDS = _env_int(
    "ACCOUNT_WEEKEND_MAX_INTERVAL_SECONDS", WEEKEND_MAX_SEND_DELAY_SECONDS, minimum=120
)
if ACCOUNT_WEEKEND_MAX_INTERVAL_SECONDS < ACCOUNT_WEEKEND_MIN_INTERVAL_SECONDS:
    log.warning(
        "ACCOUNT_WEEKEND_MAX_INTERVAL_SECONDS < ACCOUNT_WEEKEND_MIN_INTERVAL_SECONDS; "
        "swapping values"
    )
    ACCOUNT_WEEKEND_MIN_INTERVAL_SECONDS, ACCOUNT_WEEKEND_MAX_INTERVAL_SECONDS = (
        ACCOUNT_WEEKEND_MAX_INTERVAL_SECONDS,
        ACCOUNT_WEEKEND_MIN_INTERVAL_SECONDS,
    )


def get_account_send_interval(when: datetime | None = None) -> tuple[int, int]:
    """Return the configured per-account (min, max) spacing for *when*."""
    if is_weekend_light_hours(when):
        return (
            ACCOUNT_WEEKEND_MIN_INTERVAL_SECONDS,
            ACCOUNT_WEEKEND_MAX_INTERVAL_SECONDS,
        )
    return (
        ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS,
        ACCOUNT_NORMAL_MAX_INTERVAL_SECONDS,
    )


def account_send_interval_seconds(
    account_email: str,
    accepted_epoch: float,
    when: datetime | None = None,
) -> int:
    """Deterministic human-like interval for one account's next send.

    The value is derived from the account + accepted-send timestamp inside the
    configured range, so the persisted ``next_eligible_at`` is reproducible and
    auditable across restarts (no hidden random state to lose).
    """
    accepted = float(accepted_epoch)
    local = as_eastern(when) if when is not None else datetime.fromtimestamp(
        accepted, tz=EASTERN_TZ
    )
    low, high = get_account_send_interval(local)
    low = max(1, int(low))
    high = max(low, int(high))
    if high == low:
        return low
    seed = f"{str(account_email or '').strip().lower()}:{int(accepted * 1000)}"
    digest = hashlib.sha256(seed.encode("utf-8")).digest()
    fraction = int.from_bytes(digest[:8], "big") / float(1 << 64)
    return int(low + round((high - low) * fraction))


def next_account_eligible_epoch(
    account_email: str,
    accepted_epoch: float,
    when: datetime | None = None,
) -> float:
    """Epoch seconds when *account_email* may next send after an accepted send."""
    accepted = float(accepted_epoch)
    return accepted + account_send_interval_seconds(account_email, accepted, when=when)


def weekend_scaled_cap(
    normal_cap: int, minimum: int = 1, when: datetime | date | None = None
) -> int:
    """
    Scale a daily cap by ``WEEKEND_SCALE_FACTOR`` during Weekend Light Mode.

    Weekday (or weekend mode disabled) caps are returned unchanged. A zero or
    negative cap stays zero (feature disabled).
    """
    cap = max(0, int(normal_cap))
    if cap <= 0:
        return 0
    if is_weekend_light_active(when):
        return max(max(1, int(minimum)), int(round(cap * WEEKEND_SCALE_FACTOR)))
    return cap

IDLE_RETRY_SECONDS = _env_int("IDLE_RETRY_SECONDS", 300, minimum=30)

# Hard safety ceilings. The AI may choose anything below these; the code
# refuses to exceed them even if a model hallucinates.
MAX_COLD_EMAILS_PER_DAY = 40
MAX_WARMUP_EMAILS_PER_DAY = 20
DEFAULT_WARMUP_TARGET = 5
MAX_WARMUP_THREADS = 6

SMTP_HOST = "smtp.gmail.com"
SMTP_PORT = 465
IMAP_HOST = "imap.gmail.com"
IMAP_PORT = 993
SMTP_TIMEOUT_SECONDS = 30
IMAP_TIMEOUT_SECONDS = 30

# IMAP maintenance (spam rescue + bounce detection)
SPAM_CHECK_INTERVAL_SECONDS = _env_int("SPAM_CHECK_INTERVAL_SECONDS", 3600, minimum=300)
SPAM_CHECK_DELAY_AFTER_SEND_SECONDS = 120
SPAM_SCAN_DAYS = 2
BOUNCE_SCAN_DAYS = 2
# F11: bounded handling of soft (4.x.x) and delayed DSNs.
SOFT_BOUNCE_MAX_RETRIES = _env_int("SOFT_BOUNCE_MAX_RETRIES", 3, minimum=1)
try:
    SOFT_BOUNCE_HOLD_HOURS = max(
        0.0, float(_env("SOFT_BOUNCE_HOLD_HOURS", "24") or 24)
    )
except ValueError:
    SOFT_BOUNCE_HOLD_HOURS = 24.0


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

_db_path_raw = _env("DB_PATH", "jarvis_leads.db")
DB_PATH: Path = (
    Path(_db_path_raw).expanduser()
    if Path(_db_path_raw).is_absolute()
    else BASE_DIR / _db_path_raw
)


# ---------------------------------------------------------------------------
# Sender identity, cold-email copy, and compliance
# ---------------------------------------------------------------------------

SENDER_NAME = _env("SENDER_NAME", "Alex")
COMPANY_NAME = _env("COMPANY_NAME", "Your Company")
COMPANY_PHONE = _env("COMPANY_PHONE", "")
CALENDAR_LINK = _env("CALENDAR_LINK", "")
PHYSICAL_ADDRESS = _env("PHYSICAL_ADDRESS", "")
UNSUBSCRIBE_TEXT = _env(
    "UNSUBSCRIBE_TEXT",
    'If you would rather not hear from us, just reply "unsubscribe" '
    "and I will remove you.",
)

DEFAULT_COLD_EMAIL_SUBJECT = "Quick question about {company_name}"

DEFAULT_COLD_EMAIL_BODY = """Hi {first_name},

I came across {company_name} and wanted to reach out because HVAC companies lose a lot of jobs to missed calls, especially after hours. Our 24/7 AI Receptionist answers every missed call and books the job directly into your calendar. If you're open to it, I'd love a quick 10-minute call this week to walk through how it would work for {company_name}.

Best,
{sender_name}
{our_company}
"""

COLD_EMAIL_SUBJECT = _env("COLD_EMAIL_SUBJECT") or DEFAULT_COLD_EMAIL_SUBJECT
COLD_EMAIL_BODY = (_env("COLD_EMAIL_BODY") or DEFAULT_COLD_EMAIL_BODY).replace(
    "\\n", "\n"
)

# Placeholders available to both templates. Keeping this list in one place makes
# it easy for the future AI copywriter/Telegram layer to validate templates.
COLD_EMAIL_PLACEHOLDERS = frozenset(
    {
        "first_name",
        "owner_name",
        "company_name",
        "website",
        "sender_name",
        "our_company",
        "phone",
        "calendar_link",
    }
)

WARMUP_PARTNER_NAME = _env("WARMUP_PARTNER_NAME", "Jordan")
WARMUP_TOPICS: tuple[str, ...] = (
    "confirming a quote revision for a commercial rooftop unit",
    "rescheduling a maintenance visit because of a parts delay",
    "asking whether a customer approved the replacement proposal",
    "sharing a quick update on a job-site photos folder",
    "checking availability for a Friday install crew",
    "following up on an invoice that needs a PO number",
    "coordinating a warranty claim with a supplier",
    "reviewing next week's dispatch schedule",
)


def build_compliance_footer() -> str:
    """Build the CAN-SPAM footer appended to every cold outreach email."""
    lines = ["--", SENDER_NAME, COMPANY_NAME]
    if COMPANY_PHONE:
        lines.append(COMPANY_PHONE)
    if PHYSICAL_ADDRESS:
        lines.append(PHYSICAL_ADDRESS)
    if UNSUBSCRIBE_TEXT:
        lines.append("")
        lines.append(UNSUBSCRIBE_TEXT)
    return "\n".join(line for line in lines if line is not None)


# ---------------------------------------------------------------------------
# Phase 2: autonomous lead hunter (Meta Ad Library + BBB + website)
# ---------------------------------------------------------------------------

LEAD_SOURCE = "MetaAds+BBB"
LEAD_SOURCE_DISCOVERY = "MetaAds+LightWeb"

# High-volume lead discovery: qualify and save US HVAC companies from Meta Ad
# Library results immediately, with at most one best-effort homepage fetch for
# fast contact collection. Deep crawling, BBB lookups, email permutation and
# SMTP verification are separate later stages. Set false for the legacy full
# pipeline (BBB + multi-page crawl + verified decision-maker email required).
SCRAPER_HIGH_VOLUME_MODE = _env_bool("SCRAPER_HIGH_VOLUME_MODE", True)
SCRAPER_DISCOVERY_FETCH_HOMEPAGE = _env_bool(
    "SCRAPER_DISCOVERY_FETCH_HOMEPAGE", True
)
SCRAPER_DISCOVERY_HOMEPAGE_TIMEOUT_SECONDS = _env_int(
    "SCRAPER_DISCOVERY_HOMEPAGE_TIMEOUT_SECONDS", 3, minimum=1
)
SCRAPER_DISCOVERY_HOMEPAGE_MAX_BYTES = _env_int(
    "SCRAPER_DISCOVERY_HOMEPAGE_MAX_BYTES", 350_000, minimum=25_000
)
# Discovery mode keeps Meta scrolling shallow and removes the 4-12s prospect
# pause; those pauses exist for the legacy deep browser workflow.
SCRAPER_DISCOVERY_META_SCROLLS = _env_int(
    "SCRAPER_DISCOVERY_META_SCROLLS", 1, minimum=1
)
SCRAPER_DISCOVERY_META_SETTLE_MS = _env_int(
    "SCRAPER_DISCOVERY_META_SETTLE_MS", 750, minimum=100
)
SCRAPER_DISCOVERY_META_POLL_MS = _env_int(
    "SCRAPER_DISCOVERY_META_POLL_MS", 250, minimum=50
)
SCRAPER_DISCOVERY_PROSPECT_DELAY_MS = _env_int(
    "SCRAPER_DISCOVERY_PROSPECT_DELAY_MS", 0, minimum=0
)

# Browser behaviour. Delays are intentionally slow and random so scraping looks
# like casual human browsing and stays polite to free public sites.
SCRAPER_HEADLESS = _env_bool("SCRAPER_HEADLESS", True)
SCRAPER_BLOCK_MEDIA = _env_bool("SCRAPER_BLOCK_MEDIA", True)
SCRAPER_MIN_DELAY_SECONDS = _env_int("SCRAPER_MIN_DELAY_SECONDS", 4, minimum=4)
SCRAPER_MAX_DELAY_SECONDS = _env_int("SCRAPER_MAX_DELAY_SECONDS", 12, minimum=4)
if SCRAPER_MAX_DELAY_SECONDS < SCRAPER_MIN_DELAY_SECONDS:
    log.warning("SCRAPER_MAX_DELAY_SECONDS < SCRAPER_MIN_DELAY_SECONDS; swapping")
    SCRAPER_MIN_DELAY_SECONDS, SCRAPER_MAX_DELAY_SECONDS = (
        SCRAPER_MAX_DELAY_SECONDS,
        SCRAPER_MIN_DELAY_SECONDS,
    )

SCRAPER_NAV_TIMEOUT_MS = _env_int("SCRAPER_NAV_TIMEOUT_MS", 45_000, minimum=5_000)
SCRAPER_CHALLENGE_WAIT_SECONDS = _env_int(
    "SCRAPER_CHALLENGE_WAIT_SECONDS", 15, minimum=3
)
SCRAPER_META_SCROLLS = _env_int("SCRAPER_META_SCROLLS", 4, minimum=1)
SCRAPER_MAX_CANDIDATES = _env_int("SCRAPER_MAX_CANDIDATES", 120, minimum=1)
# Continuous hunting: how many full passes over the search-variation plan
# (query variations x major US states/cities) LeadHunter may run before it
# gives up. A pass with no new advertisers ends the hunt early.
SCRAPER_HUNT_MAX_ROUNDS = _env_int("SCRAPER_HUNT_MAX_ROUNDS", 1, minimum=1)
SCRAPER_MAX_SITE_PAGES = _env_int("SCRAPER_MAX_SITE_PAGES", 4, minimum=1)
SCRAPER_SITE_TIMEOUT_SECONDS = _env_int("SCRAPER_SITE_TIMEOUT_SECONDS", 15, minimum=5)
SCRAPER_SITE_MAX_BYTES = 2_000_000

# Grounding + small-batch memory/CPU safety for the lead hunter.
# Website pages are stripped of HTML/JS/CSS into plain text, truncated to
# SCRAPER_MAX_WEBSITE_TEXT_CHARS, and a prospect is skipped entirely when the
# clean text is shorter than SCRAPER_MIN_WEBSITE_TEXT_CHARS (failed/empty crawl).
SCRAPER_MIN_WEBSITE_TEXT_CHARS = 100
SCRAPER_MAX_WEBSITE_TEXT_CHARS = min(
    2500, _env_int("SCRAPER_MAX_WEBSITE_TEXT_CHARS", 2500, minimum=100)
)
# Candidates are scraped/saved in small batches (clamped to 10-15) so browser
# and parser memory is released between batches and sending never overlaps.
SCRAPER_BATCH_SIZE = min(
    15, max(10, _env_int("SCRAPER_BATCH_SIZE", 10, minimum=10))
)

# Decision-maker email verification.
SCRAPER_SKIP_SMTP_CHECK = _env_bool("SCRAPER_SKIP_SMTP_CHECK", False)
SCRAPER_SMTP_TIMEOUT_SECONDS = _env_int("SCRAPER_SMTP_TIMEOUT_SECONDS", 6, minimum=2)
SCRAPER_DNS_TIMEOUT_SECONDS = _env_int("SCRAPER_DNS_TIMEOUT_SECONDS", 5, minimum=1)
SCRAPER_SMTP_PORT = 25
SCRAPER_MAX_EMAIL_CANDIDATES = _env_int(
    "SCRAPER_MAX_EMAIL_CANDIDATES", 8, minimum=1
)
SCRAPER_EHLO_DOMAIN = _env("SCRAPER_EHLO_DOMAIN") or (
    ACCOUNTS[0].email.split("@", 1)[-1] if ACCOUNTS else "localhost"
)

# Keep these Chromium-like so the User-Agent matches the real browser engine.
SCRAPER_USER_AGENTS: tuple[str, ...] = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36 Edg/141.0.0.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36",
)

DEFAULT_HVAC_QUERIES: tuple[str, ...] = (
    "HVAC",
    "Air Conditioning",
    "Heating and Cooling",
)


# ---------------------------------------------------------------------------
# Phase 3: Telegram voice & text interface ("Jarvis")
# ---------------------------------------------------------------------------

# US state / territory names -> 2-letter USPS code. Shared by the Telegram
# intent router (location extraction) and the lead hunter (state filtering).
US_STATE_CODES: dict[str, str] = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR",
    "california": "CA", "colorado": "CO", "connecticut": "CT",
    "delaware": "DE", "florida": "FL", "georgia": "GA", "hawaii": "HI",
    "idaho": "ID", "illinois": "IL", "indiana": "IN", "iowa": "IA",
    "kansas": "KS", "kentucky": "KY", "louisiana": "LA", "maine": "ME",
    "maryland": "MD", "massachusetts": "MA", "michigan": "MI",
    "minnesota": "MN", "mississippi": "MS", "missouri": "MO",
    "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM",
    "new york": "NY", "north carolina": "NC", "north dakota": "ND",
    "ohio": "OH", "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA",
    "rhode island": "RI", "south carolina": "SC", "south dakota": "SD",
    "tennessee": "TN", "texas": "TX", "utah": "UT", "vermont": "VT",
    "virginia": "VA", "washington": "WA", "west virginia": "WV",
    "wisconsin": "WI", "wyoming": "WY", "district of columbia": "DC",
    "washington dc": "DC",
}

# Credentials. Access is fail-closed: the bot refuses to start without both.
TELEGRAM_BOT_TOKEN = _env("TELEGRAM_BOT_TOKEN")
_raw_allowed_user = _env("ALLOWED_TELEGRAM_USER_ID")
ALLOWED_TELEGRAM_USER_ID: int = 0
if _raw_allowed_user:
    try:
        ALLOWED_TELEGRAM_USER_ID = int(_raw_allowed_user)
    except ValueError:
        log.warning(
            "Invalid ALLOWED_TELEGRAM_USER_ID=%r; expected a numeric Telegram "
            "user ID. The bot will refuse every user until this is fixed.",
            _raw_allowed_user,
        )
        ALLOWED_TELEGRAM_USER_ID = 0
if ALLOWED_TELEGRAM_USER_ID < 0:
    ALLOWED_TELEGRAM_USER_ID = 0

# Voice -> text: Groq's free Whisper endpoint, using GROQ_API_KEY (falls back
# to LLM_API_KEY when empty). The key must be a Groq key (gsk_...).
GROQ_TRANSCRIPTION_URL = "https://api.groq.com/openai/v1/audio/transcriptions"
TELEGRAM_STT_MODEL = _env("TELEGRAM_STT_MODEL") or "whisper-large-v3"
TELEGRAM_STT_TIMEOUT_SECONDS = 60
TELEGRAM_STT_MAX_RETRIES = _env_int("TELEGRAM_STT_MAX_RETRIES", 2, minimum=0)
TELEGRAM_MAX_VOICE_BYTES = 20 * 1024 * 1024  # Bot API download ceiling

# Text -> voice: edge-tts neural voices (free, no API key).
TELEGRAM_VOICE_REPLIES = _env_bool("TELEGRAM_VOICE_REPLIES", True)
TELEGRAM_ARABIC_VOICE = _env("TELEGRAM_ARABIC_VOICE") or "ar-SA-HamedNeural"
TELEGRAM_ENGLISH_VOICE = _env("TELEGRAM_ENGLISH_VOICE") or "en-US-GuyNeural"
TELEGRAM_TTS_TIMEOUT_SECONDS = 30
TELEGRAM_TTS_MAX_CHARS = 900  # keep voice notes short and quick to synthesize

# Command behavior and background job limits.
TELEGRAM_DEFAULT_LIMIT = _env_int("TELEGRAM_DEFAULT_LIMIT", 15, minimum=1)
TELEGRAM_MAX_LIMIT = _env_int("TELEGRAM_MAX_LIMIT", 50, minimum=1)
if TELEGRAM_MAX_LIMIT < TELEGRAM_DEFAULT_LIMIT:
    TELEGRAM_DEFAULT_LIMIT = TELEGRAM_MAX_LIMIT
# Smart defaults for a bare "hunt" request with no niche, state, or count.
# An empty location means ANY US state is allowed (no state filter, no state
# suffix on Meta queries). A state is only targeted when the boss names one.
TELEGRAM_HUNT_DEFAULT_QUERIES: tuple[str, ...] = ("HVAC",)
TELEGRAM_HUNT_DEFAULT_LOCATION = ""
TELEGRAM_HUNT_DEFAULT_LIMIT = 3
# Persistent conversation memory: how many past messages the router receives.
TELEGRAM_HISTORY_LIMIT = min(
    200, _env_int("TELEGRAM_HISTORY_LIMIT", 40, minimum=1)
)
TELEGRAM_SEND_MAX_CYCLES = min(
    10, _env_int("TELEGRAM_SEND_MAX_CYCLES", 1, minimum=1)
)
TELEGRAM_POLL_TIMEOUT_SECONDS = _env_int(
    "TELEGRAM_POLL_TIMEOUT_SECONDS", 25, minimum=5
)
# Safety cap on prospect evaluations for one Telegram hunt (any location).
TELEGRAM_HUNT_MAX_CANDIDATES = _env_int(
    "TELEGRAM_HUNT_MAX_CANDIDATES", 120, minimum=1
)
TELEGRAM_ALLOWED_UPDATES: tuple[str, ...] = ("message",)


# ---------------------------------------------------------------------------
# Phase 4: 24/7 Auto-Pilot, IMAP reply watcher, 3-day follow-ups, health port
# ---------------------------------------------------------------------------

# Master switch for the background Auto-Pilot scheduler in jarvis_bot.py.
# Can also be toggled at runtime from Telegram with /autopilot on|off.
AUTO_PILOT = _env_bool("AUTO_PILOT", True)
AUTO_PILOT_TICK_SECONDS = _env_int("AUTO_PILOT_TICK_SECONDS", 30, minimum=5)

# One-shot / batch mode for scheduled runners (GitHub Actions cron, Cloud
# Scheduler, ...): process pending Telegram updates once, run one bounded
# Auto-Pilot batch, then exit 0. Enabled by the --once CLI flag or RUN_ONCE.
# RUN_ONCE_MAX_SECONDS is the soft time budget for the batch (default 420s =
# 7 minutes, capped at 600s to stay well inside a 15-minute cron interval).
RUN_ONCE = _env_bool("RUN_ONCE", False)
RUN_ONCE_MAX_SECONDS = min(
    600, _env_int("RUN_ONCE_MAX_SECONDS", 420, minimum=30)
)

# Off-hours auto-hunting: run when fewer than this many 'new' leads wait,
# at most AUTO_PILOT_HUNTS_PER_DAY times and spaced by the interval.
AUTO_PILOT_HUNT_THRESHOLD = _env_int("AUTO_PILOT_HUNT_THRESHOLD", 20, minimum=0)
AUTO_PILOT_HUNTS_PER_DAY = _env_int("AUTO_PILOT_HUNTS_PER_DAY", 2, minimum=0)
AUTO_PILOT_HUNT_INTERVAL_SECONDS = _env_int(
    "AUTO_PILOT_HUNT_INTERVAL_SECONDS", 10800, minimum=60
)
AUTO_PILOT_HUNT_LIMIT = _env_int("AUTO_PILOT_HUNT_LIMIT", 10, minimum=1)

# Daily Telegram digest + automatic jarvis_leads.db backup (US Eastern time).
AUTO_PILOT_DIGEST_TIME = _env_time("AUTO_PILOT_DIGEST_TIME", time(17, 15))

# IMAP inbox watcher: check every account for genuine lead replies.
IMAP_REPLY_CHECK_INTERVAL_SECONDS = _env_int(
    "IMAP_REPLY_CHECK_INTERVAL_SECONDS", 720, minimum=60
)
IMAP_REPLY_SCAN_DAYS = _env_int("IMAP_REPLY_SCAN_DAYS", 7, minimum=1)
IMAP_REPLY_MAX_MESSAGES = _env_int("IMAP_REPLY_MAX_MESSAGES", 100, minimum=1)
# Live inbox check immediately before each follow-up (skips the follow-up if
# the lead replied after the periodic watcher scan, or if IMAP is unreachable).
PRECHECK_INBOX_BEFORE_FOLLOWUP = _env_bool("PRECHECK_INBOX_BEFORE_FOLLOWUP", True)

# 3-stage strategic follow-up sequence. Every lead can receive up to
# FOLLOWUP_MAX_COUNT (3) threaded follow-ups from the exact same Gmail account
# that sent the cold email:
#   Stage 1: after FOLLOWUP_DELAY_BUSINESS_DAYS  (3) Mon-Fri business days
#   Stage 2: after FOLLOWUP_STAGE2_DELAY_BUSINESS_DAYS (4) business days after Stage 1
#   Stage 3: after FOLLOWUP_STAGE3_DELAY_BUSINESS_DAYS (5) business days after Stage 2
FOLLOWUP_MAX_COUNT = 3
FOLLOWUP_DELAY_BUSINESS_DAYS = _env_int("FOLLOWUP_DELAY_BUSINESS_DAYS", 3, minimum=1)
FOLLOWUP_STAGE2_DELAY_BUSINESS_DAYS = _env_int(
    "FOLLOWUP_STAGE2_DELAY_BUSINESS_DAYS", 4, minimum=1
)
FOLLOWUP_STAGE3_DELAY_BUSINESS_DAYS = _env_int(
    "FOLLOWUP_STAGE3_DELAY_BUSINESS_DAYS", 5, minimum=1
)
FOLLOWUP_MAX_PER_DAY = _env_int("FOLLOWUP_MAX_PER_DAY", 10, minimum=0)
FOLLOWUP_ACCOUNT_DAILY_LIMIT = _env_int(
    "FOLLOWUP_ACCOUNT_DAILY_LIMIT", 10, minimum=0
)
# Max follow-ups a manual /followup (or voice) job may send in one run, and the
# random inter-follow-up pacing uses MIN/MAX_SEND_DELAY_SECONDS (7-18 min).
TELEGRAM_FOLLOWUP_MAX_PER_RUN = min(
    10, _env_int("TELEGRAM_FOLLOWUP_MAX_PER_RUN", 5, minimum=1)
)

# /restore: Telegram bot API file downloads are capped at 20 MB, and a pending
# /restore waits this many seconds for the owner to send the .db document.
RESTORE_MAX_BYTES = _env_int("RESTORE_MAX_BYTES", 20 * 1024 * 1024, minimum=1024)
RESTORE_PENDING_SECONDS = _env_int("RESTORE_PENDING_SECONDS", 600, minimum=10)

# Health / keep-alive HTTP server (Flask, runs in a daemon thread).
# On Render.com the platform sets PORT (and RENDER=true) and expects the app to
# listen publicly on 0.0.0.0:$PORT.  The root path "/" is an unauthenticated
# liveness page ("Jarvis is alive") suitable for UptimeRobot / Render checks.
# Detailed status lives on every other path ("/health", ...) and requires
# HEALTH_AUTH_TOKEN when bound on a non-loopback address outside Render.
ON_RENDER = bool(
    _env("RENDER") or _env("RENDER_SERVICE_ID") or _env("RENDER_EXTERNAL_URL")
)
_default_health_host = "0.0.0.0" if ON_RENDER else "127.0.0.1"
HEALTH_HOST = (
    os.environ.get("HEALTH_HOST", _default_health_host).strip()
    or _default_health_host
)
# Render injects PORT dynamically; fall back to HEALTH_PORT then 8080 locally.
HEALTH_PORT = _env_int("PORT", _env_int("HEALTH_PORT", 8080, minimum=1), minimum=1)
HEALTH_AUTH_TOKEN = os.environ.get("HEALTH_AUTH_TOKEN", "").strip()
# Seconds without an Auto-Pilot tick heartbeat before /health reports 503.
HEALTH_MAX_HEARTBEAT_AGE = _env_int("HEALTH_MAX_HEARTBEAT_AGE", 180, minimum=30)


def require_telegram_config() -> tuple[str, int]:
    """Return (bot_token, allowed_user_id) or raise a helpful error."""
    if not TELEGRAM_BOT_TOKEN:
        raise RuntimeError(
            "TELEGRAM_BOT_TOKEN is not set. Create a bot with @BotFather and "
            "put its token in .env."
        )
    if ALLOWED_TELEGRAM_USER_ID <= 0:
        raise RuntimeError(
            "ALLOWED_TELEGRAM_USER_ID must be your numeric Telegram user ID "
            "(message @userinfobot to get it). The bot refuses to start without it."
        )
    return TELEGRAM_BOT_TOKEN, ALLOWED_TELEGRAM_USER_ID


# ---------------------------------------------------------------------------
# Logging / startup validation
# ---------------------------------------------------------------------------

LOG_LEVEL = _env("LOG_LEVEL", "INFO").upper()

LEAD_STATUS_DISCOVERED = "discovered"
LEAD_STATUS_NEW = "new"
LEAD_STATUS_SENT = "sent"
LEAD_STATUS_REPLIED = "replied"
LEAD_STATUS_BOUNCED = "bounced"
LEAD_STATUS_FAILED = "failed"
LEAD_STATUS_UNSUBSCRIBED = "unsubscribed"
LEAD_STATUSES = frozenset(
    {
        LEAD_STATUS_DISCOVERED,
        LEAD_STATUS_NEW,
        LEAD_STATUS_SENT,
        LEAD_STATUS_REPLIED,
        LEAD_STATUS_BOUNCED,
        LEAD_STATUS_FAILED,
        LEAD_STATUS_UNSUBSCRIBED,
    }
)

# Meta ad verification is an explicit, evidence-backed state. Unverified or
# ad-free companies are still valid discovery prospects.
META_ADS_VERIFIED_ACTIVE = "VERIFIED_ACTIVE"
META_ADS_NOT_VERIFIED = "NOT_VERIFIED"
META_ADS_NO_ACTIVE_ADS_FOUND = "NO_ACTIVE_ADS_FOUND"
META_ADS_STATUSES = frozenset(
    {
        META_ADS_VERIFIED_ACTIVE,
        META_ADS_NOT_VERIFIED,
        META_ADS_NO_ACTIVE_ADS_FOUND,
    }
)


def followup_delay_business_days(stage: int) -> int:
    """Business days to wait before sending follow-up ``stage`` (1, 2 or 3)."""
    try:
        stage_number = int(stage)
    except (TypeError, ValueError):
        stage_number = 1
    if stage_number >= 3:
        return FOLLOWUP_STAGE3_DELAY_BUSINESS_DAYS
    if stage_number == 2:
        return FOLLOWUP_STAGE2_DELAY_BUSINESS_DAYS
    return FOLLOWUP_DELAY_BUSINESS_DAYS


def validate_config() -> list[str]:
    """
    Return a list of human-readable warnings about the current configuration.

    This is intentionally non-fatal: the app can start and the AI brain will
    use its deterministic fallback if credentials are missing.
    """
    warnings: list[str] = []
    if not ACCOUNTS:
        warnings.append(
            "ACCOUNTS is empty; no email can be sent. Set it in .env."
        )
    if not LLM_API_KEY:
        warnings.append(
            "LLM_API_KEY is empty; brain.py will use deterministic fallback plans."
        )
    elif LLM_PROVIDER == "gemini" and not LLM_API_KEY.startswith(("AIza", "AQ.")):
        warnings.append(
            "LLM_API_KEY does not look like a Gemini key (AIza... or AQ....); "
            "Gemini requests may be rejected."
        )
    elif LLM_PROVIDER == "groq" and not LLM_API_KEY.startswith("gsk_"):
        warnings.append(
            "LLM_API_KEY does not look like a Groq key (gsk_...); Groq requests "
            "may be rejected."
        )
    voice_key = groq_api_key()
    if not voice_key:
        warnings.append(
            "GROQ_API_KEY is empty; Telegram voice transcription needs a Groq "
            "API key (gsk_...)."
        )
    elif not voice_key.startswith("gsk_"):
        warnings.append(
            "GROQ_API_KEY (or the LLM_API_KEY fallback) does not look like a "
            "Groq key (gsk_...); Telegram voice transcription will be rejected "
            "until it is."
        )
    if not PHYSICAL_ADDRESS:
        warnings.append(
            "PHYSICAL_ADDRESS is empty; cold emails will not include a physical "
            "address, which is required by CAN-SPAM."
        )
    if MIN_SEND_DELAY_SECONDS < 420:
        warnings.append(
            "MIN_SEND_DELAY_SECONDS is below the recommended 420s; this is risky "
            "for Gmail deliverability."
        )
    if ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS < 420:
        warnings.append(
            "ACCOUNT_NORMAL_MIN_INTERVAL_SECONDS is below the recommended 420s; "
            "this is risky for Gmail deliverability."
        )
    if not TELEGRAM_BOT_TOKEN:
        warnings.append(
            "TELEGRAM_BOT_TOKEN is empty; jarvis_bot.py cannot start until it is set."
        )
    if ALLOWED_TELEGRAM_USER_ID <= 0:
        warnings.append(
            "ALLOWED_TELEGRAM_USER_ID is missing or invalid; jarvis_bot.py will "
            "reject every user (it only accepts a positive numeric user ID)."
        )
    return warnings
