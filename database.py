"""
SQLite persistence for Jarvis Phase 1 + Phase 2.

Tables managed here:

``leads``
    One row per prospect. ``status`` starts as ``new`` and is atomically moved
    to ``sent`` only when an email is successfully handed to Gmail. The unique
    email constraint plus the status guard prevents duplicate outreach, while
    ``add_lead`` also rejects duplicate company names / company domains.

``accounts_stats``
    One row per Gmail identity. It stores daily counters, cumulative reputation
    signals (bounces/spam), and the AI's daily plan. The plan itself lives in
    ``daily_ai_limit`` + a small JSON blob in ``ai_notes`` so the schema stays
    exactly as specified for Phase 1.

``lead_context``
    Optional Phase 2 research notes (Meta ads, BBB rating/principal, website
    evidence, verification details) keyed by lead id. Keeping this in a side
    table preserves the original ``leads`` schema and keeps the sender query
    unchanged.

``chat_history``
    Persistent Telegram conversation memory (``user`` / ``assistant`` messages
    with language and timestamp), so Jarvis remembers the last 40 messages even
    after the bot restarts.

The module uses a short-lived connection per operation. That is intentionally
simple and thread-safe for a single-process 24/7 worker on a small server.
"""

from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import tempfile
import threading
import time
import unicodedata
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional, Union
from urllib.parse import urlsplit

import config

log = logging.getLogger(__name__)

DB_PATH = config.DB_PATH
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_INITIALIZED_PATHS: set[str] = set()

_LEADS_TABLE_COLUMNS = """
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    company_name  TEXT NOT NULL,
    owner_name    TEXT,
    email         TEXT UNIQUE,
    phone         TEXT,
    website       TEXT,
    source        TEXT,
    status        TEXT NOT NULL DEFAULT 'new',
    sent_at       TEXT,
    account_used  TEXT,
    subject       TEXT,
    message_id    TEXT,
    replied_at    TEXT,
    followup_count INTEGER NOT NULL DEFAULT 0,
    last_contacted_at TEXT,
    last_followup_at  TEXT,
    last_followup_message_id TEXT,
    bounced_at    TEXT,
    unsubscribed_at TEXT,
    company_key   TEXT,
    domain_key    TEXT,
    city          TEXT,
    state         TEXT,
    source_url    TEXT,
    business_category TEXT,
    meta_ads_status TEXT NOT NULL DEFAULT 'NOT_VERIFIED',
    discovered_at TEXT
"""
_LEADS_INDEX_SQL: tuple[str, ...] = (
    "CREATE INDEX IF NOT EXISTS idx_leads_status_id ON leads (status, id)",
    "CREATE INDEX IF NOT EXISTS idx_leads_message_id ON leads (message_id)",
    "CREATE INDEX IF NOT EXISTS idx_leads_company_key ON leads (company_key)",
    "CREATE INDEX IF NOT EXISTS idx_leads_domain_key ON leads (domain_key)",
    "CREATE INDEX IF NOT EXISTS idx_leads_status_contact "
    "ON leads (status, last_contacted_at)",
    "CREATE INDEX IF NOT EXISTS idx_leads_meta_ads_status "
    "ON leads (meta_ads_status)",
)

_SCHEMA = ("""
CREATE TABLE IF NOT EXISTS leads (
__LEADS_TABLE_COLUMNS__
);

CREATE INDEX IF NOT EXISTS idx_leads_status_id
    ON leads (status, id);
""".replace("__LEADS_TABLE_COLUMNS__", _LEADS_TABLE_COLUMNS) + """

CREATE TABLE IF NOT EXISTS accounts_stats (
    email           TEXT PRIMARY KEY,
    start_date      TEXT NOT NULL,
    sent_today      INTEGER NOT NULL DEFAULT 0,
    warmups_today   INTEGER NOT NULL DEFAULT 0,
    bounces_count   INTEGER NOT NULL DEFAULT 0,
    spam_detected   INTEGER NOT NULL DEFAULT 0,
    last_sent_at    TEXT,
    daily_ai_limit  INTEGER NOT NULL DEFAULT 0,
    ai_notes        TEXT,
    replies         INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS lead_context (
    lead_id               INTEGER PRIMARY KEY,
    source                TEXT,
    website               TEXT,
    bbb_url               TEXT,
    bbb_rating            TEXT,
    bbb_accredited        INTEGER NOT NULL DEFAULT 0,
    bbb_listed            INTEGER NOT NULL DEFAULT 0,
    years_in_business     INTEGER,
    principal_name        TEXT,
    principal_title       TEXT,
    phone                 TEXT,
    address               TEXT,
    meta_page_name        TEXT,
    meta_page_url         TEXT,
    meta_ads_json         TEXT,
    website_emails_json   TEXT,
    email_candidates_json TEXT,
    verification_json     TEXT,
    website_text          TEXT,
    created_at            TEXT NOT NULL,
    FOREIGN KEY (lead_id) REFERENCES leads (id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS chat_history (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    role        TEXT NOT NULL,
    content     TEXT NOT NULL,
    language    TEXT,
    created_at  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_chat_history_created
    ON chat_history (created_at);

CREATE TABLE IF NOT EXISTS lead_replies (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    lead_id       INTEGER NOT NULL,
    account_email TEXT NOT NULL,
    message_id    TEXT,
    from_email    TEXT,
    subject       TEXT,
    body          TEXT,
    received_at   TEXT NOT NULL,
    UNIQUE (account_email, message_id),
    FOREIGN KEY (lead_id) REFERENCES leads (id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_lead_replies_received
    ON lead_replies (received_at);

CREATE INDEX IF NOT EXISTS idx_lead_replies_lead
    ON lead_replies (lead_id);

CREATE TABLE IF NOT EXISTS autopilot_daily (
    date           TEXT PRIMARY KEY,
    hunts_started  INTEGER NOT NULL DEFAULT 0,
    digest_sent_at TEXT,
    backup_sent_at TEXT,
    last_hunt_at   TEXT,
    updated_at     TEXT
);

-- Durable per-(lead, stage) send ledger.  A stage can only ever leave the
-- 'claimed' state once (claimed -> sending -> accepted); ambiguous SMTP or DB
-- outcomes block the stage forever instead of blindly retrying and duplicating.
CREATE TABLE IF NOT EXISTS send_jobs (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    lead_id          INTEGER NOT NULL,
    stage            INTEGER NOT NULL DEFAULT 0,
    account_email    TEXT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'claimed',
    claim_token      TEXT,
    worker_id        TEXT,
    message_id       TEXT,
    subject          TEXT,
    attempt          INTEGER NOT NULL DEFAULT 1,
    last_error       TEXT,
    lease_expires_at REAL,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    accepted_at      TEXT,
    reconciled_at    TEXT,
    UNIQUE (lead_id, stage),
    FOREIGN KEY (lead_id) REFERENCES leads (id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_send_jobs_status
    ON send_jobs (status, lease_expires_at);

CREATE INDEX IF NOT EXISTS idx_send_jobs_account
    ON send_jobs (account_email, status, created_at);

-- Durable per-account scheduling state.  Each configured Gmail account has
-- its own last accepted send, next eligible timestamp, cooldown and at most
-- one active slot reservation.  A reservation is bound to the same token as
-- its send_jobs row (cold/follow-up) or to a standalone warm-up token; lease
-- expiry + reconciliation prevent a crashed worker from blocking an account
-- forever, while SMTP ambiguity is recorded on send_jobs and never retried.
CREATE TABLE IF NOT EXISTS account_schedule (
    account_email          TEXT PRIMARY KEY,
    last_accepted_at       REAL NOT NULL DEFAULT 0,
    last_accepted_iso      TEXT,
    last_accepted_kind     TEXT,
    last_attempt_at        REAL NOT NULL DEFAULT 0,
    last_attempt_iso       TEXT,
    last_attempt_kind      TEXT,
    next_eligible_at       REAL NOT NULL DEFAULT 0,
    cooldown_until         REAL NOT NULL DEFAULT 0,
    cooldown_reason        TEXT,
    reservation_token      TEXT,
    reservation_kind       TEXT,
    reservation_worker_id  TEXT,
    reservation_lead_id    INTEGER,
    reservation_stage      INTEGER,
    reservation_message_id TEXT,
    reservation_created_at REAL,
    reservation_expires_at REAL,
    paused                 INTEGER NOT NULL DEFAULT 0,
    paused_at              TEXT,
    updated_at             TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_account_schedule_next
    ON account_schedule (next_eligible_at, cooldown_until);

CREATE TABLE IF NOT EXISTS suppressions (
    email      TEXT PRIMARY KEY,
    reason     TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS settings (
    key        TEXT PRIMARY KEY,
    value      TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_claims (
    task_key   TEXT PRIMARY KEY,
    owner      TEXT NOT NULL,
    expires_at REAL NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS imap_state (
    account_email TEXT NOT NULL,
    mailbox       TEXT NOT NULL DEFAULT 'INBOX',
    uidvalidity   TEXT,
    last_uid      INTEGER NOT NULL DEFAULT 0,
    updated_at    TEXT NOT NULL,
    PRIMARY KEY (account_email, mailbox)
);

CREATE TABLE IF NOT EXISTS imap_processed (
    account_email TEXT NOT NULL,
    mailbox       TEXT NOT NULL DEFAULT 'INBOX',
    uidvalidity   TEXT NOT NULL DEFAULT '',
    uid           INTEGER NOT NULL,
    message_id    TEXT,
    outcome       TEXT,
    processed_at  TEXT NOT NULL,
    PRIMARY KEY (account_email, mailbox, uidvalidity, uid)
);

-- Diagnostic / human-review evidence for reply classification and bounce
-- correlation.  Rows here are never auto-deleted: ambiguous mail and
-- unmatched/insufficient DSNs stay inspectable even when the UID marker is
-- not written (so the message is safely retried on the next scan).
CREATE TABLE IF NOT EXISTS imap_evidence (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    account_email TEXT NOT NULL,
    mailbox       TEXT NOT NULL DEFAULT 'INBOX',
    uidvalidity   TEXT NOT NULL DEFAULT '',
    uid           INTEGER NOT NULL,
    kind          TEXT NOT NULL,
    state         TEXT NOT NULL,
    reason        TEXT,
    message_id    TEXT,
    detail        TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    UNIQUE (account_email, mailbox, uidvalidity, uid, kind)
);
""")

_FREE_EMAIL_DOMAINS = frozenset(
    {
        "gmail.com", "googlemail.com", "yahoo.com", "ymail.com", "hotmail.com",
        "outlook.com", "live.com", "msn.com", "aol.com", "icloud.com",
        "me.com", "mac.com", "protonmail.com", "proton.me", "pm.me",
        "comcast.net", "verizon.net", "att.net", "sbcglobal.net",
        "bellsouth.net", "cox.net", "charter.net", "earthlink.net",
    }
)
_NON_COMPANY_HOSTS = frozenset(
    {
        "facebook.com", "fb.com", "instagram.com", "threads.net", "tiktok.com",
        "x.com", "twitter.com", "linkedin.com", "youtube.com", "youtu.be",
        "google.com", "play.google.com", "maps.google.com", "goo.gl",
        "apple.com", "apps.apple.com", "yelp.com", "bbb.org", "linktr.ee",
        "linkin.bio", "wa.me", "whatsapp.com", "pinterest.com", "nextdoor.com",
    }
)
_LEGAL_SUFFIXES = frozenset(
    {
        "llc", "llp", "lp", "pllc", "inc", "incorporated", "corp",
        "corporation", "co", "company", "ltd", "limited", "pc", "pa", "plc",
    }
)


# ---------------------------------------------------------------------------
# Connection helpers
# ---------------------------------------------------------------------------


@contextmanager
def get_connection() -> Iterator[sqlite3.Connection]:
    """Yield a committed/rolled-back SQLite connection, always closing it."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _migrate_leads_to_nullable_email(conn: sqlite3.Connection) -> bool:
    """Rebuild a legacy ``leads`` table whose ``email`` is NOT NULL.

    Discovery-only prospects legitimately have no email yet. SQLite cannot drop
    a NOT NULL constraint with ALTER TABLE, so the table is rebuilt inside the
    surrounding transaction with every existing column/id/data preserved.
    Foreign keys are temporarily disabled (they are off by default here) so
    dropping the old table can never cascade-delete ``lead_context`` or
    ``lead_replies`` rows; the rename keeps the referenced table name ``leads``.
    """
    info = conn.execute("PRAGMA table_info(leads)").fetchall()
    if not info:
        return False
    email_column = next((row for row in info if row["name"] == "email"), None)
    if email_column is None or not int(email_column["notnull"] or 0):
        return False

    old_columns = [str(row["name"]) for row in info]
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("DROP TABLE IF EXISTS leads__nullable_migration")
    conn.execute(
        f"CREATE TABLE leads__nullable_migration ({_LEADS_TABLE_COLUMNS})"
    )
    new_columns = [
        str(row["name"])
        for row in conn.execute(
            "PRAGMA table_info(leads__nullable_migration)"
        ).fetchall()
    ]
    common = [column for column in old_columns if column in set(new_columns)]
    quoted = ", ".join(f'"{column}"' for column in common)
    conn.execute(
        f"INSERT INTO leads__nullable_migration ({quoted}) "
        f"SELECT {quoted} FROM leads"
    )
    conn.execute("DROP TABLE leads")
    conn.execute("ALTER TABLE leads__nullable_migration RENAME TO leads")
    for statement in _LEADS_INDEX_SQL:
        conn.execute(statement)
    log.info(
        "Migrated leads table: email is now optional (%s column(s) preserved)",
        len(common),
    )
    return True


def init_db() -> None:
    """Create the database, tables, and indexes if they do not exist.

    Safe to call repeatedly: within one process the schema setup is skipped
    after the first successful run for the same path (unless the file vanished).
    """
    path_key = str(DB_PATH)
    if path_key in _INITIALIZED_PATHS and DB_PATH.exists():
        return

    with get_connection() as conn:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(_SCHEMA)
        _migrate_leads_to_nullable_email(conn)
        # Lightweight migration for databases created before bbb_listed existed.
        columns = {
            row[1] for row in conn.execute("PRAGMA table_info(lead_context)").fetchall()
        }
        if "bbb_listed" not in columns:
            conn.execute(
                "ALTER TABLE lead_context "
                "ADD COLUMN bbb_listed INTEGER NOT NULL DEFAULT 0"
            )
            conn.execute(
                "UPDATE lead_context SET bbb_listed = 1 "
                "WHERE bbb_url IS NOT NULL AND bbb_url <> ''"
            )
        if "website_text" not in columns:
            conn.execute("ALTER TABLE lead_context ADD COLUMN website_text TEXT")

        # Phase 4 migrations: reply tracking, follow-up bumps, and reply stats.
        lead_columns = {
            row[1] for row in conn.execute("PRAGMA table_info(leads)").fetchall()
        }
        for column, ddl in (
            ("subject", "TEXT"),
            ("message_id", "TEXT"),
            ("replied_at", "TEXT"),
            ("followup_count", "INTEGER NOT NULL DEFAULT 0"),
            ("last_contacted_at", "TEXT"),
            ("last_followup_at", "TEXT"),
            ("last_followup_message_id", "TEXT"),
            ("bounced_at", "TEXT"),
            ("unsubscribed_at", "TEXT"),
            ("city", "TEXT"),
            ("state", "TEXT"),
            ("source_url", "TEXT"),
            ("business_category", "TEXT"),
            (
                "meta_ads_status",
                "TEXT NOT NULL DEFAULT 'NOT_VERIFIED'",
            ),
            ("discovered_at", "TEXT"),
            # Bounce remediation (F11): soft/delayed DSN bookkeeping.
            ("soft_bounce_count", "INTEGER NOT NULL DEFAULT 0"),
            ("delivery_hold_until", "TEXT"),
            ("last_bounce_type", "TEXT"),
        ):
            if column not in lead_columns:
                conn.execute(f"ALTER TABLE leads ADD COLUMN {column} {ddl}")
        schedule_columns = {
            row[1]
            for row in conn.execute("PRAGMA table_info(account_schedule)").fetchall()
        }
        if schedule_columns:
            if "paused" not in schedule_columns:
                conn.execute(
                    "ALTER TABLE account_schedule "
                    "ADD COLUMN paused INTEGER NOT NULL DEFAULT 0"
                )
            if "paused_at" not in schedule_columns:
                conn.execute(
                    "ALTER TABLE account_schedule ADD COLUMN paused_at TEXT"
                )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_leads_bounced_at ON leads (bounced_at)"
        )
        conn.execute(
            "UPDATE leads SET email = NULL "
            "WHERE email IS NOT NULL AND TRIM(email) = ''"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_leads_message_id ON leads (message_id)"
        )
        if "sent_at" in lead_columns:
            conn.execute(
                "UPDATE leads SET last_contacted_at = sent_at "
                "WHERE last_contacted_at IS NULL AND sent_at IS NOT NULL"
            )
        account_columns = {
            row[1]
            for row in conn.execute("PRAGMA table_info(accounts_stats)").fetchall()
        }
        if "replies" not in account_columns:
            conn.execute(
                "ALTER TABLE accounts_stats "
                "ADD COLUMN replies INTEGER NOT NULL DEFAULT 0"
            )

        # Indexed dedupe keys: O(1) lookups instead of an O(N^2) full scan.
        for column, ddl in (("company_key", "TEXT"), ("domain_key", "TEXT")):
            if column not in lead_columns:
                conn.execute(f"ALTER TABLE leads ADD COLUMN {column} {ddl}")
        rows = conn.execute(
            """
            SELECT id, company_name, website, email FROM leads
            WHERE company_key IS NULL OR domain_key IS NULL
            """
        ).fetchall()
        for row in rows:
            company_key = normalize_company_name(row["company_name"])
            domain_key = extract_domain(row["website"]) or extract_domain(row["email"])
            conn.execute(
                "UPDATE leads SET company_key = ?, domain_key = ? WHERE id = ?",
                (company_key, domain_key, int(row["id"])),
            )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_leads_company_key ON leads (company_key)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_leads_domain_key ON leads (domain_key)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_leads_status_contact "
            "ON leads (status, last_contacted_at)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_leads_meta_ads_status "
            "ON leads (meta_ads_status)"
        )
    _INITIALIZED_PATHS.add(path_key)
    log.info("Database ready at %s", DB_PATH)


def _now_iso(when: datetime | None = None) -> str:
    """Eastern timestamp with offset, e.g. 2026-12-20T09:15:00-05:00."""
    return config.as_eastern(when).isoformat(timespec="seconds")


def _today_iso() -> str:
    return config.eastern_now().date().isoformat()


def _clean_email(email: str) -> str:
    return (email or "").strip().lower()


def _ensure_account_row(
    conn: sqlite3.Connection, email: str, start_date: str | None = None
) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO accounts_stats (email, start_date)
        VALUES (?, ?)
        """,
        (_clean_email(email), start_date or _today_iso()),
    )


def _row_to_dict(row: sqlite3.Row | None) -> Optional[dict[str, Any]]:
    return dict(row) if row is not None else None


# ---------------------------------------------------------------------------
# Lead deduplication helpers (company, email, company domain)
# ---------------------------------------------------------------------------


def normalize_company_name(name: str | None) -> str:
    """
    Normalize a business name for duplicate detection.

    Removes punctuation, parenthetical notes, legal suffixes, a leading "The",
    and treats ``&`` as ``and`` so "Smith Heating & Cooling, LLC" and
    "Smith Heating and Cooling" compare equal.
    """
    raw = unicodedata.normalize("NFKD", str(name or ""))
    raw = raw.encode("ascii", "ignore").decode("ascii").casefold()
    raw = re.sub(r"\([^)]*\)", " ", raw)
    raw = raw.replace("&", " and ")
    raw = re.sub(r"[^a-z0-9]+", " ", raw)
    tokens = [token for token in raw.split() if token not in _LEGAL_SUFFIXES]
    if len(tokens) > 1 and tokens[0] == "the":
        tokens = tokens[1:]
    return " ".join(tokens)


def extract_domain(value: str | None) -> str:
    """
    Return a lowercase hostname (without ``www.``) from a URL or email address.

    Returns ``""`` for empty values. Social networks and free inbox providers
    are excluded because they do not identify a company's own domain.
    """
    raw = str(value or "").strip()
    if not raw:
        return ""

    if "@" in raw and "://" not in raw and "/" not in raw.split("@", 1)[0]:
        # Email address: only the domain part can identify the company.  The
        # old if/elif skipped adding the '//' scheme after stripping the local
        # part, so every email address returned "".
        raw = "//" + raw.rsplit("@", 1)[-1]
    elif "://" not in raw:
        raw = f"//{raw}"

    try:
        host = (urlsplit(raw).hostname or "").strip().lower().rstrip(".")
    except ValueError:
        return ""

    if host.startswith("www."):
        host = host[4:]
    if not host or "." not in host:
        return ""
    if host in _FREE_EMAIL_DOMAINS or host in _NON_COMPANY_HOSTS:
        return ""
    for blocked in _NON_COMPANY_HOSTS:
        if host.endswith(f".{blocked}"):
            return ""
    return host


def _find_duplicate_lead(
    conn: sqlite3.Connection,
    company_name: str,
    email: str,
    website: str | None = None,
) -> Optional[int]:
    """Return an existing lead id matching email, company name, or domain.

    Uses the indexed canonical columns (``email`` is stored lowercased;
    ``company_key`` / ``domain_key`` are maintained on every insert/migration)
    so duplicate detection is O(log N) instead of a full-table Python scan.
    """
    clean_email = _clean_email(email)
    row = conn.execute(
        "SELECT id FROM leads WHERE email = ? LIMIT 1", (clean_email,)
    ).fetchone()
    if row is not None:
        return int(row["id"])

    company_key = normalize_company_name(company_name)
    domain = extract_domain(website) or extract_domain(clean_email)

    if company_key:
        row = conn.execute(
            "SELECT id FROM leads WHERE company_key = ? LIMIT 1", (company_key,)
        ).fetchone()
        if row is not None:
            return int(row["id"])
    if domain:
        row = conn.execute(
            "SELECT id FROM leads WHERE domain_key = ? LIMIT 1", (domain,)
        ).fetchone()
        if row is not None:
            return int(row["id"])
    return None


def find_duplicate_lead(
    company_name: str = "",
    email: str = "",
    website: str | None = None,
) -> Optional[int]:
    """Public lookup used by the scraper before expensive verification."""
    with get_connection() as conn:
        return _find_duplicate_lead(conn, company_name, email, website)


def lead_exists(
    company_name: str = "",
    email: str = "",
    website: str | None = None,
) -> bool:
    """True if this email, company name, or company domain is already stored."""
    return find_duplicate_lead(company_name, email, website) is not None


# ---------------------------------------------------------------------------
# Leads
# ---------------------------------------------------------------------------


_US_STATE_CODES = frozenset(config.US_STATE_CODES.values())


def _clean_optional(value: Any) -> str | None:
    text = str(value or "").strip()
    return text or None


def _normalize_state_code(value: Any) -> str | None:
    code = str(value or "").strip().upper()
    return code if code in _US_STATE_CODES else None


def _normalize_meta_ads_status(value: Any) -> str:
    status = str(value or "").strip().upper()
    if status in config.META_ADS_STATUSES:
        return status
    return config.META_ADS_NOT_VERIFIED


def _normalize_lead_status(value: Any, email: str) -> str:
    """Default legacy email leads to ``new`` and email-less ones to ``discovered``."""
    status = str(value or "").strip().lower()
    if not status:
        status = config.LEAD_STATUS_NEW if email else config.LEAD_STATUS_DISCOVERED
    if status not in config.LEAD_STATUSES:
        raise ValueError(f"Invalid lead status: {status!r}")
    # A lead without an email can never be sent, so never let it enter the
    # ready-to-send queue or inflate the Auto-Pilot 'new leads' threshold.
    if status == config.LEAD_STATUS_NEW and not email:
        status = config.LEAD_STATUS_DISCOVERED
    return status


def add_lead(
    company_name: str,
    email: str | None = "",
    owner_name: str | None = None,
    phone: str | None = None,
    website: str | None = None,
    source: str | None = None,
    *,
    city: str | None = None,
    state: str | None = None,
    source_url: str | None = None,
    business_category: str | None = None,
    meta_ads_status: str | None = None,
    status: str | None = None,
    discovered_at: str | None = None,
) -> Optional[int]:
    """
    Insert a lead and return its id, or ``None`` if it already exists/invalid.

    ``email`` is optional. Leads with an email default to status ``new`` (the
    legacy behaviour); email-less leads default to ``discovered`` and are never
    picked up by the sender. Duplicate protection covers the exact email, the
    normalized company name, and the company's website/email domain.
    """
    company_name = (company_name or "").strip()
    email = _clean_email(email or "")
    website = _clean_optional(website)
    lead_status = _normalize_lead_status(status, email)

    if not company_name:
        log.warning("Skipping lead with empty company name (email=%r)", email)
        return None
    if email and not _EMAIL_RE.match(email):
        log.warning("Skipping lead with invalid email: %r", email)
        return None
    if email and is_suppressed(email):
        # F12: a bounced/unsubscribed/manually suppressed address must never
        # enter the pipeline again.
        log.info("Skipping lead with suppressed address: %r", email)
        return None
    if lead_status == config.LEAD_STATUS_DISCOVERED and not discovered_at:
        discovered_at = _now_iso()

    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        duplicate_id = _find_duplicate_lead(conn, company_name, email, website)
        if duplicate_id is not None:
            log.debug(
                "Lead already exists (id=%s): company=%r email=%s website=%r",
                duplicate_id,
                company_name,
                email,
                website,
            )
            return None

        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO leads
                (company_name, owner_name, email, phone, website, source,
                 status, company_key, domain_key, city, state, source_url,
                 business_category, meta_ads_status, discovered_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                company_name,
                _clean_optional(owner_name),
                email or None,
                _clean_optional(phone),
                website,
                _clean_optional(source),
                lead_status,
                normalize_company_name(company_name),
                extract_domain(website) or extract_domain(email),
                _clean_optional(city),
                _normalize_state_code(state),
                _clean_optional(source_url),
                _clean_optional(business_category),
                _normalize_meta_ads_status(meta_ads_status),
                discovered_at,
            ),
        )
        if cursor.rowcount == 0:
            log.debug("Lead already exists: %s", email or company_name)
            return None
        return int(cursor.lastrowid)


def bulk_add_leads(leads: Iterable[dict[str, Any]]) -> int:
    """
    Insert many lead dictionaries in one transaction.

    Expected key: ``company_name``. Optional keys include ``email``,
    ``owner_name``, ``phone``, ``website``, ``source``, ``city``, ``state``,
    ``source_url``, ``business_category``, ``meta_ads_status`` and ``status``.
    Email-less rows become ``discovered`` leads. The same strict
    company/domain/email deduplication as ``add_lead`` applies.
    """
    inserted = 0
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for lead in leads:
            if not isinstance(lead, dict):
                log.warning("Skipping invalid bulk lead: %r", lead)
                continue
            company_name = str(lead.get("company_name") or "").strip()
            email = _clean_email(str(lead.get("email") or ""))
            website = _clean_optional(lead.get("website"))
            if not company_name or (email and not _EMAIL_RE.match(email)):
                log.warning("Skipping invalid bulk lead: %r", lead)
                continue
            try:
                lead_status = _normalize_lead_status(lead.get("status"), email)
            except ValueError as exc:
                log.warning("Skipping bulk lead with invalid status: %s", exc)
                continue
            if _find_duplicate_lead(conn, company_name, email, website) is not None:
                continue

            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO leads
                    (company_name, owner_name, email, phone, website, source,
                     status, company_key, domain_key, city, state, source_url,
                     business_category, meta_ads_status, discovered_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    company_name,
                    _clean_optional(lead.get("owner_name")),
                    email or None,
                    _clean_optional(lead.get("phone")),
                    website,
                    _clean_optional(lead.get("source")),
                    lead_status,
                    normalize_company_name(company_name),
                    extract_domain(website) or extract_domain(email),
                    _clean_optional(lead.get("city")),
                    _normalize_state_code(lead.get("state")),
                    _clean_optional(lead.get("source_url")),
                    _clean_optional(lead.get("business_category")),
                    _normalize_meta_ads_status(lead.get("meta_ads_status")),
                    _clean_optional(lead.get("discovered_at"))
                    or (_now_iso() if lead_status == config.LEAD_STATUS_DISCOVERED else None),
                ),
            )
            inserted += 1 if cursor.rowcount else 0

    log.info("Bulk lead import added %s new lead(s)", inserted)
    return inserted


def update_lead_contact(
    lead_id: int,
    *,
    owner_name: str | None = None,
    phone: str | None = None,
    website: str | None = None,
    email: str | None = None,
    city: str | None = None,
    state: str | None = None,
    source_url: str | None = None,
) -> bool:
    """Merge newly collected contact fields into an existing lead.

    Empty/``None`` inputs never erase known values. Email/domain collisions with
    another lead are rejected (returns False) so enrichment cannot bypass the
    discovery-time deduplication guarantees.
    """
    try:
        lead_id = int(lead_id)
    except (TypeError, ValueError):
        return False
    fields: dict[str, Any] = {}
    for key, value in (
        ("owner_name", _clean_optional(owner_name)),
        ("phone", _clean_optional(phone)),
        ("website", _clean_optional(website)),
        ("email", _clean_email(email or "") or None),
        ("city", _clean_optional(city)),
        ("state", _normalize_state_code(state)),
        ("source_url", _clean_optional(source_url)),
    ):
        if value:
            fields[key] = value
    if "email" in fields and not _EMAIL_RE.match(fields["email"]):
        return False
    if "email" in fields and is_suppressed(fields["email"]):
        # F12: never attach a permanently suppressed (bounced/unsubscribed)
        # address to any lead; merge the remaining contact fields only.
        fields.pop("email", None)
    if not fields:
        return False

    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT id, company_key, domain_key, website FROM leads WHERE id = ?",
            (lead_id,),
        ).fetchone()
        if row is None:
            return False
        if "email" in fields:
            conflict = conn.execute(
                "SELECT id FROM leads WHERE email = ? AND id <> ? LIMIT 1",
                (fields["email"], lead_id),
            ).fetchone()
            if conflict is not None:
                return False
        if "website" in fields:
            website_key = extract_domain(fields["website"])
            if website_key:
                conflict = conn.execute(
                    "SELECT id FROM leads WHERE domain_key = ? AND id <> ? LIMIT 1",
                    (website_key, lead_id),
                ).fetchone()
                if conflict is not None:
                    fields.pop("website", None)
                else:
                    fields["domain_key"] = website_key
        if not fields:
            return False
        assignments = ", ".join(f"{column} = ?" for column in fields)
        cursor = conn.execute(
            f"UPDATE leads SET {assignments} WHERE id = ?",
            (*fields.values(), lead_id),
        )
        return cursor.rowcount == 1


def promote_discovered_lead(
    lead_id: int,
    email: str,
    *,
    owner_name: str | None = None,
    phone: str | None = None,
    website: str | None = None,
    city: str | None = None,
    state: str | None = None,
    source_url: str | None = None,
) -> bool:
    """Move a ``discovered`` lead to ``new`` only after contact verification.

    The status guard makes promotion atomic and idempotent: a lead already in
    another status (for example ``sent`` or ``new``) is never touched. Email,
    company-name and domain collisions with another lead abort promotion.
    """
    clean_email = _clean_email(email or "")
    if not _EMAIL_RE.match(clean_email):
        return False
    if is_suppressed(clean_email):
        # F12: never promote a permanently suppressed (bounced/unsubscribed)
        # address into a sendable lead.
        return False
    try:
        lead_id = int(lead_id)
    except (TypeError, ValueError):
        return False

    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT * FROM leads WHERE id = ?", (lead_id,)).fetchone()
        if row is None or row["status"] != config.LEAD_STATUS_DISCOVERED:
            return False
        updates = {"email": clean_email, "status": config.LEAD_STATUS_NEW}
        for key, value in (
            ("owner_name", _clean_optional(owner_name)),
            ("phone", _clean_optional(phone)),
            ("website", _clean_optional(website)),
            ("city", _clean_optional(city)),
            ("state", _normalize_state_code(state)),
            ("source_url", _clean_optional(source_url)),
        ):
            if value:
                updates[key] = value
        effective_website = updates.get("website") or row["website"]
        domain_key = extract_domain(effective_website) or extract_domain(clean_email)
        if domain_key:
            updates["domain_key"] = domain_key
        company_key = row["company_key"] or normalize_company_name(row["company_name"])
        if company_key and conn.execute(
            "SELECT id FROM leads WHERE company_key = ? AND id <> ? LIMIT 1",
            (company_key, lead_id),
        ).fetchone() is not None:
            return False
        if conn.execute(
            "SELECT id FROM leads WHERE email = ? AND id <> ? LIMIT 1",
            (clean_email, lead_id),
        ).fetchone() is not None:
            return False
        if domain_key and conn.execute(
            "SELECT id FROM leads WHERE domain_key = ? AND id <> ? LIMIT 1",
            (domain_key, lead_id),
        ).fetchone() is not None:
            return False
        assignments = ", ".join(f"{column} = ?" for column in updates)
        cursor = conn.execute(
            f"UPDATE leads SET {assignments} WHERE id = ? AND status = ?",
            (*updates.values(), lead_id, config.LEAD_STATUS_DISCOVERED),
        )
        return cursor.rowcount == 1


def update_lead_meta_status(lead_id: int, status: str) -> bool:
    """Persist an evidence-backed Meta ads status (validated enum only)."""
    normalized = str(status or "").strip().upper()
    if normalized not in config.META_ADS_STATUSES:
        raise ValueError(f"Invalid Meta ads status: {status!r}")
    try:
        lead_id = int(lead_id)
    except (TypeError, ValueError):
        return False
    with get_connection() as conn:
        cursor = conn.execute(
            "UPDATE leads SET meta_ads_status = ? WHERE id = ?",
            (normalized, lead_id),
        )
        return cursor.rowcount == 1


def get_next_lead() -> Optional[dict[str, Any]]:
    """Return the oldest uncontacted lead, or ``None`` when the queue is empty."""
    with get_connection() as conn:
        row = conn.execute(
            """
            SELECT l.* FROM leads AS l
            WHERE l.status = ? AND l.email IS NOT NULL AND TRIM(l.email) != ''
              AND NOT EXISTS (
                  SELECT 1 FROM suppressions AS s WHERE s.email = l.email
              )
              AND NOT EXISTS (
                  SELECT 1 FROM send_jobs AS sj
                  WHERE sj.lead_id = l.id AND sj.stage = 0
                    AND sj.status IN ('claimed','sending','accepted',
                                      'unknown','reconciliation_required')
              )
            ORDER BY l.id ASC
            LIMIT 1
            """,
            (config.LEAD_STATUS_NEW,),
        ).fetchone()
    return _row_to_dict(row)


def get_lead(lead_id: int) -> Optional[dict[str, Any]]:
    with get_connection() as conn:
        row = conn.execute("SELECT * FROM leads WHERE id = ?", (lead_id,)).fetchone()
    return _row_to_dict(row)


def get_lead_by_email(email: str) -> Optional[dict[str, Any]]:
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM leads WHERE email = ?", (_clean_email(email),)
        ).fetchone()
    return _row_to_dict(row)


def get_lead_by_message_id(message_id: str) -> Optional[dict[str, Any]]:
    """Look up a lead by the Message-ID of a cold or follow-up email we sent."""
    needle = str(message_id or "").strip()
    if not needle:
        return None
    candidates = {needle}
    stripped = needle.strip("<>").strip()
    if stripped:
        candidates.add(stripped)
        candidates.add(f"<{stripped}>")
    placeholders = ", ".join("?" for _ in candidates)
    params = tuple(candidates) * 2
    with get_connection() as conn:
        row = conn.execute(
            f"SELECT * FROM leads WHERE message_id IN ({placeholders}) "
            f"OR last_followup_message_id IN ({placeholders}) "
            "ORDER BY id DESC LIMIT 1",
            params,
        ).fetchone()
    return _row_to_dict(row)


def _day_text(day: Union[date, datetime, str, None] = None) -> str:
    """Normalize a date/datetime/ISO string to ``YYYY-MM-DD`` (Eastern today)."""
    if isinstance(day, datetime):
        return config.as_eastern(day).date().isoformat()
    if isinstance(day, date):
        return day.isoformat()
    if isinstance(day, str) and day.strip():
        return day.strip()[:10]
    return _today_iso()


def _parse_iso_datetime(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        parsed = value
    else:
        try:
            parsed = datetime.fromisoformat(str(value))
        except (TypeError, ValueError):
            return None
    if parsed.tzinfo is None:
        parsed = config.EASTERN_TZ.localize(parsed)
    return parsed.astimezone(config.EASTERN_TZ)


def business_days_elapsed(
    since: Union[datetime, str, None], now: Optional[datetime] = None
) -> int:
    """
    Count Monday-Friday business days strictly after ``since``'s date through
    the Eastern date of ``now`` (both timestamps are interpreted as Eastern).
    """
    start_dt = _parse_iso_datetime(since) if since is not None else None
    if start_dt is None:
        return 0
    start_date = start_dt.date()
    end_date = config.as_eastern(now).date()
    if end_date <= start_date:
        return 0
    days = 0
    cursor = start_date + timedelta(days=1)
    while cursor <= end_date:
        if cursor.weekday() < 5:
            days += 1
        cursor += timedelta(days=1)
    return days


def mark_lead_replied(
    lead_id: int,
    account_email: str,
    when: datetime | None = None,
    *,
    message_id: str | None = None,
    from_email: str | None = None,
    subject: str | None = None,
    body: str | None = None,
) -> bool:
    """
    Record one genuine reply from a contacted lead.

    Flips the lead to ``replied`` (keeping the first ``replied_at``), stores the
    exact reply text in ``lead_replies``, and increments the receiving account's
    cumulative ``replies`` counter for ``brain.py``. Returns ``False`` when the
    lead was never contacted or when this exact message was already recorded,
    so retries never double-count an alert.
    """
    email = _clean_email(account_email)
    timestamp = _now_iso(when)
    msgid = str(message_id or "").strip() or None
    with get_connection() as conn:
        if msgid:
            # Message-IDs are globally unique, so this also dedupes a reply
            # surfaced twice (retry, or the same thread seen from two inboxes).
            seen = conn.execute(
                "SELECT id FROM lead_replies WHERE message_id = ? LIMIT 1",
                (msgid,),
            ).fetchone()
            if seen is not None:
                return False
        cursor = conn.execute(
            """
            UPDATE leads
            SET status = ?, replied_at = COALESCE(replied_at, ?)
            WHERE id = ? AND status IN (?, ?)
            """,
            (
                config.LEAD_STATUS_REPLIED,
                timestamp,
                int(lead_id),
                config.LEAD_STATUS_SENT,
                config.LEAD_STATUS_REPLIED,
            ),
        )
        if cursor.rowcount == 0:
            return False
        conn.execute(
            """
            INSERT INTO lead_replies
                (lead_id, account_email, message_id, from_email, subject, body, received_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                int(lead_id),
                email,
                msgid,
                _clean_email(from_email or "") or None,
                str(subject or "").strip()[:300] or None,
                str(body or "").strip()[:8000] or None,
                timestamp,
            ),
        )
        _ensure_account_row(conn, email)
        conn.execute(
            "UPDATE accounts_stats SET replies = replies + 1 WHERE email = ?",
            (email,),
        )
        return True


def get_due_followup_leads(
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """
    Sent leads that are due their next follow-up (stage 1, 2 or 3).

    A lead qualifies only when it is still ``status='sent'`` (never replied,
    never unsubscribed), has no recorded bounce, has fewer than
    ``FOLLOWUP_MAX_COUNT`` (3) follow-ups, and enough Monday-Friday business
    days have passed since the last contact (``last_contacted_at``, falling
    back to ``sent_at``) for its next stage:

    * Stage 1: ``FOLLOWUP_DELAY_BUSINESS_DAYS`` (3) after the cold email
    * Stage 2: ``FOLLOWUP_STAGE2_DELAY_BUSINESS_DAYS`` (4) after Stage 1
    * Stage 3: ``FOLLOWUP_STAGE3_DELAY_BUSINESS_DAYS`` (5) after Stage 2

    Each returned lead dict includes ``followup_stage`` (1, 2 or 3).
    """
    max_stages = max(1, int(config.FOLLOWUP_MAX_COUNT))
    today = config.as_eastern(now).date().isoformat()
    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT * FROM leads
            WHERE status = ?
              AND COALESCE(followup_count, 0) < ?
              AND replied_at IS NULL
              AND COALESCE(bounced_at, '') = ''
              AND COALESCE(unsubscribed_at, '') = ''
              AND (
                  COALESCE(delivery_hold_until, '') = ''
                  OR delivery_hold_until <= ?
              )
              AND TRIM(COALESCE(account_used, '')) <> ''
              AND COALESCE(last_contacted_at, sent_at) IS NOT NULL
              AND substr(COALESCE(last_contacted_at, sent_at), 1, 10) < ?
              AND NOT EXISTS (
                  SELECT 1 FROM suppressions AS s WHERE s.email = leads.email
              )
              AND NOT EXISTS (
                  SELECT 1 FROM send_jobs AS sj
                  WHERE sj.lead_id = leads.id
                    AND sj.stage = COALESCE(followup_count, 0) + 1
                    AND sj.status IN ('claimed','sending','accepted',
                                      'unknown','reconciliation_required')
              )
            ORDER BY COALESCE(last_contacted_at, sent_at) ASC, id ASC
            """,
            (config.LEAD_STATUS_SENT, max_stages, _now_iso(now), today),
        ).fetchall()
    due: list[dict[str, Any]] = []
    # Business-day counts only depend on the calendar date, and most due leads
    # share a handful of contact dates. Caching per date keeps the check O(1)
    # for the common case instead of re-parsing ISO timestamps per lead.
    elapsed_by_day: dict[str, int] = {}
    for row in rows:
        lead = dict(row)
        stage = int(lead.get("followup_count") or 0) + 1
        required = max(1, int(config.followup_delay_business_days(stage)))
        contact = lead.get("last_contacted_at") or lead.get("sent_at")
        day_key = str(contact or "")[:10]
        elapsed = elapsed_by_day.get(day_key)
        if elapsed is None:
            elapsed = business_days_elapsed(contact, now)
            if len(day_key) == 10:
                elapsed_by_day[day_key] = elapsed
        if elapsed >= required:
            lead["followup_stage"] = stage
            due.append(lead)
    return due


def record_followup_sent(
    lead_id: int,
    when: datetime | None = None,
    *,
    expected_count: int | None = None,
    message_id: str | None = None,
    stage: int | None = None,
) -> bool:
    """
    Mark one follow-up stage as sent (atomic, up to ``FOLLOWUP_MAX_COUNT`` = 3).

    The content stage is derived from ``followup_count + 1``. Re-checks the
    strict safety guard in the UPDATE itself: the lead must still be
    ``status='sent'``, unreplied, not bounced, not unsubscribed, below the
    3-follow-up cap, and must not already have received a follow-up today.
    When ``expected_count`` (the count read before sending) or ``stage`` is
    given the increment only happens if the stored count still matches,
    preventing two workers from double-incrementing the same stage. Updates
    ``last_contacted_at`` (baseline for the next stage), and stores
    ``last_followup_at`` / ``last_followup_message_id`` for reporting/threading.
    """
    timestamp = _now_iso(when)
    day_text = _day_text(when)
    max_stages = max(1, int(config.FOLLOWUP_MAX_COUNT))
    if expected_count is None and stage is not None:
        try:
            expected_count = max(0, int(stage) - 1)
        except (TypeError, ValueError):
            expected_count = None
    guard = " AND (last_followup_at IS NULL OR substr(last_followup_at, 1, 10) < ?)"
    params: list[Any] = [
        timestamp,
        timestamp,
        str(message_id or "").strip() or None,
        int(lead_id),
        config.LEAD_STATUS_SENT,
        max_stages,
        day_text,
    ]
    if expected_count is not None:
        guard += " AND COALESCE(followup_count, 0) = ?"
        params.append(max(0, int(expected_count)))
    with get_connection() as conn:
        cursor = conn.execute(
            f"""
            UPDATE leads
            SET followup_count = COALESCE(followup_count, 0) + 1,
                last_contacted_at = ?,
                last_followup_at = ?,
                last_followup_message_id = COALESCE(?, last_followup_message_id)
            WHERE id = ? AND status = ?
              AND COALESCE(followup_count, 0) < ?
              AND replied_at IS NULL
              AND COALESCE(bounced_at, '') = ''
              AND COALESCE(unsubscribed_at, '') = ''
              {guard}
            """,
            params,
        )
        return cursor.rowcount == 1


def mark_followup_skipped(
    lead_id: int,
    when: datetime | None = None,
    *,
    expected_count: int | None = None,
    stage: int | None = None,
) -> bool:
    """
    Consume one follow-up slot after a permanent failure (no send happened).

    Moves ``last_contacted_at`` to now so the next stage waits its own delay,
    and never marks a bounced/unsubscribed/replied lead.
    """
    timestamp = _now_iso(when)
    max_stages = max(1, int(config.FOLLOWUP_MAX_COUNT))
    if expected_count is None and stage is not None:
        try:
            expected_count = max(0, int(stage) - 1)
        except (TypeError, ValueError):
            expected_count = None
    guard = ""
    params: list[Any] = [
        timestamp,
        int(lead_id),
        config.LEAD_STATUS_SENT,
        max_stages,
    ]
    if expected_count is not None:
        guard = " AND COALESCE(followup_count, 0) = ?"
        params.append(max(0, int(expected_count)))
    with get_connection() as conn:
        cursor = conn.execute(
            f"""
            UPDATE leads
            SET followup_count = COALESCE(followup_count, 0) + 1,
                last_contacted_at = ?
            WHERE id = ? AND status = ?
              AND COALESCE(followup_count, 0) < ?
              AND replied_at IS NULL
              AND COALESCE(bounced_at, '') = ''
              AND COALESCE(unsubscribed_at, '') = ''
              {guard}
            """,
            params,
        )
        return cursor.rowcount == 1


def _accepted_followup_jobs_sql(extra_where: str = "", extra_params: tuple = ()) -> tuple[str, tuple]:
    return (
        "FROM send_jobs WHERE stage > 0 AND status = 'accepted' "
        "AND substr(COALESCE(accepted_at, updated_at), 1, 10) = ? "
        + extra_where,
        extra_params,
    )


def _legacy_followup_leads_sql(
    extra_where: str = "", extra_params: tuple = ()
) -> tuple[str, tuple]:
    return (
        "FROM leads l WHERE l.last_followup_at IS NOT NULL "
        "AND substr(l.last_followup_at, 1, 10) = ? "
        "AND NOT EXISTS (SELECT 1 FROM send_jobs sj WHERE sj.lead_id = l.id "
        "AND sj.stage = COALESCE(l.followup_count, 0) AND sj.status = 'accepted' "
        "AND substr(COALESCE(sj.accepted_at, sj.updated_at), 1, 10) = ?) "
        + extra_where,
        extra_params,
    )


def count_followups_today(
    day: Union[date, datetime, str, None] = None,
) -> int:
    """
    Number of follow-up bumps actually sent on the given Eastern date.

    The accepted ``send_jobs`` ledger is authoritative, so an accepted send
    still counts even if its lead-row update failed or the lead later replied.
    Legacy ``leads.last_followup_at`` rows without a ledger entry (fixtures /
    pre-ledger databases) are included once.
    """
    date_text = _day_text(day)
    with get_connection() as conn:
        jobs_where, _ = _accepted_followup_jobs_sql()
        legacy_where, _ = _legacy_followup_leads_sql()
        jobs = conn.execute(
            "SELECT COUNT(*) AS n " + jobs_where, (date_text,)
        ).fetchone()["n"]
        legacy = conn.execute(
            "SELECT COUNT(*) AS n " + legacy_where, (date_text, date_text)
        ).fetchone()["n"]
    return int(jobs or 0) + int(legacy or 0)


def count_followups_by_stage_today(
    day: Union[date, datetime, str, None] = None,
) -> dict[str, int]:
    """Today's sent follow-ups broken down as ``stage_1`` / ``stage_2`` / ``stage_3``."""
    date_text = _day_text(day)
    counts = {"stage_1": 0, "stage_2": 0, "stage_3": 0}
    with get_connection() as conn:
        jobs_where, _ = _accepted_followup_jobs_sql()
        rows = conn.execute(
            "SELECT stage, COUNT(*) AS n " + jobs_where + " GROUP BY stage",
            (date_text,),
        ).fetchall()
        for row in rows:
            stage = min(3, max(1, int(row["stage"] or 1)))
            counts[f"stage_{stage}"] += int(row["n"] or 0)
        legacy_where, _ = _legacy_followup_leads_sql()
        legacy_rows = conn.execute(
            "SELECT COALESCE(l.followup_count, 0) AS stage, COUNT(*) AS n "
            + legacy_where
            + " GROUP BY COALESCE(l.followup_count, 0)",
            (date_text, date_text),
        ).fetchall()
        for row in legacy_rows:
            stage = min(3, max(1, int(row["stage"] or 1)))
            counts[f"stage_{stage}"] += int(row["n"] or 0)
    return counts


def count_account_followups_today(
    account_email: str,
    day: Union[date, datetime, str, None] = None,
) -> int:
    """Follow-ups sent from one account on the given Eastern date."""
    email = _clean_email(account_email)
    if not email:
        return 0
    date_text = _day_text(day)
    with get_connection() as conn:
        jobs_where, _ = _accepted_followup_jobs_sql(
            "AND lower(COALESCE(account_email, '')) = ?", (email,)
        )
        legacy_where, _ = _legacy_followup_leads_sql(
            "AND lower(COALESCE(l.account_used, '')) = ?", (email,)
        )
        jobs = conn.execute(
            "SELECT COUNT(*) AS n " + jobs_where, (date_text, email)
        ).fetchone()["n"]
        legacy = conn.execute(
            "SELECT COUNT(*) AS n " + legacy_where, (date_text, date_text, email)
        ).fetchone()["n"]
    return int(jobs or 0) + int(legacy or 0)


def _suppress_in_conn(
    conn: sqlite3.Connection, email: str, reason: str, timestamp: str
) -> None:
    """Insert a permanent suppression row (keeps the first recorded reason)."""
    address = _clean_email(email or "")
    if not address or not _EMAIL_RE.match(address):
        return
    conn.execute(
        """
        INSERT INTO suppressions (email, reason, created_at)
        VALUES (?, ?, ?)
        ON CONFLICT(email) DO UPDATE SET
            reason = CASE
                WHEN suppressions.reason IS NULL OR suppressions.reason = ''
                THEN excluded.reason
                ELSE suppressions.reason
            END
        """,
        (address, str(reason or "manual")[:120], timestamp),
    )


def mark_lead_bounced(
    lead_id: int,
    when: datetime | None = None,
    account_email: str | None = None,
    *,
    reason: str = "hard_bounce",
) -> bool:
    """Record a permanent bounce/refusal and suppress the address forever.

    F12: the address is written to ``suppressions`` in the same transaction so
    no future campaign can contact it, even if the lead row is later deleted
    or re-discovered. Suppression is best-effort-idempotent: marking an
    already-bounced lead again returns ``False`` but still ensures the
    suppression row exists.
    """
    timestamp = _now_iso(when)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT email FROM leads WHERE id = ?", (int(lead_id),)
        ).fetchone()
        cursor = conn.execute(
            """
            UPDATE leads
            SET status = ?,
                bounced_at = COALESCE(bounced_at, ?),
                account_used = COALESCE(account_used, ?),
                delivery_hold_until = NULL,
                last_bounce_type = COALESCE(last_bounce_type, ?)
            WHERE id = ?
              AND status IN (?, ?, ?)
            """,
            (
                config.LEAD_STATUS_BOUNCED,
                timestamp,
                _clean_email(account_email or "") or None,
                str(reason or "hard_bounce")[:40],
                int(lead_id),
                config.LEAD_STATUS_SENT,
                config.LEAD_STATUS_NEW,
                config.LEAD_STATUS_FAILED,
            ),
        )
        if row is not None and row["email"]:
            _suppress_in_conn(conn, str(row["email"]), reason, timestamp)
        return cursor.rowcount == 1


def record_soft_bounce(
    lead_id: int,
    *,
    kind: str = "soft",
    hold_hours: float | None = None,
    when: datetime | None = None,
) -> dict[str, Any]:
    """Record a temporary (soft) or delayed delivery notification (F11).

    * ``delayed``: the remote MTA is still retrying. Follow-ups are held for a
      bounded window but the lead is NOT counted as a soft failure and never
      terminated by a delay alone.
    * ``soft``: a 4.x.x failure. Follow-ups are held, the lead's
      ``soft_bounce_count`` increments, and once it reaches
      ``config.SOFT_BOUNCE_MAX_RETRIES`` the lead is escalated to a permanent
      bounce (status bounced + address suppressed).

    Returns ``{"state": "delayed"|"deferred"|"escalated"|"ignored",
    "count": n, "hold_until": iso, "email": addr, "lead_id": id}``.
    """
    timestamp_dt = config.as_eastern(when)
    timestamp = timestamp_dt.isoformat(timespec="seconds")
    hours = float(
        config.SOFT_BOUNCE_HOLD_HOURS if hold_hours is None else hold_hours
    )
    hold_until = (timestamp_dt + timedelta(hours=max(0.0, hours))).isoformat(
        timespec="seconds"
    )
    kind_key = "delayed" if str(kind or "").lower() == "delayed" else "soft"
    max_soft = max(1, int(config.SOFT_BOUNCE_MAX_RETRIES))
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        lead = conn.execute(
            "SELECT * FROM leads WHERE id = ?", (int(lead_id),)
        ).fetchone()
        if lead is None:
            return {"state": "ignored", "reason": "lead_missing", "lead_id": int(lead_id)}
        status = str(lead["status"] or "")
        email = _clean_email(lead["email"] or "")
        if (
            status not in (
                config.LEAD_STATUS_SENT,
                config.LEAD_STATUS_NEW,
                config.LEAD_STATUS_FAILED,
            )
            or lead["bounced_at"]
            or lead["unsubscribed_at"]
        ):
            return {
                "state": "ignored",
                "reason": "lead_not_active",
                "lead_id": int(lead_id),
                "email": email,
            }
        count = int(lead["soft_bounce_count"] or 0)
        if kind_key == "soft":
            count += 1
        escalate = kind_key == "soft" and count >= max_soft
        existing_hold = str(lead["delivery_hold_until"] or "")
        next_hold = "" if escalate else max(existing_hold, hold_until)
        if escalate:
            conn.execute(
                """
                UPDATE leads
                SET status = ?, bounced_at = COALESCE(bounced_at, ?),
                    soft_bounce_count = ?, delivery_hold_until = NULL,
                    last_bounce_type = 'soft_escalated'
                WHERE id = ?
                """,
                (config.LEAD_STATUS_BOUNCED, timestamp, count, int(lead_id)),
            )
            _suppress_in_conn(
                conn, email, "soft_bounce_limit", timestamp
            )
            return {
                "state": "escalated",
                "count": count,
                "hold_until": None,
                "email": email,
                "lead_id": int(lead_id),
                "threshold": max_soft,
            }
        conn.execute(
            """
            UPDATE leads
            SET soft_bounce_count = ?, delivery_hold_until = ?,
                last_bounce_type = ?
            WHERE id = ?
            """,
            (count, next_hold or None, kind_key, int(lead_id)),
        )
        return {
            "state": "delayed" if kind_key == "delayed" else "deferred",
            "count": count,
            "hold_until": next_hold,
            "email": email,
            "lead_id": int(lead_id),
            "threshold": max_soft,
        }


def mark_lead_bounced_by_email(
    email: str,
    when: datetime | None = None,
) -> bool:
    """Record a delivery failure for whichever lead owns ``email``."""
    address = _clean_email(email)
    if not address:
        return False
    timestamp = _now_iso(when)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        cursor = conn.execute(
            """
            UPDATE leads
            SET status = ?, bounced_at = COALESCE(bounced_at, ?),
                delivery_hold_until = NULL
            WHERE email = ?
              AND status IN (?, ?, ?)
            """,
            (
                config.LEAD_STATUS_BOUNCED,
                timestamp,
                address,
                config.LEAD_STATUS_SENT,
                config.LEAD_STATUS_NEW,
                config.LEAD_STATUS_FAILED,
            ),
        )
        # F12: always suppress the failed address so no future campaign can
        # contact it, even when the lead was already bounced.
        _suppress_in_conn(conn, address, "hard_bounce", timestamp)
        return cursor.rowcount == 1


def mark_lead_unsubscribed(
    lead_id: int,
    when: datetime | None = None,
) -> bool:
    """Record an unsubscribe request so the strict follow-up guard blocks sends."""
    timestamp = _now_iso(when)
    with get_connection() as conn:
        row = conn.execute(
            "SELECT email FROM leads WHERE id = ?", (int(lead_id),)
        ).fetchone()
        cursor = conn.execute(
            """
            UPDATE leads
            SET status = ?, unsubscribed_at = COALESCE(unsubscribed_at, ?)
            WHERE id = ?
              AND status IN (?, ?, ?)
            """,
            (
                config.LEAD_STATUS_UNSUBSCRIBED,
                timestamp,
                int(lead_id),
                config.LEAD_STATUS_NEW,
                config.LEAD_STATUS_SENT,
                config.LEAD_STATUS_REPLIED,
            ),
        )
        if row is not None and row["email"]:
            email = _clean_email(row["email"])
            if email:
                conn.execute(
                    """
                    INSERT INTO suppressions (email, reason, created_at)
                    VALUES (?, 'unsubscribed', ?)
                    ON CONFLICT(email) DO UPDATE SET
                        reason = excluded.reason
                    """,
                    (email, timestamp),
                )
        return cursor.rowcount == 1


def count_replies_today(day: Union[date, datetime, str, None] = None) -> int:
    """Number of genuine lead replies recorded on the given Eastern date."""
    date_text = _day_text(day)
    with get_connection() as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS n FROM lead_replies "
            "WHERE substr(received_at, 1, 10) = ?",
            (date_text,),
        ).fetchone()
    return int(row["n"]) if row else 0


# ---------------------------------------------------------------------------
# Auto-Pilot daily state (hunt budget, digest/backup markers)
# ---------------------------------------------------------------------------


def get_autopilot_day(
    day: Union[date, datetime, str, None] = None,
) -> dict[str, Any]:
    """Return the Auto-Pilot row for one Eastern date with safe defaults."""
    date_text = _day_text(day)
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM autopilot_daily WHERE date = ?", (date_text,)
        ).fetchone()
    if row is None:
        return {
            "date": date_text,
            "hunts_started": 0,
            "digest_sent_at": None,
            "backup_sent_at": None,
            "last_hunt_at": None,
            "updated_at": None,
        }
    return dict(row)


def record_autopilot_hunt(when: datetime | None = None) -> int:
    """Count one Auto-Pilot hunt attempt today and stamp ``last_hunt_at``."""
    timestamp = _now_iso(when)
    date_text = timestamp[:10]
    with get_connection() as conn:
        conn.execute(
            """
            INSERT INTO autopilot_daily (date, hunts_started, last_hunt_at, updated_at)
            VALUES (?, 1, ?, ?)
            ON CONFLICT(date) DO UPDATE SET
                hunts_started = hunts_started + 1,
                last_hunt_at = excluded.last_hunt_at,
                updated_at = excluded.updated_at
            """,
            (date_text, timestamp, timestamp),
        )
        row = conn.execute(
            "SELECT hunts_started FROM autopilot_daily WHERE date = ?", (date_text,)
        ).fetchone()
    return int(row["hunts_started"]) if row else 1


def get_last_autopilot_hunt_at() -> Optional[str]:
    """Most recent Auto-Pilot hunt timestamp across all days, or ``None``."""
    with get_connection() as conn:
        row = conn.execute(
            "SELECT last_hunt_at FROM autopilot_daily "
            "WHERE last_hunt_at IS NOT NULL "
            "ORDER BY date DESC, last_hunt_at DESC LIMIT 1"
        ).fetchone()
    if row is None or not row["last_hunt_at"]:
        return None
    return str(row["last_hunt_at"])


_AUTOPILOT_DAILY_FIELDS = frozenset({"digest_sent_at", "backup_sent_at"})


def mark_autopilot_daily(
    day: Union[date, datetime, str, None] = None, **fields: Any
) -> None:
    """Persist digest/backup completion markers for one Eastern date."""
    updates = {
        key: value for key, value in fields.items() if key in _AUTOPILOT_DAILY_FIELDS
    }
    if not updates:
        return
    date_text = _day_text(day)
    now_text = _now_iso()
    columns = ", ".join(updates)
    placeholders = ", ".join("?" for _ in updates)
    assignments = ", ".join(f"{column} = excluded.{column}" for column in updates)
    with get_connection() as conn:
        conn.execute(
            f"INSERT INTO autopilot_daily (date, {columns}, updated_at) "
            f"VALUES (?, {placeholders}, ?) "
            f"ON CONFLICT(date) DO UPDATE SET {assignments}, "
            "updated_at = excluded.updated_at",
            (date_text, *updates.values(), now_text),
        )


def backup_database_bytes() -> bytes:
    """
    Return a consistent snapshot of the live SQLite database as bytes.

    Uses SQLite's online backup API so committed WAL pages are included even
    while the bot/scheduler are running.
    """
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    handle, temp_name = tempfile.mkstemp(prefix="jarvis_backup_", suffix=".db")
    os.close(handle)
    try:
        with get_connection() as source, sqlite3.connect(temp_name) as target:
            source.backup(target)
            target.commit()
        with open(temp_name, "rb") as snapshot:
            return snapshot.read()
    finally:
        try:
            os.remove(temp_name)
        except OSError:
            pass


_SQLITE_HEADER = b"SQLite format 3\x00"
_RESTORE_REQUIRED_TABLES = frozenset({"leads", "accounts_stats"})
_RESTORE_REQUIRED_LEAD_COLUMNS = frozenset({"company_name", "email", "status"})


def _safe_unlink(path: Union[str, Path]) -> None:
    try:
        os.remove(str(path))
    except OSError:
        pass


def _sqlite_bytes(data: Any) -> bytes:
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise ValueError("backup data must be bytes")
    raw = bytes(data)
    if not raw:
        raise ValueError("backup file is empty")
    if not raw.startswith(_SQLITE_HEADER):
        raise ValueError("file is not a SQLite database")
    return raw


def _inspect_sqlite_file(path: Union[str, Path]) -> dict[str, Any]:
    """Validate a candidate SQLite file and return a small summary."""
    conn = None
    try:
        conn = sqlite3.connect(str(path))
        conn.row_factory = sqlite3.Row
        check_rows = conn.execute("PRAGMA integrity_check").fetchall()
        check = [str(row[0]) for row in check_rows] or ["(no result)"]
        if check != ["ok"]:
            raise ValueError(
                "SQLite integrity_check failed: " + "; ".join(check)[:240]
            )
        tables = {
            str(row[0])
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        missing = sorted(_RESTORE_REQUIRED_TABLES - tables)
        if missing:
            raise ValueError(
                "not a Jarvis database (missing table(s): " + ", ".join(missing) + ")"
            )
        lead_columns = {
            str(row[1]) for row in conn.execute("PRAGMA table_info(leads)").fetchall()
        }
        if not _RESTORE_REQUIRED_LEAD_COLUMNS <= lead_columns:
            raise ValueError("not a Jarvis database (leads table is incompatible)")
        status_counts = {
            str(row["status"]): int(row["n"] or 0)
            for row in conn.execute(
                "SELECT status, COUNT(*) AS n FROM leads GROUP BY status"
            ).fetchall()
        }
        followups = 0
        if "followup_count" in lead_columns:
            row = conn.execute(
                "SELECT COALESCE(SUM(COALESCE(followup_count, 0)), 0) AS n FROM leads"
            ).fetchone()
            followups = int(row["n"] or 0) if row else 0
        replies = 0
        if "lead_replies" in tables:
            replies = int(
                conn.execute("SELECT COUNT(*) AS n FROM lead_replies").fetchone()["n"]
                or 0
            )
        return {
            "leads": sum(status_counts.values()),
            "status_counts": status_counts,
            "replies": replies,
            "followups_sent": followups,
        }
    except sqlite3.DatabaseError as exc:
        raise ValueError(f"not a valid SQLite database: {exc}") from exc
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def validate_database_bytes(data: Any) -> dict[str, Any]:
    """
    Validate a ``jarvis_leads.db`` backup with SQLite ``integrity_check``.

    Returns a summary (``leads``, ``status_counts``, ``replies``,
    ``followups_sent``) or raises ``ValueError`` with a clear reason. The live
    database is never touched. Missing Phase 4 tables/columns are fine: the
    normal ``init_db()`` migration adds them after a restore.
    """
    raw = _sqlite_bytes(data)
    handle, temp_name = tempfile.mkstemp(prefix="jarvis_restore_check_", suffix=".db")
    os.close(handle)
    try:
        with open(temp_name, "wb") as candidate:
            candidate.write(raw)
        return _inspect_sqlite_file(temp_name)
    finally:
        _safe_unlink(temp_name)


_RESTORE_LOCK = threading.Lock()


def _cleanup_stale_restore_candidates(parent: Path) -> None:
    """Remove temp candidates left behind by an interrupted restore."""
    try:
        candidates = list(parent.glob("jarvis_restore_*.db"))
    except OSError:
        return
    for stale in candidates:
        try:
            stale.unlink()
        except OSError:
            pass


def _checkpoint_for_restore(path: Path) -> dict[str, int]:
    """
    Flush every committed WAL frame into the main file, verifying SQLite's
    checkpoint result instead of ignoring it.  Refuses (RuntimeError) when the
    checkpoint is busy/incomplete or a sidecar is still non-empty, so the old
    database and its WAL remain intact for recovery.
    """
    conn = None
    try:
        conn = sqlite3.connect(str(path), timeout=5)
        result = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    except sqlite3.Error as exc:
        raise RuntimeError(
            f"Could not checkpoint SQLite before restore: {exc}"
        ) from exc
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    if not result:
        raise RuntimeError("SQLite WAL checkpoint returned no result; restore aborted")
    busy = int(result[0] or 0)
    log_frames = int(result[1] if result[1] is not None else -1)
    checkpointed = int(result[2] if result[2] is not None else -1)
    # Non-WAL journals report (0, -1, -1); for WAL all frames must be flushed.
    if log_frames >= 0 and (busy != 0 or checkpointed < log_frames):
        raise RuntimeError(
            "SQLite WAL checkpoint busy/unsafe "
            f"(busy={busy}, log={log_frames}, checkpointed={checkpointed}); "
            "restore aborted and the previous database was left untouched"
        )
    if busy != 0:
        raise RuntimeError(
            f"SQLite WAL checkpoint busy (busy={busy}); restore aborted and the "
            "previous database was left untouched"
        )
    for suffix in ("-wal", "-shm"):
        sidecar = Path(str(path) + suffix)
        try:
            size = sidecar.stat().st_size if sidecar.exists() else 0
        except OSError:
            size = 0
        if size > 0:
            raise RuntimeError(
                f"SQLite sidecar {sidecar.name} is still non-empty after checkpoint; "
                "restore aborted and the previous database was left untouched"
            )
    return {"busy": busy, "log": log_frames, "checkpointed": checkpointed}


def _replace_with_retry(source: Path, target: Path) -> None:
    last_error: Exception | None = None
    for _ in range(25):
        try:
            os.replace(str(source), str(target))
            return
        except PermissionError as exc:
            last_error = exc
            time.sleep(0.1)
    raise RuntimeError(
        f"Could not replace the database file (is it locked?): {last_error}"
    )


def _remove_empty_sidecars(path: Path) -> None:
    """Only called after a verified full checkpoint: sidecars must be empty."""
    for suffix in ("-wal", "-shm"):
        sidecar = Path(str(path) + suffix)
        if not sidecar.exists():
            continue
        try:
            size = sidecar.stat().st_size
        except OSError:
            size = 0
        if size > 0:
            raise RuntimeError(
                f"SQLite sidecar {sidecar.name} became non-empty; restore aborted"
            )
        _safe_unlink(sidecar)


def checkpoint_database() -> bool:
    """Best-effort WAL checkpoint so the main DB file holds every committed row.

    Used by one-shot/cron runs (GitHub Actions) before the SQLite file is
    cached or uploaded, and safe to call from any shutdown path.  Never raises;
    returns ``True`` only when the checkpoint was verified complete.
    """
    try:
        if not DB_PATH.exists():
            return True
        _checkpoint_for_restore(DB_PATH)
        _remove_empty_sidecars(DB_PATH)
        log.info("SQLite WAL checkpoint completed before exit")
        return True
    except Exception as exc:
        log.warning("Could not checkpoint SQLite before exit: %s", exc)
        return False


def _rollback_restore(backup_bytes: bytes) -> bool:
    """Best-effort atomic rollback to the pre-restore snapshot bytes."""
    if not backup_bytes:
        return False
    handle, rollback_name = tempfile.mkstemp(
        prefix="jarvis_rollback_", suffix=".db", dir=str(DB_PATH.parent)
    )
    os.close(handle)
    rollback_path: Path | None = Path(rollback_name)
    try:
        with open(rollback_path, "wb") as target:
            target.write(backup_bytes)
        try:
            _checkpoint_for_restore(DB_PATH)
        except Exception:
            pass
        try:
            _remove_empty_sidecars(DB_PATH)
        except Exception:
            pass
        _replace_with_retry(rollback_path, DB_PATH)
        rollback_path = None
        _INITIALIZED_PATHS.discard(str(DB_PATH))
        init_db()
        return True
    except Exception:
        log.exception("Rollback after failed restore could not complete")
        return False
    finally:
        if rollback_path is not None:
            _safe_unlink(rollback_path)


def restore_database_bytes(data: Any, *, keep_backup: bool = True) -> dict[str, Any]:
    """
    Safely replace the live SQLite database with a validated backup.

    Steps: validate bytes with ``integrity_check``; snapshot the current DB
    with SQLite's backup API (so committed WAL data is included) to a
    timestamped ``*.pre_restore_*.db`` file; run a verified
    ``wal_checkpoint(TRUNCATE)`` and abort untouched if it is busy/incomplete;
    remove only empty sidecars; atomically replace ``DB_PATH``; run the normal
    ``init_db()`` migrations and inspect the live DB (rolling back to the
    pre-restore snapshot if that fails).  Raises ``ValueError`` for an invalid
    candidate (current DB untouched) or ``RuntimeError`` if the current DB
    cannot be safely checkpointed/backed up/replaced.
    """
    raw = _sqlite_bytes(data)
    with _RESTORE_LOCK:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        _cleanup_stale_restore_candidates(DB_PATH.parent)
        handle, candidate_name = tempfile.mkstemp(
            prefix="jarvis_restore_", suffix=".db", dir=str(DB_PATH.parent)
        )
        os.close(handle)
        candidate: Path | None = Path(candidate_name)
        backup_bytes = b""
        backup_path_text = ""
        try:
            with open(candidate, "wb") as target:
                target.write(raw)
            _inspect_sqlite_file(candidate)

            if DB_PATH.exists():
                try:
                    backup_bytes = backup_database_bytes()
                except Exception as exc:
                    raise RuntimeError(
                        f"Could not back up the current database before restoring: {exc}"
                    ) from exc
                if keep_backup and backup_bytes:
                    stamp = config.eastern_now().strftime("%Y%m%d-%H%M%S")
                    backup_path = DB_PATH.with_name(
                        f"{DB_PATH.stem}.pre_restore_{stamp}{DB_PATH.suffix or '.db'}"
                    )
                    backup_path.write_bytes(backup_bytes)
                    backup_path_text = str(backup_path)

                # Verify the old WAL is fully flushed before touching sidecars.
                _checkpoint_for_restore(DB_PATH)
                _remove_empty_sidecars(DB_PATH)

            _replace_with_retry(candidate, DB_PATH)
            candidate = None  # already moved into place; nothing to clean up
            try:
                _INITIALIZED_PATHS.discard(str(DB_PATH))
                init_db()
                with get_connection() as conn:
                    summary = _inspect_live_connection(conn)
            except Exception as exc:
                rollback_ok = _rollback_restore(backup_bytes)
                raise RuntimeError(
                    "Restore failed after replacing the database "
                    f"({type(exc).__name__}: {exc}); "
                    + (
                        "the previous database was restored"
                        if rollback_ok
                        else "the previous database could not be restored automatically"
                    )
                ) from exc
            summary.update(
                {
                    "restored": True,
                    "database_path": str(DB_PATH),
                    "backup_path": backup_path_text,
                    "backup_bytes": backup_bytes,
                }
            )
            log.info(
                "Database restored from backup: leads=%s replies=%s followups=%s",
                summary.get("leads"),
                summary.get("replies"),
                summary.get("followups_sent"),
            )
            return summary
        finally:
            if candidate is not None:
                _safe_unlink(candidate)


def _inspect_live_connection(conn: sqlite3.Connection) -> dict[str, Any]:
    status_counts = {
        str(row["status"]): int(row["n"] or 0)
        for row in conn.execute(
            "SELECT status, COUNT(*) AS n FROM leads GROUP BY status"
        ).fetchall()
    }
    followups = conn.execute(
        "SELECT COALESCE(SUM(COALESCE(followup_count, 0)), 0) AS n FROM leads"
    ).fetchone()
    tables = {
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()
    }
    replies = 0
    if "lead_replies" in tables:
        replies = int(
            conn.execute("SELECT COUNT(*) AS n FROM lead_replies").fetchone()["n"] or 0
        )
    return {
        "leads": sum(status_counts.values()),
        "status_counts": status_counts,
        "replies": replies,
        "followups_sent": int(followups["n"] or 0) if followups else 0,
    }


# ---------------------------------------------------------------------------
# Phase 2 research context (side table, keyed by lead id)
# ---------------------------------------------------------------------------

_CONTEXT_TEXT_FIELDS = (
    "source",
    "website",
    "bbb_url",
    "bbb_rating",
    "principal_name",
    "principal_title",
    "phone",
    "address",
    "meta_page_name",
    "meta_page_url",
    "website_text",
)
_CONTEXT_JSON_FIELDS = (
    "meta_ads",
    "website_emails",
    "email_candidates",
    "verification",
)


def save_lead_context(lead_id: int, context: dict[str, Any] | None) -> bool:
    """Insert or replace research context for an existing lead."""
    try:
        lead_id = int(lead_id)
    except (TypeError, ValueError):
        log.warning("Invalid lead id for context: %r", lead_id)
        return False
    if lead_id <= 0 or not isinstance(context, dict):
        return False

    text_values = {
        field: (str(context.get(field)).strip() or None)
        if context.get(field) is not None
        else None
        for field in _CONTEXT_TEXT_FIELDS
    }
    accredited = 1 if context.get("bbb_accredited") else 0
    bbb_listed = 1 if context.get("bbb_listed") else 0
    years_raw = context.get("years_in_business")
    try:
        years = int(years_raw) if years_raw not in (None, "") else None
    except (TypeError, ValueError):
        years = None

    json_values: dict[str, str | None] = {}
    for field in _CONTEXT_JSON_FIELDS:
        value = context.get(field)
        if value is None and f"{field}_json" in context:
            value = context.get(f"{field}_json")
        if value is None:
            json_values[field] = None
            continue
        try:
            json_values[field] = json.dumps(value, ensure_ascii=False, default=str)
        except (TypeError, ValueError) as exc:
            log.warning("Could not serialize context field %s: %s", field, exc)
            json_values[field] = None

    created_at = str(context.get("created_at") or _now_iso())

    with get_connection() as conn:
        conn.execute(
            """
            INSERT INTO lead_context (
                lead_id, source, website, bbb_url, bbb_rating, bbb_accredited,
                bbb_listed, years_in_business, principal_name, principal_title,
                phone, address, meta_page_name, meta_page_url, meta_ads_json,
                website_emails_json, email_candidates_json, verification_json,
                website_text, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(lead_id) DO UPDATE SET
                source = excluded.source,
                website = excluded.website,
                bbb_url = excluded.bbb_url,
                bbb_rating = excluded.bbb_rating,
                bbb_accredited = excluded.bbb_accredited,
                bbb_listed = excluded.bbb_listed,
                years_in_business = excluded.years_in_business,
                principal_name = excluded.principal_name,
                principal_title = excluded.principal_title,
                phone = excluded.phone,
                address = excluded.address,
                meta_page_name = excluded.meta_page_name,
                meta_page_url = excluded.meta_page_url,
                meta_ads_json = excluded.meta_ads_json,
                website_emails_json = excluded.website_emails_json,
                email_candidates_json = excluded.email_candidates_json,
                verification_json = excluded.verification_json,
                website_text = excluded.website_text
            """,
            (
                lead_id,
                text_values["source"],
                text_values["website"],
                text_values["bbb_url"],
                text_values["bbb_rating"],
                accredited,
                bbb_listed,
                years,
                text_values["principal_name"],
                text_values["principal_title"],
                text_values["phone"],
                text_values["address"],
                text_values["meta_page_name"],
                text_values["meta_page_url"],
                json_values["meta_ads"],
                json_values["website_emails"],
                json_values["email_candidates"],
                json_values["verification"],
                text_values["website_text"],
                created_at,
            ),
        )
    return True


def get_lead_context(lead_id: int) -> Optional[dict[str, Any]]:
    """Return decoded research context for a lead, or ``None`` if absent."""
    try:
        lead_id = int(lead_id)
    except (TypeError, ValueError):
        return None
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM lead_context WHERE lead_id = ?", (lead_id,)
        ).fetchone()
    if row is None:
        return None

    context = dict(row)
    context["bbb_accredited"] = bool(context.get("bbb_accredited"))
    context["bbb_listed"] = bool(context.get("bbb_listed"))
    for field in _CONTEXT_JSON_FIELDS:
        raw = context.pop(f"{field}_json", None)
        default: Any = {} if field == "verification" else []
        if not raw:
            context[field] = default
            continue
        try:
            context[field] = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            context[field] = default
    return context


def get_leads(
    status: str | None = None, limit: int = 100, offset: int = 0
) -> list[dict[str, Any]]:
    """List leads for dashboards, the Telegram interface, or debugging."""
    limit = max(1, min(int(limit), 1000))
    offset = max(0, int(offset))
    with get_connection() as conn:
        if status:
            rows = conn.execute(
                "SELECT * FROM leads WHERE status = ? ORDER BY id DESC LIMIT ? OFFSET ?",
                (status, limit, offset),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM leads ORDER BY id DESC LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
    return [dict(row) for row in rows]


def get_discovered_leads(limit: int = 100) -> list[dict[str, Any]]:
    """Oldest-first queue of high-volume discovery leads awaiting enrichment."""
    cap = max(1, min(int(limit), 1000))
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM leads WHERE status = ? ORDER BY id ASC LIMIT ?",
            (config.LEAD_STATUS_DISCOVERED, cap),
        ).fetchall()
    return [dict(row) for row in rows]


def count_leads(status: str | None = None) -> int:
    with get_connection() as conn:
        if status:
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM leads WHERE status = ?", (status,)
            ).fetchone()
        else:
            row = conn.execute("SELECT COUNT(*) AS n FROM leads").fetchone()
    return int(row["n"]) if row else 0


def get_lead_counts() -> dict[str, int]:
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT status, COUNT(*) AS n FROM leads GROUP BY status"
        ).fetchall()
    return {str(row["status"]): int(row["n"]) for row in rows}


def mark_lead_sent(
    lead_id: int,
    account_email: str,
    when: datetime | None = None,
    *,
    message_id: str | None = None,
    subject: str | None = None,
) -> bool:
    """
    Mark a lead as sent exactly once.

    Returns ``False`` if the lead was already sent (or does not exist), which is
    the final duplicate guard even if two workers overlap. Optional thread
    metadata (subject + Message-ID) is stored so a later follow-up can be sent
    as a proper reply and incoming replies can be matched by In-Reply-To.
    """
    timestamp = _now_iso(when)
    email = _clean_email(account_email)
    with get_connection() as conn:
        _ensure_account_row(conn, email)
        cursor = conn.execute(
            """
            UPDATE leads
            SET status = ?, sent_at = ?, account_used = ?,
                last_contacted_at = ?,
                message_id = COALESCE(?, message_id),
                subject = COALESCE(?, subject)
            WHERE id = ? AND status = ?
            """,
            (
                config.LEAD_STATUS_SENT,
                timestamp,
                email,
                timestamp,
                str(message_id or "").strip() or None,
                str(subject or "").strip() or None,
                lead_id,
                config.LEAD_STATUS_NEW,
            ),
        )
        if cursor.rowcount != 1:
            return False
        # Keep the account's daily counter consistent with this send so the
        # fallback path can never bypass the daily cap.
        conn.execute(
            """
            UPDATE accounts_stats
            SET sent_today = sent_today + 1, last_sent_at = ?
            WHERE email = ?
            """,
            (timestamp, email),
        )
        return True


def mark_lead_failed(
    lead_id: int,
    account_email: str | None = None,
    status: str = config.LEAD_STATUS_FAILED,
) -> bool:
    """Move a new lead to ``bounced`` or ``failed`` so it is not retried forever."""
    if status not in {config.LEAD_STATUS_BOUNCED, config.LEAD_STATUS_FAILED}:
        raise ValueError(f"Invalid failure status: {status}")

    with get_connection() as conn:
        cursor = conn.execute(
            """
            UPDATE leads
            SET status = ?, account_used = COALESCE(?, account_used)
            WHERE id = ? AND status = ?
            """,
            (status, _clean_email(account_email) if account_email else None,
             lead_id, config.LEAD_STATUS_NEW),
        )
        return cursor.rowcount == 1


def record_cold_send(
    lead_id: int,
    account_email: str,
    when: datetime | None = None,
    *,
    message_id: str | None = None,
    subject: str | None = None,
) -> bool:
    """
    Atomically mark the lead sent and increment the account's cold counter.

    Call this immediately after SMTP accepts the message. Doing both writes in
    one transaction keeps limits and duplicate protection consistent. The
    optional ``message_id`` / ``subject`` are kept so the single 3-day
    follow-up bump can be sent as a proper ``Re:`` reply in the same thread.
    """
    email = _clean_email(account_email)
    timestamp = _now_iso(when)

    with get_connection() as conn:
        _ensure_account_row(conn, email)
        cursor = conn.execute(
            """
            UPDATE leads
            SET status = ?, sent_at = ?, account_used = ?,
                last_contacted_at = ?,
                message_id = COALESCE(?, message_id),
                subject = COALESCE(?, subject)
            WHERE id = ? AND status = ?
            """,
            (
                config.LEAD_STATUS_SENT,
                timestamp,
                email,
                timestamp,
                str(message_id or "").strip() or None,
                str(subject or "").strip() or None,
                lead_id,
                config.LEAD_STATUS_NEW,
            ),
        )
        if cursor.rowcount == 0:
            return False

        conn.execute(
            """
            UPDATE accounts_stats
            SET sent_today = sent_today + 1, last_sent_at = ?
            WHERE email = ?
            """,
            (timestamp, email),
        )
        return True


# ---------------------------------------------------------------------------
# Suppressions, settings and cross-instance task claims
# ---------------------------------------------------------------------------


def is_suppressed(email: str) -> bool:
    """True when this address must never be contacted again."""
    address = _clean_email(email)
    if not address:
        return False
    with get_connection() as conn:
        row = conn.execute(
            "SELECT 1 FROM suppressions WHERE email = ?", (address,)
        ).fetchone()
    return row is not None


def add_suppression(email: str, reason: str = "manual") -> bool:
    """Add an address to the global do-not-contact list."""
    address = _clean_email(email)
    if not address or not _EMAIL_RE.match(address):
        return False
    with get_connection() as conn:
        conn.execute(
            """
            INSERT INTO suppressions (email, reason, created_at)
            VALUES (?, ?, ?)
            ON CONFLICT(email) DO UPDATE SET reason = excluded.reason
            """,
            (address, str(reason or "manual")[:120], _now_iso()),
        )
    return True


def remove_suppression(email: str) -> bool:
    address = _clean_email(email)
    if not address:
        return False
    with get_connection() as conn:
        cursor = conn.execute("DELETE FROM suppressions WHERE email = ?", (address,))
        return cursor.rowcount == 1


def suppress_address(email: str, reason: str = "manual") -> dict[str, Any]:
    """Operator suppression: add to suppressions and stop any matching lead.

    The lead (if any) becomes ``unsubscribed`` so it can never be claimed,
    while its conversation history is preserved.
    """
    address = _clean_email(email or "")
    if not address or not _EMAIL_RE.match(address):
        return {"email": address, "suppressed": False, "lead_id": None, "lead_status": None}
    timestamp = _now_iso()
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _suppress_in_conn(conn, address, reason or "manual", timestamp)
        lead = conn.execute(
            "SELECT id, status FROM leads WHERE email = ? LIMIT 1", (address,)
        ).fetchone()
        lead_id = int(lead["id"]) if lead is not None else None
        if lead is not None and str(lead["status"] or "") in {
            config.LEAD_STATUS_NEW,
            config.LEAD_STATUS_SENT,
            config.LEAD_STATUS_REPLIED,
            config.LEAD_STATUS_FAILED,
        }:
            conn.execute(
                "UPDATE leads SET status = ?, unsubscribed_at = COALESCE(unsubscribed_at, ?) "
                "WHERE id = ?",
                (config.LEAD_STATUS_UNSUBSCRIBED, timestamp, lead_id),
            )
        current = conn.execute(
            "SELECT status FROM leads WHERE id = ?", (lead_id,)
        ).fetchone() if lead_id is not None else None
    return {
        "email": address,
        "suppressed": True,
        "lead_id": lead_id,
        "lead_status": str(current["status"]) if current is not None else None,
    }


def list_suppressions(limit: int = 50) -> list[dict[str, Any]]:
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT email, reason, created_at FROM suppressions "
            "ORDER BY created_at DESC LIMIT ?",
            (max(1, int(limit)),),
        ).fetchall()
    return [dict(row) for row in rows]


def set_setting(key: str, value: Any) -> None:
    """Persist a small runtime setting (settings table)."""
    name = str(key or "").strip()
    if not name:
        return
    with get_connection() as conn:
        conn.execute(
            """
            INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                value = excluded.value, updated_at = excluded.updated_at
            """,
            (name, str(value), _now_iso()),
        )


def get_setting(key: str, default: str | None = None) -> str | None:
    name = str(key or "").strip()
    if not name:
        return default
    try:
        with get_connection() as conn:
            row = conn.execute(
                "SELECT value FROM settings WHERE key = ?", (name,)
            ).fetchone()
    except Exception:
        return default
    if row is None or row["value"] is None:
        return default
    return str(row["value"])


def delete_setting(key: str) -> None:
    name = str(key or "").strip()
    if not name:
        return
    with get_connection() as conn:
        conn.execute("DELETE FROM settings WHERE key = ?", (name,))


def get_autopilot_enabled(default: bool) -> bool:
    """Persisted /autopilot state; falls back to ``default`` on first start."""
    raw = get_setting("autopilot_enabled")
    if raw is None:
        return bool(default)
    return str(raw).strip().lower() in {"1", "true", "on", "yes", "enabled"}


def set_autopilot_enabled(enabled: bool) -> None:
    set_setting("autopilot_enabled", "1" if enabled else "0")


def claim_task(
    task_key: str, owner: str, ttl_seconds: float, *, now_epoch: float | None = None
) -> bool:
    """
    Acquire a short-lived DB lease shared by every Jarvis process.

    Used so two workers/instances cannot both run the same scheduled task
    (send tick, digest, backup, hunt).  Expired leases are reclaimed.
    """
    key = str(task_key or "").strip()
    who = str(owner or "").strip() or "worker"
    if not key:
        return False
    now = time.time() if now_epoch is None else float(now_epoch)
    expires = now + max(1.0, float(ttl_seconds))
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM task_claims WHERE expires_at <= ?", (now,))
        cursor = conn.execute(
            """
            INSERT OR IGNORE INTO task_claims (task_key, owner, expires_at, updated_at)
            VALUES (?, ?, ?, ?)
            """,
            (key, who, expires, _now_iso()),
        )
        if cursor.rowcount == 1:
            return True
        row = conn.execute(
            "SELECT owner, expires_at FROM task_claims WHERE task_key = ?", (key,)
        ).fetchone()
    return bool(row and row["owner"] == who and float(row["expires_at"]) > now)


def release_task(task_key: str, owner: str) -> None:
    key = str(task_key or "").strip()
    if not key:
        return
    try:
        with get_connection() as conn:
            conn.execute(
                "DELETE FROM task_claims WHERE task_key = ? AND owner = ?",
                (key, str(owner or "").strip() or "worker"),
            )
    except Exception:
        log.debug("Could not release task claim %s", key, exc_info=True)


# ---------------------------------------------------------------------------
# Durable send ledger (idempotent claims + reconciliation)
# ---------------------------------------------------------------------------

SEND_JOB_BLOCKING_STATUSES = (
    "claimed",
    "sending",
    "accepted",
    "unknown",
    "reconciliation_required",
)


# ---------------------------------------------------------------------------
# Durable per-account scheduling state
# ---------------------------------------------------------------------------


def _schedule_epoch(when: datetime | None = None) -> float:
    """Schedule-clock epoch (Eastern-aware; follows config.eastern_now in tests)."""
    return config.as_eastern(when).timestamp()


def _epoch_to_iso(value: Any) -> Optional[str]:
    try:
        epoch = float(value or 0)
    except (TypeError, ValueError):
        return None
    if epoch <= 0:
        return None
    return datetime.fromtimestamp(epoch, tz=config.EASTERN_TZ).isoformat(
        timespec="seconds"
    )


def _schedule_default_row(account_email: str) -> dict[str, Any]:
    return {
        "account_email": _clean_email(account_email),
        "last_accepted_at": 0.0,
        "last_accepted_iso": None,
        "last_accepted_kind": None,
        "last_attempt_at": 0.0,
        "last_attempt_iso": None,
        "last_attempt_kind": None,
        "next_eligible_at": 0.0,
        "cooldown_until": 0.0,
        "cooldown_reason": None,
        "reservation_token": None,
        "reservation_kind": None,
        "reservation_worker_id": None,
        "reservation_lead_id": None,
        "reservation_stage": None,
        "reservation_message_id": None,
        "reservation_created_at": None,
        "reservation_expires_at": None,
        "updated_at": None,
    }


def _ensure_schedule_row(
    conn: sqlite3.Connection, email: str, timestamp: str
) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO account_schedule (account_email, updated_at) "
        "VALUES (?, ?)",
        (_clean_email(email), timestamp),
    )


def _schedule_cooldown_key(email: str) -> str:
    return f"cooldown:{_clean_email(email)}"


def _setting_epoch(conn: sqlite3.Connection, key: str) -> float:
    row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    if row is None:
        return 0.0
    try:
        return max(0.0, float(row["value"]))
    except (TypeError, ValueError):
        return 0.0


def _write_schedule_cooldown_tx(
    conn: sqlite3.Connection,
    email: str,
    row: sqlite3.Row | dict[str, Any],
    clock: float,
    cooldown_seconds: float,
    reason: str,
    timestamp: str,
) -> float:
    """Persist a cooldown on both account_schedule and the legacy settings key."""
    seconds = max(0.0, float(cooldown_seconds or 0))
    if seconds <= 0:
        return float(row["cooldown_until"] or 0)
    until = clock + max(1.0, seconds)
    effective = max(
        float(row["cooldown_until"] or 0),
        until,
        _setting_epoch(conn, _schedule_cooldown_key(email)),
    )
    conn.execute(
        "UPDATE account_schedule SET cooldown_until = ?, cooldown_reason = ?, "
        "updated_at = ? WHERE account_email = ?",
        (effective, (reason or "send failure")[:200], timestamp, email),
    )
    conn.execute(
        """
        INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value,
            updated_at = excluded.updated_at
        """,
        (_schedule_cooldown_key(email), f"{effective:.3f}", timestamp),
    )
    return effective


def _clear_schedule_reservation_tx(
    conn: sqlite3.Connection,
    email: str,
    timestamp: str,
    *,
    token: str | None = None,
) -> bool:
    """Clear a schedule reservation, optionally fenced to one exact token."""
    sql = (
        "UPDATE account_schedule SET reservation_token = NULL, "
        "reservation_kind = NULL, reservation_worker_id = NULL, "
        "reservation_lead_id = NULL, reservation_stage = NULL, "
        "reservation_message_id = NULL, reservation_created_at = NULL, "
        "reservation_expires_at = NULL, updated_at = ? "
        "WHERE account_email = ?"
    )
    params: list[Any] = [timestamp, email]
    if token is not None:
        sql += " AND reservation_token = ?"
        params.append(str(token))
    cursor = conn.execute(sql, params)
    return bool(cursor.rowcount)


def _reclaim_expired_reservation_tx(
    conn: sqlite3.Connection,
    email: str,
    row: sqlite3.Row,
    *,
    clock: float,
    now_iso: str,
    lease_now_epoch: float,
) -> tuple[bool, str]:
    """Resolve an expired schedule reservation before another account claim.

    A pre-SMTP ``claimed`` job or standalone warm-up slot is safe to reclaim.
    A ``sending`` job may already have been accepted by Gmail: it is marked
    ``reconciliation_required`` exactly like startup reconciliation, the
    account is cooled down, and the caller may not reserve the slot yet.
    Caller must hold a ``BEGIN IMMEDIATE`` transaction.
    """
    token = str(row["reservation_token"] or "")
    if not token:
        return True, "none"
    job = conn.execute(
        "SELECT * FROM send_jobs WHERE claim_token = ? AND account_email = ?",
        (token, email),
    ).fetchone()
    if job is not None:
        job_id = int(job["id"])
        job_status = str(job["status"] or "")
        try:
            job_lease = (
                float(job["lease_expires_at"])
                if job["lease_expires_at"] is not None
                else 0.0
            )
        except (TypeError, ValueError):
            job_lease = 0.0
        if job_status in ("claimed", "sending") and job_lease > lease_now_epoch:
            # The job lease is still live even though the schedule row looked
            # expired; never steal a slot from a live worker.  Align the
            # schedule lease to the authoritative job lease instead.
            conn.execute(
                "UPDATE account_schedule SET reservation_expires_at = ?, "
                "updated_at = ? WHERE account_email = ? AND reservation_token = ?",
                (job_lease, now_iso, email, token),
            )
            log.warning(
                "Account %s reservation %s lease out of sync with live job %s; "
                "keeping slot reserved until %s",
                email,
                token[:8],
                job_id,
                _epoch_to_iso(job_lease),
            )
            return False, "reserved"
        if job_status == "claimed":
            # Worker died before SMTP hand-off: definitively unsent, so mark
            # it failed and allow this/another lead to use the account again.
            conn.execute(
                "UPDATE send_jobs SET status = 'failed', last_error = ?, "
                "claim_token = NULL, lease_expires_at = NULL, updated_at = ? "
                "WHERE id = ? AND status = 'claimed' AND claim_token = ?",
                (
                    "stale claim: worker exited before SMTP",
                    now_iso,
                    job_id,
                    token,
                ),
            )
            _clear_schedule_reservation_tx(conn, email, now_iso, token=token)
            log.warning(
                "Account %s reclaimed expired pre-SMTP reservation %s (job %s)",
                email,
                token[:8],
                job_id,
            )
            return True, "reclaimed"
        if job_status == "sending":
            # Worker died after SMTP hand-off began.  This is ambiguous and
            # must never be auto-retried; conservatively cool the account down
            # even if startup reconciliation has not run yet.
            conn.execute(
                "UPDATE send_jobs SET status = 'reconciliation_required', "
                "last_error = COALESCE(last_error, ?), reconciled_at = ?, "
                "updated_at = ?, lease_expires_at = NULL, claim_token = NULL "
                "WHERE id = ? AND status = 'sending' AND claim_token = ?",
                (
                    "outcome ambiguous after worker loss; not retried automatically",
                    now_iso,
                    now_iso,
                    job_id,
                    token,
                ),
            )
            _clear_schedule_reservation_tx(conn, email, now_iso, token=token)
            _write_schedule_cooldown_tx(
                conn,
                email,
                row,
                clock,
                600,
                "ambiguous SMTP outcome after worker loss",
                now_iso,
            )
            log.warning(
                "Account %s expired sending reservation %s (job %s) is ambiguous; "
                "reconciliation required and account cooling down",
                email,
                token[:8],
                job_id,
            )
            return False, "cooldown"
        # The owning job already reached a terminal state (for example an
        # older process crashed between job and schedule cleanup).  The slot
        # is stale and safe to clear; unknown/reconciliation_required jobs
        # already carry their own blocking state and cooldown.
        _clear_schedule_reservation_tx(conn, email, now_iso, token=token)
        log.warning(
            "Account %s cleared stale reservation %s for terminal job %s (%s)",
            email,
            token[:8],
            job_id,
            job_status or "unknown",
        )
        return True, "reclaimed"
    # Standalone warm-up slots have no send_jobs row.  Because there is no
    # pre-SMTP job ledger proving the hand-off never happened, treat an expired
    # slot as ambiguous: clear it and conservatively cool this account down so
    # a possibly-accepted warm-up is not immediately followed by another send.
    _clear_schedule_reservation_tx(conn, email, now_iso, token=token)
    _write_schedule_cooldown_tx(
        conn,
        email,
        row,
        clock,
        600,
        "ambiguous warm-up outcome after worker loss",
        now_iso,
    )
    log.warning(
        "Account %s expired %s reservation %s held by %s is ambiguous; "
        "reclaimed with cooldown",
        email,
        row["reservation_kind"] or "unknown",
        token[:8],
        row["reservation_worker_id"] or "worker",
    )
    return False, "cooldown"


def _try_reserve_schedule_tx(
    conn: sqlite3.Connection,
    email: str,
    token: str,
    *,
    kind: str,
    worker_id: str,
    lead_id: int | None,
    stage: int | None,
    message_id: str | None,
    clock: float,
    lease_seconds: float,
    now_iso: str,
    lease_now_epoch: float,
) -> tuple[bool, str]:
    """Atomically check pacing/cooldown/reservation and reserve one account slot.

    Caller must already hold a ``BEGIN IMMEDIATE`` transaction.  Returns
    ``(True, "reserved")`` or ``(False, reason)``.
    """
    _ensure_schedule_row(conn, email, now_iso)
    row = conn.execute(
        "SELECT * FROM account_schedule WHERE account_email = ?", (email,)
    ).fetchone()
    if row is None:
        return False, "missing_schedule"
    if int(row["paused"] or 0):
        # Operator pause: blocks new sends (cold, follow-up, warm-up) for this
        # account without touching any other account's schedule or state.
        return False, "paused"

    res_token = str(row["reservation_token"] or "")
    res_expires = row["reservation_expires_at"]
    try:
        res_expires_float = float(res_expires) if res_expires is not None else None
    except (TypeError, ValueError):
        res_expires_float = None
    if res_token and res_expires_float is not None and res_expires_float > lease_now_epoch:
        log.info(
            "Account %s slot busy: reservation %s held by %s until lease expiry",
            email,
            row["reservation_kind"] or "unknown",
            row["reservation_worker_id"] or "worker",
        )
        return False, "reserved"
    # An expired reservation belongs to a crashed/timed-out worker.  Resolve
    # it safely before considering another send on this account.
    if res_token:
        reclaimable, reclaim_reason = _reclaim_expired_reservation_tx(
            conn,
            email,
            row,
            clock=clock,
            now_iso=now_iso,
            lease_now_epoch=lease_now_epoch,
        )
        if not reclaimable:
            return False, reclaim_reason
        row = conn.execute(
            "SELECT * FROM account_schedule WHERE account_email = ?", (email,)
        ).fetchone()

    cooldown_until = max(
        float(row["cooldown_until"] or 0),
        _setting_epoch(conn, _schedule_cooldown_key(email)),
    )
    if cooldown_until > clock:
        log.info(
            "Account %s slot unavailable: cooldown until %s",
            email,
            _epoch_to_iso(cooldown_until),
        )
        return False, "cooldown"
    next_eligible = float(row["next_eligible_at"] or 0)
    if next_eligible > clock:
        log.info(
            "Account %s slot unavailable: pacing until %s",
            email,
            _epoch_to_iso(next_eligible),
        )
        return False, "pacing"

    expires = lease_now_epoch + max(1.0, float(lease_seconds))
    conn.execute(
        """
        UPDATE account_schedule
        SET reservation_token = ?, reservation_kind = ?,
            reservation_worker_id = ?, reservation_lead_id = ?,
            reservation_stage = ?, reservation_message_id = ?,
            reservation_created_at = ?, reservation_expires_at = ?,
            last_attempt_at = ?, last_attempt_iso = ?, last_attempt_kind = ?,
            updated_at = ?
        WHERE account_email = ?
        """,
        (
            token,
            str(kind or "send"),
            str(worker_id or "worker"),
            int(lead_id) if lead_id is not None else None,
            int(stage) if stage is not None else None,
            str(message_id or "").strip() or None,
            lease_now_epoch,
            expires,
            clock,
            now_iso,
            str(kind or "send"),
            now_iso,
            email,
        ),
    )
    return True, "reserved"


def _finalize_schedule_tx(
    conn: sqlite3.Connection,
    email: str,
    token: str | None,
    kind: str,
    clock: float,
    now_iso: str,
) -> float:
    """Record an accepted send for one account and advance only its timer."""
    _ensure_schedule_row(conn, email, now_iso)
    row = conn.execute(
        "SELECT * FROM account_schedule WHERE account_email = ?", (email,)
    ).fetchone()
    if row is None:
        return 0.0
    last_accepted = float(row["last_accepted_at"] or 0)
    accepted_epoch = float(clock)
    if accepted_epoch >= last_accepted:
        new_last = accepted_epoch
        new_iso = now_iso
        new_kind = str(kind or "send")
    else:
        new_last = last_accepted
        new_iso = row["last_accepted_iso"]
        new_kind = row["last_accepted_kind"]
    next_eligible = max(
        float(row["next_eligible_at"] or 0),
        config.next_account_eligible_epoch(email, accepted_epoch),
    )
    res_token = str(row["reservation_token"] or "")
    if token and res_token == str(token):
        conn.execute(
            """
            UPDATE account_schedule
            SET last_accepted_at = ?, last_accepted_iso = ?,
                last_accepted_kind = ?, next_eligible_at = ?,
                reservation_token = NULL, reservation_kind = NULL,
                reservation_worker_id = NULL, reservation_lead_id = NULL,
                reservation_stage = NULL, reservation_message_id = NULL,
                reservation_created_at = NULL, reservation_expires_at = NULL,
                updated_at = ?
            WHERE account_email = ?
            """,
            (new_last, new_iso, new_kind, next_eligible, now_iso, email),
        )
    else:
        # A late acceptance still advances pacing but must never clear another
        # worker's newer active reservation.
        conn.execute(
            """
            UPDATE account_schedule
            SET last_accepted_at = ?, last_accepted_iso = ?,
                last_accepted_kind = ?, next_eligible_at = ?, updated_at = ?
            WHERE account_email = ?
            """,
            (new_last, new_iso, new_kind, next_eligible, now_iso, email),
        )
    return next_eligible


def _release_schedule_tx(
    conn: sqlite3.Connection,
    email: str,
    token: str | None,
    *,
    clock: float,
    now_iso: str,
    cooldown_seconds: float = 0,
    reason: str = "",
) -> bool:
    """Release one account reservation (token-fenced) and optionally cool down."""
    _ensure_schedule_row(conn, email, now_iso)
    row = conn.execute(
        "SELECT * FROM account_schedule WHERE account_email = ?", (email,)
    ).fetchone()
    if row is None:
        return False
    changed = False
    res_token = str(row["reservation_token"] or "")
    if token and res_token and res_token == str(token):
        conn.execute(
            """
            UPDATE account_schedule
            SET reservation_token = NULL, reservation_kind = NULL,
                reservation_worker_id = NULL, reservation_lead_id = NULL,
                reservation_stage = NULL, reservation_message_id = NULL,
                reservation_created_at = NULL, reservation_expires_at = NULL,
                updated_at = ?
            WHERE account_email = ? AND reservation_token = ?
            """,
            (now_iso, email, res_token),
        )
        changed = True
    if float(cooldown_seconds or 0) > 0:
        _write_schedule_cooldown_tx(
            conn, email, row, clock, float(cooldown_seconds), reason, now_iso
        )
        changed = True
    return changed


def reserve_account_slot(
    account_email: str,
    worker_id: str,
    *,
    kind: str = "warmup",
    lead_id: int | None = None,
    stage: int | None = None,
    message_id: str | None = None,
    lease_seconds: float = 300.0,
    when: datetime | None = None,
    lease_now_epoch: float | None = None,
) -> Optional[dict[str, Any]]:
    """Reserve a standalone (warm-up) account slot atomically.

    Returns the reservation row on success, ``None`` when the account is
    paced, cooling down or already reserved by another live worker.
    """
    email = _clean_email(account_email)
    token = uuid.uuid4().hex
    timestamp = _now_iso(when)
    clock = _schedule_epoch(when)
    lease_now = time.time() if lease_now_epoch is None else float(lease_now_epoch)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        ok, _reason = _try_reserve_schedule_tx(
            conn,
            email,
            token,
            kind=kind,
            worker_id=worker_id,
            lead_id=lead_id,
            stage=stage,
            message_id=message_id,
            clock=clock,
            lease_seconds=lease_seconds,
            now_iso=timestamp,
            lease_now_epoch=lease_now,
        )
        if not ok:
            return None
        _ensure_account_row(conn, email)
        row = conn.execute(
            "SELECT * FROM account_schedule WHERE account_email = ?", (email,)
        ).fetchone()
    return dict(row) if row is not None else None


def release_account_slot(
    account_email: str,
    token: str,
    *,
    cooldown_seconds: float = 0,
    reason: str = "",
    when: datetime | None = None,
) -> bool:
    """Release a standalone/warm-up account slot, optionally setting cooldown."""
    email = _clean_email(account_email)
    clock = _schedule_epoch(when)
    timestamp = _now_iso(when)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        return _release_schedule_tx(
            conn,
            email,
            token,
            clock=clock,
            now_iso=timestamp,
            cooldown_seconds=cooldown_seconds,
            reason=reason,
        )


def finalize_account_slot(
    account_email: str,
    token: str,
    *,
    kind: str = "warmup",
    when: datetime | None = None,
) -> bool:
    """Record SMTP acceptance for a standalone slot and advance its timer."""
    email = _clean_email(account_email)
    clock = _schedule_epoch(when)
    timestamp = _now_iso(when)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT reservation_token FROM account_schedule WHERE account_email = ?",
            (email,),
        ).fetchone()
        matched = bool(
            row is not None
            and row["reservation_token"]
            and str(row["reservation_token"]) == str(token)
        )
        _finalize_schedule_tx(conn, email, token, kind, clock, timestamp)
    return matched


def verify_account_slot_ownership(account_email: str, token: str) -> bool:
    """Pre-SMTP fence for standalone slots; any DB error fails closed."""
    email = _clean_email(account_email)
    tok = str(token or "")
    if not email or not tok:
        return False
    try:
        with get_connection() as conn:
            row = conn.execute(
                "SELECT reservation_token, reservation_expires_at "
                "FROM account_schedule WHERE account_email = ?",
                (email,),
            ).fetchone()
    except Exception:
        log.warning(
            "Account slot ownership could not be verified for %s; failing closed",
            email,
            exc_info=True,
        )
        return False
    if row is None or str(row["reservation_token"] or "") != tok:
        return False
    try:
        return float(row["reservation_expires_at"]) > time.time()
    except (TypeError, ValueError):
        return False


def set_account_cooldown(
    account_email: str,
    until_epoch: float,
    *,
    reason: str = "",
    when: datetime | None = None,
) -> float:
    """Persist a per-account cooldown absolute epoch in schedule + settings."""
    email = _clean_email(account_email)
    timestamp = _now_iso(when)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _ensure_schedule_row(conn, email, timestamp)
        row = conn.execute(
            "SELECT * FROM account_schedule WHERE account_email = ?", (email,)
        ).fetchone()
        try:
            requested = float(until_epoch)
        except (TypeError, ValueError):
            requested = 0.0
        effective = max(
            float(row["cooldown_until"] or 0),
            requested,
            _setting_epoch(conn, _schedule_cooldown_key(email)),
        )
        conn.execute(
            "UPDATE account_schedule SET cooldown_until = ?, cooldown_reason = ?, "
            "updated_at = ? WHERE account_email = ?",
            (effective, (reason or "send failure")[:200], timestamp, email),
        )
        conn.execute(
            """
            INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value,
                updated_at = excluded.updated_at
            """,
            (_schedule_cooldown_key(email), f"{effective:.3f}", timestamp),
        )
    return effective


def clear_account_cooldown(
    account_email: str, *, when: datetime | None = None
) -> bool:
    """Clear an account cooldown in both schedule state and legacy settings."""
    email = _clean_email(account_email)
    timestamp = _now_iso(when)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _ensure_schedule_row(conn, email, timestamp)
        conn.execute(
            "UPDATE account_schedule SET cooldown_until = 0, cooldown_reason = NULL, "
            "updated_at = ? WHERE account_email = ?",
            (timestamp, email),
        )
        conn.execute(
            "DELETE FROM settings WHERE key = ?", (_schedule_cooldown_key(email),)
        )
    return True


def get_account_schedule(account_email: str) -> dict[str, Any]:
    """Raw persisted scheduling row for one account (defaults when absent)."""
    email = _clean_email(account_email)
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM account_schedule WHERE account_email = ?", (email,)
        ).fetchone()
    if row is None:
        return _schedule_default_row(email)
    data = _schedule_default_row(email)
    data.update(dict(row))
    return data


def get_account_schedule_status(
    account_email: str,
    *,
    now_epoch: float | None = None,
    lease_now_epoch: float | None = None,
) -> dict[str, Any]:
    """Human/observability view of one account's persisted schedule state."""
    email = _clean_email(account_email)
    row = get_account_schedule(email)
    clock = _schedule_epoch() if now_epoch is None else float(now_epoch)
    lease_now = time.time() if lease_now_epoch is None else float(lease_now_epoch)
    last_accepted = float(row.get("last_accepted_at") or 0)
    next_eligible = float(row.get("next_eligible_at") or 0)
    cooldown_until = float(row.get("cooldown_until") or 0)
    res_token = str(row.get("reservation_token") or "")
    res_expires = row.get("reservation_expires_at")
    try:
        res_expires_float = float(res_expires) if res_expires is not None else 0.0
    except (TypeError, ValueError):
        res_expires_float = 0.0
    reserved = bool(res_token and res_expires_float > lease_now)
    paused = bool(int(row.get("paused") or 0))
    if paused:
        state, reason = "paused", "paused by operator"
    elif reserved:
        state, reason = "reserved", "send in progress / lease active"
    elif cooldown_until > clock:
        state, reason = "cooldown", str(row.get("cooldown_reason") or "cooldown")
    elif next_eligible > clock:
        state, reason = "pacing", "per-account send interval"
    else:
        state, reason = "eligible", ""
    available_at = max(next_eligible, cooldown_until)
    if reserved and res_expires_float > available_at:
        available_at = res_expires_float
    wait_seconds = 0
    if paused:
        available_at = 0.0
    elif state != "eligible":
        reference = lease_now if reserved and available_at == res_expires_float else clock
        wait_seconds = max(0, int(round(available_at - reference)))
    return {
        "account_email": email,
        "state": state,
        "eligible": state == "eligible",
        "reason": reason,
        "paused": paused,
        "wait_seconds": wait_seconds,
        "available_at": available_at if state != "eligible" else 0.0,
        "available_at_iso": _epoch_to_iso(available_at)
        if state != "eligible"
        else None,
        "last_accepted_at": last_accepted,
        "last_accepted_at_iso": _epoch_to_iso(last_accepted),
        "last_accepted_kind": row.get("last_accepted_kind"),
        "last_attempt_at": float(row.get("last_attempt_at") or 0),
        "last_attempt_at_iso": _epoch_to_iso(row.get("last_attempt_at")),
        "last_attempt_kind": row.get("last_attempt_kind"),
        "next_eligible_at": next_eligible,
        "next_eligible_at_iso": _epoch_to_iso(next_eligible),
        "cooldown_until": cooldown_until,
        "cooldown_until_iso": _epoch_to_iso(cooldown_until),
        "cooldown_reason": row.get("cooldown_reason"),
        "reserved": reserved,
        "reservation_kind": row.get("reservation_kind") if reserved else None,
        "reservation_worker_id": row.get("reservation_worker_id") if reserved else None,
        "reservation_lead_id": row.get("reservation_lead_id") if reserved else None,
        "reservation_stage": row.get("reservation_stage") if reserved else None,
        "reservation_message_id": row.get("reservation_message_id")
        if reserved
        else None,
        "reservation_expires_at": row.get("reservation_expires_at")
        if reserved
        else None,
        "reservation_expires_at_iso": _epoch_to_iso(res_expires_float)
        if reserved
        else None,
    }


def get_account_schedule_overview(
    accounts: Iterable[str] | None = None,
    *,
    now_epoch: float | None = None,
    lease_now_epoch: float | None = None,
) -> list[dict[str, Any]]:
    """Schedule status for the configured accounts (or an explicit list)."""
    if accounts is None:
        emails = [str(getattr(a, "email", "") or "") for a in config.ACCOUNTS]
    else:
        emails = [str(item or "") for item in accounts]
    seen: set[str] = set()
    result: list[dict[str, Any]] = []
    for raw in emails:
        email = _clean_email(raw)
        if not email or email in seen:
            continue
        seen.add(email)
        result.append(
            get_account_schedule_status(
                email, now_epoch=now_epoch, lease_now_epoch=lease_now_epoch
            )
        )
    return result


def set_account_paused(email: str, paused: bool, *, reason: str = "manual") -> bool:
    """Pause or resume one account (F13).

    A paused account cannot claim or reserve any send (cold, follow-up or
    warm-up). Other accounts and already-accepted mail are unaffected.
    """
    address = _clean_email(email)
    if not address or not _EMAIL_RE.match(address):
        return False
    timestamp = _now_iso()
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _ensure_schedule_row(conn, address, timestamp)
        conn.execute(
            "UPDATE account_schedule SET paused = ?, paused_at = ?, updated_at = ? "
            "WHERE account_email = ?",
            (
                1 if paused else 0,
                timestamp if paused else None,
                timestamp,
                address,
            ),
        )
    return True


def is_account_paused(email: str) -> bool:
    address = _clean_email(email or "")
    if not address:
        return False
    with get_connection() as conn:
        row = conn.execute(
            "SELECT paused FROM account_schedule WHERE account_email = ?",
            (address,),
        ).fetchone()
    return bool(row is not None and int(row["paused"] or 0))


def get_paused_accounts() -> list[str]:
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT account_email FROM account_schedule WHERE paused = 1 "
            "ORDER BY account_email"
        ).fetchall()
    return [str(row["account_email"]) for row in rows]


def _lead_send_block_reason(
    conn: sqlite3.Connection,
    lead: sqlite3.Row | None,
    stage: int,
    account_email: str,
    now_iso: str,
) -> str:
    """Return ``""`` when ``lead`` may still receive this send stage, else a reason.

    Shared by ``claim_send_job``, ``mark_send_job_sending`` and
    ``verify_send_job_ownership`` so bounce/reply/unsubscribe/suppression/hold
    eligibility is revalidated at every fence with the same rules (F10). Must
    be called inside the caller's write transaction.
    """
    if lead is None:
        return "lead_missing"
    email = _clean_email(lead["email"] or "")
    status = str(lead["status"] or "")
    if not email:
        return "no_email"
    if lead["replied_at"]:
        return "replied"
    if lead["bounced_at"] or status == config.LEAD_STATUS_BOUNCED:
        return "bounced"
    if lead["unsubscribed_at"] or status == config.LEAD_STATUS_UNSUBSCRIBED:
        return "unsubscribed"
    if conn.execute(
        "SELECT 1 FROM suppressions WHERE email = ?", (email,)
    ).fetchone():
        return "suppressed"
    hold_until = str(lead["delivery_hold_until"] or "")
    if hold_until and hold_until > now_iso:
        return "delivery_hold"
    if int(stage) <= 0:
        if status != config.LEAD_STATUS_NEW:
            return "status_not_new"
        return ""
    if status != config.LEAD_STATUS_SENT:
        return "status_not_sent"
    if _clean_email(lead["account_used"] or "") != _clean_email(account_email):
        return "account_mismatch"
    if int(lead["followup_count"] or 0) != int(stage) - 1:
        return "stage_mismatch"
    return ""


def claim_send_job(
    lead_id: int,
    stage: int,
    account_email: str,
    worker_id: str,
    *,
    message_id: str | None = None,
    subject: str | None = None,
    lease_seconds: float = 300.0,
    daily_limit: int | None = None,
    global_daily_limit: int | None = None,
    when: datetime | None = None,
    enforce_schedule: bool = False,
) -> Optional[dict[str, Any]]:
    """
    Atomically claim the unique ``(lead_id, stage)`` send slot.

    Returns the claimed job row or ``None`` when another worker already owns
    it, the stage is ambiguous/completed, or the lead is no longer eligible.
    The claim (plus optional per-account AND global daily quota reservations)
    is a single ``BEGIN IMMEDIATE`` transaction so two processes can never both
    win.  Quota counts include already-accepted jobs, active claims/sends and
    unresolved ambiguous jobs for the day, never an in-memory counter.

    When ``enforce_schedule`` is true the same transaction also verifies the
    per-account pacing/cooldown state and reserves that account's single live
    slot (bound to the job's claim token).  This is what SenderEngine uses for
    every cold email and follow-up; direct DB callers keep the historical
    behavior unless they opt in.
    """
    stage = max(0, int(stage))
    email = _clean_email(account_email)
    lead_id = int(lead_id)
    timestamp = _now_iso(when)
    today = timestamp[:10]
    now_epoch = time.time()
    lease = now_epoch + max(1.0, float(lease_seconds))
    token = uuid.uuid4().hex

    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        lead = conn.execute("SELECT * FROM leads WHERE id = ?", (lead_id,)).fetchone()
        if _lead_send_block_reason(conn, lead, stage, email, timestamp):
            return None
        lead_status = str(lead["status"] or "")

        existing = conn.execute(
            "SELECT * FROM send_jobs WHERE lead_id = ? AND stage = ?",
            (lead_id, stage),
        ).fetchone()

        if stage == 0:
            if lead_status != config.LEAD_STATUS_NEW:
                return None
            if existing is not None and existing["status"] in SEND_JOB_BLOCKING_STATUSES:
                if existing["status"] == "claimed" and (
                    existing["lease_expires_at"] is None
                    or float(existing["lease_expires_at"]) <= now_epoch
                ):
                    conn.execute(
                        "UPDATE send_jobs SET status = 'failed', last_error = ?, "
                        "claim_token = NULL, lease_expires_at = NULL, updated_at = ? "
                        "WHERE id = ?",
                        (
                            "stale claim recovered before send",
                            timestamp,
                            int(existing["id"]),
                        ),
                    )
                    existing = conn.execute(
                        "SELECT * FROM send_jobs WHERE id = ?", (int(existing["id"]),)
                    ).fetchone()
                else:
                    return None
            if daily_limit is not None:
                limit = max(0, int(daily_limit))
                if limit <= 0:
                    return None
                stats = conn.execute(
                    "SELECT sent_today, last_sent_at FROM accounts_stats WHERE email = ?",
                    (email,),
                ).fetchone()
                sent_today = 0
                if stats is not None:
                    last_sent = str(stats["last_sent_at"] or "")
                    if not last_sent or last_sent[:10] == today:
                        sent_today = max(0, int(stats["sent_today"] or 0))
                outstanding = conn.execute(
                    "SELECT COUNT(*) AS n FROM send_jobs "
                    "WHERE account_email = ? AND stage = 0 "
                    "AND status IN ('claimed','sending') "
                    "AND substr(created_at, 1, 10) = ?",
                    (email, today),
                ).fetchone()
                if sent_today + int(outstanding["n"] or 0) >= limit:
                    return None
        else:
            if lead_status != config.LEAD_STATUS_SENT:
                return None
            if lead["replied_at"] or lead["bounced_at"] or lead["unsubscribed_at"]:
                return None
            if str(lead["account_used"] or "").strip().lower() != email:
                return None
            if int(lead["followup_count"] or 0) != stage - 1:
                return None
            last_fu = str(lead["last_followup_at"] or "")
            if last_fu[:10] == today:
                return None
            if stage > max(1, int(config.FOLLOWUP_MAX_COUNT)):
                return None
            if existing is not None and existing["status"] in SEND_JOB_BLOCKING_STATUSES:
                if existing["status"] == "claimed" and (
                    existing["lease_expires_at"] is None
                    or float(existing["lease_expires_at"]) <= now_epoch
                ):
                    conn.execute(
                        "UPDATE send_jobs SET status = 'failed', last_error = ?, "
                        "claim_token = NULL, lease_expires_at = NULL, updated_at = ? "
                        "WHERE id = ?",
                        (
                            "stale claim recovered before send",
                            timestamp,
                            int(existing["id"]),
                        ),
                    )
                    existing = conn.execute(
                        "SELECT * FROM send_jobs WHERE id = ?", (int(existing["id"]),)
                    ).fetchone()
                else:
                    return None
            # Quota is enforced inside this BEGIN IMMEDIATE transaction from
            # SQLite state only (accepted sends + active claims/sends +
            # unresolved ambiguous jobs).  No in-memory counter can race.
            def _followup_reserved(account_filter: bool) -> int:
                job_sql = (
                    "SELECT COUNT(*) AS n FROM send_jobs "
                    "WHERE stage > 0 "
                    "AND status IN ('accepted','claimed','sending','unknown',"
                    "'reconciliation_required') "
                    "AND substr(COALESCE(CASE WHEN status = 'accepted' "
                    "THEN accepted_at ELSE created_at END, updated_at), 1, 10) = ? "
                )
                job_params: list[Any] = [today]
                if account_filter:
                    job_sql += "AND lower(COALESCE(account_email, '')) = ? "
                    job_params.append(email)
                jobs = int(
                    conn.execute(job_sql, job_params).fetchone()["n"] or 0
                )
                leg_sql = (
                    "SELECT COUNT(*) AS n FROM leads l "
                    "WHERE l.last_followup_at IS NOT NULL "
                    "AND substr(l.last_followup_at, 1, 10) = ? "
                    "AND NOT EXISTS (SELECT 1 FROM send_jobs sj "
                    "WHERE sj.lead_id = l.id "
                    "AND sj.stage = COALESCE(l.followup_count, 0) "
                    "AND sj.status = 'accepted' "
                    "AND substr(COALESCE(sj.accepted_at, sj.updated_at), 1, 10) = ?) "
                )
                leg_params: list[Any] = [today, today]
                if account_filter:
                    leg_sql += "AND lower(COALESCE(l.account_used, '')) = ? "
                    leg_params.append(email)
                legacy = int(
                    conn.execute(leg_sql, leg_params).fetchone()["n"] or 0
                )
                return jobs + legacy

            if daily_limit is not None:
                limit = max(0, int(daily_limit))
                if limit <= 0 or _followup_reserved(True) >= limit:
                    return None
            if global_daily_limit is not None:
                global_limit = max(0, int(global_daily_limit))
                if global_limit <= 0 or _followup_reserved(False) >= global_limit:
                    return None

        _ensure_account_row(conn, email)
        if enforce_schedule:
            schedule_ok, schedule_reason = _try_reserve_schedule_tx(
                conn,
                email,
                token,
                kind="cold" if stage == 0 else "followup",
                worker_id=str(worker_id or "worker"),
                lead_id=lead_id,
                stage=stage,
                message_id=str(message_id or "").strip() or None,
                clock=_schedule_epoch(when),
                lease_seconds=lease_seconds,
                now_iso=timestamp,
                lease_now_epoch=now_epoch,
            )
            if not schedule_ok:
                log.info(
                    "Send-job claim skipped for lead %s stage %s on %s: %s",
                    lead_id,
                    stage,
                    email,
                    schedule_reason,
                )
                # No claim has been created yet.  Commit only any safe cleanup
                # performed above (for example an expired pre-SMTP reservation
                # or an ambiguous expired-send reconciliation + cooldown) so
                # reconciliation progress is not lost when this claim is
                # denied.  The caller receives None and owns nothing.
                conn.commit()
                return None
        if existing is not None:
            if existing["status"] in SEND_JOB_BLOCKING_STATUSES:
                return None
            cursor = conn.execute(
                """
                UPDATE send_jobs
                SET status = 'claimed', claim_token = ?, worker_id = ?,
                    account_email = ?, message_id = COALESCE(?, message_id),
                    subject = COALESCE(?, subject),
                    attempt = attempt + 1, last_error = NULL,
                    lease_expires_at = ?, updated_at = ?
                WHERE id = ? AND status NOT IN
                    ('claimed','sending','accepted','unknown','reconciliation_required')
                """,
                (
                    token,
                    str(worker_id or "worker"),
                    email,
                    str(message_id or "").strip() or None,
                    str(subject or "").strip() or None,
                    lease,
                    timestamp,
                    int(existing["id"]),
                ),
            )
            if cursor.rowcount != 1:
                return None
            job_id = int(existing["id"])
        else:
            cursor = conn.execute(
                """
                INSERT INTO send_jobs
                    (lead_id, stage, account_email, status, claim_token, worker_id,
                     message_id, subject, attempt, lease_expires_at,
                     created_at, updated_at)
                VALUES (?, ?, ?, 'claimed', ?, ?, ?, ?, 1, ?, ?, ?)
                """,
                (
                    lead_id,
                    stage,
                    email,
                    token,
                    str(worker_id or "worker"),
                    str(message_id or "").strip() or None,
                    str(subject or "").strip() or None,
                    lease,
                    timestamp,
                    timestamp,
                ),
            )
            job_id = int(cursor.lastrowid)
        row = conn.execute("SELECT * FROM send_jobs WHERE id = ?", (job_id,)).fetchone()
    return dict(row) if row is not None else None


def mark_send_job_sending(
    job_id: int,
    claim_token: str,
    *,
    lease_seconds: float = 300.0,
    when: datetime | None = None,
) -> bool:
    """Commit the claimed -> sending transition just before SMTP hand-off.

    Fails closed when the lease already expired or the fencing token changed.
    F10: the lead's current eligibility (bounce/reply/unsubscribe/suppression/
    delivery-hold/account/stage) is revalidated in the same transaction; if it
    changed after the claim, the never-sent job is failed and the account slot
    released immediately.
    """
    now = time.time()
    new_lease = now + max(30.0, float(lease_seconds))
    timestamp = _now_iso(when)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        job = conn.execute(
            "SELECT * FROM send_jobs WHERE id = ?", (int(job_id),)
        ).fetchone()
        if (
            job is None
            or str(job["claim_token"] or "") != str(claim_token or "")
            or str(job["status"] or "") != "claimed"
            or job["lease_expires_at"] is None
            or float(job["lease_expires_at"]) <= now
        ):
            return False
        lead = conn.execute(
            "SELECT * FROM leads WHERE id = ?", (int(job["lead_id"]),)
        ).fetchone()
        block = _lead_send_block_reason(
            conn,
            lead,
            int(job["stage"]),
            _clean_email(job["account_email"]),
            timestamp,
        )
        if block:
            # Address became ineligible after the claim. Nothing was sent, so
            # fail the job and release this account's slot right now.
            conn.execute(
                "UPDATE send_jobs SET status = 'failed', last_error = ?, "
                "updated_at = ?, lease_expires_at = NULL, claim_token = NULL "
                "WHERE id = ? AND claim_token = ? AND status = 'claimed'",
                (
                    f"lead state changed before sending: {block}",
                    timestamp,
                    int(job_id),
                    str(claim_token),
                ),
            )
            _release_schedule_tx(
                conn,
                _clean_email(job["account_email"]),
                str(claim_token),
                clock=_schedule_epoch(when),
                now_iso=timestamp,
                reason=f"pre-SMTP guard: {block}",
            )
            log.info(
                "Send job %s cancelled before SMTP: lead %s is no longer eligible (%s)",
                job_id,
                int(job["lead_id"]),
                block,
            )
            return False
        cursor = conn.execute(
            """
            UPDATE send_jobs
            SET status = 'sending', lease_expires_at = ?, updated_at = ?
            WHERE id = ? AND claim_token = ? AND status = 'claimed'
              AND lease_expires_at IS NOT NULL AND lease_expires_at > ?
            """,
            (
                new_lease,
                timestamp,
                int(job_id),
                str(claim_token or ""),
                now,
            ),
        )
        if cursor.rowcount != 1:
            return False
        # Keep the per-account slot lease aligned with the send-job lease
        # so a still-live worker's slot cannot expire/reclaim early.
        conn.execute(
            """
            UPDATE account_schedule
            SET reservation_expires_at = ?, updated_at = ?
            WHERE account_email = ? AND reservation_token = ?
            """,
            (
                new_lease,
                timestamp,
                _clean_email(job["account_email"]),
                str(claim_token or ""),
            ),
        )
        return True


def verify_send_job_ownership(job_id: int, claim_token: str) -> bool:
    """
    Pre-SMTP fencing check: True only while this exact claim still owns a live
    ``sending`` lease AND the lead is still eligible for this stage.

    F10: revalidates bounce/reply/unsubscribe/suppression/delivery-hold/
    account/stage state inside a ``BEGIN IMMEDIATE`` transaction after SMTP
    login and immediately before ``send_message``. Any DB error / missing row /
    rotated token / expired lease / changed lead state fails closed (False),
    so a stale worker or a just-bounced lead never receives the message.
    """
    token = str(claim_token or "")
    if not token:
        return False
    try:
        with get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            job = conn.execute(
                "SELECT * FROM send_jobs WHERE id = ?", (int(job_id),)
            ).fetchone()
            if job is None:
                return False
            try:
                lease = float(job["lease_expires_at"])
            except (TypeError, ValueError):
                return False
            if (
                str(job["status"] or "") != "sending"
                or str(job["claim_token"] or "") != token
                or lease <= time.time()
            ):
                return False
            lead = conn.execute(
                "SELECT * FROM leads WHERE id = ?", (int(job["lead_id"]),)
            ).fetchone()
            block = _lead_send_block_reason(
                conn,
                lead,
                int(job["stage"]),
                _clean_email(job["account_email"]),
                _now_iso(),
            )
            if block:
                log.warning(
                    "Send job %s fence blocked before SMTP: lead %s state=%s",
                    job_id,
                    int(job["lead_id"]),
                    block,
                )
                return False
            return True
    except Exception:
        log.warning(
            "Send-job ownership could not be verified for job %s; failing closed",
            job_id,
            exc_info=True,
        )
        return False


def complete_send_job(
    job_id: int,
    claim_token: str,
    *,
    message_id: str | None = None,
    subject: str | None = None,
    when: datetime | None = None,
) -> bool:
    """
    After SMTP acceptance: mark the job accepted and update the lead + account
    counter atomically.  Safe to retry with the same claim token.  Returns
    ``False`` only when the token no longer owns the job.
    """
    timestamp = _now_iso(when)
    msgid = str(message_id or "").strip() or None
    subj = str(subject or "").strip() or None
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        job = conn.execute("SELECT * FROM send_jobs WHERE id = ?", (int(job_id),)).fetchone()
        if job is None or not str(job["claim_token"] or "") or str(job["claim_token"] or "") != str(claim_token or ""):
            return False
        if job["status"] == "accepted":
            # Idempotent retry with the same winning claim token; counters
            # were already incremented exactly once on the accepting call.
            return True
        if job["status"] != "sending":
            # Expired ownership is revoked (token rotated) and
            # reconciliation_required/unknown never accept a stale token.
            return False
        cursor = conn.execute(
            """
            UPDATE send_jobs
            SET status = 'accepted',
                message_id = COALESCE(?, message_id),
                subject = COALESCE(?, subject),
                accepted_at = COALESCE(accepted_at, ?),
                updated_at = ?, last_error = NULL, lease_expires_at = NULL
            WHERE id = ? AND claim_token = ? AND status = 'sending'
            """,
            (msgid, subj, timestamp, timestamp, int(job_id), str(claim_token)),
        )
        if cursor.rowcount != 1:
            return False

        lead_id = int(job["lead_id"])
        stage = int(job["stage"])
        email = _clean_email(job["account_email"])
        _ensure_account_row(conn, email)
        if stage == 0:
            # Accepted send_jobs are authoritative for quota accounting: the
            # account counter is incremented exactly once on acceptance,
            # independently of whether the lead-row update below still applies.
            conn.execute(
                "UPDATE accounts_stats SET sent_today = sent_today + 1, "
                "last_sent_at = ? WHERE email = ?",
                (timestamp, email),
            )
            lead_cursor = conn.execute(
                """
                UPDATE leads
                SET status = ?, sent_at = ?, account_used = ?,
                    last_contacted_at = ?,
                    message_id = COALESCE(?, message_id),
                    subject = COALESCE(?, subject)
                WHERE id = ? AND status = ?
                """,
                (
                    config.LEAD_STATUS_SENT,
                    timestamp,
                    email,
                    timestamp,
                    msgid,
                    subj,
                    lead_id,
                    config.LEAD_STATUS_NEW,
                ),
            )
            if lead_cursor.rowcount != 1:
                log.warning(
                    "Send job %s accepted but lead %s was no longer 'new'; "
                    "lead state left unchanged (accepted job + sent_today kept)",
                    job_id,
                    lead_id,
                )
        else:
            lead_cursor = conn.execute(
                """
                UPDATE leads
                SET followup_count = ?,
                    last_contacted_at = ?,
                    last_followup_at = ?,
                    last_followup_message_id = COALESCE(?, last_followup_message_id)
                WHERE id = ? AND status = ?
                  AND COALESCE(followup_count, 0) = ?
                  AND replied_at IS NULL
                  AND COALESCE(bounced_at, '') = ''
                  AND COALESCE(unsubscribed_at, '') = ''
                  AND (last_followup_at IS NULL OR substr(last_followup_at, 1, 10) < ?)
                """,
                (
                    stage,
                    timestamp,
                    timestamp,
                    msgid,
                    lead_id,
                    config.LEAD_STATUS_SENT,
                    stage - 1,
                    timestamp[:10],
                ),
            )
            if lead_cursor.rowcount != 1:
                log.warning(
                    "Follow-up job %s (lead %s stage %s) was accepted but the lead "
                    "guard changed before recording; reply/bounce state kept",
                    job_id,
                    lead_id,
                    stage,
                )
        # Accepted SMTP delivery is the only event that advances this account's
        # pacing timer; other accounts' timers are untouched.
        _finalize_schedule_tx(
            conn,
            email,
            str(claim_token),
            "cold" if stage == 0 else "followup",
            _schedule_epoch(when),
            timestamp,
        )
        return True


def fail_send_job(
    job_id: int,
    claim_token: str,
    *,
    error: str = "",
    ambiguous: bool = False,
    lead_status: str | None = None,
    bounce_account: str | None = None,
    cooldown_seconds: float = 0,
    cooldown_reason: str = "",
    when: datetime | None = None,
) -> bool:
    """
    Record a failed send attempt.

    ``ambiguous=False`` means SMTP definitely did NOT accept (auth error,
    recipient refusal, invalid data): the job becomes ``failed`` and may be
    claimed again later.  ``ambiguous=True`` (disconnect/timeout after DATA)
    becomes ``unknown`` and permanently blocks this lead+stage from retrying.
    """
    timestamp = _now_iso(when)
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        job = conn.execute("SELECT * FROM send_jobs WHERE id = ?", (int(job_id),)).fetchone()
        if job is None or str(job["claim_token"] or "") != str(claim_token or ""):
            return False
        if job["status"] not in ("claimed", "sending"):
            return False
        new_status = "unknown" if ambiguous else "failed"
        cursor = conn.execute(
            """
            UPDATE send_jobs
            SET status = ?, last_error = ?, updated_at = ?,
                lease_expires_at = NULL, claim_token = NULL
            WHERE id = ? AND claim_token = ? AND status IN ('claimed','sending')
            """,
            (
                new_status,
                str(error or "")[:500] or None,
                timestamp,
                int(job_id),
                str(claim_token),
            ),
        )
        if cursor.rowcount != 1:
            return False
        lead_id = int(job["lead_id"])
        if lead_status == config.LEAD_STATUS_BOUNCED:
            affected = conn.execute(
                "UPDATE leads SET status = ?, bounced_at = COALESCE(bounced_at, ?), "
                "account_used = COALESCE(account_used, ?), "
                "delivery_hold_until = NULL, last_bounce_type = 'hard_bounce' "
                "WHERE id = ? AND status IN (?, ?)",
                (
                    config.LEAD_STATUS_BOUNCED,
                    timestamp,
                    _clean_email(job["account_email"]),
                    lead_id,
                    config.LEAD_STATUS_NEW,
                    config.LEAD_STATUS_SENT,
                ),
            ).rowcount
            if affected:
                bounces_from = _clean_email(bounce_account or job["account_email"])
                _ensure_account_row(conn, bounces_from)
                conn.execute(
                    "UPDATE accounts_stats SET bounces_count = bounces_count + 1 "
                    "WHERE email = ?",
                    (bounces_from,),
                )
                bounced_lead = conn.execute(
                    "SELECT email FROM leads WHERE id = ?", (lead_id,)
                ).fetchone()
                if bounced_lead is not None and bounced_lead["email"]:
                    _suppress_in_conn(
                        conn, str(bounced_lead["email"]), "hard_bounce", timestamp
                    )
        elif lead_status == config.LEAD_STATUS_FAILED:
            conn.execute(
                "UPDATE leads SET status = ?, account_used = COALESCE(account_used, ?) "
                "WHERE id = ? AND status = ?",
                (
                    config.LEAD_STATUS_FAILED,
                    _clean_email(job["account_email"]),
                    lead_id,
                    config.LEAD_STATUS_NEW,
                ),
            )
        # Release only this account's slot (token-fenced) in the same
        # transaction.  Ambiguous SMTP outcomes keep the send_jobs row in
        # 'unknown', so the lead+stage is never auto-retried; a caller-supplied
        # cooldown is persisted atomically for the account.
        _release_schedule_tx(
            conn,
            _clean_email(job["account_email"]),
            str(claim_token),
            clock=_schedule_epoch(when),
            now_iso=timestamp,
            cooldown_seconds=cooldown_seconds,
            reason=cooldown_reason or error or ("ambiguous SMTP outcome" if ambiguous else "send failed"),
        )
        return True


def reconcile_send_jobs(
    *, now_epoch: float | None = None, when: datetime | None = None
) -> dict[str, int]:
    """
    Startup/periodic recovery for stale send jobs.

    * ``claimed`` with an expired lease never reached SMTP -> ``failed`` so the
      lead can be safely retried.
    * ``sending`` with an expired lease may have been accepted by Gmail before
      the crash -> if the lead already reflects it, mark ``accepted``;
      otherwise ``reconciliation_required`` so it is NEVER blindly resent.
    """
    now = time.time() if now_epoch is None else float(now_epoch)
    timestamp = _now_iso(when)
    clock = _schedule_epoch(when)
    result = {"reclaimed_claims": 0, "reconciled_accepted": 0, "reconciliation_required": 0}
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        stale_claimed = conn.execute(
            """
            SELECT id, account_email, claim_token FROM send_jobs
            WHERE status = 'claimed'
              AND lease_expires_at IS NOT NULL AND lease_expires_at < ?
            """,
            (now,),
        ).fetchall()
        reclaimed = conn.execute(
            """
            UPDATE send_jobs
            SET status = 'failed',
                last_error = 'stale claim: worker exited before SMTP',
                claim_token = NULL, lease_expires_at = NULL, updated_at = ?
            WHERE status = 'claimed'
              AND lease_expires_at IS NOT NULL AND lease_expires_at < ?
            """,
            (timestamp, now),
        )
        result["reclaimed_claims"] = int(reclaimed.rowcount or 0)
        for stale in stale_claimed:
            # A stale pre-SMTP claim never sent: release that account's slot
            # (token-fenced) so it can be used again without touching others.
            _release_schedule_tx(
                conn,
                _clean_email(stale["account_email"]),
                str(stale["claim_token"] or ""),
                clock=clock,
                now_iso=timestamp,
            )
        rows = conn.execute(
            """
            SELECT * FROM send_jobs
            WHERE status = 'sending'
              AND lease_expires_at IS NOT NULL AND lease_expires_at < ?
            """,
            (now,),
        ).fetchall()
        for job in rows:
            lead = conn.execute(
                "SELECT * FROM leads WHERE id = ?", (int(job["lead_id"]),)
            ).fetchone()
            stage = int(job["stage"])
            message_id = str(job["message_id"] or "").strip()
            reflected = False
            if lead is not None:
                if stage == 0:
                    reflected = (
                        str(lead["status"] or "")
                        in {
                            config.LEAD_STATUS_SENT,
                            config.LEAD_STATUS_REPLIED,
                            config.LEAD_STATUS_BOUNCED,
                            config.LEAD_STATUS_UNSUBSCRIBED,
                        }
                        and str(lead["message_id"] or "").strip() == message_id
                        and bool(message_id)
                    )
                else:
                    reflected = (
                        int(lead["followup_count"] or 0) >= stage
                        and str(lead["last_followup_message_id"] or "").strip()
                        == message_id
                        and bool(message_id)
                    )
            if reflected:
                conn.execute(
                    """
                    UPDATE send_jobs
                    SET status = 'accepted',
                        accepted_at = COALESCE(accepted_at, ?),
                        reconciled_at = ?, updated_at = ?, lease_expires_at = NULL,
                        claim_token = NULL
                    WHERE id = ? AND status = 'sending'
                    """,
                    (timestamp, timestamp, timestamp, int(job["id"])),
                )
                # The lead already proves delivery, so this account's accepted
                # send advances its own timer (nobody else's).
                _finalize_schedule_tx(
                    conn,
                    _clean_email(job["account_email"]),
                    str(job["claim_token"] or ""),
                    "cold" if stage == 0 else "followup",
                    clock,
                    timestamp,
                )
                result["reconciled_accepted"] += 1
            else:
                conn.execute(
                    """
                    UPDATE send_jobs
                    SET status = 'reconciliation_required',
                        last_error = COALESCE(last_error,
                            'outcome ambiguous after worker loss; not retried automatically'),
                        reconciled_at = ?, updated_at = ?, lease_expires_at = NULL,
                        claim_token = NULL
                    WHERE id = ? AND status = 'sending'
                    """,
                    (timestamp, timestamp, int(job["id"])),
                )
                # Ambiguous: release only the account slot and cool that
                # account down briefly, matching a live ambiguous SMTP error.
                # The job row keeps blocking this lead+stage from any
                # automatic retry.  Other accounts are untouched.
                _release_schedule_tx(
                    conn,
                    _clean_email(job["account_email"]),
                    str(job["claim_token"] or ""),
                    clock=clock,
                    now_iso=timestamp,
                    cooldown_seconds=600,
                    reason="ambiguous SMTP outcome after worker loss",
                )
                result["reconciliation_required"] += 1
    if result["reclaimed_claims"] or result["reconciled_accepted"] or result["reconciliation_required"]:
        log.warning("Send-job reconciliation: %s", result)
    return result


def get_send_job_by_id(job_id: int) -> Optional[dict[str, Any]]:
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM send_jobs WHERE id = ?", (int(job_id),)
        ).fetchone()
    return _row_to_dict(row)


def get_send_job(lead_id: int, stage: int = 0) -> Optional[dict[str, Any]]:
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM send_jobs WHERE lead_id = ? AND stage = ?",
            (int(lead_id), int(stage)),
        ).fetchone()
    return _row_to_dict(row)


def count_send_jobs(status: str | None = None) -> int:
    with get_connection() as conn:
        if status:
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM send_jobs WHERE status = ?", (status,)
            ).fetchone()
        else:
            row = conn.execute("SELECT COUNT(*) AS n FROM send_jobs").fetchone()
    return int(row["n"]) if row else 0


def get_reconciliation_required_jobs() -> list[dict[str, Any]]:
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM send_jobs WHERE status = 'reconciliation_required' "
            "ORDER BY updated_at ASC, id ASC"
        ).fetchall()
    return [dict(row) for row in rows]


def get_unreflected_accepted_jobs() -> list[dict[str, Any]]:
    """Accepted sends whose lead row no longer reflects the send (visibility)."""
    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT sj.* FROM send_jobs AS sj
            JOIN leads AS l ON l.id = sj.lead_id
            WHERE sj.status = 'accepted'
              AND (
                (sj.stage = 0 AND (
                    l.status NOT IN (?, ?, ?, ?)
                    OR COALESCE(l.message_id, '') <> COALESCE(sj.message_id, '')
                ))
                OR
                (sj.stage > 0 AND (
                    COALESCE(l.followup_count, 0) < sj.stage
                    OR COALESCE(l.last_followup_message_id, '')
                       <> COALESCE(sj.message_id, '')
                ))
              )
            ORDER BY sj.updated_at ASC, sj.id ASC
            """,
            (
                config.LEAD_STATUS_SENT,
                config.LEAD_STATUS_REPLIED,
                config.LEAD_STATUS_BOUNCED,
                config.LEAD_STATUS_UNSUBSCRIBED,
            ),
        ).fetchall()
    return [dict(row) for row in rows]


# ---------------------------------------------------------------------------
# IMAP UID / UIDVALIDITY tracking
# ---------------------------------------------------------------------------


def get_imap_state(account_email: str, mailbox: str = "INBOX") -> dict[str, Any]:
    email = _clean_email(account_email)
    box = str(mailbox or "INBOX")
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM imap_state WHERE account_email = ? AND mailbox = ?",
            (email, box),
        ).fetchone()
    if row is None:
        return {"account_email": email, "mailbox": box, "uidvalidity": None, "last_uid": 0}
    return dict(row)


def save_imap_state(
    account_email: str,
    mailbox: str,
    uidvalidity: str | None,
    last_uid: int | None = None,
) -> None:
    email = _clean_email(account_email)
    box = str(mailbox or "INBOX")
    uv = "" if uidvalidity is None else str(uidvalidity)
    with get_connection() as conn:
        row = conn.execute(
            "SELECT last_uid FROM imap_state WHERE account_email = ? AND mailbox = ?",
            (email, box),
        ).fetchone()
        uid_value = (
            int(last_uid)
            if last_uid is not None
            else int(row["last_uid"] or 0) if row is not None else 0
        )
        conn.execute(
            """
            INSERT INTO imap_state (account_email, mailbox, uidvalidity, last_uid, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(account_email, mailbox) DO UPDATE SET
                uidvalidity = excluded.uidvalidity,
                last_uid = excluded.last_uid,
                updated_at = excluded.updated_at
            """,
            (email, box, uv, uid_value, _now_iso()),
        )


def reset_imap_processed(account_email: str, mailbox: str = "INBOX") -> int:
    email = _clean_email(account_email)
    box = str(mailbox or "INBOX")
    with get_connection() as conn:
        cursor = conn.execute(
            "DELETE FROM imap_processed WHERE account_email = ? AND mailbox = ?",
            (email, box),
        )
        return int(cursor.rowcount or 0)


def is_imap_processed(
    account_email: str, mailbox: str, uidvalidity: str, uid: int
) -> bool:
    with get_connection() as conn:
        row = conn.execute(
            "SELECT 1 FROM imap_processed "
            "WHERE account_email = ? AND mailbox = ? AND uidvalidity = ? AND uid = ?",
            (
                _clean_email(account_email),
                str(mailbox or "INBOX"),
                str(uidvalidity or ""),
                int(uid),
            ),
        ).fetchone()
    return row is not None


def mark_imap_processed(
    account_email: str,
    mailbox: str,
    uidvalidity: str,
    uid: int,
    *,
    message_id: str | None = None,
    outcome: str = "",
) -> None:
    with get_connection() as conn:
        conn.execute(
            """
            INSERT INTO imap_processed
                (account_email, mailbox, uidvalidity, uid, message_id, outcome, processed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(account_email, mailbox, uidvalidity, uid) DO UPDATE SET
                message_id = excluded.message_id,
                outcome = excluded.outcome,
                processed_at = excluded.processed_at
            """,
            (
                _clean_email(account_email),
                str(mailbox or "INBOX"),
                str(uidvalidity or ""),
                int(uid),
                str(message_id or "").strip() or None,
                str(outcome or "")[:80] or None,
                _now_iso(),
            ),
        )


def record_imap_evidence(
    account_email: str,
    mailbox: str,
    uidvalidity: str,
    uid: int,
    *,
    kind: str,
    state: str,
    reason: str = "",
    message_id: str | None = None,
    detail: str = "",
) -> None:
    """Persist diagnostic/human-review evidence for one IMAP UID (idempotent)."""
    timestamp = _now_iso()
    with get_connection() as conn:
        conn.execute(
            """
            INSERT INTO imap_evidence
                (account_email, mailbox, uidvalidity, uid, kind, state, reason,
                 message_id, detail, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(account_email, mailbox, uidvalidity, uid, kind) DO UPDATE SET
                state = excluded.state,
                reason = excluded.reason,
                message_id = COALESCE(excluded.message_id, imap_evidence.message_id),
                detail = excluded.detail,
                updated_at = excluded.updated_at
            """,
            (
                _clean_email(account_email),
                str(mailbox or "INBOX"),
                str(uidvalidity or ""),
                int(uid),
                str(kind or "")[:40],
                str(state or "")[:60],
                str(reason or "")[:160] or None,
                str(message_id or "").strip() or None,
                str(detail or "")[:20000] or None,
                timestamp,
                timestamp,
            ),
        )


def get_imap_evidence(
    account_email: str | None = None, kind: str | None = None
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if account_email:
        clauses.append("account_email = ?")
        params.append(_clean_email(account_email))
    if kind:
        clauses.append("kind = ?")
        params.append(str(kind))
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM imap_evidence " + where + " ORDER BY id ASC", params
        ).fetchall()
    return [dict(row) for row in rows]


_BOUNCE_NOTIFY_STATES = ("matched", "soft_escalated", "soft_bounce", "delayed")


def get_bounce_review_summary(
    days: int | None = None, limit: int = 10
) -> dict[str, Any]:
    """Counts + recent bounce/review evidence for operator visibility (F13)."""
    window = max(1, int(days if days is not None else config.BOUNCE_SCAN_DAYS))
    since = (config.eastern_now() - timedelta(days=window)).isoformat(
        timespec="seconds"
    )
    with get_connection() as conn:
        count_rows = conn.execute(
            "SELECT state, COUNT(*) AS n FROM imap_evidence "
            "WHERE kind = 'bounce' AND updated_at >= ? GROUP BY state",
            (since,),
        ).fetchall()
        counts = {str(row["state"] or ""): int(row["n"] or 0) for row in count_rows}
        recent = conn.execute(
            "SELECT id, account_email, uid, state, reason, detail, message_id, "
            "updated_at FROM imap_evidence "
            "WHERE kind = 'bounce' AND updated_at >= ? "
            "ORDER BY id DESC LIMIT ?",
            (since, max(1, int(limit))),
        ).fetchall()
    return {"days": window, "counts": counts, "recent": [dict(r) for r in recent]}


def get_pending_bounce_notifications(limit: int = 25) -> list[dict[str, Any]]:
    """Bounce evidence rows not yet pushed to the owner over Telegram."""
    raw = get_setting("bounce_notify_last_id", "0") or "0"
    try:
        last_id = int(float(raw))
    except (TypeError, ValueError):
        last_id = 0
    placeholders = ",".join("?" for _ in _BOUNCE_NOTIFY_STATES)
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM imap_evidence WHERE kind = 'bounce' AND id > ? "
            f"AND state IN ({placeholders}) ORDER BY id ASC LIMIT ?",
            (last_id, *_BOUNCE_NOTIFY_STATES, max(1, int(limit))),
        ).fetchall()
    return [dict(row) for row in rows]


def ack_bounce_notifications(up_to_id: int) -> None:
    """Advance the notified-evidence watermark (never moves backwards)."""
    try:
        up_to = int(up_to_id)
    except (TypeError, ValueError):
        return
    raw = get_setting("bounce_notify_last_id", "0") or "0"
    try:
        current = int(float(raw))
    except (TypeError, ValueError):
        current = 0
    if up_to > current:
        set_setting("bounce_notify_last_id", str(up_to))


def list_pending_followups(limit: int = 20) -> dict[str, Any]:
    """All leads still awaiting a follow-up, due ones first (for /pending)."""
    max_stages = max(1, int(config.FOLLOWUP_MAX_COUNT))
    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT id, company_name, email, account_used, followup_count,
                   last_contacted_at, sent_at, delivery_hold_until,
                   soft_bounce_count, last_bounce_type
            FROM leads
            WHERE status = ?
              AND COALESCE(followup_count, 0) < ?
              AND replied_at IS NULL
              AND COALESCE(bounced_at, '') = ''
              AND COALESCE(unsubscribed_at, '') = ''
            ORDER BY COALESCE(last_contacted_at, sent_at) ASC, id ASC
            """,
            (config.LEAD_STATUS_SENT, max_stages),
        ).fetchall()
    due_ids = {int(lead["id"]) for lead in get_due_followup_leads()}
    items: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        item["followup_stage"] = int(item.get("followup_count") or 0) + 1
        item["due"] = int(item["id"]) in due_ids
        items.append(item)
    items.sort(
        key=lambda i: (0 if i["due"] else 1, str(i.get("last_contacted_at") or ""), int(i["id"]))
    )
    return {
        "due": sum(1 for item in items if item["due"]),
        "total": len(items),
        "items": items[: max(1, int(limit))],
    }


# ---------------------------------------------------------------------------
# Account statistics and daily plans
# ---------------------------------------------------------------------------


def ensure_account(email: str, start_date: str | None = None) -> None:
    """Create the stats row for a configured account if it is missing."""
    email = _clean_email(email)
    if not _EMAIL_RE.match(email):
        raise ValueError(f"Invalid account email: {email!r}")
    with get_connection() as conn:
        _ensure_account_row(conn, email, start_date)


def get_account_stats(email: str) -> Optional[dict[str, Any]]:
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM accounts_stats WHERE email = ?", (_clean_email(email),)
        ).fetchone()
    return _row_to_dict(row)


def get_all_account_stats() -> list[dict[str, Any]]:
    with get_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM accounts_stats ORDER BY start_date ASC, email ASC"
        ).fetchall()
    return [dict(row) for row in rows]


def record_warmup_send(account_email: str, when: datetime | None = None) -> bool:
    """Increment the warm-up counter and last-send timestamp for an account."""
    email = _clean_email(account_email)
    timestamp = _now_iso(when)
    with get_connection() as conn:
        _ensure_account_row(conn, email)
        cursor = conn.execute(
            """
            UPDATE accounts_stats
            SET warmups_today = warmups_today + 1, last_sent_at = ?
            WHERE email = ?
            """,
            (timestamp, email),
        )
        return cursor.rowcount == 1


def increment_bounces(account_email: str, count: int = 1) -> None:
    """Record newly detected delivery failures for the AI to consider."""
    count = max(0, int(count))
    if count == 0:
        return
    email = _clean_email(account_email)
    with get_connection() as conn:
        _ensure_account_row(conn, email)
        conn.execute(
            "UPDATE accounts_stats SET bounces_count = bounces_count + ? WHERE email = ?",
            (count, email),
        )


def increment_spam_detected(account_email: str, count: int = 1) -> None:
    """Record warm-up mail that was found in the Spam folder and rescued."""
    count = max(0, int(count))
    if count == 0:
        return
    email = _clean_email(account_email)
    with get_connection() as conn:
        _ensure_account_row(conn, email)
        conn.execute(
            "UPDATE accounts_stats SET spam_detected = spam_detected + ? WHERE email = ?",
            (count, email),
        )


def reset_daily_counters(account_email: str) -> bool:
    """Zero today's sent/warm-up counters for one account."""
    email = _clean_email(account_email)
    with get_connection() as conn:
        _ensure_account_row(conn, email)
        cursor = conn.execute(
            """
            UPDATE accounts_stats
            SET sent_today = 0, warmups_today = 0
            WHERE email = ?
            """,
            (email,),
        )
        return cursor.rowcount == 1


def maybe_reset_daily_counters(account_email: str) -> bool:
    """
    Reset counters when the last recorded send happened before today (Eastern).

    This avoids adding another schema column while still giving the AI a clean
    daily view. Returns ``True`` when a reset occurred.
    """
    email = _clean_email(account_email)
    stats = get_account_stats(email)
    if stats is None:
        ensure_account(email)
        return False

    last_sent_at = stats.get("last_sent_at")
    if not last_sent_at:
        return False

    try:
        last = datetime.fromisoformat(str(last_sent_at))
        if last.tzinfo is None:
            last = config.EASTERN_TZ.localize(last)
        last_date: date = last.astimezone(config.EASTERN_TZ).date()
    except (TypeError, ValueError):
        log.warning("Unparseable last_sent_at for %s: %r; resetting counters",
                    email, last_sent_at)
        reset_daily_counters(email)
        return True

    if last_date < config.eastern_now().date():
        reset_daily_counters(email)
        return True
    return False


def reset_all_daily_counters() -> None:
    """Utility for a daily scheduler/CLI reset; safe to call repeatedly."""
    with get_connection() as conn:
        conn.execute(
            "UPDATE accounts_stats SET sent_today = 0, warmups_today = 0"
        )
    log.info("Reset all daily account counters")


def save_ai_plan(
    account_email: str,
    cold_limit: int,
    warmup_target: int,
    mode: str,
    reasoning: str,
    plan_date: str | None = None,
    fallback: bool = False,
) -> None:
    """
    Persist the AI's daily decision.

    ``daily_ai_limit`` remains a first-class column for easy SQL reporting; the
    warm-up target, mode, date, and reasoning are stored as JSON in ``ai_notes``.
    """
    email = _clean_email(account_email)
    try:
        cold_limit = max(0, int(cold_limit))
        warmup_target = max(0, int(warmup_target))
    except (TypeError, ValueError):
        log.warning("Invalid AI limits for %s; storing zeros", email)
        cold_limit, warmup_target = 0, 0

    if mode not in {"normal", "warmup_only", "paused"}:
        mode = "normal"

    notes = {
        "date": plan_date or _today_iso(),
        "warmup_target": warmup_target,
        "mode": mode,
        "reasoning": (reasoning or "")[:1000],
        "fallback": bool(fallback),
        "updated_at": _now_iso(),
    }

    with get_connection() as conn:
        _ensure_account_row(conn, email)
        conn.execute(
            """
            UPDATE accounts_stats
            SET daily_ai_limit = ?, ai_notes = ?
            WHERE email = ?
            """,
            (cold_limit, json.dumps(notes, ensure_ascii=False), email),
        )


def get_ai_plan(account_email: str) -> dict[str, Any]:
    """
    Read the current plan for an account.

    Returns an empty dict if the account has no stats row. Otherwise the result
    always contains ``cold_limit``, ``warmup_target``, ``mode``, ``reasoning``,
    ``date``, and ``fallback`` keys.
    """
    stats = get_account_stats(account_email)
    if stats is None:
        return {}

    raw_notes = stats.get("ai_notes")
    notes: dict[str, Any] = {}
    if raw_notes:
        try:
            parsed = json.loads(raw_notes)
            if isinstance(parsed, dict):
                notes = parsed
            else:
                notes = {"reasoning": str(parsed)}
        except (TypeError, json.JSONDecodeError):
            notes = {"reasoning": str(raw_notes)}

    try:
        warmup_target = max(0, int(notes.get("warmup_target", 0) or 0))
    except (TypeError, ValueError):
        warmup_target = 0

    try:
        cold_limit = max(0, int(stats.get("daily_ai_limit", 0) or 0))
    except (TypeError, ValueError):
        cold_limit = 0

    mode = str(notes.get("mode") or "normal")
    if mode not in {"normal", "warmup_only", "paused"}:
        mode = "normal"

    return {
        "date": notes.get("date"),
        "cold_limit": cold_limit,
        "warmup_target": warmup_target,
        "mode": mode,
        "reasoning": str(notes.get("reasoning") or ""),
        "fallback": bool(notes.get("fallback")),
        "updated_at": notes.get("updated_at"),
    }


# ---------------------------------------------------------------------------
# Aggregates for CLI / Telegram commands
# ---------------------------------------------------------------------------


def stats_summary() -> dict[str, Any]:
    """Compact snapshot suitable for logging or a CLI summary."""
    return {
        "leads_by_status": get_lead_counts(),
        "accounts": get_all_account_stats(),
    }


_NON_CALLABLE_STATUSES = frozenset(
    {config.LEAD_STATUS_BOUNCED, config.LEAD_STATUS_FAILED}
)


def _phone_digit_count(phone: Any) -> int:
    return len(re.sub(r"\D", "", str(phone or "")))


def is_callable_lead(lead: dict[str, Any] | None) -> bool:
    """True when a lead has a named owner and a callable US phone number."""
    if not isinstance(lead, dict):
        return False
    if str(lead.get("status") or "").strip().lower() in _NON_CALLABLE_STATUSES:
        return False
    if not str(lead.get("company_name") or "").strip():
        return False
    if not str(lead.get("owner_name") or "").strip():
        return False
    return _phone_digit_count(lead.get("phone")) >= 10


def get_callable_leads(limit: int = 20) -> list[dict[str, Any]]:
    """
    Leads ready for a cold call: named owner + phone with 10+ digits.

    Bounced/failed leads are excluded; ``new`` leads are listed first, then
    previously contacted ones, each newest first.
    """
    try:
        cap = max(1, min(500, int(limit)))
    except (TypeError, ValueError):
        cap = 20

    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT * FROM leads
            WHERE TRIM(COALESCE(owner_name, '')) <> ''
              AND TRIM(COALESCE(phone, '')) <> ''
              AND status NOT IN (?, ?)
            ORDER BY CASE WHEN status = ? THEN 0 ELSE 1 END, id DESC
            """,
            (
                config.LEAD_STATUS_BOUNCED,
                config.LEAD_STATUS_FAILED,
                config.LEAD_STATUS_NEW,
            ),
        ).fetchall()
    leads = [dict(row) for row in rows if is_callable_lead(dict(row))]
    return leads[:cap]


def count_callable_leads() -> int:
    """Number of leads matching :func:`get_callable_leads`."""
    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT company_name, owner_name, phone, status FROM leads
            WHERE TRIM(COALESCE(owner_name, '')) <> ''
              AND TRIM(COALESCE(phone, '')) <> ''
            """
        ).fetchall()
    return sum(1 for row in rows if is_callable_lead(dict(row)))


def _account_health(bounces: int, spam: int, mode: str) -> str:
    if mode == "paused" or bounces >= 5 or spam >= 3:
        return "at_risk"
    if mode == "warmup_only" or bounces > 0 or spam > 0:
        return "watch"
    return "healthy"


def get_today_stats() -> dict[str, Any]:
    """
    Today's sending totals, lead funnel and per-account health.

    Calls ``maybe_reset_daily_counters`` first so stale counters from a previous
    day do not leak into today's numbers. Never raises for LLM/config issues -
    it only reads the local database.
    """
    refreshed: set[str] = set()
    refresh_order: list[str] = []
    for account in config.ACCOUNTS:
        email = str(getattr(account, "email", "") or "").strip()
        if email and email not in refreshed:
            refreshed.add(email)
            refresh_order.append(email)
    try:
        existing = get_all_account_stats()
    except Exception:
        log.exception("Could not list account stats rows for daily refresh")
        existing = []
    for row in existing:
        email = str(row.get("email") or "").strip()
        if email and email not in refreshed:
            refreshed.add(email)
            refresh_order.append(email)

    for email in refresh_order:
        try:
            ensure_account(email)
            maybe_reset_daily_counters(email)
        except Exception:
            log.exception("Could not refresh daily counters for %s", email)

    accounts: list[dict[str, Any]] = []
    for row in get_all_account_stats():
        email = str(row.get("email") or "")
        plan = get_ai_plan(email) if email else {}
        sent_today = max(0, int(row.get("sent_today") or 0))
        warmups_today = max(0, int(row.get("warmups_today") or 0))
        bounces = max(0, int(row.get("bounces_count") or 0))
        spam = max(0, int(row.get("spam_detected") or 0))
        mode = str(plan.get("mode") or "normal")
        raw_cold_limit = (
            plan.get("cold_limit") if plan else row.get("daily_ai_limit")
        )
        try:
            cold_limit = max(0, int(raw_cold_limit or 0))
        except (TypeError, ValueError):
            cold_limit = 0
        try:
            warmup_target = max(0, int(plan.get("warmup_target") or 0))
        except (TypeError, ValueError):
            warmup_target = 0
        try:
            schedule = get_account_schedule_status(email) if email else {}
        except Exception:
            log.exception("Could not read per-account schedule for %s", email)
            schedule = {}
        accounts.append(
            {
                "email": email,
                "health": _account_health(bounces, spam, mode),
                "sent_today": sent_today,
                "warmups_today": warmups_today,
                "cold_limit": cold_limit,
                "warmup_target": warmup_target,
                "mode": mode,
                "bounces_count": bounces,
                "spam_detected": spam,
                "replies": max(0, int(row.get("replies") or 0)),
                "last_sent_at": row.get("last_sent_at"),
                "plan_reasoning": str(plan.get("reasoning") or "") if plan else "",
                "schedule": schedule,
            }
        )

    counts = get_lead_counts()
    today = _today_iso()
    with get_connection() as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS n FROM lead_context "
            "WHERE substr(created_at, 1, 10) = ?",
            (today,),
        ).fetchone()
    added_today = int(row["n"]) if row else 0

    return {
        "date": today,
        "cold_sent_today": sum(item["sent_today"] for item in accounts),
        "warmups_today": sum(item["warmups_today"] for item in accounts),
        "leads_by_status": counts,
        "leads_total": sum(counts.values()),
        "new_leads": counts.get(config.LEAD_STATUS_NEW, 0),
        "leads_added_today": added_today,
        "followups_sent_today": count_followups_today(today),
        "followups_by_stage_today": count_followups_by_stage_today(today),
        "replies_today": count_replies_today(today),
        "callable_leads": count_callable_leads(),
        "accounts": accounts,
        # F13 operator visibility: bounce/review evidence + paused accounts.
        "bounce_review": get_bounce_review_summary(),
        "paused_accounts": get_paused_accounts(),
        "suppressions_total": _suppression_count(),
    }


def _suppression_count() -> int:
    with get_connection() as conn:
        row = conn.execute("SELECT COUNT(*) AS n FROM suppressions").fetchone()
    return int(row["n"]) if row else 0


# ---------------------------------------------------------------------------
# Persistent Telegram conversation memory
# ---------------------------------------------------------------------------

_CHAT_ROLES = frozenset({"user", "assistant"})
_CHAT_MAX_CONTENT = 4000  # keep single stored messages bounded


def add_chat_message(
    role: str,
    content: str,
    language: str | None = None,
    when: datetime | None = None,
) -> Optional[int]:
    """
    Append one Telegram conversation message and return its row id.

    ``role`` must be ``"user"`` or ``"assistant"`` and ``content`` must be
    non-empty; anything else is ignored (``None``). Messages are stored
    verbatim (minus surrounding whitespace) so Jarvis keeps real memory across
    bot restarts.
    """
    role_key = str(role or "").strip().lower()
    text = str(content or "").strip()
    if role_key not in _CHAT_ROLES or not text:
        return None
    lang = str(language or "").strip().lower()
    if lang not in {"ar", "en"}:
        lang = None
    with get_connection() as conn:
        cursor = conn.execute(
            """
            INSERT INTO chat_history (role, content, language, created_at)
            VALUES (?, ?, ?, ?)
            """,
            (role_key, text[:_CHAT_MAX_CONTENT], lang, _now_iso(when)),
        )
        return int(cursor.lastrowid)


def get_recent_chat_messages(limit: int = 40) -> list[dict[str, Any]]:
    """
    Return up to ``limit`` most recent messages, oldest first.

    Each item is ``{"id", "role", "content", "language", "created_at"}`` in
    chronological order so it can be passed straight into the LLM router.
    """
    try:
        cap = max(1, min(500, int(limit)))
    except (TypeError, ValueError):
        cap = 40
    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT id, role, content, language, created_at
            FROM chat_history
            ORDER BY id DESC
            LIMIT ?
            """,
            (cap,),
        ).fetchall()
    return [dict(row) for row in reversed(rows)]


def count_chat_messages() -> int:
    """Total number of stored conversation messages."""
    with get_connection() as conn:
        row = conn.execute("SELECT COUNT(*) AS n FROM chat_history").fetchone()
    return int(row["n"]) if row else 0


def clear_chat_history() -> int:
    """Delete all stored conversation messages; returns rows removed."""
    with get_connection() as conn:
        cursor = conn.execute("DELETE FROM chat_history")
        return int(cursor.rowcount or 0)


def prune_chat_history(keep: int = 500) -> int:
    """Keep only the newest ``keep`` messages; returns rows removed."""
    try:
        keep = max(1, int(keep))
    except (TypeError, ValueError):
        keep = 500
    with get_connection() as conn:
        cursor = conn.execute(
            """
            DELETE FROM chat_history
            WHERE id NOT IN (
                SELECT id FROM chat_history ORDER BY id DESC LIMIT ?
            )
            """,
            (keep,),
        )
        return max(0, int(cursor.rowcount or 0))
