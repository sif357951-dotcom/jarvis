"""
Human-like execution engine for Jarvis Phase 1.

Responsibilities
----------------
* Send cold email through Gmail SMTP using app passwords.
* Check each account's Gmail Spam folder over IMAP and move warm-up messages
  back to the Inbox automatically.
* Detect delivery-status bounces and feed them to the AI brain.
* Respect the daily cold/warm-up limits chosen by ``brain.py``.
* Rotate across healthy accounts round-robin so the same inbox never sends two
  consecutive messages.
* Operate only Mon-Fri, 8:00 AM-5:00 PM US Eastern, with a random 7-18 minute
  gap between outgoing emails.

Run ``python sender.py --help`` for operational commands. The module is also
importable: ``SenderEngine`` is the seam the future scheduler/Telegram layer
should use.

Warm-up thread state is intentionally in-memory for Phase 1; a restart starts
fresh threads. Leads, account counters, and AI plans are durable in SQLite.
"""

from __future__ import annotations

import argparse
import gc
import html
import imaplib
import json
import logging
import os
import random
import re
import smtplib
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, timedelta
from email import message_from_bytes, policy
from email.message import EmailMessage
from email.utils import format_datetime, make_msgid, parseaddr
from typing import Any, Callable

import brain
import config
import coordination
import database as db

log = logging.getLogger(__name__)


class _SendCancelled(Exception):
    """Send aborted because /stop or Auto-Pilot stop was requested pre-SMTP."""


class _SendOwnershipLost(Exception):
    """This worker's claim token no longer owns the job; SMTP was not called."""


_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_MONTHS = (
    "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
)


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _format_duration(seconds: int | float) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes}m"
    if minutes:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


def _reply_subject(subject: str) -> str:
    cleaned = (subject or "").strip()
    if cleaned.lower().startswith("re:"):
        return cleaned
    return f"Re: {cleaned}"


def _imap_date(value: date) -> str:
    """Format a date as 20-Dec-2026, independent of server locale."""
    return f"{value.day:02d}-{_MONTHS[value.month - 1]}-{value.year}"


# ---------------------------------------------------------------------------
# IMAP helpers
# ---------------------------------------------------------------------------


def _imap_connect(account: config.Account) -> imaplib.IMAP4_SSL:
    """Open and authenticate an IMAP SSL connection, closing it on failure."""
    client = imaplib.IMAP4_SSL(
        config.IMAP_HOST,
        config.IMAP_PORT,
        timeout=config.IMAP_TIMEOUT_SECONDS,
    )
    try:
        client.login(account.email, account.app_password)
    except Exception:
        try:
            client.logout()
        except Exception:
            pass
        raise
    return client


def _imap_text(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", errors="replace")
    if value is None:
        return ""
    return str(value)


def _find_spam_folder(imap: imaplib.IMAP4_SSL) -> str | None:
    """
    Find Gmail's Spam/Junk mailbox by the ``\\Spam`` flag or name.

    Gmail normally exposes ``[Gmail]/Spam``, but the flag-based lookup keeps
    this working for localized mailbox names and Google Workspace variants.
    """
    status, folders = imap.list()
    if status != "OK" or not folders:
        return None

    for raw in folders:
        line = _imap_text(raw)
        match = re.match(
            r'\((?P<flags>[^)]*)\)\s+"(?P<delim>[^"]*)"\s+(?P<name>.+)$',
            line,
        )
        if not match:
            continue

        name = match.group("name").strip()
        if len(name) >= 2 and name.startswith('"') and name.endswith('"'):
            name = name[1:-1]
        flags = match.group("flags").lower()

        if (
            "\\spam" in flags
            or "\\junk" in flags
            or "spam" in name.lower()
            or "junk" in name.lower()
        ):
            return name
    return None


def _select_mailbox(
    imap: imaplib.IMAP4_SSL, name: str, readonly: bool = False
) -> bool:
    safe_name = name.replace("\\", "\\\\").replace('"', '\\"')
    status, _ = imap.select(f'"{safe_name}"', readonly=readonly)
    return status == "OK"


def _fetch_header_fields(
    imap: imaplib.IMAP4_SSL, message_id: bytes, fields: str
) -> Any | None:
    """Fetch selected headers without marking the message as read."""
    status, data = imap.fetch(
        message_id, f"(BODY.PEEK[HEADER.FIELDS ({fields})])"
    )
    if status != "OK" or not data:
        return None
    for part in data:
        if (
            isinstance(part, tuple)
            and len(part) >= 2
            and isinstance(part[1], (bytes, bytearray))
        ):
            return message_from_bytes(bytes(part[1]), policy=policy.default)
    return None


_DSN_ACTION_RE = re.compile(r"^\s*action\s*:\s*([A-Za-z-]+)", re.IGNORECASE | re.MULTILINE)
_DSN_STATUS_RE = re.compile(r"^\s*status\s*:\s*([245])\.(\d+)\.(\d+)", re.IGNORECASE | re.MULTILINE)
_DSN_HARD_MARKERS = (
    "user unknown",
    "does not exist",
    "no such user",
    "no such address",
    "recipient address rejected",
    "address not found",
    "mailbox unavailable",
    "mailbox not found",
    "unknown user",
    "account disabled",
    "5.1.1",
    "5.1.10",
    "550 ",
    "551 ",
    "553 ",
)
_DSN_SOFT_MARKERS = (
    "mailbox full",
    "mailbox is full",
    "over quota",
    "quota exceeded",
    "temporarily unavailable",
    "temporary failure",
    "temporary error",
    "try again later",
    "4.2.2",
    "4.7.1",
    "452 ",
    "421 ",
)


def _dsn_text_parts(message: Any) -> tuple[str, str]:
    """Return ``(delivery_status_text, visible_text)`` for a DSN message."""
    status_chunks: list[str] = []
    body_chunks: list[str] = []
    if message is None or not hasattr(message, "walk"):
        return "", ""
    for part in message.walk():
        ctype = str(part.get_content_type() or "").lower()
        if ctype == "message/delivery-status":
            payload = part.get_payload()
            if isinstance(payload, list):
                for sub in payload:
                    try:
                        status_chunks.append(sub.as_string())
                    except Exception:
                        status_chunks.append(str(sub))
            elif payload is not None:
                status_chunks.append(str(payload))
        elif ctype in ("text/plain", "text/html"):
            try:
                content = part.get_content()
            except Exception:
                raw = part.get_payload(decode=True)
                content = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else (part.get_payload() or "")
            body_chunks.append(str(content or "")[:20000])
    return "\n".join(status_chunks), "\n".join(body_chunks)


def _classify_dsn(message: Any, header: Any = None) -> str:
    """Classify a delivery-status notification as ``hard``, ``soft`` or ``delayed`` (F11).

    * ``hard``: permanent 5.x.x failure, explicit permanent diagnostics, or
      unclear/malformed content (conservative terminal bounce).
    * ``soft``: transient 4.x.x failure (mailbox full / server temp error).
    * ``delayed``: MTA still retrying (Action: delayed or "(Delay)" subject).

    Explicit ``Status: 5.x.x`` always wins; otherwise ``Action: delayed`` and
    delay wording are treated as delayed.
    """
    source = message if message is not None else header
    status_text, body_text = _dsn_text_parts(message)
    subject = str(source.get("Subject", "") if source is not None else "").lower()
    # Strip email addresses before wording checks so local parts/domains such
    # as "owner@delayed.test" or "user-unknown@" cannot spoof a classification.
    subject_clean = re.sub(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}", " ", subject)
    combined = re.sub(
        r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}", " ",
        f"{status_text}\n{body_text}",
    ).lower()
    actions = {m.lower() for m in _DSN_ACTION_RE.findall(status_text)}
    classes = [m[0] for m in _DSN_STATUS_RE.findall(status_text)]
    delay_re = re.compile(
        r"\bdelay(?:ed)?\b|delivery incomplete|still trying|will continue to try|still pending"
    )

    if "5" in classes:
        return "hard"
    if "delayed" in actions:
        return "delayed"
    has_delay_word = bool(delay_re.search(subject_clean) or delay_re.search(combined))
    if "4" in classes:
        if "failed" in actions and not has_delay_word:
            return "soft"
        return "delayed" if has_delay_word else "soft"
    if any(word in combined for word in _DSN_HARD_MARKERS):
        return "hard"
    if has_delay_word:
        return "delayed"
    if any(word in combined for word in _DSN_SOFT_MARKERS):
        return "soft"
    # Unclear correlated DSN: default to the conservative terminal treatment.
    return "hard"


def _is_bounce(message: Any) -> bool:
    from_header = str(message.get("From", "")).lower()
    subject = str(message.get("Subject", "")).lower()
    content_type = str(message.get("Content-Type", "")).lower()
    return any(
        marker in from_header
        for marker in ("mailer-daemon", "postmaster", "mail delivery")
    ) or any(
        marker in subject
        for marker in (
            "delivery status notification",
            "undelivered mail",
            "failure notice",
            "returned mail",
            "delivery failure",
            "mail delivery failed",
            "delivery incomplete",
        )
    ) or "multipart/report" in content_type


_EMAIL_IN_TEXT_RE = re.compile(
    r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"
)
_DSN_IGNORED_LOCAL_RE = re.compile(
    r"^(?:mailer-daemon|postmaster|no-?reply|do-?not-?reply|donotreply)$",
    re.IGNORECASE,
)


def _clean_dsn_address(value: Any) -> str:
    """Extract one bare address from a DSN field such as ``rfc822; a@b.test``."""
    text = str(value or "").strip()
    if not text:
        return ""
    if ";" in text:
        text = text.rsplit(";", 1)[-1].strip()
    _, address = parseaddr(text)
    address = (address or "").strip().lower()
    if not address or "@" not in address:
        found = _EMAIL_IN_TEXT_RE.findall(text)
        address = found[0].lower() if found else ""
    return address


def _extract_dsn_correlation(
    message: Any, own_emails: set[str] | None = None
) -> tuple[set[str], set[str]]:
    """
    Extract failed-recipient addresses and original-message-id tokens from a
    full MIME delivery-status notification (no body truncation).

    Sources: top-level headers (In-Reply-To/References/X-Failed-Recipients),
    ``message/delivery-status`` Final-Recipient/Original-Recipient fields, the
    embedded ``message/rfc822`` original headers, and every text/plain or
    text/html body part (full decoded content).
    """
    own = {str(item or "").strip().lower() for item in (own_emails or set())}
    addresses: set[str] = set()
    message_ids: set[str] = set()

    def add_address(value: Any) -> None:
        address = _clean_dsn_address(value)
        if not address or address in own:
            return
        local = address.split("@", 1)[0]
        if _DSN_IGNORED_LOCAL_RE.match(local):
            return
        addresses.add(address)

    def add_ids(value: Any) -> None:
        for token in _message_id_tokens(value):
            message_ids.add(token.strip())

    if message is None:
        return addresses, message_ids

    for name in ("In-Reply-To", "References"):
        try:
            add_ids(message.get(name))
        except Exception:
            pass
    try:
        for item in str(message.get("X-Failed-Recipients") or "").split(","):
            add_address(item)
    except Exception:
        pass

    def handle_part(part: Any) -> None:
        try:
            content_type = str(part.get_content_type() or "").lower()
        except Exception:
            return
        if content_type == "message/delivery-status":
            payload = None
            try:
                payload = part.get_payload()
            except Exception:
                payload = None
            blocks = payload if isinstance(payload, list) else []
            for block in blocks:
                if not hasattr(block, "get"):
                    # Tolerate a raw string payload split into blocks.
                    for line in str(block or "").splitlines():
                        key, _, value = line.partition(":")
                        if key.strip().lower() in {
                            "final-recipient",
                            "original-recipient",
                            "x-actual-recipient",
                        }:
                            add_address(value)
                    continue
                for field in (
                    "Final-Recipient",
                    "Original-Recipient",
                    "X-Actual-Recipient",
                ):
                    try:
                        value = block.get(field)
                    except Exception:
                        value = None
                    if value:
                        add_address(value)
        elif content_type == "message/rfc822":
            payload = None
            try:
                payload = part.get_payload()
            except Exception:
                payload = None
            nested = payload if isinstance(payload, list) else []
            for inner in nested:
                if not hasattr(inner, "get"):
                    continue
                for field in (
                    "To",
                    "Delivered-To",
                    "X-Original-To",
                    "Original-Recipient",
                    "Final-Recipient",
                    "X-Failed-Recipients",
                ):
                    try:
                        value = inner.get(field)
                    except Exception:
                        value = None
                    if not value:
                        continue
                    for piece in str(value).split(","):
                        add_address(piece)
                for field in ("Message-ID", "In-Reply-To", "References"):
                    try:
                        add_ids(inner.get(field))
                    except Exception:
                        pass
        elif content_type in ("text/plain", "text/html"):
            text = ""
            try:
                decoded = part.get_content()
                if isinstance(decoded, bytes):
                    decoded = decoded.decode("utf-8", errors="replace")
                text = str(decoded or "")
            except Exception:
                try:
                    payload = part.get_payload(decode=True) or b""
                    text = bytes(payload).decode(
                        part.get_content_charset() or "utf-8", errors="replace"
                    )
                except Exception:
                    text = ""
            if content_type == "text/html":
                text = _html_to_text(text)
            for address in _EMAIL_IN_TEXT_RE.findall(text):
                add_address(address)

    try:
        for part in message.walk():
            handle_part(part)
    except Exception:
        # The caller keeps the message unprocessed when correlation is partial.
        raise
    return addresses, message_ids


def _fetch_full_message(imap: imaplib.IMAP4_SSL, message_id: bytes) -> Any | None:
    """Fetch and parse a complete message without marking it read."""
    status, data = imap.fetch(message_id, "(BODY.PEEK[])")
    if status != "OK" or not data:
        return None
    for part in data:
        if (
            isinstance(part, tuple)
            and len(part) >= 2
            and isinstance(part[1], (bytes, bytearray))
        ):
            return message_from_bytes(bytes(part[1]), policy=policy.default)
    return None


def _imap_uidvalidity(imap: Any) -> str:
    """Return the selected mailbox's UIDVALIDITY as text ('' if unknown)."""
    try:
        result = imap.response("UIDVALIDITY")
        if isinstance(result, tuple) and len(result) >= 2 and result[1]:
            value = _imap_text(result[1][0]).strip()
            if value:
                return value
    except Exception:
        pass
    for attribute in ("uidvalidity",):
        value = getattr(imap, attribute, None)
        if value is None:
            continue
        try:
            value = value() if callable(value) else value
        except Exception:
            continue
        text = _imap_text(value).strip()
        if text:
            return text
    return ""


def _uid_search(imap: Any, criteria: str) -> list[int]:
    """UID SEARCH returning numeric UIDs in server order (never raises on junk)."""
    status, data = imap.uid("SEARCH", None, criteria)
    if status != "OK" or not data:
        return []
    raw = data[0] if isinstance(data, (list, tuple)) and data else data
    if isinstance(raw, (list, tuple)):
        chunks = raw
    else:
        chunks = str(_imap_text(raw)).split()
    uids: list[int] = []
    for chunk in chunks:
        for token in _imap_text(chunk).split():
            try:
                uids.append(int(token))
            except (TypeError, ValueError):
                continue
    return uids


def _parse_fetch_payload(data: Any) -> Any | None:
    if not data:
        return None
    for part in data:
        if (
            isinstance(part, tuple)
            and len(part) >= 2
            and isinstance(part[1], (bytes, bytearray))
        ):
            return message_from_bytes(bytes(part[1]), policy=policy.default)
    return None


def _uid_fetch_header_fields(imap: Any, uid: int, fields: str) -> Any | None:
    """Fetch selected headers by UID without marking the message read."""
    status, data = imap.uid(
        "FETCH", str(int(uid)), f"(BODY.PEEK[HEADER.FIELDS ({fields})])"
    )
    if status != "OK":
        return None
    return _parse_fetch_payload(data)


def _uid_fetch_full_message(imap: Any, uid: int) -> Any | None:
    status, data = imap.uid("FETCH", str(int(uid)), "(BODY.PEEK[])")
    if status != "OK":
        return None
    return _parse_fetch_payload(data)


def _uid_mark_seen(imap: Any, uid: int, account_email: str) -> None:
    try:
        status, _ = imap.uid("STORE", str(int(uid)), "+FLAGS", "(\\Seen)")
        if status != "OK":
            log.warning("Could not mark handled mail as seen for %s", account_email)
    except Exception:
        log.warning(
            "Could not mark handled mail as seen for %s",
            account_email,
            exc_info=True,
        )


def _extract_from_email(value: Any) -> str:
    """Return the bare lowercase address from a From header value."""
    text = str(value or "").strip()
    if not text:
        return ""
    _, address = parseaddr(text)
    return (address or "").strip().lower()


def _header_text(message: Any, name: str) -> str:
    try:
        return str(message.get(name) or "").strip()
    except Exception:
        return ""


def _message_id_tokens(value: Any) -> list[str]:
    return re.findall(r"<[^<>]+>", str(value or ""))


_AUTO_REPLY_SUBJECT_RE = re.compile(
    r"(automatic reply|auto[\s-]?reply|autoreply|automatic response|"
    r"auto[\s-]?response|out of (?:the )?office|away from (?:the |my )?office|"
    r"on vacation|vacation reply|annual leave|maternity leave|paternity leave|"
    r"extended leave|delivery status notification|undeliverable|"
    r"mail delivery failed|returned mail|failure notice|delivery failure|"
    r"رد تلقائي|رد آلي|رد الي|خارج المكتب|في أجازة|في إجازة|أجازة)",
    re.IGNORECASE,
)
_AUTO_REPLY_LOCAL_RE = re.compile(
    r"^(?:mailer-daemon|postmaster|no-?reply|do-?not-?reply|donotreply|"
    r"auto-?reply|auto-?responder|bounces?|notifications?)$",
    re.IGNORECASE,
)
_AUTO_REPLY_BODY_RE = re.compile(
    r"(out of (?:the )?office|out of office|automatic reply|auto[\s-]?reply|"
    r"auto[\s-]?response|autoresponder|on vacation|away from (?:the |my )?office|"
    r"limited access to email|will be out of the office|currently travelling|"
    r"currently traveling|رد تلقائي|خارج المكتب|في أجازة|في إجازة)",
    re.IGNORECASE,
)


_UNSUBSCRIBE_BODY_RE = re.compile(
    r"\b(?:unsubscribe|opt[\s-]?out|remove\s+me(?:\s+from)?|take\s+me\s+off|"
    r"stop\s+(?:emailing|sending|contacting|messaging)|"
    r"do\s+not\s+(?:email|contact|message)|don'?t\s+(?:email|contact|message)|"
    r"leave\s+me\s+alone)\b|"
    r"شيلني|شيل\s+اسمي|وقف\s+(?:ال)?رسائل|مش\s+عايز\s+(?:ايميلات|إيميلات|رسائل)",
    re.IGNORECASE,
)

_INTEREST_RE = re.compile(
    r"\b(?:interested|yes\b|yeah|sure|sounds good|send\s+(?:me\s+)?"
    r"(?:details|info|information|pricing|a\s+quote|quote|more)|"
    r"more\s+(?:info|information|details)|call\s+me|my\s+(?:number|phone)|"
    r"phone|pricing|quote|estimate|schedule|meeting|appointment|"
    r"available|availability|let'?s\s+talk|talk|discuss|how\s+much|"
    r"what(?:'s|\s+is)\s+the\s+(?:price|cost)|"
    r"please\s+(?:send|call|email|contact)|reach\s+me|"
    r"need\s+(?:a\s+|an\s+)?(?:quote|estimate|service|help|hvac)|looking\s+for)\b",
    re.IGNORECASE,
)
_DECLINE_RE = re.compile(
    r"\b(?:not\s+interested|no\s+thanks?|no\s+thank\s+you|not\s+now|"
    r"no\s+longer\s+interested)\b",
    re.IGNORECASE,
)
_QUOTE_START_PATTERNS = (
    re.compile(r"(?im)^\s*On\b[^\n]{0,400}?\bwrote:\s*$"),
    re.compile(r"(?im)^\s*-{2,}\s*Original Message\s*-{2,}\s*$"),
    re.compile(r"(?im)^\s*_{5,}\s*$"),
    re.compile(r"(?im)^\s*From:\s*.+\r?\n\s*(?:Sent|Date|To|Subject):\s*"),
    re.compile(r"(?m)^\s*>"),
)


def _strip_quoted_history(text: str) -> str:
    """
    Return only the newly written reply text, excluding quoted history.

    Quoted originals can contain our compliance footer ("reply unsubscribe"),
    Outlook/Gmail reply headers, or "> quoted" lines.  Only the new text may
    drive opt-out or auto-reply classification.
    """
    raw = str(text or "").replace("\r\n", "\n").replace("\r", "\n")
    cut = len(raw)
    for pattern in _QUOTE_START_PATTERNS:
        match = pattern.search(raw)
        if match and match.start() < cut:
            cut = match.start()
    return raw[:cut].strip()


def _classify_reply_message(message: Any) -> dict[str, Any]:
    """
    Classify one incoming matched reply using structured headers first and the
    NEW text (not quoted history) for opt-out / auto-reply body phrases.

    Returns ``outcome`` (``reply`` or ``auto``), a stable ``reason`` code,
    ``opt_out`` (explicit opt-out in new text only), ``human_review`` (preserve
    ambiguous/body-only classifications in ``imap_evidence``), and the text.
    """
    body = _extract_reply_body(message)
    new_text = _strip_quoted_history(body)
    snippet = new_text[:4000] if new_text else body[:4000]

    if _is_auto_reply(message):
        return {
            "outcome": "auto",
            "reason": "auto_header",
            "opt_out": False,
            "human_review": False,
            "body": body,
            "new_text": new_text,
            "detail": snippet,
        }
    if not new_text.strip():
        return {
            "outcome": "auto",
            "reason": "quoted_only" if body.strip() else "empty_body",
            "opt_out": False,
            "human_review": True,
            "body": body,
            "new_text": new_text,
            "detail": snippet,
        }

    window = new_text[:1200]
    opt_out = bool(_UNSUBSCRIBE_BODY_RE.search(window))
    declined = bool(_DECLINE_RE.search(window))
    interest = bool(_INTEREST_RE.search(window)) and not declined
    auto_phrase = bool(_AUTO_REPLY_BODY_RE.search(new_text[:600]))

    if opt_out:
        reason, outcome, human_review = "explicit_optout", "reply", False
    elif declined:
        reason, outcome, human_review = "declined", "reply", False
    elif auto_phrase and not interest:
        # Body-only vacation phrasing with no structured auto header: preserve
        # for human review; do not record a reply or advance the sequence.
        reason, outcome, human_review = "auto_body", "auto", True
    elif auto_phrase and interest:
        # "currently travelling but yes, send details" is a genuine reply.
        reason, outcome, human_review = "auto_phrase_with_interest", "reply", True
    elif interest:
        reason, outcome, human_review = "interest", "reply", False
    else:
        reason, outcome, human_review = "unclassified_reply", "reply", True

    return {
        "outcome": outcome,
        "reason": reason,
        "opt_out": bool(opt_out and outcome == "reply"),
        "human_review": human_review,
        "body": body,
        "new_text": new_text,
        "detail": snippet,
    }


def _is_auto_reply(message: Any) -> bool:
    """True for auto-responders, vacation replies, bounces and list noise."""
    auto_submitted = _header_text(message, "Auto-Submitted").lower()
    if auto_submitted and auto_submitted != "no":
        return True
    for name in (
        "X-Autoreply",
        "X-Autorespond",
        "X-Autoresponder",
        "X-Auto-Response-Suppress",
        "X-Autogenerated",
    ):
        if _header_text(message, name):
            return True
    precedence = _header_text(message, "Precedence").lower()
    if precedence in {"bulk", "junk", "list", "auto_reply", "auto-reply"}:
        return True
    if _header_text(message, "List-Id") or _header_text(message, "List-Unsubscribe"):
        return True
    if "multipart/report" in _header_text(message, "Content-Type").lower():
        return True
    if _AUTO_REPLY_SUBJECT_RE.search(_header_text(message, "Subject")):
        return True
    from_email = _extract_from_email(_header_text(message, "From"))
    local_part = from_email.split("@", 1)[0] if from_email else ""
    if local_part and _AUTO_REPLY_LOCAL_RE.match(local_part):
        return True
    return False


def _html_to_text(markup: str) -> str:
    text = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", markup)
    text = re.sub(r"(?i)<br\s*/?>", "\n", text)
    text = re.sub(r"(?i)</(?:p|div|tr|li|h[1-6])>", "\n", text)
    text = re.sub(r"<[^>]+>", " ", text)
    return re.sub(r"[ \t]+", " ", html.unescape(text))


def _extract_reply_body(message: Any) -> str:
    """Return the readable plain-text body of an incoming lead reply."""
    part = None
    try:
        part = message.get_body(preferencelist=("plain", "html"))
    except Exception:
        part = None

    content = ""
    if part is not None:
        try:
            content = part.get_content()
        except Exception:
            try:
                payload = part.get_payload(decode=True) or b""
                content = payload.decode(
                    part.get_content_charset() or "utf-8", errors="replace"
                )
            except Exception:
                content = ""
        if not isinstance(content, str):
            content = str(content or "")
        if str(part.get_content_type() or "").lower() == "text/html":
            content = _html_to_text(content)

    if not content and hasattr(message, "walk"):
        for candidate in message.walk():
            if candidate.get_content_type() != "text/plain":
                continue
            if candidate.get_content_disposition() == "attachment":
                continue
            try:
                payload = candidate.get_payload(decode=True) or b""
                content = payload.decode(
                    candidate.get_content_charset() or "utf-8", errors="replace"
                )
                break
            except Exception:
                continue

    text = str(content or "").replace("\r\n", "\n").replace("\r", "\n")
    text = "\n".join(line.rstrip() for line in text.split("\n"))
    text = re.sub(r"\n{3,}", "\n\n", text).strip()
    if len(text) > 6000:
        text = text[:5997].rstrip() + "..."
    return text


# ---------------------------------------------------------------------------
# Warm-up thread state
# ---------------------------------------------------------------------------


@dataclass
class WarmupThread:
    """An in-memory conversation between two of our own accounts."""

    thread_id: str
    subject: str
    accounts: dict[str, str]  # "initiator"/"responder" -> account email
    messages: list[dict[str, str]]
    message_ids: list[str] = field(default_factory=list)
    next_index: int = 0
    created_date: str = field(
        default_factory=lambda: config.eastern_now().date().isoformat()
    )

    @property
    def complete(self) -> bool:
        return self.next_index >= len(self.messages)


# ---------------------------------------------------------------------------
# Sender engine
# ---------------------------------------------------------------------------


class SenderEngine:
    """Stateful, single-process executor for cold email and warm-up traffic."""

    def __init__(
        self,
        accounts: list[config.Account] | None = None,
        dry_run: bool = False,
        enforce_hours: bool = True,
    ) -> None:
        self.accounts = list(accounts) if accounts is not None else config.require_accounts()
        if not self.accounts:
            raise RuntimeError("At least one Gmail account is required")

        self.account_map = {account.email: account for account in self.accounts}
        if len(self.account_map) != len(self.accounts):
            raise ValueError("Duplicate account emails in configuration")

        self.dry_run = dry_run
        self.enforce_hours = enforce_hours

        self.last_account: str | None = None
        self.last_action: str | None = None
        self.last_followup_result: dict[str, Any] = {
            "sent": 0,
            "by_stage": {"stage_1": 0, "stage_2": 0, "stage_3": 0},
            "skipped": 0,
            "deferred": 0,
        }
        self.cooldowns: dict[str, float] = {}
        self.threads: list[WarmupThread] = []
        self.spam_due: dict[str, float] = {
            account.email: 0.0 for account in self.accounts
        }
        self.last_bounce_scan_date: str | None = None
        self._single_account_warned = False
        self.worker_id = f"pid{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self.job_lease_seconds = 300.0
        self.stop_event: threading.Event | None = None

        db.init_db()
        for account in self.accounts:
            db.ensure_account(account.email)
        # Recover stale claims from a crashed process before doing any work.
        try:
            db.reconcile_send_jobs()
        except Exception:
            log.exception("Could not reconcile stale send jobs at startup")

    # -- public API ---------------------------------------------------------

    def _stop_requested(self) -> bool:
        event = self.stop_event
        try:
            return bool(event is not None and event.is_set())
        except Exception:
            return False

    def run_cycle(self, dry_run: bool | None = None) -> bool:
        """
        Run one decision/send cycle.

        Returns ``True`` when an email was sent (or would be sent in dry-run).
        The caller is responsible for the random inter-email delay. The whole
        cycle holds the network lease so scraping never overlaps SMTP/IMAP work;
        when a scrape batch is active this cycle is skipped safely.
        """
        with coordination.network_session(wait=False) as acquired:
            if not acquired:
                log.info("Skipping send cycle: a scrape batch is active")
                return False
            return self._run_cycle_locked(dry_run)

    def _run_cycle_locked(self, dry_run: bool | None = None) -> bool:
        dry = self.dry_run if dry_run is None else dry_run

        if self._stop_requested():
            log.info("Sender cycle stopped by request before doing any work")
            return False
        if self.enforce_hours and not config.is_active_hours():
            log.info("Outside US Eastern active hours (business or weekend light); skipping cycle")
            return False

        try:
            self._daily_maintenance()
            self._spam_maintenance()
            self._prune_threads()

            action = self._choose_action()
            if action is None:
                log.info("No eligible action this cycle")
                return False

            if action["type"] == "cold":
                return self._execute_cold(action, dry)
            return self._execute_warmup(action, dry)
        finally:
            gc.collect()

    def run_maintenance(self) -> None:
        """Run bounce/plan refresh and spam rescue without sending anything."""
        with coordination.network_session(wait=False) as acquired:
            if not acquired:
                log.info("Skipping sender maintenance: a scrape batch is active")
                return
            try:
                self._daily_maintenance()
                self._spam_maintenance()
                self._prune_threads()
            finally:
                gc.collect()

    # -- 3-stage follow-up sequence (max 3 per lead) ------------------------

    def _followup_safe_to_send(
        self, lead: dict[str, Any], account_email: str
    ) -> bool:
        """
        Strict pre-send safety guard, re-read from SQLite right before any send.

        Blocks the follow-up when the lead is no longer ``status='sent'`` (it
        replied, bounced, unsubscribed or failed), when ``replied_at`` /
        ``bounced_at`` / ``unsubscribed_at`` is set, when the 3-stage cap is
        reached, when the snapshot is stale, or when another account is now
        recorded as the sender (follow-ups must come from the same Gmail
        account as the cold email).
        """
        try:
            fresh = db.get_lead(int(lead.get("id")))
        except Exception:
            log.exception("Follow-up safety check could not reload lead %s", lead.get("id"))
            return False
        if not fresh:
            return False
        if str(fresh.get("status") or "") != config.LEAD_STATUS_SENT:
            log.info(
                "Follow-up blocked for lead %s: status is %r (must stay sent)",
                fresh.get("id"),
                fresh.get("status"),
            )
            return False
        try:
            if db.is_suppressed(str(fresh.get("email") or "")):
                log.info(
                    "Follow-up blocked for lead %s: address is on the suppression list",
                    fresh.get("id"),
                )
                return False
        except Exception:
            log.exception("Suppression check failed for lead %s", fresh.get("id"))
            return False
        if (
            str(fresh.get("replied_at") or "").strip()
            or str(fresh.get("bounced_at") or "").strip()
            or str(fresh.get("unsubscribed_at") or "").strip()
        ):
            log.info(
                "Follow-up blocked for lead %s: reply/bounce/unsubscribe recorded",
                fresh.get("id"),
            )
            return False
        try:
            count = int(fresh.get("followup_count") or 0)
        except (TypeError, ValueError):
            count = 0
        max_stages = max(1, int(config.FOLLOWUP_MAX_COUNT))
        if count >= max_stages:
            return False
        snapshot_count = lead.get("followup_count")
        if snapshot_count is not None and int(snapshot_count or 0) != count:
            log.info(
                "Follow-up skipped for lead %s: stale followup_count (%s != %s)",
                fresh.get("id"),
                snapshot_count,
                count,
            )
            return False
        if str(fresh.get("account_used") or "").strip().lower() != account_email:
            log.warning(
                "Follow-up blocked for lead %s: account mismatch (%r != %r)",
                fresh.get("id"),
                fresh.get("account_used"),
                account_email,
            )
            return False
        return True

    def run_followup_cycle(self, max_followups: int | None = None) -> int:
        """
        Send the next due stage (1, 2 or 3) to sent leads that never replied.

        A lead is due for its next stage once the stage's Mon-Fri business-day
        delay has passed since the last contact (Stage 1 = 3 business days
        after the cold email, Stage 2 = 4 after Stage 1, Stage 3 = 5 after
        Stage 2) and ``followup_count`` is below 3. Each follow-up goes out from
        the same Gmail account that sent the cold email, as a proper reply
        (``Re:`` subject + ``In-Reply-To``/``References`` the original
        Message-ID). At most one stage per lead per day,
        ``FOLLOWUP_MAX_PER_DAY`` caps the daily total across all accounts and
        ``FOLLOWUP_ACCOUNT_DAILY_LIMIT`` caps each account. The sent breakdown
        by stage is stored in ``self.last_followup_result``; returns the number
        of follow-ups actually sent.
        """
        self.last_followup_result = {
            "sent": 0,
            "by_stage": {"stage_1": 0, "stage_2": 0, "stage_3": 0},
            "skipped": 0,
            "deferred": 0,
        }
        with coordination.network_session(wait=False) as acquired:
            if not acquired:
                log.info("Skipping follow-up cycle: a scrape batch is active")
                return 0
            return self._run_followup_cycle_locked(max_followups)

    def _run_followup_cycle_locked(self, max_followups: int | None = None) -> int:
        result = self.last_followup_result
        if self._stop_requested():
            log.info("Follow-up cycle stopped by request before doing any work")
            return 0
        if self.enforce_hours and not config.is_active_hours():
            log.info("Outside US Eastern active hours (business or weekend light); skipping follow-ups")
            return 0
        try:
            try:
                # Refresh bounce/unsubscribe state before any follow-up is chosen.
                self._daily_maintenance()
            except Exception:
                log.exception(
                    "Follow-up maintenance failed; continuing with fresh DB guards"
                )
            return self._send_due_followups(result, max_followups)
        finally:
            gc.collect()

    def _send_due_followups(
        self, result: dict[str, Any], max_followups: int | None = None
    ) -> int:
        # Weekend Light Mode scales the global and per-account daily follow-up
        # caps by WEEKEND_SCALE_FACTOR (~35% of the weekday limit).
        daily_cap = config.weekend_scaled_cap(max(0, int(config.FOLLOWUP_MAX_PER_DAY)))
        if daily_cap <= 0:
            return 0
        remaining = daily_cap - db.count_followups_today()
        if max_followups is not None:
            remaining = min(remaining, max(0, int(max_followups)))
        if remaining <= 0:
            return 0

        per_account_cap = config.weekend_scaled_cap(
            max(
                0, int(getattr(config, "FOLLOWUP_ACCOUNT_DAILY_LIMIT", 0) or 0)
            )
        )
        account_sent: dict[str, int] = {}
        sent = 0
        try:
            due_leads = list(db.get_due_followup_leads())
        except Exception:
            log.exception("Could not load due follow-ups (database unavailable?); skipping cycle")
            return 0
        for lead in due_leads:
            if sent >= remaining or self._stop_requested():
                break
            account_email = str(lead.get("account_used") or "").strip().lower()
            account = self.account_map.get(account_email)
            if account is None:
                log.debug(
                    "Skipping follow-up for lead %s: account %r is not configured",
                    lead.get("id"),
                    account_email,
                )
                continue
            if account_email not in account_sent:
                # Seed from SQLite so per-account caps also hold across separate
                # runs on the same day (scheduler ticks, manual /followup, etc.).
                try:
                    account_sent[account_email] = db.count_account_followups_today(
                        account_email
                    )
                except Exception:
                    log.exception(
                        "Could not count today's follow-ups for %s", account_email
                    )
                    account_sent[account_email] = 0
            if per_account_cap > 0 and account_sent.get(account_email, 0) >= per_account_cap:
                result["deferred"] += 1
                continue
            if self._in_cooldown(account_email) or not self._schedule_ready(
                account_email
            ):
                result["deferred"] += 1
                log.info(
                    "Follow-up for lead %s deferred: account %s is pacing, "
                    "cooling down or reserved",
                    lead.get("id"),
                    account_email,
                )
                continue
            plan = self._active_plan(account_email)
            if plan.get("mode") == "paused":
                continue
            if not self._followup_safe_to_send(lead, account_email):
                result["skipped"] += 1
                continue
            # Strict grounding: never ask the LLM for a follow-up when the
            # lead has no usable scraped website text.
            try:
                brain.ensure_lead_website_text(self._lead_for_personalization(lead))
            except brain.InsufficientWebsiteTextError as exc:
                log.info(
                    "Skipping follow-up for lead %s: %s", lead.get("id"), exc
                )
                result["skipped"] += 1
                continue
            stage = int(
                lead.get("followup_stage")
                or (int(lead.get("followup_count") or 0) + 1)
            )
            if self._send_followup(
                account,
                lead,
                stage,
                daily_limit=per_account_cap if per_account_cap > 0 else None,
                global_limit=daily_cap,
            ):
                sent += 1
                account_sent[account_email] = account_sent.get(account_email, 0) + 1
                stage_key = f"stage_{max(1, min(3, stage))}"
                result["by_stage"][stage_key] += 1
        result["sent"] = sent
        if sent:
            log.info(
                "Follow-up cycle sent %s follow-up(s): stage 1=%s, stage 2=%s, stage 3=%s",
                sent,
                result["by_stage"]["stage_1"],
                result["by_stage"]["stage_2"],
                result["by_stage"]["stage_3"],
            )
        return sent

    def _precheck_lead_reply(self, account: config.Account, lead: dict[str, Any]) -> bool:
        """
        Live IMAP pre-send check: has the lead replied since our last scan?

        Scans the account's Inbox with the same UID-aware logic as the reply
        watcher immediately before a follow-up goes out.  Recording a reply
        flips the lead to 'replied' / 'unsubscribed', so the follow-up is
        skipped even when the watcher's periodic scan has not run yet.

        Returns ``True`` when the follow-up must be skipped.  If IMAP is
        unreachable we fail CLOSED (skip the follow-up, keep it due) rather
        than risk emailing someone who already replied.
        """
        lead_id = int(lead["id"])
        try:
            watcher = ReplyWatcher(accounts=[account], scan_days=config.IMAP_REPLY_SCAN_DAYS)
            replies = watcher.check_account(account, allow_coordination_skip=True)
        except Exception:
            log.warning(
                "Pre-send inbox check failed for %s; deferring follow-up for lead %s",
                account.email,
                lead_id,
                exc_info=True,
            )
            return True
        for reply in replies:
            if int(reply.get("lead_id") or 0) == lead_id:
                return True
        try:
            fresh = db.get_lead(lead_id)
        except Exception:
            log.exception("Could not re-read lead %s after inbox pre-check", lead_id)
            return True
        if fresh is None:
            return True
        return not (
            str(fresh.get("status") or "") == config.LEAD_STATUS_SENT
            and not fresh.get("replied_at")
            and not fresh.get("bounced_at")
            and not fresh.get("unsubscribed_at")
        )

    def _send_followup(
        self,
        account: config.Account,
        lead: dict[str, Any],
        stage: int | None = None,
        *,
        daily_limit: int | None = None,
        global_limit: int | None = None,
    ) -> bool:
        """Generate and send one stage-specific threaded reply; True on send."""
        if self._stop_requested():
            log.info("Follow-up skipped: stop requested before generation")
            return False
        stage_number = brain.normalize_followup_stage(
            stage if stage is not None else (int(lead.get("followup_count") or 0) + 1)
        )
        lead_for_ai = self._lead_for_personalization(lead)
        try:
            brain.ensure_lead_website_text(lead_for_ai)
        except brain.InsufficientWebsiteTextError as exc:
            log.warning(
                "Follow-up stage %s skipped for %s: %s",
                stage_number,
                lead.get("company_name") or lead.get("email"),
                exc,
            )
            return False
        if self._stop_requested():
            log.info("Follow-up skipped: stop requested before generation")
            return False
        try:
            bump = brain.write_followup_bump(lead_for_ai, stage_number)
            if not isinstance(bump, dict):
                raise ValueError("brain returned a non-dict follow-up bump")
            body = str(bump.get("body") or "").strip()
            if not body:
                raise ValueError("brain returned an empty follow-up body")
        except Exception as exc:
            log.warning(
                "Follow-up stage %s generation failed for %s: %s",
                stage_number,
                lead.get("company_name") or lead.get("email"),
                exc,
            )
            return False

        if self._stop_requested():
            log.info("Follow-up stage %s cancelled by /stop before precheck", stage_number)
            return False
        # Strict guard again right before handing anything to SMTP: the lead
        # must still be 'sent', unreplied, not bounced/unsubscribed, same account.
        if not self._followup_safe_to_send(lead, account.email.strip().lower()):
            return False

        lead_id = int(lead["id"])
        if bool(getattr(config, "PRECHECK_INBOX_BEFORE_FOLLOWUP", True)):
            if self._precheck_lead_reply(account, lead):
                log.info(
                    "Follow-up stage %s for lead %s skipped: reply/state change "
                    "detected before send",
                    stage_number,
                    lead_id,
                )
                return False
        if self._stop_requested():
            log.info(
                "Follow-up stage %s for lead %s cancelled by /stop before claim",
                stage_number,
                lead_id,
            )
            return False

        company = str(lead.get("company_name") or "your company").strip()
        subject = _reply_subject(
            str(lead.get("subject") or f"Quick question about {company}")
        )
        original_id = str(lead.get("message_id") or "").strip() or None
        references = [original_id] if original_id else None

        domain = account.email.partition("@")[2] or None
        message_id = make_msgid(domain=domain)
        try:
            job = db.claim_send_job(
                lead_id,
                stage_number,
                account.email,
                self.worker_id,
                message_id=message_id,
                subject=subject,
                lease_seconds=self.job_lease_seconds,
                daily_limit=daily_limit,
                global_daily_limit=global_limit,
                enforce_schedule=True,
            )
        except Exception:
            log.exception(
                "Could not claim follow-up slot for lead %s stage %s; not sending",
                lead_id,
                stage_number,
            )
            return False
        if job is None:
            log.info(
                "Follow-up stage %s for lead %s skipped: already claimed/sending, "
                "state changed, suppressed, daily cap reached, or account %s is "
                "pacing/cooling down",
                stage_number,
                lead_id,
                account.email,
            )
            return False
        job_id = int(job["id"])
        token = str(job["claim_token"])
        if self._stop_requested():
            self._fail_job(job_id, token, error="stop requested before SMTP")
            log.info(
                "Follow-up stage %s for lead %s cancelled before SMTP by /stop",
                stage_number,
                lead_id,
            )
            return False
        try:
            stopped = self._stop_requested()
            if not stopped and not db.mark_send_job_sending(
                job_id, token, lease_seconds=self.job_lease_seconds
            ):
                log.warning("Follow-up job %s lost its claim before SMTP", job_id)
                return False
            if stopped:
                self._fail_job(job_id, token, error="stop requested before SMTP")
                log.info(
                    "Follow-up stage %s for lead %s cancelled before SMTP by /stop",
                    stage_number,
                    lead_id,
                )
                return False
        except Exception:
            log.exception("Could not mark follow-up job %s as sending; not sending", job_id)
            return False

        try:
            sent_message_id = self._send_email(
                account=account,
                to_email=str(lead.get("email") or ""),
                subject=subject,
                body=body,
                in_reply_to=original_id,
                references=references,
                message_id=message_id,
                job_id=job_id,
                claim_token=token,
            )
        except _SendCancelled as exc:
            log.info(
                "Follow-up stage %s for lead %s stopped before SMTP: %s",
                stage_number,
                lead_id,
                exc,
            )
            self._fail_job(job_id, token, error="stop requested before SMTP")
            return False
        except _SendOwnershipLost as exc:
            log.warning(
                "Follow-up job %s lost ownership before SMTP; stale worker did not send: %s",
                job_id,
                exc,
            )
            return False
        except smtplib.SMTPAuthenticationError as exc:
            log.error(
                "SMTP authentication failed for follow-up from %s: %s",
                account.email,
                exc,
            )
            self._fail_job(
                job_id,
                token,
                error=str(exc),
                cooldown_seconds=3600,
                cooldown_reason="SMTP authentication failure",
            )
            self._cooldown(account.email, 3600)
            return False
        except smtplib.SMTPRecipientsRefused as exc:
            log.warning("Follow-up recipient refused for %s: %s", lead.get("email"), exc)
            self._fail_job(
                job_id,
                token,
                error=str(exc),
                lead_status=config.LEAD_STATUS_BOUNCED,
                bounce_account=account.email,
            )
            return False
        except ValueError as exc:
            log.error("Invalid follow-up data for lead %s: %s", lead_id, exc)
            self._fail_job(job_id, token, error=str(exc))
            try:
                db.mark_followup_skipped(lead_id, stage=stage_number)
            except Exception:
                log.exception(
                    "Could not mark follow-up skipped for lead %s", lead_id
                )
            return False
        except (smtplib.SMTPException, OSError) as exc:
            log.error(
                "SMTP outcome unknown for follow-up from %s (not retried "
                "automatically): %s",
                account.email,
                exc,
            )
            self._fail_job(
                job_id,
                token,
                error=str(exc),
                ambiguous=True,
                cooldown_seconds=600,
                cooldown_reason="ambiguous SMTP outcome",
            )
            self._cooldown(account.email, 600)
            return False
        except Exception as exc:
            log.exception("Unexpected follow-up failure for %s", account.email)
            self._fail_job(
                job_id,
                token,
                error=str(exc),
                ambiguous=True,
                cooldown_seconds=600,
                cooldown_reason="ambiguous SMTP outcome",
            )
            self._cooldown(account.email, 600)
            return False

        recorded = self._complete_job(
            job_id,
            token,
            message_id=sent_message_id or message_id,
            subject=subject,
        )
        if not recorded:
            log.error(
                "CRITICAL: follow-up stage %s for lead %s was accepted by Gmail "
                "but could not be recorded; the send job stays in-flight and "
                "will be reconciled without a duplicate send.",
                stage_number,
                lead_id,
            )
        log.info(
            "Follow-up stage %s sent: %s -> %s | %s | %s",
            stage_number,
            account.email,
            lead.get("email"),
            company,
            sent_message_id or message_id,
        )
        return True

    # -- daily / periodic maintenance --------------------------------------

    def _daily_maintenance(self) -> None:
        if self._stop_requested():
            log.info("Daily maintenance skipped: stop requested")
            return
        today = config.eastern_now().date().isoformat()
        if self.last_bounce_scan_date == today:
            return

        log.info("Daily maintenance: scanning bounces and refreshing AI plans")
        changed: list[str] = []
        scan_failed = False
        for account in self.accounts:
            if self._stop_requested():
                log.info("Daily maintenance interrupted by stop request")
                return
            try:
                count = self._scan_bounces(account)
                if count:
                    db.increment_bounces(account.email, count)
                    changed.append(account.email)
                    log.warning(
                        "Detected %s new bounce(s) for %s", count, account.email
                    )
            except Exception:
                scan_failed = True
                log.exception("Bounce scan failed for %s", account.email)

        if self._stop_requested():
            log.info("Daily maintenance stopped before refreshing AI plans")
            return
        plans = brain.ensure_daily_plans()
        for email in changed:
            try:
                plans[email] = brain.refresh_daily_plan(email, force=True)
            except Exception:
                log.exception("Could not refresh plan after bounces for %s", email)

        self._log_plans(plans)
        if scan_failed:
            # Do not mark the day complete if any inbox failed: successful
            # inboxes are protected by the processed-UID markers, so retrying
            # the scan is idempotent.
            log.warning(
                "Bounce scan incomplete (IMAP failure); will retry next cycle"
            )
        else:
            self.last_bounce_scan_date = today
        gc.collect()

    def _spam_maintenance(self) -> None:
        try:
            for account in self.accounts:
                now = time.monotonic()
                if self.spam_due.get(account.email, 0.0) > now:
                    continue

                moved = 0
                try:
                    moved = self._rescue_spam(account)
                except Exception:
                    log.exception("Spam rescue failed for %s", account.email)
                finally:
                    self.spam_due[account.email] = (
                        time.monotonic() + config.SPAM_CHECK_INTERVAL_SECONDS
                    )

                if moved:
                    db.increment_spam_detected(account.email, moved)
                    log.warning(
                        "Rescued %s warm-up email(s) from Spam for %s",
                        moved,
                        account.email,
                    )
                    try:
                        plan = brain.refresh_daily_plan(account.email, force=True)
                        log.info(
                            "Plan after spam event for %s: cold=%s warmup=%s mode=%s",
                            account.email,
                            plan.get("cold_limit"),
                            plan.get("warmup_target"),
                            plan.get("mode"),
                        )
                    except Exception:
                        log.exception(
                            "Could not refresh plan after spam for %s", account.email
                        )
        finally:
            gc.collect()

    def _log_plans(self, plans: dict[str, dict[str, Any]]) -> None:
        for email, plan in plans.items():
            if not plan:
                log.warning("No AI plan available for %s", email)
                continue
            log.info(
                "Plan %s | cold=%s warmup=%s mode=%s%s | %s",
                email,
                plan.get("cold_limit"),
                plan.get("warmup_target"),
                plan.get("mode"),
                " (fallback)" if plan.get("fallback") else "",
                plan.get("reasoning", ""),
            )

    def _prune_threads(self) -> None:
        today = config.eastern_now().date().isoformat()
        kept: list[WarmupThread] = []
        for thread in self.threads:
            if thread.complete:
                continue
            if thread.created_date != today:
                continue
            if any(email not in self.account_map for email in thread.accounts.values()):
                continue
            kept.append(thread)

        if len(kept) != len(self.threads):
            log.debug("Pruned %s warm-up thread(s)", len(self.threads) - len(kept))
        self.threads = kept

    # -- account planning / rotation ---------------------------------------

    def _active_plan(self, account_email: str) -> dict[str, Any]:
        today = config.eastern_now().date().isoformat()
        db.maybe_reset_daily_counters(account_email)
        plan = db.get_ai_plan(account_email)
        if plan.get("date") == today:
            return plan

        try:
            return brain.refresh_daily_plan(account_email)
        except Exception:
            log.exception("Could not refresh AI plan for %s", account_email)
            return {
                "date": today,
                "cold_limit": 0,
                "warmup_target": 0,
                "mode": "paused",
                "reasoning": "Plan refresh failed; paused for safety",
                "fallback": True,
            }

    def _schedule_ready(self, account_email: str) -> bool:
        """True only when the durable per-account schedule allows a new send now.

        This is a pre-selection filter; the authoritative pacing/cooldown check
        still happens atomically with the slot reservation in SQLite.
        """
        try:
            status = db.get_account_schedule_status(account_email)
            if status.get("eligible"):
                return True
            log.debug(
                "Account %s not selectable: state=%s until=%s",
                account_email,
                status.get("state"),
                status.get("available_at_iso"),
            )
            return False
        except Exception:
            log.exception(
                "Could not read schedule state for %s; failing closed", account_email
            )
            return False

    def _eligible_cold(self, account_email: str) -> bool:
        if self._in_cooldown(account_email) or not self._schedule_ready(account_email):
            return False
        stats = db.get_account_stats(account_email)
        if not stats:
            return False
        plan = self._active_plan(account_email)
        try:
            return (
                plan.get("mode") == "normal"
                and int(plan.get("cold_limit", 0))
                > int(stats.get("sent_today", 0))
            )
        except (TypeError, ValueError):
            return False

    def _eligible_warmup(self, account_email: str) -> bool:
        if self._in_cooldown(account_email) or not self._schedule_ready(account_email):
            return False
        stats = db.get_account_stats(account_email)
        if not stats:
            return False
        plan = self._active_plan(account_email)
        if plan.get("mode") == "paused":
            return False
        try:
            return int(plan.get("warmup_target", 0)) > int(
                stats.get("warmups_today", 0)
            )
        except (TypeError, ValueError):
            return False

    def _warmup_remaining(self, account_email: str) -> int:
        stats = db.get_account_stats(account_email)
        if not stats:
            return 0
        plan = self._active_plan(account_email)
        try:
            return max(
                0,
                int(plan.get("warmup_target", 0))
                - int(stats.get("warmups_today", 0)),
            )
        except (TypeError, ValueError):
            return 0

    def _pick_rotated(self, eligible: set[str]) -> str | None:
        """
        Round-robin selection that skips the last-used inbox.

        If only one account exists, consecutive sends are unavoidable; warn once
        and allow it so a single-account development setup still works.
        """
        if not eligible:
            return None

        order = [account.email for account in self.accounts]
        last = self.last_account
        if last in order:
            index = order.index(last)
            rotated = order[index + 1 :] + order[: index + 1]
        else:
            rotated = order

        candidates = [
            email for email in rotated if email in eligible and email != last
        ]
        if candidates:
            return candidates[0]

        # Only the last-used inbox (or a single eligible inbox) is available.
        # Excluding it here used to stall all sending until another account
        # recovered; safe rotation prefers a different inbox but never deadlocks.
        remaining = [email for email in rotated if email in eligible]
        if remaining:
            if len(remaining) == 1 and not self._single_account_warned:
                log.warning(
                    "Only one eligible account (%s); consecutive sends from it are "
                    "unavoidable until another account recovers.",
                    remaining[0],
                )
                self._single_account_warned = True
            return remaining[0]

        return None

    def _pick_peer(self, initiator: str, peers: set[str]) -> str | None:
        order = [
            account.email
            for account in self.accounts
            if account.email in peers and account.email != initiator
        ]
        if not order:
            return None

        if self.last_account in order:
            index = order.index(self.last_account)
            order = order[index + 1 :] + order[: index + 1]
        return order[0]

    def _cooldown_key(self, account_email: str) -> str:
        return f"cooldown:{str(account_email or '').strip().lower()}"

    def _in_cooldown(self, account_email: str) -> bool:
        """Check in-memory, durable schedule and legacy setting cooldown.

        Uses the simulated/Eastern schedule clock (``config.eastern_now``)
        rather than raw wall time so deterministic simulations and restarts
        agree on when a cooldown expires.
        """
        now_epoch = config.as_eastern(config.eastern_now()).timestamp()
        email = str(account_email or "").strip().lower()
        candidates: list[float] = []
        cached = self.cooldowns.get(email)
        if cached:
            try:
                candidates.append(float(cached))
            except (TypeError, ValueError):
                pass
        try:
            schedule = db.get_account_schedule(email)
            sched_until = float(schedule.get("cooldown_until") or 0)
            if sched_until > 0:
                candidates.append(sched_until)
        except Exception:
            log.debug("Could not read schedule cooldown for %s", email, exc_info=True)
        try:
            raw = db.get_setting(self._cooldown_key(email))
            if raw:
                candidates.append(float(raw))
        except (TypeError, ValueError):
            pass
        except Exception:
            log.debug("Could not read legacy cooldown for %s", email, exc_info=True)
        until = max(candidates) if candidates else 0.0
        if until > now_epoch:
            self.cooldowns[email] = until
            return True
        if until > 0 or cached:
            self.cooldowns.pop(email, None)
            try:
                # Clear both account_schedule and the legacy settings key.
                db.clear_account_cooldown(email)
            except Exception:
                log.debug(
                    "Could not clear expired cooldown for %s", email, exc_info=True
                )
        return False

    def _cooldown(self, account_email: str, seconds: int) -> None:
        email = str(account_email or "").strip().lower()
        duration = max(1, int(seconds))
        # Use the same Eastern/simulated clock as the durable scheduler.
        until = config.as_eastern(config.eastern_now()).timestamp() + duration
        self.cooldowns[email] = until
        # Persist atomically on account_schedule (plus the legacy settings key)
        # so restarts/AutoPilot ticks/manual jobs all see the same per-account
        # cooldown and no other account's schedule is reset.
        try:
            db.set_account_cooldown(email, until, reason="send failure")
        except Exception:
            log.debug("Could not persist cooldown for %s", email, exc_info=True)
            try:
                db.set_setting(self._cooldown_key(email), f"{until:.3f}")
            except Exception:
                log.debug(
                    "Could not persist legacy cooldown for %s", email, exc_info=True
                )
        log.warning(
            "Cooling down %s for %s after a send failure",
            email,
            _format_duration(duration),
        )

    # -- action selection ---------------------------------------------------

    def _choose_action(self) -> dict[str, Any] | None:
        # Alternate cold and warm-up work so warm-up never starves when cold
        # quota is plentiful.
        order = ("warmup", "cold") if self.last_action == "cold" else ("cold", "warmup")
        for kind in order:
            action = (
                self._build_cold_action()
                if kind == "cold"
                else self._build_warmup_action()
            )
            if action:
                return action
        return None

    def _build_cold_action(self) -> dict[str, Any] | None:
        eligible = {
            account.email
            for account in self.accounts
            if self._eligible_cold(account.email)
        }
        if not eligible:
            return None

        lead = db.get_next_lead()
        if not lead:
            return None

        account_email = self._pick_rotated(eligible)
        if not account_email:
            return None

        return {
            "type": "cold",
            "account_email": account_email,
            "lead": lead,
        }

    def _build_warmup_action(self) -> dict[str, Any] | None:
        if len(self.accounts) < 2:
            return None

        eligible = {
            account.email
            for account in self.accounts
            if self._eligible_warmup(account.email)
        }
        if not eligible:
            return None

        # Continue an existing thread first.
        for thread in self.threads:
            if thread.complete:
                continue
            message = thread.messages[thread.next_index]
            sender = thread.accounts.get(message.get("from", ""))
            if not sender or sender not in eligible:
                continue
            if sender == self.last_account and len(self.accounts) > 1:
                continue
            action = self._make_warmup_action(thread)
            if action:
                return action

        if len(self.threads) >= config.MAX_WARMUP_THREADS:
            return None

        initiator = self._pick_rotated(eligible)
        if not initiator:
            return None

        peer_pool: list[str] = []
        for account in self.accounts:
            if account.email == initiator:
                continue
            if self._in_cooldown(account.email) or db.is_account_paused(account.email):
                continue
            plan = self._active_plan(account.email)
            if plan.get("mode") == "paused":
                continue
            if self._warmup_remaining(account.email) <= 0:
                continue
            peer_pool.append(account.email)

        if not peer_pool:
            return None

        peer = self._pick_peer(initiator, set(peer_pool))
        if not peer:
            return None

        capacity = min(
            self._warmup_remaining(initiator),
            self._warmup_remaining(peer),
        )
        if capacity < 1:
            return None

        conversation = brain.generate_warmup_conversation()
        raw_messages = conversation.get("messages") or []

        # A 4-message thread costs each side two sends. If either side has only
        # one warm-up left, keep the first exchange (2 messages) instead.
        max_messages = min(len(raw_messages), 4, capacity * 2)
        if max_messages % 2:
            max_messages -= 1
        if max_messages < 2:
            return None

        messages: list[dict[str, str]] = []
        for item in raw_messages[:max_messages]:
            if not isinstance(item, dict):
                return None
            role = str(item.get("from") or "")
            body = str(item.get("body") or "").strip()
            if role not in {"initiator", "responder"} or not body:
                return None
            messages.append({"from": role, "body": body})

        if len(messages) != max_messages:
            return None

        subject = str(conversation.get("subject") or "").strip()
        subject = re.sub(r"^(?:re|fw|fwd):\s*", "", subject, flags=re.IGNORECASE)
        if not subject:
            subject = "Quick update"

        thread = WarmupThread(
            thread_id=uuid.uuid4().hex[:12],
            subject=subject,
            accounts={"initiator": initiator, "responder": peer},
            messages=messages,
        )
        self.threads.append(thread)
        log.info(
            "Started warm-up thread %s: %s -> %s | %s",
            thread.thread_id,
            initiator,
            peer,
            subject,
        )
        return self._make_warmup_action(thread)

    def _make_warmup_action(self, thread: WarmupThread) -> dict[str, Any] | None:
        if thread.complete:
            return None

        message = thread.messages[thread.next_index]
        role = message.get("from", "")
        recipient_role = "responder" if role == "initiator" else "initiator"
        sender = thread.accounts.get(role)
        recipient = thread.accounts.get(recipient_role)
        if not sender or not recipient:
            return None

        subject = (
            thread.subject
            if thread.next_index == 0
            else _reply_subject(thread.subject)
        )
        references = [message_id for message_id in thread.message_ids if message_id]
        return {
            "type": "warmup",
            "thread": thread,
            "index": thread.next_index,
            "account_email": sender,
            "to_email": recipient,
            "subject": subject,
            "body": message.get("body", ""),
            "in_reply_to": references[-1] if references else None,
            "references": references,
        }

    # -- execution ----------------------------------------------------------

    def _execute_cold(self, action: dict[str, Any], dry_run: bool) -> bool:
        account = self.account_map[action["account_email"]]
        lead = action["lead"]
        if self._stop_requested():
            # Do not call the LLM/render at all; still leave an explicit failed
            # send-job record for auditability (no reservation is retained).
            if not dry_run:
                try:
                    job = db.claim_send_job(
                        int(lead["id"]),
                        0,
                        account.email,
                        self.worker_id,
                        subject="(cancelled before render)",
                        lease_seconds=self.job_lease_seconds,
                    )
                    # This audit-only failed job never reserves or advances the
                    # per-account schedule (no email was rendered or sent).
                    if job is not None:
                        self._fail_job(
                            int(job["id"]),
                            str(job["claim_token"]),
                            error="stop requested before SMTP",
                        )
                except Exception:
                    log.exception("Could not record cancelled cold job for lead %s", lead.get("id"))
            log.info("Cold send for lead %s skipped: stop requested before render", lead.get("id"))
            return False
        try:
            subject, body = self._render_cold_email(account, lead)
        except brain.InsufficientWebsiteTextError as exc:
            # Strict grounding: skip this lead and move it out of the 'new'
            # queue instead of sending invented/template copy without data.
            log.warning(
                "Skipping cold email for lead %s (%s): %s",
                lead.get("id"),
                lead.get("company_name") or lead.get("email"),
                exc,
            )
            if not dry_run:
                try:
                    db.mark_lead_failed(
                        lead["id"], account.email, config.LEAD_STATUS_FAILED
                    )
                except Exception:
                    log.exception("Could not mark lead %s failed", lead.get("id"))
            return False

        if dry_run:
            log.info(
                "[DRY RUN] cold %s -> %s | %s | %s",
                account.email,
                lead.get("email"),
                lead.get("company_name"),
                subject,
            )
            return True

        try:
            plan = self._active_plan(account.email)
        except Exception:
            log.exception("Could not load active plan for %s", account.email)
            return False
        if plan.get("mode") != "normal":
            return False
        try:
            daily_limit = max(0, int(plan.get("cold_limit", 0) or 0))
        except (TypeError, ValueError):
            daily_limit = 0

        domain = account.email.partition("@")[2] or None
        message_id = make_msgid(domain=domain)
        if self._stop_requested():
            log.info("Cold send for lead %s cancelled by /stop before claim", lead.get("id"))
            return False
        try:
            job = db.claim_send_job(
                int(lead["id"]),
                0,
                account.email,
                self.worker_id,
                message_id=message_id,
                subject=subject,
                lease_seconds=self.job_lease_seconds,
                daily_limit=daily_limit,
                # Atomic job quota + per-account schedule reservation (and
                # pacing/cooldown check) in one BEGIN IMMEDIATE transaction.
                enforce_schedule=True,
            )
        except Exception:
            log.exception(
                "Could not claim send slot for lead %s; not sending", lead.get("id")
            )
            return False
        if job is None:
            log.info(
                "Cold send for lead %s skipped: already claimed/sent, suppressed, "
                "account quota reached, or %s is pacing/cooling down",
                lead.get("id"),
                account.email,
            )
            return False

        job_id = int(job["id"])
        token = str(job["claim_token"])
        if self._stop_requested():
            self._fail_job(job_id, token, error="stop requested before SMTP")
            log.info("Cold send for lead %s cancelled before SMTP by /stop", lead.get("id"))
            return False
        try:
            stopped = self._stop_requested()
            if not stopped and not db.mark_send_job_sending(
                job_id, token, lease_seconds=self.job_lease_seconds
            ):
                log.warning("Cold send job %s lost its claim before SMTP", job_id)
                return False
            if stopped:
                self._fail_job(job_id, token, error="stop requested before SMTP")
                log.info("Cold send for lead %s cancelled before SMTP by /stop", lead.get("id"))
                return False
        except Exception:
            log.exception("Could not mark send job %s as sending; not sending", job_id)
            return False

        try:
            sent_message_id = self._send_email(
                account=account,
                to_email=str(lead.get("email") or ""),
                subject=subject,
                body=body,
                message_id=message_id,
                job_id=job_id,
                claim_token=token,
            )
        except _SendCancelled as exc:
            log.info("Cold send for lead %s stopped before SMTP: %s", lead.get("id"), exc)
            self._fail_job(job_id, token, error="stop requested before SMTP")
            return False
        except _SendOwnershipLost as exc:
            log.warning(
                "Cold send job %s lost ownership before SMTP; stale worker did not send: %s",
                job_id,
                exc,
            )
            return False
        except smtplib.SMTPAuthenticationError as exc:
            log.error(
                "SMTP authentication failed for %s: %s. Check the Gmail app "
                "password and 2-Step Verification.",
                account.email,
                exc,
            )
            self._fail_job(
                job_id,
                token,
                error=str(exc),
                cooldown_seconds=3600,
                cooldown_reason="SMTP authentication failure",
            )
            self._cooldown(account.email, 3600)
            return False
        except smtplib.SMTPRecipientsRefused as exc:
            log.warning("Recipient refused for %s: %s", lead.get("email"), exc)
            self._fail_job(
                job_id,
                token,
                error=str(exc),
                lead_status=config.LEAD_STATUS_BOUNCED,
                bounce_account=account.email,
            )
            return False
        except ValueError as exc:
            log.error("Invalid cold email data for lead %s: %s", lead.get("id"), exc)
            self._fail_job(
                job_id,
                token,
                error=str(exc),
                lead_status=config.LEAD_STATUS_FAILED,
            )
            return False
        except (smtplib.SMTPException, OSError) as exc:
            # Ambiguous: Gmail may have accepted DATA before the disconnect.
            # Mark the job unknown so this lead+stage is NEVER retried blindly.
            log.error(
                "SMTP outcome unknown for %s (not retried automatically): %s",
                account.email,
                exc,
            )
            self._fail_job(
                job_id,
                token,
                error=str(exc),
                ambiguous=True,
                cooldown_seconds=600,
                cooldown_reason="ambiguous SMTP outcome",
            )
            self._cooldown(account.email, 600)
            return False
        except Exception as exc:
            log.exception("Unexpected cold-email failure for %s", account.email)
            self._fail_job(
                job_id,
                token,
                error=str(exc),
                ambiguous=True,
                cooldown_seconds=600,
                cooldown_reason="ambiguous SMTP outcome",
            )
            self._cooldown(account.email, 600)
            return False

        recorded = self._complete_job(
            job_id,
            token,
            message_id=sent_message_id or message_id,
            subject=subject,
        )
        if not recorded:
            log.error(
                "CRITICAL: cold email to %s was accepted by Gmail but could not "
                "be recorded; the send job stays in-flight and will be reconciled "
                "(never retried automatically).",
                lead.get("email"),
            )

        self.last_account = account.email
        self.last_action = "cold"
        log.info(
            "Cold email sent: %s -> %s | %s | %s",
            account.email,
            lead.get("email"),
            lead.get("company_name"),
            sent_message_id or message_id,
        )
        return True

    # -- durable job helpers -------------------------------------------------

    def _fail_job(
        self,
        job_id: int,
        token: str,
        *,
        error: str = "",
        ambiguous: bool = False,
        lead_status: str | None = None,
        bounce_account: str | None = None,
        cooldown_seconds: float = 0,
        cooldown_reason: str = "",
    ) -> None:
        try:
            db.fail_send_job(
                job_id,
                token,
                error=error,
                ambiguous=ambiguous,
                lead_status=lead_status,
                bounce_account=bounce_account,
                cooldown_seconds=cooldown_seconds,
                cooldown_reason=cooldown_reason,
            )
        except Exception:
            log.exception("Could not record failure for send job %s", job_id)

    def _complete_job(
        self, job_id: int, token: str, *, message_id: str, subject: str
    ) -> bool:
        """Record an accepted send; fall back to the legacy lead update.

        If the database is unavailable the job row (committed as 'sending'
        before SMTP with the deterministic Message-ID) blocks any automatic
        resend and reconciliation will classify it later.
        """
        try:
            return bool(
                db.complete_send_job(
                    job_id, token, message_id=message_id, subject=subject
                )
            )
        except Exception:
            log.exception(
                "CRITICAL: database update failed after SMTP acceptance (job %s); "
                "retrying the record once",
                job_id,
            )
        try:
            return bool(
                db.complete_send_job(
                    job_id, token, message_id=message_id, subject=subject
                )
            )
        except Exception:
            log.exception(
                "CRITICAL: send job %s remains 'sending'; reconciliation will block "
                "duplicates",
                job_id,
            )
        try:
            job = db.get_send_job_by_id(job_id) if hasattr(db, "get_send_job_by_id") else None
            if job is not None:
                lead_id = int(job["lead_id"])
                stage = int(job["stage"])
                if stage == 0:
                    db.mark_lead_sent(
                        lead_id,
                        job["account_email"],
                        message_id=message_id,
                        subject=subject,
                    )
                else:
                    db.record_followup_sent(
                        lead_id, stage=stage, message_id=message_id
                    )
        except Exception:
            log.exception(
                "CRITICAL: fallback recording failed for job %s; lead may still "
                "look unsent but the send job blocks any retry",
                job_id,
            )
        return False

    def _execute_warmup(self, action: dict[str, Any], dry_run: bool) -> bool:
        thread: WarmupThread = action["thread"]
        account = self.account_map[action["account_email"]]

        if dry_run:
            log.info(
                "[DRY RUN] warm-up %s -> %s | %s | msg %s/%s",
                account.email,
                action["to_email"],
                action["subject"],
                action["index"] + 1,
                len(thread.messages),
            )
            return True

        # Warm-up sends have no send_jobs row, but they use the same durable
        # per-account slot clock as cold/follow-ups.  Reserving here is atomic
        # with cooldown/pacing/lease checks and only this account is affected.
        try:
            reservation = db.reserve_account_slot(
                account.email,
                self.worker_id,
                kind="warmup",
                lease_seconds=self.job_lease_seconds,
            )
        except Exception:
            log.exception(
                "Could not reserve warm-up slot for %s; not sending", account.email
            )
            return False
        if reservation is None:
            log.info(
                "Warm-up for %s skipped: account %s is pacing, cooling down, "
                "or has a live reservation",
                account.email,
                account.email,
            )
            return False
        slot_token = str(reservation.get("reservation_token") or "")
        if not slot_token:
            return False
        if self._stop_requested():
            self._release_account_slot(account.email, slot_token, reason="stop requested before SMTP")
            log.info("Warm-up send for %s stopped before SMTP", account.email)
            return False

        try:
            message_id = self._send_email(
                account=account,
                to_email=action["to_email"],
                subject=action["subject"],
                body=action["body"],
                in_reply_to=action.get("in_reply_to"),
                references=action.get("references"),
                slot_token=slot_token,
            )
        except smtplib.SMTPAuthenticationError as exc:
            log.error(
                "SMTP authentication failed for warm-up account %s: %s",
                account.email,
                exc,
            )
            self._release_account_slot(
                account.email,
                slot_token,
                cooldown_seconds=3600,
                reason="SMTP authentication failure",
            )
            self._cooldown(account.email, 3600)
            return False
        except smtplib.SMTPRecipientsRefused as exc:
            log.warning(
                "Warm-up recipient %s refused by %s: %s",
                action["to_email"],
                account.email,
                exc,
            )
            self._release_account_slot(account.email, slot_token, reason="recipient refused")
            self._drop_thread(thread)
            return False
        except _SendCancelled as exc:
            log.info("Warm-up send for %s stopped before SMTP: %s", account.email, exc)
            self._release_account_slot(account.email, slot_token, reason="stop requested before SMTP")
            return False
        except _SendOwnershipLost as exc:
            log.warning(
                "Warm-up send for %s lost its slot before SMTP; not sent: %s",
                account.email,
                exc,
            )
            self._release_account_slot(account.email, slot_token, reason="slot ownership lost before SMTP")
            return False
        except ValueError as exc:
            log.error("Invalid warm-up message: %s", exc)
            self._release_account_slot(account.email, slot_token, reason="invalid warm-up message")
            self._drop_thread(thread)
            return False
        except (smtplib.SMTPException, OSError) as exc:
            log.error("Warm-up SMTP failure for %s: %s", account.email, exc)
            self._release_account_slot(
                account.email,
                slot_token,
                cooldown_seconds=600,
                reason="ambiguous SMTP outcome",
            )
            self._cooldown(account.email, 600)
            return False
        except Exception:
            log.exception("Unexpected warm-up failure for %s", account.email)
            self._release_account_slot(
                account.email,
                slot_token,
                cooldown_seconds=600,
                reason="ambiguous SMTP outcome",
            )
            self._cooldown(account.email, 600)
            return False

        # SMTP accepted: advance only this account's schedule timer.
        finalized = False
        for attempt in (1, 2):
            try:
                finalized = bool(
                    db.finalize_account_slot(
                        account.email, slot_token, kind="warmup"
                    )
                )
                if finalized:
                    break
            except Exception:
                log.exception(
                    "Could not finalize warm-up schedule slot for %s (attempt %s/2)",
                    account.email,
                    attempt,
                )
        if not finalized:
            log.error(
                "CRITICAL: warm-up was accepted by %s but its schedule slot could "
                "not be finalized; lease expiry/reconciliation will release it.",
                account.email,
            )

        try:
            db.record_warmup_send(account.email)
        except Exception:
            log.exception(
                "CRITICAL: warm-up was sent from %s but the database update "
                "failed; the daily warm-up count may be understated.",
                account.email,
            )

        thread.message_ids.append(message_id)
        thread.next_index += 1
        self.last_account = account.email
        self.last_action = "warmup"
        self.spam_due[action["to_email"]] = (
            time.monotonic() + config.SPAM_CHECK_DELAY_AFTER_SEND_SECONDS
        )
        log.info(
            "Warm-up sent: %s -> %s | %s | msg %s/%s | %s",
            account.email,
            action["to_email"],
            action["subject"],
            action["index"] + 1,
            len(thread.messages),
            message_id,
        )
        return True

    def _release_account_slot(
        self,
        account_email: str,
        token: str,
        *,
        cooldown_seconds: float = 0,
        reason: str = "",
    ) -> None:
        try:
            db.release_account_slot(
                account_email,
                token,
                cooldown_seconds=cooldown_seconds,
                reason=reason,
            )
        except Exception:
            log.exception(
                "Could not release schedule slot for %s; lease expiry will reclaim it",
                account_email,
            )

    def _drop_thread(self, thread: WarmupThread) -> None:
        try:
            self.threads.remove(thread)
        except ValueError:
            pass

    @staticmethod
    def _append_compliance_footer(body: str) -> str:
        footer = config.build_compliance_footer()
        if footer and footer not in body:
            return f"{body.rstrip()}\n\n{footer}"
        return body

    @staticmethod
    def _lead_for_personalization(lead: dict[str, Any]) -> dict[str, Any]:
        """Attach Phase 2 research context when it is stored for this lead."""
        enriched = dict(lead)
        if isinstance(enriched.get("context"), dict):
            return enriched
        lead_id = enriched.get("id")
        if lead_id is None:
            return enriched
        try:
            context = db.get_lead_context(int(lead_id))
        except Exception as exc:  # personalization still works without context
            log.debug("Could not load lead context for %s: %s", lead_id, exc)
            return enriched
        if context:
            enriched["context"] = context
        return enriched

    def _render_static_cold_email(self, lead: dict[str, Any]) -> tuple[str, str]:
        """Original Phase 1 template-driven cold email, used as fallback."""
        owner = str(lead.get("owner_name") or "").strip()
        first_name = owner.split()[0] if owner else "there"
        lead_company = str(lead.get("company_name") or "your company").strip()

        values = {
            "first_name": first_name,
            "owner_name": owner,
            "company_name": lead_company,
            "website": str(lead.get("website") or ""),
            "sender_name": config.SENDER_NAME,
            "our_company": config.COMPANY_NAME,
            "phone": config.COMPANY_PHONE,
            "calendar_link": config.CALENDAR_LINK,
        }

        try:
            subject = config.COLD_EMAIL_SUBJECT.format(**values).strip()
            body = config.COLD_EMAIL_BODY.format(**values).strip()
        except (KeyError, ValueError) as exc:
            log.error(
                "Cold email template error (%s); using built-in defaults", exc
            )
            subject = config.DEFAULT_COLD_EMAIL_SUBJECT.format(**values).strip()
            body = config.DEFAULT_COLD_EMAIL_BODY.format(**values).strip()

        if not subject:
            subject = f"Quick question about {lead_company}"
        if not body:
            body = config.DEFAULT_COLD_EMAIL_BODY.format(**values).strip()

        return subject, self._append_compliance_footer(body)

    def _render_cold_email(
        self, account: config.Account, lead: dict[str, Any]
    ) -> tuple[str, str]:
        """
        Prefer an LLM-personalized cold email with research context.

        Any failure or invalid response falls back to the configured static
        template; the CAN-SPAM footer is appended exactly once either way.
        """
        lead_for_ai = self._lead_for_personalization(lead)
        # Strict grounding guard at the sender boundary too: a missing/short
        # crawl must raise (never fall back to invented static copy).
        brain.ensure_lead_website_text(lead_for_ai)
        try:
            personalized = brain.write_personalized_cold_email(lead_for_ai)
            if not isinstance(personalized, dict):
                raise ValueError("brain returned a non-dict cold email")
            subject = " ".join(
                str(personalized.get("subject") or "").splitlines()
            ).strip()
            body = str(personalized.get("body") or "").strip()
            if not subject or not body:
                raise ValueError("brain returned an empty subject or body")

            log.debug(
                "Personalized cold email for %s prepared via %s",
                lead.get("company_name"),
                "fallback copy" if personalized.get("fallback") else "LLM",
            )
            return subject, self._append_compliance_footer(body)
        except brain.InsufficientWebsiteTextError:
            # Never substitute invented/static copy when grounding is missing.
            raise
        except Exception as exc:
            log.warning(
                "Personalized cold email failed for %s (%s); using static template",
                lead.get("company_name") or lead.get("email"),
                exc,
            )
            return self._render_static_cold_email(lead)

    def _send_email(
        self,
        account: config.Account,
        to_email: str,
        subject: str,
        body: str,
        in_reply_to: str | None = None,
        references: list[str] | None = None,
        message_id: str | None = None,
        *,
        job_id: int | None = None,
        claim_token: str | None = None,
        slot_token: str | None = None,
    ) -> str:
        """Send one plain-text email and return its Message-ID.

        When ``job_id``/``claim_token`` are supplied the worker re-verifies the
        durable job ownership (and stop flag) immediately before handing the
        message to Gmail.  Standalone warm-up sends pass ``slot_token`` instead
        and verify their per-account schedule reservation.  Any DB error fails
        closed, so a stale worker whose lease expired or was reconciled can
        never reach SMTP.
        """
        to_email = (to_email or "").strip()
        if not _EMAIL_RE.match(to_email):
            raise ValueError(f"Invalid recipient email: {to_email!r}")

        # Prevent header injection and keep subjects on one line.
        subject = " ".join(str(subject or "").splitlines()).strip()
        if not subject:
            raise ValueError("Email subject is empty")

        body = str(body or "").strip()
        if not body:
            raise ValueError("Email body is empty")

        if self._stop_requested():
            raise _SendCancelled("stop requested before SMTP handoff")

        message = EmailMessage()
        message["From"] = account.email
        message["To"] = to_email
        message["Subject"] = subject
        message["Date"] = format_datetime(config.eastern_now())

        domain = account.email.partition("@")[2] or None
        message_id = str(message_id or "").strip() or make_msgid(domain=domain)
        message["Message-ID"] = message_id

        if in_reply_to:
            message["In-Reply-To"] = in_reply_to
        if references:
            clean_references = [ref for ref in references if ref]
            if clean_references:
                message["References"] = " ".join(clean_references)

        message.set_content(body)

        with smtplib.SMTP_SSL(
            config.SMTP_HOST,
            config.SMTP_PORT,
            timeout=config.SMTP_TIMEOUT_SECONDS,
        ) as smtp:
            smtp.login(account.email, account.app_password)
            # Final fence immediately before the SMTP hand-off.
            if self._stop_requested():
                raise _SendCancelled("stop requested before SMTP send_message")
            if job_id is not None:
                if not claim_token or not db.verify_send_job_ownership(
                    int(job_id), str(claim_token)
                ):
                    raise _SendOwnershipLost(
                        "send-job ownership could not be verified before SMTP"
                    )
            elif slot_token:
                if not db.verify_account_slot_ownership(
                    account.email, str(slot_token)
                ):
                    raise _SendOwnershipLost(
                        "account schedule slot ownership could not be verified before SMTP"
                    )
            smtp.send_message(message)

        return message_id

    # -- IMAP maintenance ---------------------------------------------------

    def _scan_bounces(self, account: config.Account) -> int:
        """
        Count delivery-status notifications in the Inbox (read OR unread).

        Uses IMAP UIDs plus a persistent ``imap_processed`` marker keyed by
        UIDVALIDITY/UID, so opening a bounce on a phone no longer hides it and
        a rescan/UIDVALIDITY change cannot double-process it.  Every UID in the
        scan window is examined (no first/last-N truncation) and full MIME DSNs
        are parsed for Final-Recipient / Original-Recipient / embedded original
        message IDs with no body-length cutoff.

        States recorded in ``imap_evidence``: ``matched``, ``unmatched_unrelated``
        (proven no tracked lead), ``unmatched_needs_review`` (insufficient
        correlation; UID left unprocessed/unseen for retry), ``fetch_failed``,
        ``parse_failed`` and ``update_failed`` (all left unprocessed for retry).
        """
        imap = _imap_connect(account)
        own_emails = {acc.email.strip().lower() for acc in self.accounts}
        own_emails.add(account.email.strip().lower())
        try:
            status, _ = imap.select("INBOX", readonly=False)
            if status != "OK":
                raise RuntimeError(f"Could not select INBOX for {account.email}")

            uidvalidity = _imap_uidvalidity(imap)
            state = db.get_imap_state(account.email, "INBOX")
            previous = str(state.get("uidvalidity") or "")
            if uidvalidity and previous and previous != uidvalidity:
                log.warning(
                    "IMAP UIDVALIDITY changed for %s (%s -> %s); resetting the "
                    "processed-UID cache and rescanning recent mail",
                    account.email,
                    previous,
                    uidvalidity,
                )
                db.reset_imap_processed(account.email, "INBOX")
                db.save_imap_state(account.email, "INBOX", uidvalidity, 0)
            elif uidvalidity:
                db.save_imap_state(account.email, "INBOX", uidvalidity)

            since = _imap_date(
                config.eastern_now().date() - timedelta(days=config.BOUNCE_SCAN_DAYS)
            )
            uids = _uid_search(imap, f'(SINCE "{since}")')
            count = 0
            for uid in uids:
                if self._stop_requested():
                    log.info("Bounce scan for %s interrupted by stop request", account.email)
                    break
                if db.is_imap_processed(
                    account.email, "INBOX", uidvalidity, uid
                ):
                    continue
                header = _uid_fetch_header_fields(
                    imap,
                    uid,
                    "FROM SUBJECT MESSAGE-ID IN-REPLY-TO REFERENCES "
                    "X-FAILED-RECIPIENTS CONTENT-TYPE",
                )
                if header is None:
                    db.record_imap_evidence(
                        account.email, "INBOX", uidvalidity, uid,
                        kind="bounce", state="fetch_failed",
                        reason="header_fetch_failed",
                    )
                    continue
                if not _is_bounce(header):
                    # Ordinary mail is owned by the reply watcher.
                    continue

                msgid = _header_text(header, "Message-ID") or None
                full_message = _uid_fetch_full_message(imap, uid)
                if full_message is None:
                    db.record_imap_evidence(
                        account.email, "INBOX", uidvalidity, uid,
                        kind="bounce", state="fetch_failed",
                        reason="full_fetch_failed", message_id=msgid,
                    )
                    continue

                try:
                    addresses, doc_ids = _extract_dsn_correlation(
                        full_message, own_emails
                    )
                except Exception as exc:
                    log.exception(
                        "Could not parse DSN uid %s for %s; leaving unprocessed",
                        uid,
                        account.email,
                    )
                    db.record_imap_evidence(
                        account.email, "INBOX", uidvalidity, uid,
                        kind="bounce", state="parse_failed",
                        reason=type(exc).__name__, message_id=msgid,
                    )
                    continue

                # Header correlation is additive to the full MIME parse.
                for name in ("In-Reply-To", "References"):
                    for token in _message_id_tokens(_header_text(header, name)):
                        if token.strip():
                            doc_ids.add(token.strip())
                for address in _EMAIL_IN_TEXT_RE.findall(
                    _header_text(header, "X-Failed-Recipients")
                ):
                    cleaned = address.strip().lower()
                    if cleaned and cleaned not in own_emails:
                        addresses.add(cleaned)

                matched_ids: set[int] = set()
                try:
                    for token in sorted(doc_ids):
                        matched = db.get_lead_by_message_id(token)
                        if matched is not None:
                            matched_ids.add(int(matched["id"]))
                    for address in sorted(addresses):
                        matched = db.get_lead_by_email(address)
                        if matched is not None:
                            matched_ids.add(int(matched["id"]))
                except Exception:
                    log.exception(
                        "Bounce correlation lookup failed for uid %s (%s); leaving unprocessed",
                        uid,
                        account.email,
                    )
                    db.record_imap_evidence(
                        account.email, "INBOX", uidvalidity, uid,
                        kind="bounce", state="update_failed",
                        reason="correlation_lookup_failed", message_id=msgid,
                        detail=json.dumps(
                            {
                                "addresses": sorted(addresses),
                                "message_ids": sorted(doc_ids),
                            }
                        ),
                    )
                    continue

                bounce_kind = _classify_dsn(full_message, header)
                detail = json.dumps(
                    {
                        "matched_lead_ids": sorted(matched_ids),
                        "addresses": sorted(addresses),
                        "message_ids": sorted(doc_ids),
                        "bounce_type": bounce_kind,
                    }
                )[:20000]
                if matched_ids:
                    update_failed = False
                    escalated = False
                    outcomes: list[str] = []
                    for lead_id in sorted(matched_ids):
                        try:
                            if bounce_kind == "hard":
                                db.mark_lead_bounced(
                                    lead_id,
                                    account_email=account.email,
                                    reason="hard_bounce",
                                )
                                outcomes.append("hard")
                            else:
                                outcome = db.record_soft_bounce(
                                    lead_id, kind=bounce_kind
                                )
                                state = str(outcome.get("state") or "")
                                outcomes.append(state)
                                if state == "escalated":
                                    escalated = True
                        except Exception:
                            update_failed = True
                            log.exception(
                                "Could not record %s bounce for lead %s (%s)",
                                bounce_kind,
                                lead_id,
                                account.email,
                            )
                    if update_failed:
                        # Retry next scan; already-recorded leads are idempotent.
                        db.record_imap_evidence(
                            account.email, "INBOX", uidvalidity, uid,
                            kind="bounce", state="update_failed",
                            reason="mark_bounced_failed", message_id=msgid,
                            detail=detail,
                        )
                        continue
                    if bounce_kind == "hard":
                        evidence_state = "matched"
                        evidence_reason = "recipient_or_message_id"
                    elif escalated:
                        evidence_state = "soft_escalated"
                        evidence_reason = "soft_retry_limit_reached"
                    elif bounce_kind == "delayed":
                        evidence_state = "delayed"
                        evidence_reason = "mta_still_retrying"
                    else:
                        evidence_state = "soft_bounce"
                        evidence_reason = "temporary_failure"
                    db.mark_imap_processed(
                        account.email,
                        "INBOX",
                        uidvalidity,
                        uid,
                        message_id=msgid,
                        outcome="bounce",
                    )
                    db.record_imap_evidence(
                        account.email, "INBOX", uidvalidity, uid,
                        kind="bounce", state=evidence_state,
                        reason=evidence_reason, message_id=msgid,
                        detail=detail,
                    )
                    _uid_mark_seen(imap, uid, account.email)
                    if evidence_state in ("matched", "soft_escalated"):
                        count += 1
                    log.info(
                        "DSN uid %s for %s classified as %s (%s); lead outcomes=%s",
                        uid,
                        account.email,
                        bounce_kind,
                        evidence_state,
                        outcomes,
                    )
                elif addresses or doc_ids:
                    # Correlation identifiers exist and none match any tracked
                    # lead: proven unrelated to our outreach.  Never bounce.
                    try:
                        db.mark_imap_processed(
                            account.email,
                            "INBOX",
                            uidvalidity,
                            uid,
                            message_id=msgid,
                            outcome="bounce_unrelated",
                        )
                    except Exception:
                        log.exception(
                            "Could not mark unrelated DSN uid %s processed", uid
                        )
                        continue
                    db.record_imap_evidence(
                        account.email, "INBOX", uidvalidity, uid,
                        kind="bounce", state="unmatched_unrelated",
                        reason="no_tracked_lead_match", message_id=msgid,
                        detail=detail,
                    )
                    _uid_mark_seen(imap, uid, account.email)
                else:
                    # Cannot prove it is irrelevant: never mark processed or
                    # seen; preserve diagnostic evidence and retry safely.
                    db.record_imap_evidence(
                        account.email, "INBOX", uidvalidity, uid,
                        kind="bounce", state="unmatched_needs_review",
                        reason="no_correlation_identifiers", message_id=msgid,
                        detail=detail,
                    )
            return count
        finally:
            try:
                imap.logout()
            except Exception:
                pass
            gc.collect()

    def _rescue_spam(self, account: config.Account) -> int:
        """
        Move recent emails from our other configured accounts out of Spam and
        back into the Inbox. Returns the number of messages rescued.
        """
        peers = [
            other.email for other in self.accounts if other.email != account.email
        ]
        if not peers:
            return 0

        imap = _imap_connect(account)
        try:
            spam_folder = _find_spam_folder(imap)
            if not spam_folder:
                log.warning("No Spam folder found for %s", account.email)
                return 0
            if not _select_mailbox(imap, spam_folder, readonly=False):
                log.warning(
                    "Could not open Spam folder %r for %s",
                    spam_folder,
                    account.email,
                )
                return 0

            since = _imap_date(
                config.eastern_now().date() - timedelta(days=config.SPAM_SCAN_DAYS)
            )
            moved = 0

            for peer in peers:
                status, data = imap.search(
                    None, f'(FROM "{peer}" SINCE "{since}")'
                )
                if status != "OK":
                    log.warning(
                        "Spam search failed for %s in %s", peer, account.email
                    )
                    continue

                raw_ids = (data[0] if data else b"") or b""
                for message_id in raw_ids.split():
                    header = _fetch_header_fields(
                        imap, message_id, "FROM SUBJECT DATE MESSAGE-ID"
                    )
                    if header is None:
                        continue
                    from_header = str(header.get("From", "")).lower()
                    if peer not in from_header:
                        continue

                    subject = str(header.get("Subject", ""))[:100]
                    copy_status, _ = imap.copy(message_id, "INBOX")
                    if copy_status != "OK":
                        log.warning(
                            "Could not copy spam message to Inbox for %s",
                            account.email,
                        )
                        continue

                    store_status, _ = imap.store(
                        message_id, "+FLAGS", "\\Deleted"
                    )
                    if store_status != "OK":
                        log.warning(
                            "Message copied to Inbox but not removed from Spam "
                            "for %s; it may be copied again.",
                            account.email,
                        )

                    moved += 1
                    log.info(
                        "Moved warm-up from Spam to Inbox for %s | %s",
                        account.email,
                        subject,
                    )

            if moved:
                try:
                    imap.expunge()
                except Exception:
                    log.exception("IMAP expunge failed for %s", account.email)
            return moved
        finally:
            try:
                imap.logout()
            except Exception:
                pass
            gc.collect()


class ReplyWatcher:
    """
    IMAP inbox watcher for genuine replies from real leads.

    For every configured Gmail account it scans recent unseen Inbox mail, skips
    bounces (left for the sender's bounce scanner), auto-replies/vacation
    responders, mailing-list noise, and warm-up threads between our own
    accounts. Remaining messages are matched to leads in ``jarvis_leads.db`` by
    sender email first, then by ``In-Reply-To``/``References`` against the cold
    email's stored Message-ID. Each genuine reply is recorded in SQLite (lead
    status ``replied``, exact reply text, account ``replies`` stat) and passed
    to ``on_reply`` so the bot can send an urgent Telegram text immediately.
    """

    def __init__(
        self,
        accounts: list[config.Account] | None = None,
        *,
        interval_seconds: int | None = None,
        scan_days: int | None = None,
        max_messages: int | None = None,
        on_reply: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self.accounts = list(accounts) if accounts is not None else list(config.ACCOUNTS)
        self.interval_seconds = max(
            60,
            int(
                interval_seconds
                if interval_seconds is not None
                else config.IMAP_REPLY_CHECK_INTERVAL_SECONDS
            ),
        )
        self.scan_days = max(
            1,
            int(
                scan_days
                if scan_days is not None
                else config.IMAP_REPLY_SCAN_DAYS
            ),
        )
        self.max_messages = max(
            1,
            int(
                max_messages
                if max_messages is not None
                else config.IMAP_REPLY_MAX_MESSAGES
            ),
        )
        self.on_reply = on_reply
        self._own_emails = {account.email.strip().lower() for account in self.accounts}

    def check_once(self) -> list[dict[str, Any]]:
        """Check all configured accounts once; isolate failures per account."""
        db.init_db()
        found: list[dict[str, Any]] = []
        with coordination.network_session(wait=False) as acquired:
            if not acquired:
                log.info("Skipping IMAP reply check: a scrape batch is active")
                return found
            try:
                for account in self.accounts:
                    try:
                        replies = self.check_account(account)
                    except Exception:
                        log.exception("Reply watcher failed for %s", account.email)
                        continue
                    for reply in replies:
                        found.append(reply)
                        if self.on_reply is not None:
                            try:
                                self.on_reply(reply)
                            except Exception:
                                log.exception(
                                    "Reply watcher callback failed for lead %s",
                                    reply.get("lead_id"),
                                )
            finally:
                gc.collect()
        return found

    def run(self, stop_event: threading.Event | None = None) -> None:
        """Check every account now, then again every ``interval_seconds``."""
        stop = stop_event or threading.Event()
        while not stop.is_set():
            self.check_once()
            if stop.wait(self.interval_seconds):
                break

    def check_account(
        self, account: config.Account, *, allow_coordination_skip: bool = False
    ) -> list[dict[str, Any]]:
        """Scan one Gmail Inbox; skip safely when a scrape batch is running."""
        with coordination.network_session(wait=False) as acquired:
            if not acquired:
                if allow_coordination_skip:
                    raise RuntimeError(
                        "Inbox pre-check skipped: a scrape batch is active"
                    )
                log.info("Skipping IMAP account check: a scrape batch is active")
                return []
            return self._check_account_locked(account)

    def _check_account_locked(self, account: config.Account) -> list[dict[str, Any]]:
        """
        Scan one Gmail Inbox for genuine lead replies.

        Searches ALL recent mail (read or unread) by UID and keeps a persistent
        per-UID processed marker, so replies already opened on a phone are
        still detected and a rescan / UIDVALIDITY change cannot double-count.
        """
        replies: list[dict[str, Any]] = []
        imap = _imap_connect(account)
        try:
            status, _ = imap.select("INBOX", readonly=False)
            if status != "OK":
                raise RuntimeError(f"Could not select INBOX for {account.email}")

            uidvalidity = _imap_uidvalidity(imap)
            state = db.get_imap_state(account.email, "INBOX")
            previous = str(state.get("uidvalidity") or "")
            if uidvalidity and previous and previous != uidvalidity:
                log.warning(
                    "IMAP UIDVALIDITY changed for %s (%s -> %s); resetting the "
                    "processed-UID cache and rescanning recent mail",
                    account.email,
                    previous,
                    uidvalidity,
                )
                db.reset_imap_processed(account.email, "INBOX")
                db.save_imap_state(account.email, "INBOX", uidvalidity, 0)
            elif uidvalidity:
                db.save_imap_state(account.email, "INBOX", uidvalidity)

            since = _imap_date(
                config.eastern_now().date() - timedelta(days=self.scan_days)
            )
            uids = _uid_search(imap, f'(SINCE "{since}")')
            max_uid = 0
            # Every UID in the scan window is examined, in bounded batches of
            # self.max_messages; older unprocessed lead mail is never cut off.
            batch_size = max(1, int(self.max_messages))
            for start in range(0, len(uids), batch_size):
                for uid in uids[start:start + batch_size]:
                    max_uid = max(max_uid, int(uid))
                    try:
                        processed = db.is_imap_processed(
                            account.email, "INBOX", uidvalidity, uid
                        )
                    except Exception:
                        log.exception(
                            "Could not read IMAP processed marker for %s uid %s",
                            account.email,
                            uid,
                        )
                        processed = False
                    if processed:
                        continue
                    header = _uid_fetch_header_fields(
                        imap,
                        uid,
                        "FROM SUBJECT DATE MESSAGE-ID IN-REPLY-TO REFERENCES "
                        "AUTO-SUBMITTED X-AUTOREPLY X-AUTORESPOND X-AUTORESPONDER "
                        "X-AUTO-RESPONSE-SUPPRESS PRECEDENCE LIST-ID LIST-UNSUBSCRIBE "
                        "CONTENT-TYPE",
                    )
                    if header is None:
                        # Partial fetch failure: UID stays unprocessed for retry.
                        db.record_imap_evidence(
                            account.email, "INBOX", uidvalidity, uid,
                            kind="reply", state="fetch_failed",
                            reason="header_fetch_failed",
                        )
                        continue
                    msgid = _header_text(header, "Message-ID")
                    if _is_bounce(header):
                        # Bounce scanner owns DSNs; leave unprocessed for it.
                        continue
                    from_email = _extract_from_email(_header_text(header, "From"))
                    if _is_auto_reply(header) or (
                        from_email and from_email in self._own_emails
                    ):
                        marked = self._safe_mark_processed(
                            account.email, uidvalidity, uid, msgid, "auto"
                        )
                        db.record_imap_evidence(
                            account.email, "INBOX", uidvalidity, uid,
                            kind="reply", state="classified_auto",
                            reason="auto_header",
                            message_id=msgid or None,
                            detail=_header_text(header, "Subject")[:2000],
                        )
                        if marked:
                            _uid_mark_seen(imap, uid, account.email)
                        continue

                    lead = self._match_lead(header, from_email)
                    if lead is None:
                        # Unrelated personal mail: leave it untouched and unseen,
                        # but remember the UID so repeated scans stay cheap.
                        self._safe_mark_processed(
                            account.email, uidvalidity, uid, msgid, "ignored"
                        )
                        continue

                    message = _uid_fetch_full_message(imap, uid)
                    if message is None:
                        db.record_imap_evidence(
                            account.email, "INBOX", uidvalidity, uid,
                            kind="reply", state="fetch_failed",
                            reason="full_fetch_failed",
                            message_id=msgid or None,
                        )
                        continue
                    classification = _classify_reply_message(message)
                    body = str(classification["body"] or "")
                    reason = str(classification["reason"] or "")
                    if classification["outcome"] != "reply":
                        marked = self._safe_mark_processed(
                            account.email, uidvalidity, uid, msgid, "auto"
                        )
                        db.record_imap_evidence(
                            account.email, "INBOX", uidvalidity, uid,
                            kind="reply",
                            state="human_review"
                            if classification["human_review"]
                            else "classified_auto",
                            reason=reason,
                            message_id=msgid or None,
                            detail=str(classification["detail"] or ""),
                        )
                        if marked:
                            _uid_mark_seen(imap, uid, account.email)
                        continue

                    subject = str(
                        _header_text(header, "Subject")
                        or _header_text(message, "Subject")
                    ).strip()
                    msgid = msgid or _header_text(message, "Message-ID")
                    try:
                        recorded = db.mark_lead_replied(
                            int(lead["id"]),
                            account.email,
                            message_id=msgid or None,
                            from_email=from_email,
                            subject=subject,
                            body=body,
                        )
                    except Exception:
                        # Leave unprocessed: the next scan retries without losing it.
                        log.exception(
                            "Could not record reply from %s for lead %s",
                            from_email,
                            lead.get("id"),
                        )
                        continue
                    if classification["opt_out"]:
                        # Explicit opt-out from the NEW reply text only (quoted
                        # footers/history never unsubscribe).  On DB failure keep
                        # the UID unprocessed so the opt-out is retried.
                        try:
                            db.mark_lead_unsubscribed(int(lead["id"]))
                        except Exception:
                            log.exception(
                                "Could not mark lead %s unsubscribed",
                                lead.get("id"),
                            )
                            continue
                    marked = self._safe_mark_processed(
                        account.email,
                        uidvalidity,
                        uid,
                        msgid,
                        "reply" if recorded else "duplicate_reply",
                    )
                    db.record_imap_evidence(
                        account.email, "INBOX", uidvalidity, uid,
                        kind="reply",
                        state="human_review"
                        if classification["human_review"]
                        else "classified",
                        reason=reason,
                        message_id=msgid or None,
                        detail=(
                            f"opt_out={bool(classification['opt_out'])}; "
                            + str(classification["detail"] or "")
                        ),
                    )
                    if marked:
                        _uid_mark_seen(imap, uid, account.email)
                    if not recorded:
                        continue
                    reply = {
                        "account_email": account.email,
                        "lead_id": int(lead["id"]),
                        "company_name": str(lead.get("company_name") or ""),
                        "owner_name": str(lead.get("owner_name") or ""),
                        "phone": str(lead.get("phone") or ""),
                        "email": str(lead.get("email") or from_email),
                        "from_email": from_email,
                        "subject": subject,
                        "body": body,
                        "message_id": msgid,
                        "classification": reason,
                        "opt_out": bool(classification["opt_out"]),
                        "human_review": bool(classification["human_review"]),
                    }
                    replies.append(reply)
                    log.info(
                        "Lead reply detected: %s <- %s | %s | %s",
                        account.email,
                        from_email,
                        reply["company_name"],
                        reason,
                    )
            if uidvalidity and max_uid:
                db.save_imap_state(account.email, "INBOX", uidvalidity, max_uid)
        finally:
            try:
                imap.logout()
            except Exception:
                pass
            gc.collect()
        return replies

    @staticmethod
    def _safe_mark_processed(
        account_email: str,
        uidvalidity: str,
        uid: int,
        msgid: str | None,
        outcome: str,
    ) -> bool:
        try:
            db.mark_imap_processed(
                account_email,
                "INBOX",
                uidvalidity,
                uid,
                message_id=msgid,
                outcome=outcome,
            )
            return True
        except Exception:
            log.exception(
                "Could not mark IMAP uid %s processed for %s", uid, account_email
            )
            return False

    @staticmethod
    def _mark_seen(
        imap: imaplib.IMAP4_SSL, imap_id: bytes, account_email: str
    ) -> None:
        try:
            status, _ = imap.store(imap_id, "+FLAGS", "\\Seen")
            if status != "OK":
                log.warning("Could not mark handled mail as seen for %s", account_email)
        except Exception:
            log.warning(
                "Could not mark handled mail as seen for %s",
                account_email,
                exc_info=True,
            )

    def _match_lead(self, header: Any, from_email: str) -> dict[str, Any] | None:
        eligible = {config.LEAD_STATUS_SENT, config.LEAD_STATUS_REPLIED}
        if from_email:
            lead = db.get_lead_by_email(from_email)
            if lead is not None and str(lead.get("status") or "") in eligible:
                return lead
        tokens: list[str] = []
        for name in ("In-Reply-To", "References"):
            tokens.extend(_message_id_tokens(_header_text(header, name)))
        seen: set[str] = set()
        for token in reversed(tokens):
            key = token.lower()
            if key in seen:
                continue
            seen.add(key)
            lead = db.get_lead_by_message_id(token)
            if lead is not None and str(lead.get("status") or "") in eligible:
                return lead
        return None


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else getattr(
        logging, config.LOG_LEVEL, logging.INFO
    )
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Jarvis Phase 1 human-like cold-email sender"
    )
    parser.add_argument(
        "--once", action="store_true", help="run one cycle and exit"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="select actions and log them without sending email",
    )
    parser.add_argument(
        "--init-db", action="store_true", help="create tables and print a summary"
    )
    parser.add_argument(
        "--evaluate",
        action="store_true",
        help="force-refresh today's AI plans and print them",
    )
    parser.add_argument(
        "--maintenance",
        action="store_true",
        help="run bounce scan, AI plans, and spam rescue, then exit",
    )
    parser.add_argument(
        "--ignore-hours",
        action="store_true",
        help="testing only: bypass the US Eastern active-hours gate (weekday business + weekend light)",
    )
    parser.add_argument("--verbose", action="store_true", help="enable debug logs")
    args = parser.parse_args(argv)

    _configure_logging(args.verbose)
    db.init_db()

    if args.init_db:
        print(json.dumps(db.stats_summary(), indent=2, default=str))
        return 0

    if args.evaluate:
        try:
            config.require_accounts()
        except RuntimeError as exc:
            log.error("%s", exc)
            return 1
        plans = brain.ensure_daily_plans(force=True)
        print(json.dumps(plans, indent=2, default=str))
        return 0

    if args.maintenance:
        try:
            engine = SenderEngine(enforce_hours=False)
        except (RuntimeError, ValueError) as exc:
            log.error("%s", exc)
            return 1
        engine.run_maintenance()
        print(json.dumps(db.stats_summary(), indent=2, default=str))
        return 0

    try:
        engine = SenderEngine(
            dry_run=args.dry_run,
            enforce_hours=not args.ignore_hours,
        )
    except (RuntimeError, ValueError) as exc:
        log.error("%s", exc)
        return 1

    for warning in config.validate_config():
        log.warning("CONFIG: %s", warning)

    log.info(
        "Jarvis sender starting with %s account(s) | dry_run=%s | "
        "enforce_hours=%s",
        len(engine.accounts),
        engine.dry_run,
        engine.enforce_hours,
    )

    try:
        while True:
            if engine.enforce_hours and not config.is_active_hours():
                wait = config.seconds_until_next_active_window()
                if args.once:
                    log.info(
                        "Outside US Eastern active hours (business or weekend light); --once exiting."
                    )
                    return 0
                log.info(
                    "Outside US Eastern active hours (business or weekend light); next window in %s.",
                    _format_duration(wait),
                )
                time.sleep(min(max(wait, 30), 900))
                continue

            sent = False
            try:
                sent = engine.run_cycle()
            except Exception:
                log.exception("Unhandled error in send cycle")

            if args.once:
                break

            min_delay, max_delay = config.get_send_delays()
            delay = (
                random.randint(min_delay, max_delay)
                if sent
                else config.IDLE_RETRY_SECONDS
            )
            log.info("Sleeping %s before next cycle.", _format_duration(delay))
            time.sleep(delay)
    except KeyboardInterrupt:
        log.info("Shutdown requested; exiting cleanly.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
