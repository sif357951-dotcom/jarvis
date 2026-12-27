"""
24/7 Auto-Pilot scheduler for Jarvis (Phase 4).

One lightweight background thread (started by ``jarvis_bot.py``) drives the
whole outbound machine:

* Off-hours auto-hunt: outside US Eastern business hours (weekday evenings,
  nights, weekends), when fewer than ``AUTO_PILOT_HUNT_THRESHOLD`` (default 20)
  ``new`` uncontacted leads wait, the lead hunter runs - at most
  ``AUTO_PILOT_HUNTS_PER_DAY`` (default 2) hunts per day, spaced by
  ``AUTO_PILOT_HUNT_INTERVAL_SECONDS``.
* Business-hours auto-send: Mon-Fri 8:00 AM-5:00 PM US Eastern every tick
  asks the SenderEngine for work (due 3-business-day follow-up bumps first,
  then the AI-limited cold/warm-up cycle).  There is no single global timer:
  each Gmail account has its own durable ``account_schedule`` row with last
  accepted send, next eligible timestamp, cooldown and atomic slot lease.
  Pacing intervals come from ``ACCOUNT_NORMAL_*`` / ``ACCOUNT_WEEKEND_*``.
* Weekend Light Mode: Sat/Sun 9:00 AM-4:00 PM US Eastern sending continues in
  a lighter window (follow-ups still first, reduced daily caps, relaxed
  per-account weekend pacing); off-window weekend hours keep auto-hunting
  active so Monday starts with fresh leads.
* IMAP reply watcher: every ``IMAP_REPLY_CHECK_INTERVAL_SECONDS`` (default
  720s = 12 minutes, inside the 10-15 minute target) every configured Gmail
  inbox is scanned for genuine lead replies; each new reply is stored (lead
  status ``replied``, account reply stat) and an urgent text-only Telegram
  alert is sent immediately.
* Daily digest + backup: at ``AUTO_PILOT_DIGEST_TIME`` (default 5:15 PM ET) the
  owner receives a text digest (leads hunted, cold emails sent, follow-ups
  sent, replies received, account health) and a snapshot of ``jarvis_leads.db``.

Every task is fail-soft and isolated so a network, LLM, IMAP, SMTP or Telegram
error never kills the loop. ``AUTO_PILOT=false`` (or ``/autopilot off``) keeps
the thread alive but idle so it can be re-enabled at runtime.
"""

from __future__ import annotations

import contextlib
import inspect
import json
import logging
import os
import re
import threading
import time
import uuid
from datetime import date, datetime, timedelta
from typing import Any, Callable

import config
import database as db

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _label(table: dict[str, tuple[str, str]], key: Any, language: str) -> str:
    pair = table.get(str(key or "").strip().lower())
    if pair is None:
        return str(key or "?")
    return pair[0] if language == "ar" else pair[1]


def _iso(now: datetime) -> str:
    return config.as_eastern(now).isoformat(timespec="seconds")


def _call_with_supported_kwargs(
    func: Callable[..., Any], kwargs: dict[str, Any]
) -> Any:
    """Call ``func`` with only the keyword arguments it actually accepts."""
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):
        return func(**kwargs)
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return func(**kwargs)
    accepted = {
        name: value
        for name, value in kwargs.items()
        if name in params
        and params[name].kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }
    return func(**accepted)


def _default_hunter_factory(**kwargs: Any) -> Any:
    from scraper import LeadHunter  # local import keeps startup light

    return LeadHunter(**kwargs)


_SHARED_SENDER_ENGINE: Any = None
_SHARED_SENDER_LOCK = threading.Lock()


def _default_sender_factory() -> Any:
    """
    Return the process-wide SenderEngine singleton.

    Cooldowns, rotation state (last account/action) and warm-up threads must
    survive across AutoPilot ticks; building a fresh engine per tick used to
    discard them and re-try a broken inbox every 30 seconds.
    """
    global _SHARED_SENDER_ENGINE
    with _SHARED_SENDER_LOCK:
        if _SHARED_SENDER_ENGINE is None:
            import sender

            _SHARED_SENDER_ENGINE = sender.SenderEngine(enforce_hours=True)
        return _SHARED_SENDER_ENGINE


def reset_shared_sender_engine() -> None:
    """Drop the cached engine (tests / config reload)."""
    global _SHARED_SENDER_ENGINE
    with _SHARED_SENDER_LOCK:
        _SHARED_SENDER_ENGINE = None


# ---------------------------------------------------------------------------
# Telegram text formatters
# ---------------------------------------------------------------------------

_DIGEST_HEALTH_LABELS = {
    "healthy": ("سليم", "healthy"),
    "watch": ("يحتاج متابعة", "watch"),
    "at_risk": ("في خطر", "at risk"),
}
_DIGEST_MODE_LABELS = {
    "normal": ("عادي", "normal"),
    "warmup_only": ("تسخين فقط", "warm-up only"),
    "paused": ("متوقف", "paused"),
}
_DIGEST_HEALTH_ICONS = {"healthy": "🟢", "watch": "🟡", "at_risk": "🔴"}


def format_reply_alert(reply: dict[str, Any], language: str = "en") -> str:
    """Urgent, copyable text alert with company, owner, phone and exact reply."""
    data = reply if isinstance(reply, dict) else {}
    company = str(data.get("company_name") or "Unknown company").strip()
    owner = str(data.get("owner_name") or "Unknown owner").strip()
    phone = str(data.get("phone") or "No phone").strip()
    email = str(data.get("email") or data.get("from_email") or "").strip()
    from_email = str(data.get("from_email") or "").strip()
    inbox = str(data.get("account_email") or "").strip()
    subject = str(data.get("subject") or "").strip()
    body = str(data.get("body") or "").strip() or "(empty reply)"

    if language == "ar":
        lines = [
            "🚨 رد جديد من عميل محتمل!",
            f"الشركة: {company}",
            f"صاحب القرار: {owner}",
            f"التليفون: {phone}",
        ]
        if email:
            lines.append(f"الإيميل: {email}")
        if from_email and from_email != email.lower():
            lines.append(f"الرد جاي من: {from_email}")
        if inbox:
            lines.append(f"وصل على: {inbox}")
        if subject:
            lines.append(f"الموضوع: {subject}")
        lines += ["", "نص الرد:", body]
        return "\n".join(lines)

    lines = [
        "🚨 New reply from a lead!",
        f"Company: {company}",
        f"Owner: {owner}",
        f"Phone: {phone}",
    ]
    if email:
        lines.append(f"Email: {email}")
    if from_email and from_email != email.lower():
        lines.append(f"Reply from: {from_email}")
    if inbox:
        lines.append(f"Received on: {inbox}")
    if subject:
        lines.append(f"Subject: {subject}")
    lines += ["", "Reply:", body]
    return "\n".join(lines)


def _stage_counts(raw: Any) -> dict[str, int]:
    """Normalize a per-stage follow-up breakdown to stage_1/stage_2/stage_3."""
    counts = {"stage_1": 0, "stage_2": 0, "stage_3": 0}
    if not isinstance(raw, dict):
        return counts
    for key, value in raw.items():
        text = str(key or "").strip().lower().replace("-", "_").replace(" ", "_")
        match = re.search(r"([123])$", text)
        if not match:
            continue
        counts[f"stage_{match.group(1)}"] += max(0, _safe_int(value))
    return counts


_BOUNCE_STATE_LABELS_EN = {
    "matched": "permanent bounce — lead stopped, address suppressed",
    "soft_escalated": "repeated temporary failures — lead stopped, address suppressed",
    "soft_bounce": "temporary failure — follow-up on hold",
    "delayed": "delivery delayed — MTA still retrying, follow-up on hold",
}
_BOUNCE_STATE_LABELS_AR = {
    "matched": "ارتداد دائم — تم إيقاف العميل وحظر العنوان",
    "soft_escalated": "فشل مؤقت متكرر — تم إيقاف العميل وحظر العنوان",
    "soft_bounce": "فشل مؤقت — تم تعليق المتابعة",
    "delayed": "تأخر التسليم — الخادم ما زال يحاول، تم تعليق المتابعة",
}


def format_bounce_alert(event: dict[str, Any], language: str = "en") -> str:
    """Operator alert for one bounce/delay DSN evidence row (F13)."""
    data = event if isinstance(event, dict) else {}
    state = str(data.get("state") or "matched")
    account = str(data.get("account_email") or "unknown account")
    reason = str(data.get("reason") or "").strip()
    msgid = str(data.get("message_id") or "").strip()
    addresses: list[str] = []
    lead_ids: list[int] = []
    bounce_type = ""
    raw_detail = data.get("detail")
    if raw_detail:
        try:
            parsed = json.loads(raw_detail) if isinstance(raw_detail, str) else raw_detail
            if isinstance(parsed, dict):
                addresses = [str(a) for a in (parsed.get("addresses") or []) if a]
                lead_ids = [int(i) for i in (parsed.get("matched_lead_ids") or [])]
                bounce_type = str(parsed.get("bounce_type") or "")
        except Exception:
            pass
    labels = _BOUNCE_STATE_LABELS_AR if language == "ar" else _BOUNCE_STATE_LABELS_EN
    label = labels.get(state, state)
    recipient = ", ".join(addresses[:3]) if addresses else (
        "lead #" + ", #".join(str(i) for i in lead_ids[:3]) if lead_ids else "unknown recipient"
    )
    if language == "ar":
        lines = [
            "📬 تنبيه ارتداد بريد",
            f"الحالة: {label}",
            f"الحساب: {account}",
            f"المستلم: {recipient}",
        ]
        if bounce_type:
            lines.append(f"النوع: {bounce_type}")
        if reason:
            lines.append(f"السبب: {reason}")
        if msgid:
            lines.append(f"Message-ID: {msgid}")
        lines.append("استخدم /bounces للتفاصيل أو /suppress <email> للحظر اليدوي.")
        return "\n".join(lines)
    lines = [
        "📬 Bounce alert",
        f"Status: {label}",
        f"Account: {account}",
        f"Recipient: {recipient}",
    ]
    if bounce_type:
        lines.append(f"Type: {bounce_type}")
    if reason:
        lines.append(f"Reason: {reason}")
    if msgid:
        lines.append(f"Message-ID: {msgid}")
    lines.append("Use /bounces for recent evidence or /suppress <email> to block an address.")
    return "\n".join(lines)


def format_daily_digest(digest: dict[str, Any], language: str = "en") -> str:
    """Render the 5:15 PM ET daily digest as plain copyable text."""
    data = digest if isinstance(digest, dict) else {}
    date_text = str(data.get("date") or "").strip()
    leads = _safe_int(data.get("leads_hunted"))
    cold = _safe_int(data.get("cold_sent"))
    warm = _safe_int(data.get("warmups_sent"))
    followups = _safe_int(data.get("followups_sent"))
    stages = _stage_counts(data.get("followups_by_stage"))
    replies = _safe_int(data.get("replies_received"))
    waiting = _safe_int(data.get("new_leads"))
    accounts = [
        item for item in (data.get("accounts") or []) if isinstance(item, dict)
    ]
    is_weekend = False
    if date_text:
        try:
            is_weekend = config.is_weekend(date.fromisoformat(date_text[:10]))
        except ValueError:
            is_weekend = config.is_weekend()
    else:
        is_weekend = config.is_weekend()
    weekend_mode = bool(config.WEEKEND_LIGHT_MODE and is_weekend)

    if language == "ar":
        lines = [
            (
                f"📊 ملخص جارفس اليومي — {date_text} (بتوقيت الساحل الشرقي)"
                if date_text
                else "📊 ملخص جارفس اليومي"
            ),
            "",
            f"ليدز جديدة اتصادت النهاردة: {leads}",
            f"إيميلات باردة اتبعتت: {cold}",
            f"إيميلات تسخين اتبعتت: {warm}",
            f"فولو-أب اتبعت: {followups}",
            f"المتابعات حسب المرحلة: مرحلة 1: {stages['stage_1']} · "
            f"مرحلة 2: {stages['stage_2']} · مرحلة 3: {stages['stage_3']}",
            f"ردود وصلت: {replies}",
            f"ليدز جديدة مستنية التواصل: {waiting}",
            "",
            "صحة الحسابات:",
        ]
        if weekend_mode:
            lines.insert(2, "☀️ **وضع نهاية الأسبوع الخفيف نشط** (حدود مخفضة، تسخين عادي)")
        if not accounts:
            lines.append("مفيش حسابات Gmail متسجلة.")
        for item in accounts:
            health = str(item.get("health") or "healthy")
            lines.append(
                f"{_DIGEST_HEALTH_ICONS.get(health, '🟢')} {item.get('email') or '?'} — "
                f"{_safe_int(item.get('sent_today'))}/{_safe_int(item.get('cold_limit'))} بارد · "
                f"{_safe_int(item.get('warmups_today'))}/{_safe_int(item.get('warmup_target'))} تسخين · "
                f"{_safe_int(item.get('replies'))} ردود · "
                f"الوضع: {_label(_DIGEST_MODE_LABELS, item.get('mode') or 'normal', 'ar')} · "
                f"الصحة: {_label(_DIGEST_HEALTH_LABELS, health, 'ar')} · "
                f"ارتدادات {_safe_int(item.get('bounces_count'))} · "
                f"سبام {_safe_int(item.get('spam_detected'))}"
            )
        return "\n".join(lines)

    lines = [
        (
            f"📊 Jarvis Auto-Pilot daily digest — {date_text} (US Eastern)"
            if date_text
            else "📊 Jarvis Auto-Pilot daily digest"
        ),
        "",
        f"Leads hunted today: {leads}",
        f"Cold emails sent: {cold}",
        f"Warm-up emails sent: {warm}",
        f"Follow-ups sent: {followups}",
        f"Follow-ups by stage — Stage 1: {stages['stage_1']} · "
        f"Stage 2: {stages['stage_2']} · Stage 3: {stages['stage_3']}",
        f"Replies received: {replies}",
        f"New leads waiting: {waiting}",
        "",
        "Account health:",
    ]
    if weekend_mode:
        lines.insert(2, "☀️ **Weekend Light Mode active** (reduced limits, normal warm-up)")
    if not accounts:
        lines.append("No Gmail accounts configured.")
    for item in accounts:
        health = str(item.get("health") or "healthy")
        lines.append(
            f"{_DIGEST_HEALTH_ICONS.get(health, '🟢')} {item.get('email') or '?'} — "
            f"{_safe_int(item.get('sent_today'))}/{_safe_int(item.get('cold_limit'))} cold · "
            f"{_safe_int(item.get('warmups_today'))}/{_safe_int(item.get('warmup_target'))} warm-up · "
            f"{_safe_int(item.get('replies'))} replies · "
            f"mode: {_label(_DIGEST_MODE_LABELS, item.get('mode') or 'normal', 'en')} · "
            f"health: {_label(_DIGEST_HEALTH_LABELS, health, 'en')} · "
            f"bounces {_safe_int(item.get('bounces_count'))} · "
            f"spam {_safe_int(item.get('spam_detected'))}"
        )
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Auto-Pilot
# ---------------------------------------------------------------------------


class AutoPilot:
    """Background 24/7 scheduler for hunts, sending, replies, digest/backup."""

    def __init__(
        self,
        *,
        enabled: bool | None = None,
        hunter_factory: Callable[..., Any] | None = None,
        sender_factory: Callable[[], Any] | None = None,
        status_provider: Callable[[], dict[str, Any]] | None = None,
        reply_watcher: Any = None,
        notify: Callable[[str], Any] | None = None,
        backup: Callable[[], Any] | None = None,
        language_provider: Callable[[], str] | None = None,
        now_provider: Callable[[], datetime] | None = None,
    ) -> None:
        if enabled is None:
            try:
                db.init_db()
                enabled = db.get_autopilot_enabled(bool(config.AUTO_PILOT))
            except Exception:
                enabled = bool(config.AUTO_PILOT)
        self.enabled = bool(enabled)
        self.hunter_factory = hunter_factory or _default_hunter_factory
        self.sender_factory = sender_factory or _default_sender_factory
        self._sender_engine: Any = None
        self._tick_lock = threading.Lock()
        self._maintenance = threading.Event()
        self._tick_cancel = threading.Event()
        self.status_provider = status_provider or db.get_today_stats
        self.reply_watcher = reply_watcher
        self.notify_callback = notify
        self.backup_callback = backup
        self.language_provider = language_provider
        self.now_provider = now_provider or config.eastern_now

        self._stop_event: threading.Event | None = None
        # Per-account timers live in SQLite (account_schedule); there is no
        # process-global next-send timestamp anymore.
        self._next_reply_check_at: datetime | None = None
        self.last_tick_at: str | None = None
        self.last_waiting_accounts: list[dict[str, Any]] = []
        self.last_digest: dict[str, Any] | None = None
        self.owner_id = f"auto-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self.stats: dict[str, int] = {
            "hunts": 0,
            "sends": 0,
            "followups": 0,
            "replies": 0,
            "digests": 0,
            "backups": 0,
            "errors": 0,
        }

    # -- runtime toggle -----------------------------------------------------

    def set_enabled(self, enabled: bool) -> bool:
        self.enabled = bool(enabled)
        if not self.enabled:
            self.request_stop_tick()
        try:
            db.set_autopilot_enabled(self.enabled)
        except Exception:
            log.exception("Could not persist Auto-Pilot enabled state")
        log.info("Auto-Pilot %s", "enabled" if self.enabled else "disabled")
        return self.enabled

    def request_stop_tick(self) -> None:
        """Cancel any send in progress (checked before each SMTP hand-off)."""
        self._tick_cancel.set()

    def _heartbeat(self) -> None:
        try:
            db.set_setting("heartbeat:autopilot", f"{time.time():.3f}")
        except Exception:
            log.debug("Could not persist Auto-Pilot heartbeat", exc_info=True)

    @contextlib.contextmanager
    def maintenance(self, timeout: float = 15.0):
        """
        Quiesce the scheduler for an exclusive DB operation (restore).

        Waits for an in-flight tick to finish; ticks started during this window
        return immediately with ``skipped='maintenance'``.
        """
        self._maintenance.set()
        self.request_stop_tick()
        acquired = self._tick_lock.acquire(timeout=max(0.1, float(timeout)))
        try:
            if not acquired:
                raise RuntimeError("Auto-Pilot tick did not quiesce in time")
            yield
        finally:
            if acquired:
                self._tick_lock.release()
            self._maintenance.clear()

    # -- main loop ----------------------------------------------------------

    def run(self, stop_event: threading.Event | None = None) -> None:
        """Tick until ``stop_event`` is set; every task is fail-soft."""
        stop = stop_event or threading.Event()
        self._stop_event = stop
        log.info(
            "Auto-Pilot thread started | enabled=%s | tick=%ss | digest=%s ET | "
            "hunt when new<%s, max %s/day",
            self.enabled,
            config.AUTO_PILOT_TICK_SECONDS,
            config.AUTO_PILOT_DIGEST_TIME.strftime("%H:%M"),
            config.AUTO_PILOT_HUNT_THRESHOLD,
            config.AUTO_PILOT_HUNTS_PER_DAY,
        )
        while not stop.is_set():
            try:
                self.tick()
            except Exception:
                log.exception("Auto-Pilot tick failed; continuing")
                self.stats["errors"] += 1
            wait = max(1, int(config.AUTO_PILOT_TICK_SECONDS))
            if stop.wait(wait):
                break
        log.info("Auto-Pilot thread stopped")

    def tick(self, now: datetime | None = None) -> dict[str, Any]:
        """Run one scheduler tick (non-overlapping, heartbeat, cancellable)."""
        if not self._tick_lock.acquire(blocking=False):
            log.warning("Auto-Pilot tick overlapped another tick; skipping")
            return {
                "enabled": bool(self.enabled),
                "actions": [],
                "skipped": "overlap",
            }
        try:
            self._tick_cancel.clear()
            self._heartbeat()
            if self._maintenance.is_set():
                return {
                    "enabled": bool(self.enabled),
                    "actions": [],
                    "skipped": "maintenance",
                }
            return self._tick_locked(now)
        finally:
            self._tick_lock.release()

    def run_once(
        self, max_seconds: float | None = None, now: datetime | None = None
    ) -> dict[str, Any]:
        """Run one bounded Auto-Pilot batch for one-shot / cron runners.

        Used by ``jarvis_bot.py --once`` and ``RUN_ONCE=true`` (GitHub Actions).
        A batch always starts with a fresh IMAP reply check (and due bounce
        alerts / daily digest + backup), then keeps ticking while accounts are
        eligible to send, up to ``RUN_ONCE_MAX_SECONDS`` (default 420s = 7
        minutes, capped at 600s).  During off-hours a single small hunt runs
        when the lead queue is low; ``_should_hunt`` still enforces the daily
        count, interval and threshold.  Per-account pacing in
        ``account_schedule`` is untouched, so a batch can never send faster than
        the configured human-like intervals.  Fail-soft: never raises.
        """
        budget = (
            config.RUN_ONCE_MAX_SECONDS if max_seconds is None else float(max_seconds)
        )
        budget = max(1.0, budget)
        deadline = time.monotonic() + budget
        summary: dict[str, Any] = {
            "enabled": bool(self.enabled),
            "ticks": 0,
            "actions": [],
            "sends": 0,
            "followups": 0,
            "hunts": 0,
            "errors": 0,
            "timed_out": False,
        }
        if not self.enabled:
            return summary

        errors_before = int(self.stats.get("errors", 0))
        # A batch is a fresh process (or explicit run): check IMAP once even if
        # a long-lived instance checked recently.
        self._next_reply_check_at = None
        max_ticks = 25  # safety cap; real accounts are paced after one send each
        while True:
            if time.monotonic() >= deadline:
                summary["timed_out"] = True
                break
            if summary["ticks"] >= max_ticks:
                break
            before_sends = int(self.stats.get("sends", 0))
            before_followups = int(self.stats.get("followups", 0))
            before_hunts = int(self.stats.get("hunts", 0))
            try:
                result = self.tick(now=now)
            except Exception:
                log.exception("Auto-Pilot batch tick failed")
                self.stats["errors"] = int(self.stats.get("errors", 0)) + 1
                result = {
                    "enabled": bool(self.enabled),
                    "actions": [],
                    "skipped": "error",
                }
            summary["ticks"] += 1
            actions = list(result.get("actions") or [])
            for action in actions:
                summary["actions"].append(action)
            if not result.get("enabled", True):
                break

            sent_delta = int(self.stats.get("sends", 0)) - before_sends
            followup_delta = int(self.stats.get("followups", 0)) - before_followups
            hunt_delta = int(self.stats.get("hunts", 0)) - before_hunts
            summary["sends"] += max(0, sent_delta)
            summary["followups"] += max(0, followup_delta)
            summary["hunts"] += max(0, hunt_delta)

            if sent_delta > 0 or followup_delta > 0:
                # Another account may still be eligible within the budget.
                continue
            if hunt_delta > 0:
                # One small hunt batch per run.
                break
            if "send" in actions:
                log.info(
                    "Auto-Pilot batch: no inbox is eligible to send right now "
                    "(pacing/cooldown/limits); leaving the rest for the next run"
                )
            break

        summary["errors"] = max(
            0, int(self.stats.get("errors", 0)) - errors_before
        )
        return summary

    def _tick_locked(self, now: datetime | None = None) -> dict[str, Any]:
        """Run every due Auto-Pilot task once for ``now`` (default: Eastern now)."""
        if not self.enabled:
            return {"enabled": False, "actions": []}

        current = config.as_eastern(self.now_provider() if now is None else now)
        actions: list[str] = []

        # 1) IMAP reply watcher - all day, every configured interval.
        if self._next_reply_check_at is None or current >= self._next_reply_check_at:
            self._run_reply_check(current)
            self._next_reply_check_at = current + timedelta(
                seconds=self._reply_interval()
            )
            actions.append("reply_check")

        # 1b) F13: push new bounce/delay DSN evidence to the owner once.
        if self._run_bounce_notifications() > 0:
            actions.append("bounce_notify")

        today = current.date()

        # 2) Daily digest + automatic DB backup at 5:15 PM ET (5:15 PM default).
        if current.time() >= config.AUTO_PILOT_DIGEST_TIME:
            day_row = db.get_autopilot_day(today)
            if not day_row.get("digest_sent_at"):
                if self._send_digest(today, current):
                    actions.append("digest")
            day_row = db.get_autopilot_day(today)
            if self.backup_callback is not None and not day_row.get("backup_sent_at"):
                if self._send_backup(today, current):
                    actions.append("backup")

        # 3) Active hours (weekday business hours or weekend light window) ->
        # every tick asks for work; durable per-account schedule rows decide
        # which inbox (if any) is eligible, so one account's pacing/cooldown
        # never blocks or resets another account's timer.  Other hours -> hunt
        # when the queue is low.
        if config.is_active_hours(current):
            sent_any = self._run_send_tick(current)
            self.last_waiting_accounts = self._waiting_accounts(current)
            if not sent_any and self.last_waiting_accounts:
                log.info(
                    "Auto-Pilot send tick: waiting accounts: %s",
                    ", ".join(
                        f"{item.get('account_email')} {item.get('state')} until "
                        f"{item.get('available_at_iso')} (~{item.get('wait_seconds')}s)"
                        for item in self.last_waiting_accounts
                    ),
                )
            actions.append("send")
        elif self._should_hunt(today, current):
            saved = self._run_hunt(current)
            if saved is not None:
                actions.append("hunt")

        return {"enabled": True, "actions": actions}

    def _waiting_accounts(self, now: datetime) -> list[dict[str, Any]]:
        """Safe observability snapshot of accounts not currently eligible."""
        try:
            overview = db.get_account_schedule_overview(
                now_epoch=now.timestamp()
            )
        except Exception:
            log.debug("Could not read account schedule overview", exc_info=True)
            return []
        waiting: list[dict[str, Any]] = []
        for item in overview:
            if item.get("eligible"):
                continue
            waiting.append(
                {
                    "account_email": item.get("account_email"),
                    "state": item.get("state"),
                    "reason": item.get("reason"),
                    "wait_seconds": item.get("wait_seconds"),
                    "available_at_iso": item.get("available_at_iso"),
                }
            )
        return waiting

    # -- IMAP reply watcher -------------------------------------------------

    def _reply_interval(self) -> int:
        interval = getattr(self.reply_watcher, "interval_seconds", None)
        if interval is None:
            interval = config.IMAP_REPLY_CHECK_INTERVAL_SECONDS
        return max(60, _safe_int(interval, 720))

    def _get_watcher(self) -> Any:
        if self.reply_watcher is None:
            import sender

            self.reply_watcher = sender.ReplyWatcher(on_reply=None)
        return self.reply_watcher

    def _run_reply_check(self, now: datetime) -> int:
        try:
            watcher = self._get_watcher()
        except Exception:
            log.exception("Auto-Pilot could not create the IMAP reply watcher")
            self.stats["errors"] += 1
            return 0
        if watcher is None:
            return 0
        try:
            found = watcher.check_once() or []
        except Exception:
            log.exception("Auto-Pilot IMAP reply check failed")
            self.stats["errors"] += 1
            return 0
        handled = 0
        for reply in found:
            if isinstance(reply, dict):
                self._handle_reply(reply)
                handled += 1
        return handled

    def _handle_reply(self, reply: dict[str, Any]) -> None:
        self.stats["replies"] += 1
        text = format_reply_alert(reply, self._language())
        if text:
            self._notify(text)

    def _run_bounce_notifications(self) -> int:
        """Send one Telegram alert per new bounce/delay evidence row (F13)."""
        try:
            pending = db.get_pending_bounce_notifications()
        except Exception:
            log.exception("Auto-Pilot could not read pending bounce notifications")
            return 0
        notified = 0
        for event in pending:
            try:
                event_id = int(event.get("id") or 0)
            except (TypeError, ValueError):
                continue
            text = format_bounce_alert(event, self._language())
            if not text:
                continue
            try:
                delivered = bool(self._notify(text))
            except Exception:
                log.exception("Could not notify owner about bounce evidence %s", event_id)
                delivered = False
            if not delivered:
                # Leave the watermark untouched so the alert is retried.
                break
            try:
                db.ack_bounce_notifications(event_id)
            except Exception:
                log.exception("Could not acknowledge bounce evidence %s", event_id)
                break
            notified += 1
        if notified:
            self.stats["bounces_notified"] = (
                self.stats.get("bounces_notified", 0) + notified
            )
        return notified

    # -- digest + backup ----------------------------------------------------

    def build_digest(self, now: datetime | None = None) -> dict[str, Any]:
        """Collect today's digest numbers from the status snapshot + SQLite."""
        current = config.as_eastern(self.now_provider() if now is None else now)
        today = current.date()
        try:
            snapshot = self.status_provider()
        except Exception:
            log.exception("Auto-Pilot digest could not load status snapshot")
            snapshot = {}
        data = snapshot if isinstance(snapshot, dict) else {}

        accounts: list[dict[str, Any]] = []
        raw_accounts = data.get("accounts")
        if isinstance(raw_accounts, list):
            for raw in raw_accounts:
                if not isinstance(raw, dict):
                    continue
                accounts.append(
                    {
                        "email": str(raw.get("email") or ""),
                        "health": str(raw.get("health") or "healthy"),
                        "sent_today": _safe_int(raw.get("sent_today")),
                        "cold_limit": _safe_int(raw.get("cold_limit")),
                        "warmups_today": _safe_int(raw.get("warmups_today")),
                        "warmup_target": _safe_int(raw.get("warmup_target")),
                        "mode": str(raw.get("mode") or "normal"),
                        "bounces_count": _safe_int(raw.get("bounces_count")),
                        "spam_detected": _safe_int(raw.get("spam_detected")),
                        "replies": _safe_int(raw.get("replies")),
                    }
                )

        followups = data.get("followups_sent_today")
        if followups is None:
            followups = db.count_followups_today(today)
        stage_source = data.get("followups_by_stage_today")
        if not isinstance(stage_source, dict):
            try:
                stage_source = db.count_followups_by_stage_today(today)
            except Exception:
                log.exception("Auto-Pilot digest could not load per-stage follow-up counts")
                stage_source = {}
        replies = data.get("replies_today")
        if replies is None:
            replies = db.count_replies_today(today)

        return {
            "date": today.isoformat(),
            "leads_hunted": _safe_int(data.get("leads_added_today")),
            "cold_sent": _safe_int(data.get("cold_sent_today")),
            "warmups_sent": _safe_int(data.get("warmups_today")),
            "followups_sent": _safe_int(followups),
            "followups_by_stage": _stage_counts(stage_source),
            "replies_received": _safe_int(replies),
            "new_leads": _safe_int(data.get("new_leads")),
            "accounts": accounts,
        }

    def _send_digest(self, today: Any, now: datetime) -> bool:
        claim_key = f"autopilot:digest:{today}"
        if not self._claim_task(claim_key, 180):
            return False
        try:
            try:
                digest = self.build_digest(now)
                text = format_daily_digest(digest, self._language())
                delivered = self._notify(text)
            except Exception:
                log.exception("Auto-Pilot daily digest failed")
                self.stats["errors"] += 1
                return False
            if not delivered:
                return False
            try:
                db.mark_autopilot_daily(today, digest_sent_at=_iso(now))
            except Exception:
                log.exception("Could not persist daily digest marker")
            self.last_digest = digest
            self.stats["digests"] += 1
            log.info("Auto-Pilot daily digest sent for %s", today)
            return True
        finally:
            db.release_task(claim_key, self.owner_id)

    def _send_backup(self, today: Any, now: datetime) -> bool:
        if self.backup_callback is None:
            return False
        claim_key = f"autopilot:backup:{today}"
        if not self._claim_task(claim_key, 300):
            return False
        try:
            try:
                result = self.backup_callback()
            except Exception:
                log.exception("Auto-Pilot daily database backup failed")
                self.stats["errors"] += 1
                return False
            if result is False:
                return False
            try:
                db.mark_autopilot_daily(today, backup_sent_at=_iso(now))
            except Exception:
                log.exception("Could not persist daily backup marker")
            self.stats["backups"] += 1
            log.info("Auto-Pilot daily database backup sent for %s", today)
            return True
        finally:
            db.release_task(claim_key, self.owner_id)

    def _claim_task(self, key: str, ttl_seconds: float) -> bool:
        """Cross-instance lease so two bots never duplicate a scheduled task."""
        try:
            return bool(db.claim_task(key, self.owner_id, ttl_seconds))
        except Exception:
            log.exception("Could not claim scheduled task %s; skipping", key)
            return False

    # -- off-hours hunting --------------------------------------------------

    def _should_hunt(self, today: Any, now: datetime) -> bool:
        max_hunts = max(0, int(config.AUTO_PILOT_HUNTS_PER_DAY))
        if max_hunts <= 0 or config.is_business_hours(now):
            return False
        threshold = max(0, int(config.AUTO_PILOT_HUNT_THRESHOLD))
        try:
            new_count = db.count_leads(config.LEAD_STATUS_NEW)
        except Exception:
            log.exception("Auto-Pilot could not count new leads")
            self.stats["errors"] += 1
            return False
        if new_count >= threshold:
            return False
        day_row = db.get_autopilot_day(today)
        if _safe_int(day_row.get("hunts_started")) >= max_hunts:
            return False
        last_raw = db.get_last_autopilot_hunt_at()
        if last_raw:
            try:
                last_dt = datetime.fromisoformat(last_raw)
                if last_dt.tzinfo is None:
                    last_dt = config.EASTERN_TZ.localize(last_dt)
                elapsed = (now - last_dt).total_seconds()
                if elapsed < max(0, int(config.AUTO_PILOT_HUNT_INTERVAL_SECONDS)):
                    return False
            except (TypeError, ValueError):
                log.warning("Unparseable Auto-Pilot last_hunt_at: %r", last_raw)
        return True

    def _run_hunt(self, now: datetime) -> int | None:
        claim_key = f"autopilot:hunt:{now.date()}"
        if not self._claim_task(claim_key, 900):
            return None
        try:
            return self._run_hunt_locked(now)
        finally:
            db.release_task(claim_key, self.owner_id)

    def _run_hunt_locked(self, now: datetime) -> int | None:
        threshold = max(0, int(config.AUTO_PILOT_HUNT_THRESHOLD))
        try:
            new_count = db.count_leads(config.LEAD_STATUS_NEW)
        except Exception:
            new_count = 0
        default_limit = max(1, int(config.AUTO_PILOT_HUNT_LIMIT))
        limit = default_limit
        if threshold > 0:
            limit = min(default_limit, max(1, threshold - new_count))
        queries = list(config.TELEGRAM_HUNT_DEFAULT_QUERIES)
        location = str(config.TELEGRAM_HUNT_DEFAULT_LOCATION or "")
        kwargs: dict[str, Any] = {
            "queries": queries,
            "limit": limit,
            "location": location,
        }
        if self._stop_event is not None:
            kwargs["stop_event"] = self._stop_event

        # Count the attempt before running so failures still use the daily budget.
        try:
            db.record_autopilot_hunt(now)
        except Exception:
            log.exception("Could not record Auto-Pilot hunt attempt")
        self.stats["hunts"] += 1
        log.info(
            "Auto-Pilot hunt starting: limit=%s queries=%s location=%r",
            limit,
            queries,
            location,
        )
        try:
            hunter = _call_with_supported_kwargs(self.hunter_factory, kwargs)
            summary = hunter.run()
        except Exception:
            log.exception("Auto-Pilot hunt failed")
            self.stats["errors"] += 1
            return None
        saved = 0
        if isinstance(summary, dict):
            saved = _safe_int(summary.get("leads_saved")) + _safe_int(
                summary.get("would_save")
            )
            if summary.get("dry_run"):
                saved = 0
        log.info("Auto-Pilot hunt finished: saved=%s lead(s)", saved)
        return saved

    # -- business-hours sending ---------------------------------------------

    def _run_send_tick(self, now: datetime) -> bool:
        try:
            engine = self.sender_factory()
        except Exception:
            log.exception("Auto-Pilot could not create SenderEngine")
            self.stats["errors"] += 1
            return False

        sent_any = False
        cancel = self._tick_cancel
        try:
            engine.stop_event = cancel
        except Exception:
            pass
        if cancel.is_set():
            return False

        # Run bounce/plan maintenance first so the safety guard sees fresh state.
        maintenance = getattr(engine, "run_maintenance", None)
        if callable(maintenance):
            try:
                maintenance()
            except Exception:
                log.exception("Auto-Pilot sender maintenance failed")
                self.stats["errors"] += 1
        if cancel.is_set():
            return False

        # Due follow-ups ALWAYS have priority over cold emails. At most one
        # follow-up per send tick; the atomic account_schedule reservation
        # inside SenderEngine/database enforces each inbox's own next-eligible
        # time, so if one went out, the cold cycle in this tick waits and the
        # next tick checks follow-ups again first.
        followup_runner = getattr(engine, "run_followup_cycle", None)
        if callable(followup_runner):
            try:
                followups = _safe_int(
                    _call_with_supported_kwargs(
                        followup_runner, {"max_followups": 1}
                    )
                )
            except Exception:
                log.exception("Auto-Pilot follow-up cycle failed")
                self.stats["errors"] += 1
                followups = 0
            if followups > 0:
                sent_any = True
                self.stats["followups"] += followups
                detail = getattr(engine, "last_followup_result", None)
                stages = (
                    _stage_counts(detail.get("by_stage"))
                    if isinstance(detail, dict)
                    else _stage_counts({})
                )
                log.info(
                    "Auto-Pilot follow-up cycle sent %s follow-up(s) "
                    "(stage 1=%s, stage 2=%s, stage 3=%s)",
                    followups,
                    stages["stage_1"],
                    stages["stage_2"],
                    stages["stage_3"],
                )
        if sent_any or cancel.is_set():
            return sent_any

        try:
            sent = bool(engine.run_cycle())
        except Exception:
            log.exception("Auto-Pilot send cycle failed")
            self.stats["errors"] += 1
            sent = False
        if sent:
            sent_any = True
            self.stats["sends"] += 1
            action = getattr(engine, "last_action", "") or "outbound"
            log.info("Auto-Pilot send cycle sent one %s email", action)
        return sent_any

    # -- notification / language helpers ------------------------------------

    def _notify(self, text: str) -> bool:
        content = str(text or "").strip()
        if not content or self.notify_callback is None:
            return False
        try:
            result = self.notify_callback(content)
        except Exception:
            log.exception("Auto-Pilot notification callback failed")
            self.stats["errors"] += 1
            return False
        return result is not False

    def _language(self) -> str:
        if self.language_provider is None:
            return "en"
        try:
            value = str(self.language_provider() or "").strip().lower()
        except Exception:
            return "en"
        return value if value in {"ar", "en"} else "en"
