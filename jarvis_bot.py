"""
Jarvis Phase 3 - Telegram Voice & Text Command Center.

This module is the single interface the owner uses to control the whole system
from Telegram, in Arabic or English, by text or voice note:

* Security: every update is checked against ``ALLOWED_TELEGRAM_USER_ID`` before
  anything else happens. Messages and voice notes from any other user ID are
  ignored immediately (no reply, no download, no LLM call, no job).
* Ear (voice -> text): Telegram voice notes are downloaded and transcribed with
  Groq's free Whisper API (``whisper-large-v3``) via plain ``requests``.
* Brain: ``brain.route_telegram_message`` returns a structured intent:
    - ``hunt``   -> ``scraper.LeadHunter`` in a background thread
    - ``send``   -> ``sender.SenderEngine`` cold/warm-up cycles in a background thread
    - ``calls``  -> ready-to-call leads (owner name + phone) from SQLite
    - ``status`` -> today's sending totals, lead funnel and account health
    - ``chat``   -> natural Jarvis reply in the owner's language
* Mouth (text -> voice): replies are sent as a voice note only (synthesized
  with ``edge-tts``; Arabic: ``ar-SA-HamedNeural``, English:
  ``en-US-GuyNeural`` by default). Text is used only for /calls lists, the
  automatic hunt lead report, or as a fallback when TTS fails.
* Memory: every user message and Jarvis reply is persisted in SQLite
  (``chat_history``) and the last 40 messages are passed into the brain router,
  so Jarvis remembers the conversation across bot restarts.

Run it with ``python jarvis_bot.py`` (see ``.env.example`` for settings). The
module is intentionally lightweight: only one background job runs at a time and
Telegram long-polling is used, so no public webhook or open port is required.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hmac
import inspect
import io
import ipaddress
import logging
import random
import re
import signal
import sys
import threading
import time
from datetime import date
from typing import Any, Callable

import requests

import brain
import config
import database as db
import scheduler
import sender

try:  # pyTelegramBotAPI (import name: telebot)
    import telebot
except ImportError:  # pragma: no cover - exercised only when deps are missing
    telebot = None  # type: ignore[assignment]

try:  # edge-tts (free Microsoft neural voices)
    import edge_tts
except ImportError:  # pragma: no cover - exercised only when deps are missing
    edge_tts = None  # type: ignore[assignment]

log = logging.getLogger("jarvis_bot")

_TELEGRAM_TEXT_LIMIT = 3900  # Bot API limit is 4096; keep headroom


class VoiceError(RuntimeError):
    """Raised when a voice note cannot be transcribed or synthesized."""


# ---------------------------------------------------------------------------
# Small formatting helpers
# ---------------------------------------------------------------------------


def _pick(language: str, ar: str, en: str) -> str:
    return ar if language == "ar" else en


def _label(table: dict[str, tuple[str, str]], key: str, language: str) -> str:
    pair = table.get(str(key or "").strip().lower())
    if pair is None:
        return str(key or "?")
    return pair[0] if language == "ar" else pair[1]


_HEALTH_LABELS = {
    "healthy": ("سليم", "healthy"),
    "watch": ("يحتاج متابعة", "watch"),
    "at_risk": ("في خطر", "at risk"),
}
_MODE_LABELS = {
    "normal": ("عادي", "normal"),
    "warmup_only": ("تسخين فقط", "warm-up only"),
    "paused": ("متوقف", "paused"),
}
_HEALTH_ICONS = {"healthy": "🟢", "watch": "🟡", "at_risk": "🔴"}
_LEAD_STATUS_LABELS = {
    "discovered": ("مكتشف", "Discovered"),
    "new": ("جديد", "New"),
    "sent": ("تم التواصل", "Contacted"),
    "replied": ("رد", "Replied"),
    "bounced": ("مرتد", "Bounced"),
    "failed": ("فشل", "Failed"),
    "unsubscribed": ("ألغى الاستمرار", "Unsubscribed"),
}
_REJECT_REASON_LABELS = {
    "invalid_company_name": ("اسم شركة غير صالح", "invalid company name"),
    "not_on_bbb": ("مش موجودة على BBB", "not found on BBB"),
    "bbb_inactive_or_non_us": ("غير نشطة أو غير أمريكية على BBB", "inactive / non-US on BBB"),
    "outside_requested_location": ("خارج الولاية المطلوبة", "outside the requested state"),
    "outside_us": ("خارج الولايات المتحدة", "outside the United States"),
    "not_hvac_or_not_local_business": ("مش شركة HVAC محلية", "not a local HVAC business"),
    "insufficient_business_evidence": ("دليل النشاط غير كافي", "not enough evidence of an operating business"),
    "no_company_website": ("مفيش موقع إلكتروني", "no company website"),
    "no_decision_maker_email_candidates": ("مفيش إيميل لصاحب القرار", "no decision-maker email found"),
    "no_deliverable_email": ("الإيميل مش قابل للتسليم", "email not deliverable"),
}
_JOB_LABELS = {
    "hunt": ("صيد ليدز", "A lead hunt"),
    "send": ("دورة إرسال", "A sending cycle"),
    "followup": ("إرسال المتابعات", "A follow-up run"),
}


def clamp_limit(value: Any, default: int | None = None) -> int:
    base = int(config.TELEGRAM_DEFAULT_LIMIT if default is None else default)
    try:
        number = int(value)
    except (TypeError, ValueError):
        number = base
    if number <= 0:
        number = base
    upper = max(1, int(config.TELEGRAM_MAX_LIMIT))
    return max(1, min(upper, number))


def normalize_queries(value: Any) -> list[str]:
    """Clean a queries value (str or list) into up to 3 unique search phrases."""
    if isinstance(value, str):
        items: list[Any] = re.split(r"[,،;]", value)
    elif isinstance(value, (list, tuple)):
        items = list(value)
    else:
        items = []
    result: list[str] = []
    for item in items:
        if not isinstance(item, str):
            continue
        query = re.sub(r"\s+", " ", item).strip()[:60]
        if not query or query.lower() in {q.lower() for q in result}:
            continue
        result.append(query)
        if len(result) >= 3:
            break
    return result


def split_telegram_text(text: str, limit: int = _TELEGRAM_TEXT_LIMIT) -> list[str]:
    """Split long text on paragraph/line/word boundaries below Telegram's limit."""
    raw = str(text or "").strip()
    if not raw:
        return []
    limit = max(200, int(limit))
    if len(raw) <= limit:
        return [raw]
    chunks: list[str] = []
    remaining = raw
    while len(remaining) > limit:
        window = remaining[:limit]
        cut = window.rfind("\n\n")
        if cut < limit // 2:
            cut = window.rfind("\n")
        if cut < limit // 2:
            cut = window.rfind(" ")
        if cut <= 0:
            cut = limit
        chunk = remaining[:cut].rstrip()
        if chunk:
            chunks.append(chunk)
        remaining = remaining[cut:].lstrip()
    if remaining:
        chunks.append(remaining)
    return chunks


def build_help_text(language: str = "en") -> str:
    if language == "ar":
        return (
            "🤖 جارفس — مركز التحكم في التشغيل الخارجي\n\n"
            "اكتب أو ابعت رسالة صوتية بالعربي أو الإنجليزي:\n"
            "• «هاتلي 15 شركة في تكساس» — صيد ليدز جديدة من إعلانات Meta + مواقع الشركات (BBB اختياري)\n"
            "• «ابعت الإيميلات» — تشغيل دورة إرسال (إيميلات باردة + تسخين)\n"
            "• «ابعت المتابعات» — إرسال المتابعات المستحقة (مرحلة 1/2/3) قبل أي إيميل جديد\n"
            "• «هاتلي قائمة الاتصال» — أصحاب القرار وأرقامهم الجاهزة للاتصال\n"
            "• «إيه الأخبار النهاردة؟» — إحصائيات النهاردة والمتابعات حسب المرحلة وحالة الحسابات\n"
            "• «اقف» أو «وقف البحث» أو stop — إيقاف أي صيد أو إرسال شغال\n"
            "• /followup — ابعت المتابعات المستحقة دلوقتي (3 مراحل، نفس حساب Gmail وفي نفس الثريد)\n"
            "• /autopilot on|off — تشغيل/إيقاف الطيار الآلي 24/7 (صيد أوتوماتيك بره ساعات العمل، إرسال في ساعات العمل الأمريكي، وفي وضع نهاية الأسبوع الخفيف السبت–الأحد 9 الصبح–4 العصر بحدود مخفضة (~35%) والمتابعات المستحقة دايمًا قبل الإيميلات الجديدة، متابعة الردود، ملخص يومي + نسخة احتياطية 5:15 مساءً بالتوقيت الشرقي)\n"
            "• /backup — يبعتلك نسخة احتياطية من قاعدة البيانات (jarvis_leads.db) فوراً\n"
            "• /restore — ابعت /restore وبعدها ارفع ملف .db عشان ترجّع قاعدة البيانات بأمان (مع نسخة احتياطية تلقائية من القديمة)\n"
            "• /accounts — عرض الحسابات وحالتها (شغال/موقوف) وحدود الإرسال\n"
            "• /pause <email|all> و /resume <email|all> — إيقاف/تشغيل حساب معيّن أو كل الحسابات مؤقتاً\n"
            "• /bounces — ملخص الارتدادات والتأخيرات وآخر التنبيهات\n"
            "• /suppress <email> و /unsuppress <email> — حظر/إلغاء حظر عنوان بريد يدوياً\n"
            "• أي حاجة تانية — اسأل جارفس مباشرة\n\n"
            "الأوامر المختصرة: /hunt /send /followup /calls /status /stop /autopilot /backup /restore /accounts /pause /resume /bounces /suppress /unsuppress /help"
        )
    return (
        "🤖 Jarvis — outbound command center\n\n"
        "Type or send a voice note in English or Arabic:\n"
        "• \"Find 15 HVAC companies in Texas\" — hunt new leads from Meta ads + company websites (BBB optional)\n"
        "• \"Send emails\" — run a cold-email / warm-up cycle\n"
        "• \"Send the follow-ups\" or \"ابعت المتابعات\" — send due 3-stage follow-ups first\n"
        "• \"Call list\" — owner names and phone numbers ready to call\n"
        "• \"Status\" — today's numbers, follow-ups by stage (1/2/3) and account health\n"
        "• \"Stop\" or \"وقف البحث\" — halt the active hunt or sending job\n"
        "• /followup — send due follow-ups now (Stage 1/2/3, threaded from the same Gmail account)\n"
        "• /autopilot on|off — toggle the 24/7 Auto-Pilot (off-hours hunting, weekday sending + Weekend Light Mode Sat–Sun 9 AM–4 PM ET with reduced ~35% limits and due follow-ups always first, IMAP reply alerts, 5:15 PM ET daily digest + backup)\n"
        "• /backup — send yourself a snapshot of jarvis_leads.db right now\n"
        "• /restore — then upload a .db backup file to safely restore the database\n"
        "• /accounts — list accounts, pause state, schedule and limits\n"
        "• /pause <email|all> and /resume <email|all> — pause or resume one account or all accounts\n"
        "• /bounces — bounce/delay summary and recent review evidence\n"
        "• /suppress <email> and /unsuppress <email> — permanently block or unblock an address\n"
        "• Anything else — just chat with Jarvis\n\n"
        "Shortcuts: /hunt /send /followup /calls /status /stop /autopilot /backup /restore /accounts /pause /resume /bounces /suppress /unsuppress /help"
    )


def _schedule_waiting_snapshot() -> list[dict[str, Any]]:
    """Flat list of accounts not currently eligible (for manual-run summaries)."""
    try:
        overview = db.get_account_schedule_overview()
    except Exception:
        log.debug("Could not build account schedule overview", exc_info=True)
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
                "next_eligible_at_iso": item.get("next_eligible_at_iso"),
                "cooldown_until_iso": item.get("cooldown_until_iso"),
            }
        )
    return waiting


def _format_waiting_accounts(
    waiting: Any, language: str = "en"
) -> list[str]:
    """Render per-account pacing/cooldown wait details for Telegram summaries."""
    items = [item for item in (waiting or []) if isinstance(item, dict)]
    if not items:
        return []
    lines = [
        _pick(
            language,
            "الحسابات اللي مستنية دورها للإرسال:",
            "Accounts waiting for their next eligible slot:",
        )
    ]
    state_labels = {
        "pacing": ("فترة فواصل الإرسال", "pacing"),
        "cooldown": ("فترة تهدئة بعد فشل", "cooldown"),
        "reserved": ("محجوز لعملية إرسال", "reserved / send in progress"),
    }
    for item in items:
        email = str(item.get("account_email") or "?")
        state = str(item.get("state") or "")
        state_label = _label(state_labels, state, language)
        available = str(
            item.get("available_at_iso")
            or item.get("next_eligible_at_iso")
            or item.get("cooldown_until_iso")
            or ""
        ).strip()
        when_text = available[11:16] if len(available) >= 16 else available
        if len(available) >= 10:
            date_text = available[5:10]
            when_text = f"{date_text} {when_text}".strip()
        try:
            wait_seconds = max(0, int(item.get("wait_seconds") or 0))
        except (TypeError, ValueError):
            wait_seconds = 0
        if wait_seconds >= 3600:
            wait_text = f"{wait_seconds // 3600}h {(wait_seconds % 3600) // 60}m"
        elif wait_seconds >= 60:
            wait_text = f"{wait_seconds // 60}m {wait_seconds % 60}s"
        else:
            wait_text = f"{wait_seconds}s"
        reason = str(item.get("reason") or "").strip()
        line = f"• {email} — {state_label}"
        if state == "pacing" and item.get("next_eligible_at_iso"):
            line += _pick(
                language,
                f" لحد {when_text} (بعد {wait_text})",
                f" until {when_text} (in {wait_text})",
            )
        elif state == "cooldown" and item.get("cooldown_until_iso"):
            line += _pick(
                language,
                f" لحد {when_text} (بعد {wait_text})"
                + (f" — {reason}" if reason else ""),
                f" until {when_text} (in {wait_text})"
                + (f" — {reason}" if reason else ""),
            )
        elif available:
            line += _pick(
                language,
                f" لحد {when_text} (بعد {wait_text})",
                f" until {when_text} (in {wait_text})",
            )
        if reason and state != "cooldown":
            line += f" — {reason}"
        lines.append(line)
    return lines


def _schedule_brief(schedule: Any, language: str = "en") -> str:
    """One-line per-account schedule state for /status."""
    data = schedule if isinstance(schedule, dict) else {}
    if not data:
        return ""
    state = str(data.get("state") or "")
    available = str(
        data.get("available_at_iso")
        or data.get("next_eligible_at_iso")
        or data.get("cooldown_until_iso")
        or ""
    ).strip()
    clock = available[11:16] if len(available) >= 16 else ""
    labels = {
        "eligible": ("متاح للإرسال", "eligible now"),
        "pacing": ("فترة فواصل الإرسال", "pacing"),
        "cooldown": ("فترة تهدئة بعد فشل", "cooling down"),
        "reserved": ("محجوز لعملية إرسال", "reserved"),
    }
    label = _label(labels, state or "eligible", language)
    if state != "eligible" and clock:
        return _pick(
            language,
            f"{label} لحد {clock}",
            f"{label} until {clock} ET",
        )
    return label


def _format_bounce_review_lines(review: Any, language: str = "en") -> list[str]:
    """Summary of recent bounce/review evidence for /status (F13)."""
    if not isinstance(review, dict):
        return []
    counts = review.get("counts") if isinstance(review.get("counts"), dict) else {}
    recent = [r for r in (review.get("recent") or []) if isinstance(r, dict)]
    days = review.get("days")
    parts: list[str] = []
    labels_en = (
        ("matched", "hard/terminal"),
        ("soft_escalated", "soft escalated"),
        ("soft_bounce", "soft held"),
        ("delayed", "delayed held"),
        ("unmatched_needs_review", "needs review"),
        ("unmatched_unrelated", "unrelated"),
        ("fetch_failed", "fetch failed"),
        ("parse_failed", "parse failed"),
        ("update_failed", "update failed"),
    )
    labels_ar = (
        ("matched", "دائم/نهائي"),
        ("soft_escalated", "مؤقت مُصعّد"),
        ("soft_bounce", "مؤقت معلّق"),
        ("delayed", "تأخر معلّق"),
        ("unmatched_needs_review", "يحتاج مراجعة"),
        ("unmatched_unrelated", "غير مرتبط"),
        ("fetch_failed", "فشل جلب"),
        ("parse_failed", "فشل تحليل"),
        ("update_failed", "فشل تحديث"),
    )
    for key, label in (labels_ar if language == "ar" else labels_en):
        n = int(counts.get(key) or 0)
        if n:
            parts.append(f"{label}: {n}")
    if not parts and not recent:
        return []
    if language == "ar":
        window = f"آخر {days} يوم" if days else "الأحدث"
        lines = [f"ملخص الارتدادات ({window}): " + ("، ".join(parts) if parts else "لا شيء")]
        for ev in recent[:5]:
            lines.append(
                f"• {ev.get('updated_at') or ''} — {ev.get('account_email') or '?'} — "
                f"{ev.get('state') or '?'} ({ev.get('reason') or ''})"
            )
        return lines
    window = f"last {days}d" if days else "recent"
    lines = [f"Bounce/review summary ({window}): " + (", ".join(parts) if parts else "none")]
    for ev in recent[:5]:
        lines.append(
            f"  • {ev.get('updated_at') or ''} — {ev.get('account_email') or '?'} — "
            f"{ev.get('state') or '?'} ({ev.get('reason') or ''})"
        )
    return lines


def format_status(snapshot: dict[str, Any], language: str = "en") -> str:
    """Render today's stats snapshot (``database.get_today_stats``) as text."""
    data = snapshot if isinstance(snapshot, dict) else {}
    paused_accounts = {
        str(e).strip().lower()
        for e in (data.get("paused_accounts") or [])
        if str(e).strip()
    }
    review_lines = _format_bounce_review_lines(data.get("bounce_review"), language)
    suppressions_total = data.get("suppressions_total")
    date_text = str(data.get("date") or "").strip()
    cold = int(data.get("cold_sent_today") or 0)
    warm = int(data.get("warmups_today") or 0)
    followups = int(data.get("followups_sent_today") or 0)
    stages = scheduler._stage_counts(data.get("followups_by_stage_today"))
    new_leads = int(data.get("new_leads") or 0)
    added = int(data.get("leads_added_today") or 0)
    callable_count = int(data.get("callable_leads") or 0)
    accounts = data.get("accounts") if isinstance(data.get("accounts"), list) else []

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
            f"📊 حالة جارفس — {date_text} (بتوقيت الساحل الشرقي)"
            if date_text
            else "📊 حالة جارفس",
            "",
        ]
        if weekend_mode:
            lines.append(
                "☀️ **وضع نهاية الأسبوع الخفيف نشط** — حدود مخفضة (~35%)، "
                "تسخين عادي، والمتابعات المستحقة أولاً."
            )
        lines.extend(
            [
                f"إيميلات باردة اتبعتت النهاردة: {cold}",
                f"إيميلات تسخين النهاردة: {warm}",
                f"فولو-أب اتبعت النهاردة: {followups}",
                f"المتابعات حسب المرحلة: مرحلة 1: {stages['stage_1']} · "
                f"مرحلة 2: {stages['stage_2']} · مرحلة 3: {stages['stage_3']}",
                f"ليدز جديدة مستنية التواصل: {new_leads} (+{added} اتضافوا النهاردة)",
                f"ليدز جاهزة للاتصال (اسم المالك + تليفون): {callable_count}",
                "",
            ]
        )
        if not accounts:
            lines.append("مفيش حسابات Gmail متسجلة لسه.")
        else:
            lines.append(f"الحسابات ({len(accounts)}):")
            for raw in accounts:
                item = raw if isinstance(raw, dict) else {}
                health = str(item.get("health") or "healthy")
                mode_label = _label(_MODE_LABELS, str(item.get("mode") or "normal"), language)
                schedule_text = _schedule_brief(item.get("schedule"), language)
                schedule_suffix = f" · {schedule_text}" if schedule_text else ""
                lines.append(
                    f"{_HEALTH_ICONS.get(health, '🟢')} {item.get('email') or '?'} — "
                    f"{int(item.get('sent_today') or 0)}/{int(item.get('cold_limit') or 0)} بارد، "
                    f"{int(item.get('warmups_today') or 0)}/{int(item.get('warmup_target') or 0)} تسخين · "
                    f"الوضع: {mode_label} · الصحة: {_label(_HEALTH_LABELS, health, language)} · "
                    f"ارتدادات {int(item.get('bounces_count') or 0)} · "
                    f"سبام {int(item.get('spam_detected') or 0)}{schedule_suffix}"
                    + (" · ⏸️ موقوف" if str(item.get("email") or "").strip().lower() in paused_accounts else "")
                )
        if paused_accounts:
            lines.append("حسابات موقوفة يدوياً: " + ", ".join(sorted(paused_accounts)))
        if suppressions_total is not None:
            lines.append(f"عناوين محظورة دائماً: {int(suppressions_total or 0)}")
        lines.extend(review_lines)
        return "\n".join(lines)

    lines = [
        f"📊 Jarvis status — {date_text} (US Eastern)" if date_text else "📊 Jarvis status",
        "",
    ]
    if weekend_mode:
        lines.append(
            "☀️ **Weekend Light Mode active** — reduced limits (~35%), "
            "normal warm-up, due follow-ups first."
        )
    lines.extend(
        [
            f"Cold emails sent today: {cold}",
            f"Warm-up emails today: {warm}",
            f"Follow-ups sent today: {followups}",
            f"Follow-ups by stage — Stage 1: {stages['stage_1']} · "
            f"Stage 2: {stages['stage_2']} · Stage 3: {stages['stage_3']}",
            f"New leads waiting: {new_leads} (+{added} added today)",
            f"Callable leads (owner + phone): {callable_count}",
            "",
        ]
    )
    if not accounts:
        lines.append("No Gmail accounts configured yet.")
    else:
        lines.append(f"Accounts ({len(accounts)}):")
        for raw in accounts:
            item = raw if isinstance(raw, dict) else {}
            health = str(item.get("health") or "healthy")
            mode_label = _label(_MODE_LABELS, str(item.get("mode") or "normal"), language)
            schedule_text = _schedule_brief(item.get("schedule"), language)
            schedule_suffix = f" · {schedule_text}" if schedule_text else ""
            lines.append(
                f"{_HEALTH_ICONS.get(health, '🟢')} {item.get('email') or '?'} — "
                f"{int(item.get('sent_today') or 0)}/{int(item.get('cold_limit') or 0)} cold, "
                f"{int(item.get('warmups_today') or 0)}/{int(item.get('warmup_target') or 0)} warm-up · "
                f"mode: {mode_label} · health: {_label(_HEALTH_LABELS, health, language)} · "
                f"bounces {int(item.get('bounces_count') or 0)} · "
                f"spam {int(item.get('spam_detected') or 0)}{schedule_suffix}"
                + (" · ⏸️ PAUSED" if str(item.get("email") or "").strip().lower() in paused_accounts else "")
            )
    if paused_accounts:
        lines.append("Paused accounts (manual): " + ", ".join(sorted(paused_accounts)))
    if suppressions_total is not None:
        lines.append(f"Permanently suppressed addresses: {int(suppressions_total or 0)}")
    lines.extend(review_lines)
    return "\n".join(lines)


def format_call_list(leads: list[dict[str, Any]], language: str = "en") -> str:
    """Render ready-to-call leads as a clean numbered list."""
    items = [lead for lead in (leads or []) if isinstance(lead, dict)]
    if not items:
        return _pick(
            language,
            "📞 مفيش ليدز جاهزة للاتصال دلوقتي. لازم يكون للشركة اسم مالك ورقم تليفون متسجلين.",
            "📞 No callable leads right now. A lead needs an owner name and a "
            "phone number saved first.",
        )

    lines = [
        _pick(
            language,
            f"📞 ليدز جاهزة للاتصال ({len(items)})",
            f"📞 Ready-to-call leads ({len(items)})",
        ),
        "",
    ]
    for index, lead in enumerate(items, 1):
        company = str(lead.get("company_name") or "Unknown company").strip()
        owner = str(lead.get("owner_name") or "").strip() or _pick(
            language, "غير معروف", "Unknown"
        )
        phone = str(lead.get("phone") or "").strip()
        email = str(lead.get("email") or "").strip()
        status = str(lead.get("status") or "new").strip().lower()
        owner_label = _pick(language, "المالك", "Owner")
        extras = []
        if email:
            extras.append(f"✉️ {email}")
        extras.append(_label(_LEAD_STATUS_LABELS, status, language))
        lines.append(f"{index}. {company} — {owner_label}: {owner}")
        lines.append(f"   ☎️ {phone}")
        lines.append("   " + " · ".join(extras))
        lines.append("")
    return "\n".join(lines).rstrip()


def format_hunt_summary(summary: dict[str, Any], language: str = "en") -> str:
    """Render the dict returned by ``LeadHunter.run()``."""
    data = summary if isinstance(summary, dict) else {}
    dry_run = bool(data.get("dry_run"))
    saved = int(data.get("leads_saved") or 0)
    would = int(data.get("would_save") or 0)
    target = int(data.get("limit") or 0)
    queries_run = int(data.get("queries_run") or 0)
    ads = int(data.get("ads_seen") or 0)
    advertisers = int(data.get("advertisers_seen") or 0)
    evaluated = int(data.get("candidates_processed") or 0)
    duplicates = int(data.get("duplicates") or 0)
    rejected = int(data.get("rejected") or 0)
    errors = int(data.get("errors") or 0)
    stopped = bool(data.get("stopped"))
    location = str(data.get("location") or "").strip().upper()
    leads = [lead for lead in (data.get("leads") or []) if isinstance(lead, dict)]
    reasons = data.get("reject_reasons") if isinstance(data.get("reject_reasons"), dict) else {}
    result_count = would if dry_run else saved
    where = brain.state_display_name(location, language) if location else ""

    if language == "ar":
        if dry_run:
            header = "🎯 تجربة صيد (dry run) خلصت"
        elif stopped:
            header = "🛑 الصيد اتوقف"
        else:
            header = "🎯 الصيد خلص"
        lines = [f"{header} — {where}" if where else header, ""]
        if dry_run:
            lines.append(f"كان هيتحفظ: {would} ليد (الهدف {target})")
        else:
            lines.append(f"ليدز اتحفظت: {saved} (الهدف {target})")
        lines.append(
            f"إعلانات Meta: {ads} · معلنين: {advertisers} · شركات اتفحصت: {evaluated}"
        )
        lines.append(
            f"مكرر: {duplicates} · مرفوض: {rejected} · أخطاء: {errors} · استعلامات: {queries_run}"
        )
    else:
        discovery_mode = str(data.get("discovery_mode") or "") == "high_volume"
        if dry_run:
            header = "🎯 Dry-run discovery finished" if discovery_mode else "🎯 Dry-run hunt finished"
        elif stopped:
            header = "🛑 Discovery stopped early" if discovery_mode else "🛑 Hunt stopped early"
        else:
            header = "🎯 Discovery finished" if discovery_mode else "🎯 Hunt finished"
        lines = [f"{header} — {where}" if where else header, ""]
        if dry_run:
            lines.append(
                f"Would discover: {would} company(ies) (target {target})"
                if discovery_mode
                else f"Would save: {would} lead(s) (target {target})"
            )
        else:
            lines.append(
                f"Companies discovered: {saved} (target {target})"
                if discovery_mode
                else f"Leads saved: {saved} (target {target})"
            )
        lines.append(
            f"Meta ads: {ads} · advertisers: {advertisers} · prospects evaluated: {evaluated}"
        )
        lines.append(
            f"Duplicates: {duplicates} · rejected: {rejected} · errors: {errors} · "
            f"queries run: {queries_run}"
        )
        if discovery_mode and (saved or would):
            lines.append(
                f"With website: {data.get('website_pct', 0)}% · with email: "
                f"{data.get('email_pct', 0)}% · verified active Meta ads: "
                f"{data.get('verified_active_meta_ads_pct', 0)}% · "
                f"avg {data.get('avg_seconds_per_company', 0)}s/company"
            )

    if leads:
        lines.append("")
        lines.append(_pick(language, "الليدز:", "Leads:"))
        for index, lead in enumerate(leads[:10], 1):
            company = str(lead.get("company_name") or "?").strip()
            email = str(lead.get("email") or "").strip()
            owner = str(lead.get("owner_name") or "").strip()
            phone = str(lead.get("phone") or "").strip()
            ident = f"#{lead.get('lead_id')} " if lead.get("lead_id") else ""
            details = [email] if email else []
            if owner:
                details.append(_pick(language, f"المالك: {owner}", f"owner: {owner}"))
            if phone:
                details.append(f"☎️ {phone}")
            lines.append(f"{index}. {ident}{company} — " + " · ".join(details))
        if len(leads) > 10:
            lines.append(
                _pick(
                    language,
                    f"... و{len(leads) - 10} غيرهم",
                    f"... and {len(leads) - 10} more",
                )
            )
    elif result_count == 0:
        lines.append("")
        lines.append(
            _pick(
                language,
                "مفيش ليدز جديدة اتحفظت في الجولة دي.",
                "No new leads were saved in this run.",
            )
        )

    if reasons:
        ordered = sorted(
            reasons.items(), key=lambda item: (-int(item[1] or 0), str(item[0]))
        )[:5]
        parts = [
            f"{_label(_REJECT_REASON_LABELS, str(key), language)} ({int(count or 0)})"
            for key, count in ordered
        ]
        separator = "، " if language == "ar" else ", "
        lines.append(
            _pick(language, "أسباب الاستبعاد: ", "Rejection reasons: ") + separator.join(parts)
        )
    return "\n".join(lines)


def format_lead_progress(
    lead: dict[str, Any], saved: int, target: int, language: str = "en"
) -> str:
    """One live text update sent as soon as a valid lead is saved."""
    item = lead if isinstance(lead, dict) else {}
    company = str(item.get("company_name") or "").strip() or _pick(
        language, "شركة غير معروفة", "Unknown company"
    )
    owner = str(item.get("owner_name") or "").strip()
    phone = str(item.get("phone") or "").strip()
    email = str(item.get("email") or "").strip()
    if language == "ar":
        header = f"✅ ليد جديد اتحفظ ({int(saved)}/{int(target)}): {company}"
        parts: list[str] = []
        if owner:
            parts.append(f"المالك: {owner}")
        if phone:
            parts.append(f"☎️ {phone}")
        if email:
            parts.append(f"✉️ {email}")
    else:
        if str(item.get("status") or "").lower() == config.LEAD_STATUS_DISCOVERED:
            header = f"✅ New company discovered ({int(saved)}/{int(target)}): {company}"
        else:
            header = f"✅ New lead saved ({int(saved)}/{int(target)}): {company}"
        parts = []
        if owner:
            parts.append(f"👤 Owner: {owner}")
        if phone:
            parts.append(f"☎️ {phone}")
        if email:
            parts.append(f"✉️ {email}")
    return header + ("\n" + " | ".join(parts) if parts else "")


def format_lead_report(summary: dict[str, Any], language: str = "en") -> str:
    """
    Render the found leads of a finished hunt as a clean, copyable text report.

    Includes company name, owner name, phone, and email. Returns ``""`` when the
    hunt saved no leads so callers can skip sending an empty report.
    """
    data = summary if isinstance(summary, dict) else {}
    leads = [lead for lead in (data.get("leads") or []) if isinstance(lead, dict)]
    if not leads:
        return ""

    lines = [
        _pick(
            language,
            f"📋 الليدز اللي اتلقت ({len(leads)}):",
            f"📋 Leads found ({len(leads)}):",
        ),
        "",
    ]
    for index, lead in enumerate(leads, 1):
        company = str(lead.get("company_name") or "").strip() or _pick(
            language, "شركة غير معروفة", "Unknown company"
        )
        owner = str(lead.get("owner_name") or "").strip()
        phone = str(lead.get("phone") or "").strip()
        email = str(lead.get("email") or "").strip()
        owner_text = f" — {_pick(language, 'المالك', 'Owner')}: {owner}" if owner else ""
        lines.append(f"{index}. {company}{owner_text}")
        details: list[str] = []
        if phone:
            details.append(f"{_pick(language, 'تليفون', 'Phone')}: {phone}")
        if email:
            details.append(f"{_pick(language, 'إيميل', 'Email')}: {email}")
        if details:
            lines.append("   " + " | ".join(details))
        lines.append("")
    return "\n".join(lines).rstrip()


def format_send_summary(result: dict[str, Any], language: str = "en") -> str:
    """Render the result of one Telegram-triggered sending job."""
    data = result if isinstance(result, dict) else {}
    status = str(data.get("status") or "ok")
    reason = str(data.get("reason") or "")
    sent = int(data.get("sent") or 0)
    cold = int(data.get("cold") or 0)
    warmup = int(data.get("warmup") or 0)
    detail = str(data.get("detail") or "").strip()
    waiting_lines = _format_waiting_accounts(data.get("waiting_accounts"), language)
    waiting_block = "\n\n" + "\n".join(waiting_lines) if waiting_lines else ""

    if status == "blocked" and reason == "outside_hours":
        return _pick(
            language,
            "⏰ دلوقتي برا ساعات العمل الأمريكية (الاتنين–الجمعة 8 الصبح–5 العصر، "
            "أو السبت–الأحد 9 الصبح–4 العصر في وضع نهاية الأسبوع الخفيف). "
            "مش هبعت إيميلات دلوقتي.",
            "⏰ It's outside US Eastern business hours and the weekend light "
            "window (Mon–Fri 8 AM–5 PM ET, Sat–Sun 9 AM–4 PM ET). I won't send "
            "emails right now to protect deliverability.",
        )
    if status == "error":
        problem = detail or reason or _pick(language, "خطأ غير معروف", "unknown error")
        return _pick(
            language,
            f"⚠️ دورة الإرسال ما قدرتش تشتغل: {problem}",
            f"⚠️ The sending cycle could not run: {problem}",
        )
    if data.get("stopped"):
        return _pick(
            language,
            f"🛑 دورة الإرسال اتوقفت بدري — اتبعت {sent} إيميل قبل الوقفة.",
            f"🛑 Sending stopped early — {sent} email(s) sent before stopping.",
        ) + waiting_block
    if sent <= 0:
        return _pick(
            language,
            "📭 مفيش إجراء إرسال متاح دلوقتي (مفيش ليدز جديدة، أو الحد اليومي خلص، "
            "أو الحسابات في فترة تهدئة).",
            "📭 No eligible send action right now (no new leads, daily limit "
            "reached, or accounts are cooling down).",
        ) + waiting_block
    return _pick(
        language,
        f"📨 دورة الإرسال خلصت: {sent} إيميل اتبعت ({cold} بارد، {warmup} تسخين).",
        f"📨 Sending cycle finished: {sent} email(s) sent ({cold} cold, {warmup} warm-up).",
    ) + waiting_block


def format_followup_summary(result: dict[str, Any], language: str = "en") -> str:
    """Render the result of one manual /followup (or voice) run."""
    data = result if isinstance(result, dict) else {}
    status = str(data.get("status") or "ok")
    reason = str(data.get("reason") or "")
    sent = int(data.get("sent") or 0)
    stages = scheduler._stage_counts(data.get("by_stage"))
    remaining = int(data.get("remaining_due") or 0)
    detail = str(data.get("detail") or "").strip()
    waiting_lines = _format_waiting_accounts(data.get("waiting_accounts"), language)
    waiting_block = "\n\n" + "\n".join(waiting_lines) if waiting_lines else ""

    if status == "blocked" and reason == "outside_hours":
        return _pick(
            language,
            "⏰ دلوقتي برا ساعات العمل الأمريكية (الاتنين–الجمعة 8 الصبح–5 العصر، "
            "أو السبت–الأحد 9 الصبح–4 العصر في وضع نهاية الأسبوع الخفيف). "
            "مش هبعت متابعات دلوقتي.",
            "⏰ It's outside US Eastern business hours and the weekend light "
            "window (Mon–Fri 8 AM–5 PM ET, Sat–Sun 9 AM–4 PM ET). I won't send "
            "follow-ups right now.",
        )
    if status == "error":
        problem = detail or reason or _pick(language, "خطأ غير معروف", "unknown error")
        return _pick(
            language,
            f"⚠️ دورة المتابعات ما قدرتش تشتغل: {problem}",
            f"⚠️ The follow-up run could not start: {problem}",
        )
    if status == "busy":
        return _pick(
            language,
            "⏳ فيه شغل تاني شغال دلوقتي. استنى لما يخلص وجرب /followup تاني.",
            "⏳ Another job is running right now. Wait for it to finish and try /followup again.",
        )
    if data.get("stopped"):
        return _pick(
            language,
            f"🛑 دورة المتابعات اتوقفت بدري — اتبعت {sent} متابعة قبل الوقفة "
            f"(مرحلة 1: {stages['stage_1']} · مرحلة 2: {stages['stage_2']} · مرحلة 3: {stages['stage_3']}).",
            f"🛑 Follow-up run stopped early — {sent} follow-up(s) sent before stopping "
            f"(Stage 1: {stages['stage_1']} · Stage 2: {stages['stage_2']} · Stage 3: {stages['stage_3']}).",
        ) + waiting_block
    if sent <= 0:
        return _pick(
            language,
            "📭 مفيش متابعات مستحقة دلوقتي (مفيش ليدز عدّت المدة المطلوبة، أو الحد اليومي خلص، "
            "أو الحسابات في فترة تهدئة).",
            "📭 No follow-ups are due right now (no lead has passed its stage delay, "
            "the daily limit is reached, or accounts are cooling down).",
        ) + waiting_block
    tail_ar = f"\nلسه فاضل {remaining} متابعة مستحقة لباقي اليوم." if remaining > 0 else ""
    tail_en = (
        f"\n{remaining} more follow-up(s) still due." if remaining > 0 else ""
    )
    return _pick(
        language,
        f"📨 دورة المتابعات خلصت: {sent} متابعة اتبعتت من نفس حساب Gmail وفي نفس الثريد.\n"
        f"مرحلة 1: {stages['stage_1']} · مرحلة 2: {stages['stage_2']} · مرحلة 3: {stages['stage_3']}"
        + tail_ar,
        f"📨 Follow-up run finished: {sent} follow-up(s) sent from the same Gmail "
        "account in the same thread.\n"
        f"Stage 1: {stages['stage_1']} · Stage 2: {stages['stage_2']} · Stage 3: {stages['stage_3']}"
        + tail_en,
    ) + waiting_block


def format_restore_result(summary: dict[str, Any], language: str = "en") -> str:
    """Render a successful /restore summary (counts from the restored DB)."""
    data = summary if isinstance(summary, dict) else {}
    leads = int(data.get("leads") or 0)
    replies = int(data.get("replies") or 0)
    followups = int(data.get("followups_sent") or 0)
    return _pick(
        language,
        "✅ قاعدة البيانات اترجعت بنجاح.\n"
        f"الليدز: {leads} · الردود: {replies} · المتابعات اللي اتبعتت: {followups}\n"
        "النسخة القديمة اتحفظت وهبعتهالك تحت كنسخة أمان.",
        "✅ Database restored successfully.\n"
        f"Leads: {leads} · Replies: {replies} · Follow-ups sent: {followups}\n"
        "The previous database was backed up and is attached below as a safety copy.",
    )


def job_busy_text(job_name: str, language: str = "en") -> str:
    label = _label(_JOB_LABELS, job_name, language)
    return _pick(
        language,
        f"⏳ فيه شغل شغال دلوقتي ({label}). استنى لما يخلص وهبعتلك النتيجة.",
        f"⏳ {label} is already running. I'll message you when it finishes.",
    )


# ---------------------------------------------------------------------------
# Voice -> text (Groq Whisper)
# ---------------------------------------------------------------------------


def transcribe_audio(
    audio: bytes,
    filename: str = "voice.ogg",
    mime_type: str = "audio/ogg",
    *,
    timeout: float | None = None,
    max_retries: int | None = None,
    http_post: Callable[..., Any] | None = None,
) -> str:
    """
    Transcribe an OGG/MP3 voice note to text with Groq ``whisper-large-v3``.

    Uses ``GROQ_API_KEY`` as the Bearer token (falling back to ``LLM_API_KEY``
    when empty), so the key must be a Groq key (``gsk_...``). The language is
    auto-detected by Whisper, so Arabic and English both work.
    """
    if not audio:
        raise VoiceError("The audio file is empty")
    if len(audio) > config.TELEGRAM_MAX_VOICE_BYTES:
        raise VoiceError("The voice note is too large to transcribe")
    api_key = config.groq_api_key()
    if not api_key:
        raise VoiceError(
            "GROQ_API_KEY is not configured; voice transcription needs a Groq "
            "API key (gsk_...)"
        )

    post = http_post or requests.post
    retries = (
        config.TELEGRAM_STT_MAX_RETRIES
        if max_retries is None
        else max(0, int(max_retries))
    )
    attempts = 1 + retries
    last_error = ""

    for attempt in range(1, attempts + 1):
        try:
            response = post(
                config.GROQ_TRANSCRIPTION_URL,
                headers={"Authorization": f"Bearer {api_key}"},
                files={
                    "file": (
                        filename or "voice.ogg",
                        audio,
                        mime_type or "audio/ogg",
                    )
                },
                data={
                    "model": config.TELEGRAM_STT_MODEL,
                    "response_format": "json",
                    "temperature": "0",
                },
                timeout=timeout or config.TELEGRAM_STT_TIMEOUT_SECONDS,
            )
        except requests.RequestException as exc:
            last_error = f"network error: {exc}"
            log.warning(
                "Voice transcription request failed (attempt %s/%s): %s",
                attempt,
                attempts,
                exc,
            )
        else:
            status = int(getattr(response, "status_code", 0) or 0)
            if status == 200:
                try:
                    payload = response.json()
                except ValueError as exc:
                    raise VoiceError("Voice transcription returned invalid JSON") from exc
                text = ""
                if isinstance(payload, dict):
                    text = str(payload.get("text") or "").strip()
                if not text:
                    raise VoiceError("Voice transcription returned an empty transcript")
                return text

            snippet = str(getattr(response, "text", "") or "")[:200]
            snippet = re.sub(r"\s+", " ", snippet).strip()
            last_error = f"HTTP {status}: {snippet}" if snippet else f"HTTP {status}"
            if status in {401, 403}:
                raise VoiceError(
                    "Groq rejected GROQ_API_KEY for voice transcription; it must "
                    "be a Groq API key (gsk_...)"
                )
            if status == 413:
                raise VoiceError("The voice note is too large to transcribe")
            if 400 <= status < 500 and status != 429:
                raise VoiceError(f"Voice transcription request was rejected ({last_error})")
            log.warning(
                "Voice transcription transient error (attempt %s/%s): %s",
                attempt,
                attempts,
                last_error,
            )
        if attempt < attempts:
            time.sleep(min(2 ** (attempt - 1), 4))

    raise VoiceError(
        f"Voice transcription failed after {attempts} attempt(s): {last_error}"
    )


# ---------------------------------------------------------------------------
# Text -> voice (edge-tts)
# ---------------------------------------------------------------------------


def voice_for_language(language: str) -> str:
    """Pick the configured edge-tts voice for a language code."""
    return config.TELEGRAM_ARABIC_VOICE if language == "ar" else config.TELEGRAM_ENGLISH_VOICE


# Known-good alternatives tried in order if the configured voice is refused by
# Microsoft's TTS endpoint (some voices occasionally close the connection).
_TTS_FALLBACK_VOICES: dict[str, tuple[str, ...]] = {
    "ar": ("ar-SA-HamedNeural", "ar-EG-SalmaNeural", "ar-AE-HamdanNeural", "ar-EG-ShakirNeural"),
    "en": ("en-US-BrianNeural", "en-US-JennyNeural", "en-US-AriaNeural"),
}


def voice_candidates(language: str) -> list[str]:
    """Ordered edge-tts voices: the configured voice first, then fallbacks."""
    family = "ar" if language == "ar" else "en"
    voices: list[str] = []
    primary = voice_for_language(language)
    if primary:
        voices.append(primary)
    for fallback in _TTS_FALLBACK_VOICES.get(family, ()):
        if fallback not in voices:
            voices.append(fallback)
    return voices


def clean_text_for_speech(text: str, max_chars: int | None = None) -> str:
    """Make a reply speakable: strip markdown, URLs, emojis; trim to max length."""
    raw = str(text or "")
    raw = re.sub(r"```.*?```", " ", raw, flags=re.DOTALL)
    raw = re.sub(r"!\[([^\]]*)\]\([^)]+\)", r"\1", raw)  # markdown images
    raw = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", raw)  # markdown links
    raw = re.sub(r"`+([^`]*)`+", r"\1", raw)  # inline code
    raw = re.sub(r"https?://\S+", " ", raw)
    raw = re.sub(r"www\.\S+", " ", raw)
    raw = re.sub(r"(?m)^\s{0,3}(?:[-*+•]|\d+[.)])\s+", "", raw)  # bullets / numbering
    raw = re.sub(r"^[ \t]*#{1,6}[ \t]*", "", raw, flags=re.MULTILINE)  # headings
    raw = re.sub(r"[*_~`#>|]+", " ", raw)
    raw = re.sub(r"[^\w\s.,!?;:()\-'\"/\u0600-\u06FF]", " ", raw)
    raw = re.sub(r"\s+", " ", raw).strip()

    limit = int(config.TELEGRAM_TTS_MAX_CHARS if max_chars is None else max_chars)
    if limit > 0 and len(raw) > limit:
        cut = raw[:limit]
        if " " in cut:
            cut = cut.rsplit(" ", 1)[0]
        raw = cut.rstrip(" ,;:-/") + "."
    return raw


async def _edge_tts_collect(text: str, voice: str) -> bytes:
    if edge_tts is None:
        raise VoiceError("edge-tts is not installed; run: pip install -r requirements.txt")
    communicate = edge_tts.Communicate(text, voice)
    chunks: list[bytes] = []
    async for chunk in communicate.stream():
        if isinstance(chunk, dict) and chunk.get("type") == "audio" and chunk.get("data"):
            chunks.append(chunk["data"])
    return b"".join(chunks)


def synthesize_voice(
    text: str,
    language: str = "en",
    *,
    timeout: float | None = None,
    max_chars: int | None = None,
) -> bytes:
    """Synthesize an MP3 voice note (bytes) with edge-tts; raises VoiceError.

    Tries the configured voice first, then known-good fallback voices for the
    same language, because Microsoft's free endpoint sometimes refuses a voice.
    """
    spoken = clean_text_for_speech(text, max_chars)
    if not spoken:
        raise VoiceError("Nothing to synthesize")
    if edge_tts is None:
        raise VoiceError("edge-tts is not installed; run: pip install -r requirements.txt")

    voices = voice_candidates(language)
    if not voices:
        raise VoiceError("No edge-tts voice configured")
    per_voice_timeout = float(timeout or config.TELEGRAM_TTS_TIMEOUT_SECONDS)

    async def runner(voice: str) -> bytes:
        return await _edge_tts_collect(spoken, voice)

    last_error: VoiceError | None = None
    saw_empty = False
    for index, voice in enumerate(voices):
        try:
            audio = asyncio.run(
                asyncio.wait_for(runner(voice), timeout=per_voice_timeout)
            )
        except VoiceError:
            raise
        except (asyncio.TimeoutError, TimeoutError) as exc:
            last_error = VoiceError("Text-to-speech timed out")
            last_error.__cause__ = exc
        except Exception as exc:
            last_error = VoiceError(f"Text-to-speech failed: {exc}")
        else:
            if audio:
                if index > 0:
                    log.warning(
                        "edge-tts voice %s failed; used fallback voice %s",
                        voices[0],
                        voice,
                    )
                return audio
            saw_empty = True
            last_error = None
        if index < len(voices) - 1:
            log.warning(
                "edge-tts voice %s failed (%s); trying fallback voice",
                voice,
                last_error or "no audio",
            )
    if last_error is not None:
        raise last_error
    if saw_empty:
        raise VoiceError("Text-to-speech returned no audio")
    raise VoiceError("Text-to-speech failed")


# ---------------------------------------------------------------------------
# Background jobs (one hunt/send at a time)
# ---------------------------------------------------------------------------


class JobManager:
    """Runs at most one background hunt/send job at a time."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._name = ""
        self._stop_event = threading.Event()

    def is_running(self) -> bool:
        with self._lock:
            return self._thread is not None and self._thread.is_alive()

    def current(self) -> str:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return self._name
            return ""

    def start(self, name: str, target: Callable[[threading.Event], None]) -> bool:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return False
            stop_event = threading.Event()
            self._stop_event = stop_event
            self._name = name

            def runner() -> None:
                try:
                    target(stop_event)
                except Exception:
                    log.exception("Background job %r crashed", name)
                finally:
                    with self._lock:
                        if self._thread is threading.current_thread():
                            self._thread = None
                            self._name = ""

            thread = threading.Thread(
                target=runner, name=f"jarvis-{name}", daemon=True
            )
            self._thread = thread
            thread.start()
            return True

    def join(self, timeout: float | None = None) -> None:
        with self._lock:
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout)

    def request_stop(self) -> None:
        self._stop_event.set()


def _compact_context(snapshot: dict[str, Any] | None) -> dict[str, Any]:
    """Small JSON-serializable status snapshot to give the router LLM context."""
    if not isinstance(snapshot, dict):
        return {}
    accounts = []
    raw_accounts = snapshot.get("accounts")
    if isinstance(raw_accounts, list):
        for raw in raw_accounts[:10]:
            if not isinstance(raw, dict):
                continue
            accounts.append(
                {
                    "email": raw.get("email"),
                    "sent_today": raw.get("sent_today"),
                    "warmups_today": raw.get("warmups_today"),
                    "cold_limit": raw.get("cold_limit"),
                    "mode": raw.get("mode"),
                    "health": raw.get("health"),
                    "bounces_count": raw.get("bounces_count"),
                    "spam_detected": raw.get("spam_detected"),
                }
            )
    return {
        "date": snapshot.get("date"),
        "cold_sent_today": snapshot.get("cold_sent_today"),
        "warmups_today": snapshot.get("warmups_today"),
        "new_leads": snapshot.get("new_leads"),
        "leads_added_today": snapshot.get("leads_added_today"),
        "callable_leads": snapshot.get("callable_leads"),
        "leads_total": snapshot.get("leads_total"),
        "leads_by_status": snapshot.get("leads_by_status"),
        "accounts": accounts,
    }


def _build_hunter(
    queries: list[str],
    limit: int,
    location: str,
    *,
    stop_event: threading.Event | None = None,
    progress_callback: Callable[[dict[str, Any], int, int], None] | None = None,
) -> Any:
    """Default factory: create the Phase 2 LeadHunter (imported lazily)."""
    from scraper import LeadHunter  # local import keeps bot startup light

    max_candidates = min(
        max(int(config.SCRAPER_MAX_CANDIDATES), int(limit) * 6),
        max(int(config.TELEGRAM_HUNT_MAX_CANDIDATES), int(limit)),
    )
    kwargs: dict[str, Any] = {
        "queries": queries,
        "limit": limit,
        "location": location,
        "max_candidates": max_candidates,
    }
    if stop_event is not None:
        kwargs["stop_event"] = stop_event
    if progress_callback is not None:
        kwargs["progress_callback"] = progress_callback
    return LeadHunter(**kwargs)


def _error_detail(exc: BaseException) -> str:
    text = str(exc).strip()
    return text[:300] if text else type(exc).__name__


# ---------------------------------------------------------------------------
# Telegram bot
# ---------------------------------------------------------------------------


def _callable_accepts_keyword(func: Callable[..., Any], name: str) -> bool:
    """True when ``func`` accepts a keyword argument called ``name``."""
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):
        return True
    if name in params:
        return True
    return any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


def _is_loopback_host(host: str) -> bool:
    value = str(host or "").strip().strip("[]").lower()
    if value == "localhost":
        return True
    try:
        return bool(ipaddress.ip_address(value).is_loopback)
    except ValueError:
        return False


class HealthServer:
    """
    Lightweight Flask keep-alive + health HTTP server (daemon thread).

    * ``GET /`` (and ``HEAD /``) always answers ``200`` with the plain-text
      liveness message ``Jarvis is alive``. It exposes no internal state, so it
      is safe to make public for Render's health check or an external uptime
      monitor (e.g. UptimeRobot pinging every 10 minutes to prevent free-tier
      sleep).
    * Every other path (``/health``, ...) returns the detailed readiness text
      from ``status_provider``: ``200`` while the Auto-Pilot thread, heartbeat
      and SQLite are healthy, ``503`` when degraded. It requires
      ``HEALTH_AUTH_TOKEN`` (``Authorization: Bearer <token>`` or
      ``X-Health-Token``) when one is configured, or when bound publicly on
      Render (liveness stays open, details stay private).
    * Binds ``HEALTH_HOST`` / ``$PORT``. On Render the host defaults to
      ``0.0.0.0`` and the port comes from Render's dynamic ``PORT`` env var;
      locally it defaults to loopback ``127.0.0.1:8080``.
    * Outside Render, binding a non-loopback address without
      ``HEALTH_AUTH_TOKEN`` is still refused (fail-closed). Binding failures
      are logged, never fatal. Responses never include exception class names,
      SQL, secrets or DB paths.
    """

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        status_provider: Callable[[], tuple[int, str]] | None = None,
        auth_token: str | None = None,
    ) -> None:
        self.host = config.HEALTH_HOST if host is None else str(host)
        self.port = int(config.HEALTH_PORT if port is None else port)
        self.status_provider = status_provider
        raw_token = (
            getattr(config, "HEALTH_AUTH_TOKEN", "")
            if auth_token is None
            else auth_token
        )
        self.auth_token = str(raw_token or "").strip()
        self._server: Any = None
        self._thread: threading.Thread | None = None

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> bool:
        if self.running:
            return True
        loopback = _is_loopback_host(self.host)
        on_render = bool(getattr(config, "ON_RENDER", False))
        if not loopback and not self.auth_token and not on_render:
            log.warning(
                "Refusing to bind health server on non-loopback %s without "
                "HEALTH_AUTH_TOKEN",
                self.host,
            )
            return False

        try:
            from flask import Flask, Response, request
            from werkzeug.serving import WSGIRequestHandler, make_server
        except ImportError as exc:  # pragma: no cover - requirements include Flask
            log.error(
                "Flask is not installed; health/keep-alive server cannot start: %s",
                exc,
            )
            return False

        expected_token = self.auth_token
        # Loopback without a token keeps the historical open detailed status;
        # on a public bind (Render) detailed status requires the token.
        detailed_public = loopback and not expected_token
        status_provider = self.status_provider

        class _QuietRequestHandler(WSGIRequestHandler):
            def log(self, type: str, message: str, *args: Any) -> None:  # noqa: A002
                return

        app = Flask("jarvis_health")
        app.logger.disabled = True
        logging.getLogger("werkzeug").setLevel(logging.ERROR)

        def evaluate() -> tuple[int, str]:
            if callable(status_provider):
                try:
                    code, text = status_provider()
                    return int(code), str(text or "")
                except Exception:  # noqa: BLE001
                    # Never disclose exception classes, SQL, paths or secrets.
                    return 503, "DEGRADED: health check failed"
            return 200, "OK: Jarvis Auto-Pilot is running"

        def plain(code: int, text: str) -> Any:
            body = text if text.endswith("\n") else text + "\n"
            response = Response(body, status=code, mimetype="text/plain")
            response.headers["Content-Type"] = "text/plain; charset=utf-8"
            response.headers["Cache-Control"] = "no-store"
            return response

        def authorized() -> bool:
            if not expected_token:
                return detailed_public
            supplied = str(request.headers.get("X-Health-Token") or "").strip()
            authorization = str(request.headers.get("Authorization") or "").strip()
            if authorization.lower().startswith("bearer "):
                supplied = authorization[7:].strip()
            return bool(supplied) and hmac.compare_digest(supplied, expected_token)

        @app.route("/", methods=["GET", "HEAD"])
        def _liveness() -> Any:
            return plain(200, "Jarvis is alive")

        @app.route("/<path:any_path>", methods=["GET", "HEAD"])
        def _detailed(any_path: str) -> Any:
            if not authorized():
                return plain(401, "Unauthorized")
            code, text = evaluate()
            return plain(code, text)

        try:
            server = make_server(
                self.host,
                self.port,
                app,
                threaded=True,
                request_handler=_QuietRequestHandler,
            )
        except (OSError, SystemExit) as exc:
            log.warning(
                "Health server could not bind %s:%s: %s", self.host, self.port, exc
            )
            return False

        thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.5},
            name="jarvis-health",
            daemon=True,
        )
        thread.start()
        self._server = server
        self._thread = thread
        log.info(
            "Health/keep-alive server (Flask) listening on http://%s:%s/ "
            "(root liveness; detailed status on /health)",
            self.host,
            self.port,
        )
        return True

    def stop(self) -> None:
        server, self._server = self._server, None
        thread, self._thread = self._thread, None
        if server is not None:
            try:
                server.shutdown()
            except Exception:
                pass
            try:
                server.server_close()
            except Exception:
                pass
        if thread is not None and thread.is_alive():
            try:
                thread.join(timeout=2.0)
            except Exception:
                pass


class JarvisBot:
    """Telegram glue: owner-only security, voice I/O, routing and jobs."""

    def __init__(
        self,
        bot_token: str | None = None,
        allowed_user_id: int | None = None,
        *,
        bot: Any = None,
        router: Callable[..., dict[str, Any]] | None = None,
        transcriber: Callable[..., str] | None = None,
        synthesizer: Callable[[str, str], bytes] | None = None,
        hunter_factory: Callable[..., Any] | None = None,
        sender_factory: Callable[[], Any] | None = None,
        status_provider: Callable[[], dict[str, Any]] | None = None,
        call_list_provider: Callable[..., list[dict[str, Any]]] | None = None,
        jobs: JobManager | None = None,
        history_provider: Callable[..., list[dict[str, Any]]] | None = None,
        history_recorder: Callable[..., Any] | None = None,
        auto_pilot: Any = None,
        backup_provider: Callable[[], Any] | None = None,
        autopilot_enabled: bool | None = None,
    ) -> None:
        resolved_owner = (
            config.ALLOWED_TELEGRAM_USER_ID
            if allowed_user_id is None
            else allowed_user_id
        )
        try:
            self.allowed_user_id = int(resolved_owner)
        except (TypeError, ValueError):
            self.allowed_user_id = 0
        if self.allowed_user_id <= 0:
            raise ValueError("allowed_user_id must be a positive numeric Telegram user ID")

        if bot is None:
            if telebot is None:
                raise RuntimeError(
                    "pyTelegramBotAPI is not installed; run: pip install -r requirements.txt"
                )
            if not bot_token:
                raise ValueError("bot_token is required")
            self.bot = telebot.TeleBot(bot_token, threaded=True, num_threads=4)
        else:
            self.bot = bot

        self.router = router or brain.route_telegram_message
        self._router_accepts_history = _callable_accepts_keyword(self.router, "history")
        self.transcriber = transcriber or transcribe_audio
        self.synthesizer = synthesizer or synthesize_voice
        self.hunter_factory = hunter_factory or _build_hunter
        self._hunter_accepts_stop = _callable_accepts_keyword(
            self.hunter_factory, "stop_event"
        )
        self._hunter_accepts_progress = _callable_accepts_keyword(
            self.hunter_factory, "progress_callback"
        )
        self.sender_factory = sender_factory or scheduler._default_sender_factory
        self.status_provider = status_provider or db.get_today_stats
        self.call_list_provider = call_list_provider or db.get_callable_leads
        self.jobs = jobs or JobManager()
        self.history_provider = history_provider or (
            lambda limit=None: db.get_recent_chat_messages(
                limit or config.TELEGRAM_HISTORY_LIMIT
            )
        )
        self.history_recorder = history_recorder or (
            lambda role, content, language="": db.add_chat_message(
                role, content, language
            )
        )

        self._state_lock = threading.Lock()
        self._language = "en"
        self._stopping = False
        # Phase 4: 24/7 Auto-Pilot (scheduler.py), DB backup + health endpoint.
        self.auto_pilot = auto_pilot
        if autopilot_enabled is None:
            try:
                db.init_db()
                resolved_autopilot = db.get_autopilot_enabled(bool(config.AUTO_PILOT))
            except Exception:
                resolved_autopilot = bool(config.AUTO_PILOT)
        else:
            resolved_autopilot = bool(autopilot_enabled)
        self._autopilot_enabled = resolved_autopilot
        self._autopilot_thread: threading.Thread | None = None
        self._autopilot_stop: threading.Event | None = None
        self.backup_provider = backup_provider or db.backup_database_bytes
        # /restore: chat_id -> monotonic deadline/timestamp of a pending upload.
        self._restore_pending: dict[Any, float] = {}
        self._restore_lock = threading.Lock()
        self._health_server: HealthServer | None = None
        self._register_handlers()

    # -- setup / lifecycle --------------------------------------------------

    def _register_handlers(self) -> None:
        @self.bot.message_handler(content_types=["voice", "audio"])
        def _on_voice(message: Any) -> None:
            self.on_voice(message)

        @self.bot.message_handler(content_types=["text"])
        def _on_text(message: Any) -> None:
            self.on_text(message)

        @self.bot.message_handler(content_types=["document"])
        def _on_document(message: Any) -> None:
            self.on_document(message)

        @self.bot.message_handler(
            content_types=[
                "photo", "sticker", "video", "video_note",
                "location", "contact", "animation",
            ]
        )
        def _on_other(message: Any) -> None:
            self.on_other(message)

    def run(self) -> None:
        """Start resilient long-polling until interrupted or stopped."""
        try:
            self.bot.delete_webhook(drop_pending_updates=False)
        except Exception as exc:
            log.warning("Could not clear webhook before polling: %s", exc)

        log.info("Telegram long-polling started (owner-only access).")
        while not self._stopping:
            try:
                self.bot.infinity_polling(
                    timeout=config.TELEGRAM_POLL_TIMEOUT_SECONDS,
                    long_polling_timeout=config.TELEGRAM_POLL_TIMEOUT_SECONDS,
                    logger_level=logging.WARNING,
                    allowed_updates=list(config.TELEGRAM_ALLOWED_UPDATES),
                )
            except KeyboardInterrupt:
                raise
            except Exception:
                log.exception("Telegram polling stopped unexpectedly; restarting in 5s")
                time.sleep(5)
                continue
            if self._stopping:
                break
            log.warning("Telegram polling returned unexpectedly; restarting in 2s")
            time.sleep(2)

    def _dispatch_pending_updates(self, *, max_polls: int = 5) -> int:
        """Fetch and process pending Telegram updates once (short poll only).

        Uses ``getUpdates`` with ``long_polling_timeout=1`` (pyTelegramBotAPI
        treats 0 as "use default"), so each request waits at most ~1 second on
        the Bot API side.  Processed updates are acknowledged by the next
        ``getUpdates`` call with ``offset = highest update_id + 1``, so the
        same commands are never replayed on the next scheduled run.  Fail-soft:
        Telegram/network errors are logged and treated as "no pending updates".
        """
        try:
            self.bot.delete_webhook(drop_pending_updates=False)
        except Exception as exc:
            log.warning("Could not clear webhook before one-shot getUpdates: %s", exc)
        processed = 0
        offset: int | None = None
        for _ in range(max(1, int(max_polls))):
            try:
                updates = self.bot.get_updates(
                    offset=offset,
                    limit=100,
                    timeout=15,
                    allowed_updates=list(config.TELEGRAM_ALLOWED_UPDATES),
                    long_polling_timeout=1,
                )
            except Exception:
                log.exception("Telegram getUpdates failed in one-shot mode")
                break
            if not updates:
                # Empty page: also confirms the previous batch (offset ack).
                return processed
            updates = list(updates)
            ids: list[int] = []
            for update in updates:
                try:
                    ids.append(int(getattr(update, "update_id")))
                except (TypeError, ValueError):
                    continue
            processed += len(updates)
            try:
                self.bot.process_new_updates(updates)
            except Exception:
                log.exception("Telegram update processing failed in one-shot mode")
            if not ids:
                break
            offset = max(ids) + 1
        if offset is not None:
            # Acknowledge the last processed batch (best effort).
            try:
                self.bot.get_updates(
                    offset=offset,
                    limit=1,
                    timeout=15,
                    allowed_updates=list(config.TELEGRAM_ALLOWED_UPDATES),
                    long_polling_timeout=1,
                )
            except Exception:
                log.warning("Could not acknowledge processed Telegram updates")
        return processed

    def run_once(self, max_seconds: float | None = None) -> dict[str, Any]:
        """One-shot / batch run for cron and GitHub Actions.

        ``--once`` or ``RUN_ONCE=true`` calls this instead of the infinite
        polling loop:

        1. Fetch and process pending Telegram updates once (commands, text,
           voice notes) and acknowledge them.
        2. Wait (bounded by the same time budget) for any command job they
           started, e.g. ``/hunt`` or ``/send``, so SQLite work is not
           overlapped with the Auto-Pilot batch.
        3. Run one bounded Auto-Pilot batch (IMAP replies, due follow-ups, a
           small hunt when due, due outreach emails) inside the remaining
           budget.

        Fail-soft: every step is logged and summarised; callers exit 0.
        """
        budget = (
            config.RUN_ONCE_MAX_SECONDS if max_seconds is None else float(max_seconds)
        )
        started = time.monotonic()
        deadline = started + max(1.0, budget)
        summary: dict[str, Any] = {
            "telegram_updates": 0,
            "jobs_waited": False,
            "autopilot": {},
            "elapsed_seconds": 0.0,
        }

        # (a) One getUpdates pass: pending Telegram messages and commands.
        try:
            summary["telegram_updates"] = self._dispatch_pending_updates()
        except Exception:
            log.exception("One-shot Telegram update step failed")

        # Let command jobs (hunt/send/followup) finish before the Auto-Pilot
        # batch, sharing the same overall time budget.
        remaining = deadline - time.monotonic()
        if self.jobs.is_running() and remaining > 0:
            running = self.jobs.current()
            log.info(
                "One-shot: waiting up to %.0fs for Telegram job %r",
                remaining,
                running,
            )
            summary["jobs_waited"] = True
            self.jobs.join(timeout=remaining)
            if self.jobs.is_running():
                log.warning(
                    "One-shot: time budget reached; stopping Telegram job %r", running
                )
                self.jobs.request_stop()
                self.jobs.join(timeout=5.0)

        # (b) One full Auto-Pilot batch: IMAP replies, follow-ups, hunt if due,
        #     and due outreach emails inside the remaining safe window.
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            log.warning("One-shot: time budget exhausted before the Auto-Pilot batch")
            summary["elapsed_seconds"] = round(time.monotonic() - started, 2)
            return summary
        ap = self.auto_pilot
        if ap is None:
            ap = scheduler.AutoPilot(
                enabled=self._autopilot_enabled,
                hunter_factory=self.hunter_factory,
                sender_factory=self.sender_factory,
                status_provider=self.status_provider,
                notify=self._notify_owner_text,
                backup=self._run_auto_backup,
                language_provider=self._get_language,
            )
            self.auto_pilot = ap
        else:
            try:
                self._autopilot_enabled = bool(
                    getattr(ap, "enabled", self._autopilot_enabled)
                )
            except Exception:
                pass
        if not self._autopilot_enabled:
            log.info("One-shot: Auto-Pilot is disabled; skipping the batch")
            summary["autopilot"] = {
                "enabled": False,
                "actions": [],
                "skipped": "disabled",
            }
        else:
            try:
                summary["autopilot"] = ap.run_once(max_seconds=remaining)
            except Exception:
                log.exception("One-shot Auto-Pilot batch failed")
                summary["autopilot"] = {"enabled": True, "actions": [], "error": True}
        summary["elapsed_seconds"] = round(time.monotonic() - started, 2)
        return summary

    def stop(self) -> None:
        self._stopping = True
        self.jobs.request_stop()
        ap = self.auto_pilot
        if ap is not None:
            try:
                stopper = getattr(ap, "request_stop_tick", None)
                if callable(stopper):
                    stopper()
            except Exception:
                pass
        stop_event = self._autopilot_stop
        if stop_event is not None:
            stop_event.set()
        thread = self._autopilot_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)
        self._autopilot_thread = None
        self._autopilot_stop = None
        health, self._health_server = self._health_server, None
        if health is not None:
            health.stop()
        try:
            self.bot.stop_polling()
        except Exception:
            pass

    # -- 24/7 Auto-Pilot lifecycle -----------------------------------------

    def autopilot_status(self) -> bool:
        """Whether the Auto-Pilot is currently enabled."""
        return bool(self._autopilot_enabled)

    def health_status(self) -> tuple[int, str]:
        """Readiness/liveness snapshot served by HealthServer.

        Returns 503 when shutting down, when SQLite is unavailable, when the
        Auto-Pilot worker thread is dead, or when its heartbeat is stale.
        """
        if self._stopping:
            return 503, "STOPPING: Jarvis is shutting down"
        try:
            with db.get_connection() as conn:
                conn.execute("SELECT 1").fetchone()
        except Exception:
            # Minimal status only: never disclose exception classes/SQL/secrets.
            return 503, "DEGRADED: database unavailable"

        ap = self.auto_pilot
        thread = self._autopilot_thread
        if thread is not None and not thread.is_alive():
            return 503, "DEGRADED: Auto-Pilot worker thread is dead"
        enabled = bool(getattr(ap, "enabled", self._autopilot_enabled))
        if enabled:
            max_age = max(30, int(getattr(config, "HEALTH_MAX_HEARTBEAT_AGE", 180)))
            raw = None
            try:
                raw = db.get_setting("heartbeat:autopilot")
            except Exception:
                raw = None
            if raw:
                try:
                    age = time.time() - float(raw)
                except (TypeError, ValueError):
                    age = None
                if age is not None and age > max_age:
                    return 503, (
                        f"DEGRADED: Auto-Pilot heartbeat stale ({int(age)}s > {max_age}s)"
                    )
            elif thread is not None:
                # Thread just started and has not completed its first tick yet.
                pass
        state = "enabled" if enabled else "disabled"
        return 200, f"OK: Jarvis Auto-Pilot is running (autopilot={state})"

    def _set_autopilot_enabled(self, enabled: bool) -> bool:
        self._autopilot_enabled = bool(enabled)
        ap = self.auto_pilot
        if ap is not None:
            setter = getattr(ap, "set_enabled", None)
            try:
                if callable(setter):
                    setter(self._autopilot_enabled)
                else:
                    ap.enabled = self._autopilot_enabled
                    db.set_autopilot_enabled(self._autopilot_enabled)
            except Exception:
                log.exception("Could not toggle Auto-Pilot runtime state")
        else:
            try:
                db.set_autopilot_enabled(self._autopilot_enabled)
            except Exception:
                log.exception("Could not persist Auto-Pilot state")
        log.info("Auto-Pilot %s by owner", "enabled" if self._autopilot_enabled else "disabled")
        return self._autopilot_enabled

    def start_autopilot(self) -> bool:
        """Start the background Auto-Pilot thread (idempotent)."""
        thread = self._autopilot_thread
        if thread is not None and thread.is_alive():
            return True
        if self.auto_pilot is None:
            self.auto_pilot = scheduler.AutoPilot(
                enabled=self._autopilot_enabled,
                hunter_factory=self.hunter_factory,
                sender_factory=self.sender_factory,
                status_provider=self.status_provider,
                notify=self._notify_owner_text,
                backup=self._run_auto_backup,
                language_provider=self._get_language,
            )
        else:
            # An injected AutoPilot keeps whatever enabled state it was given,
            # unless the owner already toggled it from Telegram.
            try:
                self._autopilot_enabled = bool(
                    getattr(self.auto_pilot, "enabled", self._autopilot_enabled)
                )
            except Exception:
                pass
        stop = threading.Event()
        ap = self.auto_pilot
        self._autopilot_stop = stop

        def runner() -> None:
            try:
                ap.run(stop)
            except Exception:
                log.exception("Auto-Pilot thread crashed")

        self._autopilot_thread = threading.Thread(
            target=runner, name="jarvis-autopilot", daemon=True
        )
        self._autopilot_thread.start()
        log.info("Auto-Pilot background thread started (enabled=%s)", self._autopilot_enabled)
        return True

    def _notify_owner_text(self, text: str) -> bool:
        """Send a proactive text-only Telegram message to the owner chat."""
        content = str(text or "").strip()
        if not content:
            return False
        try:
            self._send_text(self.allowed_user_id, content)
        except Exception:
            log.exception("Could not send owner notification")
            return False
        self._record_chat("assistant", content, self._get_language())
        return True

    def _send_document(self, chat_id: Any, filename: str, data: bytes, caption: str = "") -> None:
        buffer = io.BytesIO(bytes(data))
        buffer.name = str(filename or "jarvis_leads.db")
        try:
            if caption:
                self.bot.send_document(chat_id, buffer, caption=caption)
            else:
                self.bot.send_document(chat_id, buffer)
        finally:
            buffer.close()

    def _send_backup_document(self, chat_id: Any, language: str) -> bool:
        """Snapshot the SQLite DB and send it as a Telegram document."""
        try:
            data = self.backup_provider()
        except Exception:
            log.exception("Could not create database backup snapshot")
            return False
        if not isinstance(data, (bytes, bytearray, memoryview)) or not bytes(data):
            log.warning("Database backup snapshot was empty or invalid")
            return False
        caption = _pick(
            language,
            "🗄️ نسخة احتياطية من قاعدة بيانات جارفس (jarvis_leads.db)",
            "🗄️ Jarvis database backup (jarvis_leads.db)",
        )
        try:
            self._send_document(chat_id, "jarvis_leads.db", bytes(data), caption)
        except Exception:
            log.exception("Could not send database backup document")
            return False
        self._record_chat("assistant", caption, language)
        log.info("Database backup sent (%s bytes)", len(data))
        return True

    def _run_auto_backup(self) -> bool:
        """AutoPilot daily backup callback: send jarvis_leads.db to the owner."""
        return self._send_backup_document(self.allowed_user_id, self._get_language())

    # -- /restore: validated cloud DB recovery ------------------------------

    def _mark_restore_pending(self, chat_id: Any) -> None:
        with self._restore_lock:
            self._restore_pending[chat_id] = time.monotonic()

    def _clear_restore_pending(self, chat_id: Any) -> None:
        with self._restore_lock:
            self._restore_pending.pop(chat_id, None)

    def _restore_pending_active(self, chat_id: Any) -> bool:
        with self._restore_lock:
            started = self._restore_pending.get(chat_id)
            if started is None:
                return False
            ttl = max(10, int(config.RESTORE_PENDING_SECONDS))
            if time.monotonic() - started > ttl:
                self._restore_pending.pop(chat_id, None)
                return False
            return True

    def _handle_restore_command(self, chat_id: Any, language: str) -> None:
        self._mark_restore_pending(chat_id)
        minutes = max(1, int(config.RESTORE_PENDING_SECONDS) // 60)
        self._safe_deliver(
            chat_id,
            _pick(
                language,
                f"🗄️ تمام، جاهز لاستعادة قاعدة البيانات.\n"
                f"ابعتلي ملف النسخة الاحتياطية (.db) هنا خلال {minutes} دقيقة.\n"
                "هتأكد من سلامة الملف بـ SQLite integrity_check، آخد نسخة أمان من "
                "الداتابيز الحالية الأول، وبعدين أرجّع النسخة الجديدة وأبعتلك النسخة القديمة كنسخة أمان.",
                f"🗄️ Ready to restore the database.\n"
                f"Upload the backup file (.db) here within {minutes} minutes.\n"
                "I'll validate it with SQLite integrity_check, snapshot the current "
                "database first, then restore the backup and send you the previous "
                "database as a safety copy.",
            ),
            language,
            text_only=True,
        )

    def on_document(self, message: Any) -> None:
        """Handle a .db backup upload for /restore (caption or pending command)."""
        if not self._is_allowed(message):
            return
        chat_id = getattr(getattr(message, "chat", None), "id", None)
        if chat_id is None:
            return
        document = getattr(message, "document", None)
        if document is None:
            return
        language = self._message_language_hint(message)
        caption = str(getattr(message, "caption", None) or "").strip()
        caption_restore = bool(
            re.match(r"^/restore(?:@\w+)?(?:\s|$)", caption, re.IGNORECASE)
        )
        pending = self._restore_pending_active(chat_id)
        if not (caption_restore or pending):
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    "📥 وصلني الملف. لو ده ملف نسخة احتياطية لقاعدة البيانات، ابعت /restore "
                    "الأول وبعدها ابعت ملف .db، أو حط /restore في وصف الملف.",
                    "📥 Got the file. To restore a database backup, send /restore first and "
                    "then upload the .db file, or put /restore in the file caption.",
                ),
                language,
                text_only=True,
            )
            return
        self._clear_restore_pending(chat_id)
        if caption_restore:
            self._record_chat("user", caption, language)

        filename = str(getattr(document, "file_name", "") or "").strip() or "backup.db"
        if not filename.lower().endswith((".db", ".sqlite", ".sqlite3")):
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    f"⚠️ الملف «{filename}» مش ملف قاعدة بيانات (.db). ابعت ملف .db لو سمحت.",
                    f"⚠️ \"{filename}\" is not a database file (.db). Please upload a .db file.",
                ),
                language,
                text_only=True,
            )
            return

        max_bytes = max(1024, int(config.RESTORE_MAX_BYTES))
        try:
            declared_size = int(getattr(document, "file_size", 0) or 0)
        except (TypeError, ValueError):
            declared_size = 0
        if declared_size > max_bytes:
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    "⚠️ الملف أكبر من الحد المسموح لاستعادة قاعدة البيانات.",
                    "⚠️ That file is larger than the allowed restore size.",
                ),
                language,
                text_only=True,
            )
            return

        self._send_chat_action(chat_id, "typing")
        file_id = str(getattr(document, "file_id", "") or "").strip()
        if not file_id:
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    "⚠️ تليجرام مبعتش معرّف الملف.",
                    "⚠️ Telegram did not provide a file id.",
                ),
                language,
                text_only=True,
            )
            return
        try:
            file_info = self.bot.get_file(file_id)
            file_path = str(getattr(file_info, "file_path", "") or "").strip()
            if not file_path:
                raise RuntimeError("Telegram did not return a file path")
            data = self.bot.download_file(file_path)
        except Exception as exc:
            log.exception("Could not download restore upload")
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    f"⚠️ ما قدرتش أنزّل الملف من تليجرام: {_error_detail(exc)}",
                    f"⚠️ I couldn't download the file from Telegram: {_error_detail(exc)}",
                ),
                language,
                text_only=True,
            )
            return
        if not isinstance(data, (bytes, bytearray, memoryview)) or not bytes(data):
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    "⚠️ الملف اللي وصل فاضي.",
                    "⚠️ The uploaded file is empty.",
                ),
                language,
                text_only=True,
            )
            return
        if len(data) > max_bytes:
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    "⚠️ الملف أكبر من الحد المسموح لاستعادة قاعدة البيانات.",
                    "⚠️ That file is larger than the allowed restore size.",
                ),
                language,
                text_only=True,
            )
            return

        was_autopilot_enabled = self.autopilot_status()
        if self.jobs.is_running():
            self.jobs.request_stop()
            self.jobs.join(timeout=10.0)
            if self.jobs.is_running():
                self._safe_deliver(
                    chat_id,
                    _pick(
                        language,
                        "⚠️ فيه شغلانة لسه شغالة ومقدرتش أستناها تخلص، فمفيش استعادة حصلت. جرّب تاني بعد شوية.",
                        "⚠️ A background job is still running and did not stop in time, so nothing was restored. Try again shortly.",
                    ),
                    language,
                    text_only=True,
                )
                return
        ap = self.auto_pilot
        maintenance_ctx = (
            ap.maintenance()
            if ap is not None and callable(getattr(ap, "maintenance", None))
            else contextlib.nullcontext()
        )
        try:
            with maintenance_ctx:
                summary = db.restore_database_bytes(bytes(data), keep_backup=True)
        except ValueError as exc:
            log.warning("Restore rejected invalid upload %s: %s", filename, exc)
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    f"❌ النسخة دي مش صالحة، وقاعدة البيانات الحالية ما اتغيرتش: {exc}",
                    f"❌ That backup is not valid, and the current database was NOT changed: {exc}",
                ),
                language,
                text_only=True,
            )
            return
        except Exception as exc:
            log.exception("Database restore failed")
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    f"❌ الاستعادة فشلت ومفيش حاجة اتغيرت: {_error_detail(exc)}",
                    f"❌ Restore failed and nothing was changed: {_error_detail(exc)}",
                ),
                language,
                text_only=True,
            )
            return
        finally:
            if self.auto_pilot is not None:
                try:
                    self._set_autopilot_enabled(was_autopilot_enabled)
                except Exception:
                    log.exception("Could not restore Auto-Pilot state after restore attempt")

        summary_data = summary if isinstance(summary, dict) else {}
        self._safe_deliver(
            chat_id, format_restore_result(summary_data, language), language, text_only=True
        )
        backup_bytes = summary_data.get("backup_bytes") or b""
        if isinstance(backup_bytes, (bytes, bytearray, memoryview)) and bytes(backup_bytes):
            try:
                self._send_document(
                    chat_id,
                    "jarvis_leads_pre_restore.db",
                    bytes(backup_bytes),
                    _pick(
                        language,
                        "🗄️ النسخة القديمة من قاعدة البيانات (قبل الاستعادة)",
                        "🗄️ Previous database (before restore)",
                    ),
                )
            except Exception:
                log.exception("Could not send pre-restore backup document")

    def _handle_backup(self, chat_id: Any, language: str) -> None:
        sent = self._send_backup_document(chat_id, language)
        if sent:
            try:
                db.mark_autopilot_daily(
                    config.eastern_now().date(), backup_sent_at=db._now_iso()
                )
            except Exception:
                log.exception("Could not persist manual backup marker")
            return
        self._safe_deliver(
            chat_id,
            _pick(
                language,
                "⚠️ ما قدرتش أجهز نسخة احتياطية من قاعدة البيانات دلوقتي. جرّب /backup تاني.",
                "⚠️ I couldn't create and send a database backup right now. Please try /backup again.",
            ),
            language,
            text_only=True,
        )

    def _handle_autopilot(self, chat_id: Any, rest: str, language: str) -> None:
        arg = str(rest or "").strip().lower()
        if arg in {"on", "enable", "enabled", "start", "true", "1", "تشغيل", "شغل", "فعل"}:
            self._set_autopilot_enabled(True)
            message = _pick(
                language,
                "🤖 الطيار الآلي اتشغّل ✅\n"
                "شغال 24/7: صيد ليدز أوتوماتيك بره ساعات العمل لما الجديد أقل من 20، "
                "المتابعات المستحقة (مرحلة 1/2/3 بعد 3/4/5 أيام عمل) دايمًا قبل الإيميلات "
                "الجديدة من 8 ص إلى 5 م بتوقيت الساحل الشرقي (الاتنين–الجمعة)، "
                "ووضع نهاية الأسبوع الخفيف السبت–الأحد 9 ص–4 م بحدود مخفضة (~35%) "
                "وتسخين عادي، فحص الردود كل ~12 دقيقة، وملخص يومي + نسخة احتياطية 5:15 م بتوقيت الساحل الشرقي.",
                "🤖 Auto-Pilot is ON ✅\n"
                "Running 24/7: off-hours hunting when fewer than 20 new leads wait, "
                "3-stage follow-ups (3/4/5 business days) ALWAYS before cold emails "
                "Mon–Fri 8 AM–5 PM US Eastern, plus Weekend Light Mode Sat–Sun "
                "9 AM–4 PM ET with ~35% reduced limits and normal warm-up, IMAP "
                "reply checks every ~12 minutes, and a 5:15 PM ET daily digest + DB backup.",
            )
            self._safe_deliver(chat_id, message, language, text_only=True)
            return
        if arg in {"off", "disable", "disabled", "stop", "false", "0", "ايقاف", "إيقاف", "وقف", "اقف"}:
            self._set_autopilot_enabled(False)
            message = _pick(
                language,
                "⏸️ الطيار الآلي اتوقف. مفيش صيد أو إرسال أوتوماتيك هيحصل لحد ما ترجعه بـ /autopilot on.",
                "⏸️ Auto-Pilot is OFF. No automatic hunts, sends, or follow-ups will run until you turn it back on with /autopilot on.",
            )
            self._safe_deliver(chat_id, message, language, text_only=True)
            return
        enabled = self.autopilot_status()
        if enabled:
            message = _pick(
                language,
                "🤖 الطيار الآلي شغال ✅ (استخدم /autopilot off لإيقافه).",
                "🤖 Auto-Pilot is ON ✅ (use /autopilot off to pause it).",
            )
        else:
            message = _pick(
                language,
                "⏸️ الطيار الآلي متوقف (استخدم /autopilot on لتشغيله).",
                "⏸️ Auto-Pilot is OFF (use /autopilot on to start it).",
            )
        self._safe_deliver(chat_id, message, language, text_only=True)

    # -- security -----------------------------------------------------------

    def _is_allowed(self, message: Any) -> bool:
        """Fail-closed owner check; runs before any download/LLM/job work."""
        user = getattr(message, "from_user", None)
        user_id = getattr(user, "id", None) if user is not None else None
        allowed = (
            isinstance(user_id, int)
            and not isinstance(user_id, bool)
            and user_id == self.allowed_user_id
        )
        if not allowed:
            log.warning("Ignored Telegram update from unauthorized user id=%r", user_id)
            return False
        return True

    # -- language state -----------------------------------------------------

    def _get_language(self) -> str:
        with self._state_lock:
            return self._language

    def _set_language(self, language: str) -> None:
        if language in {"ar", "en"}:
            with self._state_lock:
                self._language = language

    def _message_language_hint(self, message: Any, *, prefer_locale: bool = False) -> str:
        if prefer_locale:
            user = getattr(message, "from_user", None)
            code = str(getattr(user, "language_code", "") or "").lower()
            if code.startswith("ar"):
                return "ar"
        return self._get_language()

    # -- conversation memory -----------------------------------------------

    def _load_history(self) -> list[dict[str, Any]]:
        try:
            history = self.history_provider(limit=config.TELEGRAM_HISTORY_LIMIT)
        except Exception:
            log.exception("Could not load conversation history")
            return []
        if not isinstance(history, list):
            return []
        return [item for item in history if isinstance(item, dict)]

    def _record_chat(self, role: str, content: str, language: str = "") -> None:
        text = str(content or "").strip()
        if not text:
            return
        try:
            self.history_recorder(role, text, language=language)
        except Exception:
            log.exception("Could not persist chat history message")

    def _route_with_history(
        self, content: str, context: dict[str, Any], history: list[dict[str, Any]]
    ) -> dict[str, Any]:
        if self._router_accepts_history:
            return self.router(content, context=context, history=history)
        return self.router(content, context=context)

    # -- Telegram output ----------------------------------------------------

    def _send_chat_action(self, chat_id: Any, action: str = "typing") -> None:
        try:
            self.bot.send_chat_action(chat_id, action)
        except Exception:
            pass

    def _send_text(self, chat_id: Any, text: str) -> None:
        for chunk in split_telegram_text(text):
            self.bot.send_message(chat_id, chunk)

    def _send_voice_bytes(self, chat_id: Any, audio: bytes) -> None:
        buffer = io.BytesIO(audio)
        buffer.name = "jarvis_reply.mp3"
        try:
            self.bot.send_voice(chat_id, buffer)
        finally:
            buffer.close()

    def _deliver(
        self,
        chat_id: Any,
        text: str,
        language: str = "en",
        *,
        text_only: bool = False,
    ) -> None:
        """Deliver one reply: voice note only by default, text only on request/fallback.

        Never sends the same reply as both text and voice:
        * ``text_only=True`` (e.g. /calls lists that should stay copyable) sends text.
        * otherwise TTS produces a voice note, and text is sent ONLY if TTS or
          voice upload fails (or when ``TELEGRAM_VOICE_REPLIES=false``).
        """
        content = str(text or "").strip()
        if not content:
            return
        lang = language if language in {"ar", "en"} else "en"
        if text_only or not config.TELEGRAM_VOICE_REPLIES:
            self._send_text(chat_id, content)
            self._record_chat("assistant", content, lang)
            return
        try:
            audio = self.synthesizer(content, lang)
        except Exception as exc:
            log.warning("Voice reply failed; falling back to text: %s", exc)
            self._send_text(chat_id, content)
            self._record_chat("assistant", content, lang)
            return
        if not audio:
            log.warning("Voice reply was empty; falling back to text")
            self._send_text(chat_id, content)
            self._record_chat("assistant", content, lang)
            return
        try:
            self._send_voice_bytes(chat_id, bytes(audio))
            self._record_chat("assistant", content, lang)
        except Exception:
            log.exception("Could not send voice reply; falling back to text")
            self._send_text(chat_id, content)
            self._record_chat("assistant", content, lang)

    def _safe_deliver(
        self,
        chat_id: Any,
        text: str,
        language: str = "en",
        *,
        text_only: bool = False,
    ) -> None:
        try:
            self._deliver(chat_id, text, language, text_only=text_only)
        except Exception:
            log.exception("Could not deliver Telegram reply")

    # -- handlers -----------------------------------------------------------

    def on_other(self, message: Any) -> None:
        if not self._is_allowed(message):
            return
        chat_id = getattr(getattr(message, "chat", None), "id", None)
        if chat_id is None:
            return
        language = self._message_language_hint(message)
        self._safe_deliver(
            chat_id,
            _pick(
                language,
                "📎 أقدر أتعامل مع الرسائل النصية والرسائل الصوتية بس. ابعتلي نص أو فويس نوت.",
                "📎 I can only handle text messages and voice notes. Send me one of those.",
            ),
            language,
        )

    def _handle_account_control(
        self, chat_id: Any, command: str, rest: str, language: str
    ) -> None:
        """Deterministic operator account/bounce commands (F13)."""
        arg = str(rest or "").strip()
        target = arg.split()[0].strip().lower() if arg else ""
        message = ""
        try:
            if command == "accounts":
                snapshot = db.get_today_stats()
                accounts = snapshot.get("accounts") or []
                paused = {e.lower() for e in (snapshot.get("paused_accounts") or [])}
                lines = [
                    _pick(
                        language,
                        f"📋 الحسابات ({len(accounts)}):",
                        f"📋 Accounts ({len(accounts)}):",
                    )
                ]
                if not accounts:
                    lines.append(_pick(language, "مفيش حسابات متسجلة.", "No accounts configured yet."))
                for raw in accounts:
                    item = raw if isinstance(raw, dict) else {}
                    email = str(item.get("email") or "?")
                    sched = item.get("schedule") if isinstance(item.get("schedule"), dict) else {}
                    is_paused = email.lower() in paused or bool(sched.get("paused"))
                    state = str(sched.get("state") or "unknown")
                    reason = str(sched.get("reason") or "").strip()
                    status_txt = (
                        "⏸️ PAUSED" if is_paused else _pick(language, "▶️ نشط", "▶️ active")
                    )
                    lines.append(
                        f"• {email} — {status_txt} · schedule: {state}"
                        + (f" ({reason})" if reason else "")
                        + _pick(
                            language,
                            f" · بارد {int(item.get('sent_today') or 0)}/{int(item.get('cold_limit') or 0)}"
                            f" · تسخين {int(item.get('warmups_today') or 0)}/{int(item.get('warmup_target') or 0)}"
                            f" · ارتدادات {int(item.get('bounces_count') or 0)} · صحة {item.get('health') or 'healthy'}",
                            f" · cold {int(item.get('sent_today') or 0)}/{int(item.get('cold_limit') or 0)}"
                            f" · warm-up {int(item.get('warmups_today') or 0)}/{int(item.get('warmup_target') or 0)}"
                            f" · bounces {int(item.get('bounces_count') or 0)} · health {item.get('health') or 'healthy'}",
                        )
                    )
                message = "\n".join(lines)
            elif command in {"pause", "resume"}:
                pause = command == "pause"
                known = {a.email.strip().lower() for a in config.ACCOUNTS if a.email}
                try:
                    known |= {
                        str(r.get("email") or "").strip().lower()
                        for r in db.get_all_account_stats()
                        if r.get("email")
                    }
                except Exception:
                    pass
                paused_now = {e.lower() for e in db.get_paused_accounts()}
                if target in {"all", "*", "الكل", "كل"}:
                    emails = sorted(known | (paused_now if not pause else set()))
                elif target:
                    if target not in known and target not in paused_now:
                        message = _pick(
                            language,
                            f"❓ حساب غير معروف: {target}\nاستخدم /accounts لعرض الحسابات.",
                            f"❓ Unknown account: {target}\nUse /accounts to list accounts.",
                        )
                        emails = []
                    else:
                        emails = [target]
                else:
                    message = _pick(
                        language,
                        f"الاستخدام: /{command} <email|all>\nمثال: /{command} all",
                        f"Usage: /{command} <email|all>\nExample: /{command} all",
                    )
                    emails = []
                if emails:
                    changed = [e for e in emails if db.set_account_paused(e, pause)]
                    if pause:
                        message = _pick(
                            language,
                            f"⏸️ تم إيقاف: {', '.join(changed) if changed else 'لا شيء'}\n"
                            "الحسابات الموقوفة مش هتبعت إيميلات جديدة لحد /resume.",
                            f"⏸️ Paused: {', '.join(changed) if changed else 'none'}\n"
                            "Paused accounts will not send cold, follow-up or warm-up mail until /resume.",
                        )
                    else:
                        message = _pick(
                            language,
                            f"▶️ تم تشغيل: {', '.join(changed) if changed else 'لا شيء'}\n"
                            "جدولة كل حساب وفترات التهدئة رجعت تشتغل عادي.",
                            f"▶️ Resumed: {', '.join(changed) if changed else 'none'}\n"
                            "Each account's schedule and cooldowns apply again normally.",
                        )
            elif command == "bounces":
                summary = db.get_bounce_review_summary(limit=10)
                counts = summary.get("counts") or {}
                recent = summary.get("recent") or []
                lines = [
                    _pick(
                        language,
                        f"📬 الارتدادات والتأخيرات (آخر {summary.get('days')} يوم):",
                        f"📬 Bounce/delay summary (last {summary.get('days')} days):",
                    )
                ]
                if counts:
                    lines.append(
                        " · ".join(f"{k}: {int(v)}" for k, v in sorted(counts.items()))
                    )
                else:
                    lines.append(_pick(language, "مفيش دليل مسجل.", "No recorded evidence."))
                for ev in recent[:10]:
                    lines.append(
                        f"• {ev.get('updated_at') or ''} — {ev.get('account_email') or '?'} — "
                        f"{ev.get('state') or '?'} ({ev.get('reason') or ''})"
                    )
                try:
                    sup = db.list_suppressions(limit=10)
                    lines.append(
                        _pick(
                            language,
                            f"عناوين محظورة: {db._suppression_count()}",
                            f"Suppressed addresses: {db._suppression_count()}",
                        )
                    )
                    for row in sup[:5]:
                        lines.append(f"  🚫 {row.get('email')} — {row.get('reason')} ({row.get('created_at')})")
                except Exception:
                    pass
                lines.append(
                    _pick(
                        language,
                        "استخدم /suppress <email> للحظر اليدوي.",
                        "Use /suppress <email> to block an address manually.",
                    )
                )
                message = "\n".join(lines)
            elif command == "suppress":
                if not target:
                    message = _pick(
                        language,
                        "الاستخدام: /suppress <email>",
                        "Usage: /suppress <email>",
                    )
                else:
                    result = db.suppress_address(target, reason="manual")
                    if not result.get("suppressed"):
                        message = _pick(
                            language,
                            f"⚠️ عنوان غير صالح: {target}",
                            f"⚠️ Invalid email address: {target}",
                        )
                    else:
                        message = _pick(
                            language,
                            f"🚫 تم حظر {result.get('email')} نهائياً. "
                            f"حالة الليد: {result.get('lead_status') or 'لا يوجد ليد'}. "
                            "مش هيتواصل معاه أي حملة مستقبلية.",
                            f"🚫 Permanently suppressed {result.get('email')}. "
                            f"Lead status: {result.get('lead_status') or 'no lead'}. "
                            "No future campaign can contact this address.",
                        )
            elif command == "unsuppress":
                if not target:
                    message = _pick(
                        language,
                        "الاستخدام: /unsuppress <email>",
                        "Usage: /unsuppress <email>",
                    )
                elif db.remove_suppression(target):
                    message = _pick(
                        language,
                        f"✅ تم إلغاء حظر {target}. حالة الليد الحالية لم تتغير؛ راجعها قبل أي إرسال.",
                        f"✅ Removed suppression for {target}. Existing lead status is unchanged; review it before sending again.",
                    )
                else:
                    message = _pick(
                        language,
                        f"ℹ️ {target} مش موجود في قائمة الحظر.",
                        f"ℹ️ {target} is not in the suppression list.",
                    )
        except Exception as exc:
            log.exception("Account-control command %s failed", command)
            message = _pick(
                language,
                f"⚠️ فشل تنفيذ الأمر: {exc}",
                f"⚠️ Command failed: {exc}",
            )
        if message:
            self._safe_deliver(chat_id, message, language, text_only=True)

    def on_text(self, message: Any) -> None:
        if not self._is_allowed(message):
            return
        text = str(getattr(message, "text", None) or "").strip()
        if not text:
            return
        chat_id = getattr(getattr(message, "chat", None), "id", None)
        if chat_id is None:
            return

        if text.startswith("/"):
            parts = text.split(maxsplit=1)
            command = parts[0][1:].split("@", 1)[0].lower()
            if command in {"start", "help"}:
                language = self._message_language_hint(message, prefer_locale=True)
                self._set_language(language)
                self._record_chat("user", text, language)
                self._safe_deliver(chat_id, build_help_text(language), language)
                return
            rest = parts[1].strip() if len(parts) > 1 else ""
            if command in {"autopilot", "backup"}:
                language = self._message_language_hint(message)
                if rest and brain.detect_language(rest) == "ar":
                    language = "ar"
                    self._set_language(language)
                self._record_chat("user", text, language)
                if command == "backup":
                    self._handle_backup(chat_id, language)
                else:
                    self._handle_autopilot(chat_id, rest, language)
                return
            if command in {
                "accounts",
                "pause",
                "resume",
                "bounces",
                "suppress",
                "unsuppress",
            }:
                language = self._message_language_hint(message)
                if rest and brain.detect_language(rest) == "ar":
                    language = "ar"
                self._set_language(language)
                self._record_chat("user", text, language)
                self._handle_account_control(chat_id, command, rest, language)
                return
            if command in {"followup", "restore"}:
                language = self._message_language_hint(message)
                if rest and brain.detect_language(rest) == "ar":
                    language = "ar"
                self._set_language(language)
                self._record_chat("user", text, language)
                if command == "followup":
                    self._handle_followup(
                        chat_id, {"reply": ""}, language, text_only_ack=True
                    )
                else:
                    self._handle_restore_command(chat_id, language)
                return
            # Allow /hunt, /send, /calls, /status, /stop (with optional arguments).
            if command in {"hunt", "send", "calls", "status", "stop"}:
                text = f"{command} {rest}".strip()
            else:
                text = text[1:].strip()
            if not text:
                return
        self._process_message(chat_id, text)

    def on_voice(self, message: Any) -> None:
        if not self._is_allowed(message):
            return
        chat_id = getattr(getattr(message, "chat", None), "id", None)
        if chat_id is None:
            return
        language = self._message_language_hint(message)
        self._set_language(language)

        voice = getattr(message, "voice", None) or getattr(message, "audio", None)
        if voice is None:
            self._safe_deliver(
                chat_id,
                _pick(language, "🎙️ مفيش رسالة صوتية في الرسالة دي.", "🎙️ No voice note found in that message."),
                language,
            )
            return

        self._send_chat_action(chat_id, "typing")
        try:
            audio_bytes, filename, mime_type = self._download_voice(voice)
            transcript = self.transcriber(
                audio_bytes, filename=filename, mime_type=mime_type
            )
        except VoiceError as exc:
            log.warning("Voice transcription error: %s", exc)
            self._safe_deliver(chat_id, self._voice_error_text(str(exc), language), language)
            return
        except Exception:
            log.exception("Unexpected error while handling a voice note")
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    "🎙️ حصلت مشكلة وأنا بسمع الرسالة الصوتية. جرّب تاني أو اكتبها.",
                    "🎙️ Something went wrong while handling that voice note. Please try again or type it.",
                ),
                language,
            )
            return

        transcript = str(transcript or "").strip()
        if not transcript:
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    "🎙️ ما سمعتش كلام واضح في الرسالة. جرّب تاني.",
                    "🎙️ I couldn't hear any speech in that voice note. Please try again.",
                ),
                language,
            )
            return

        language = brain.detect_language(transcript)
        self._set_language(language)
        # No text echo: the voice note reply is the single answer to a voice note.
        self._process_message(chat_id, transcript, language=language)

    def _download_voice(self, voice: Any) -> tuple[bytes, str, str]:
        file_id = str(getattr(voice, "file_id", "") or "").strip()
        if not file_id:
            raise VoiceError("Telegram did not provide a voice file id")
        declared_size = getattr(voice, "file_size", None)
        try:
            if declared_size and int(declared_size) > config.TELEGRAM_MAX_VOICE_BYTES:
                raise VoiceError("The voice note is too large to transcribe")
        except (TypeError, ValueError):
            pass

        file_info = self.bot.get_file(file_id)
        file_path = str(getattr(file_info, "file_path", "") or "").strip()
        if not file_path:
            raise VoiceError("Telegram did not return a file path for the voice note")
        audio = self.bot.download_file(file_path)
        if not audio:
            raise VoiceError("Downloaded voice note is empty")
        if len(audio) > config.TELEGRAM_MAX_VOICE_BYTES:
            raise VoiceError("The voice note is too large to transcribe")

        leaf = file_path.rsplit("/", 1)[-1]
        suffix = leaf.rsplit(".", 1)[-1].lower() if "." in leaf else "ogg"
        if suffix not in {"ogg", "oga", "mp3", "m4a", "wav", "webm", "flac", "mp4", "mpeg", "mpga"}:
            suffix = "ogg"
        if suffix == "oga":  # Telegram voice notes; Whisper expects .ogg
            suffix = "ogg"
        filename = str(getattr(voice, "file_name", "") or f"voice.{suffix}")
        mime_type = str(
            getattr(voice, "mime_type", "")
            or ("audio/ogg" if suffix == "ogg" else "audio/mpeg")
        )
        return bytes(audio), filename, mime_type

    @staticmethod
    def _voice_error_text(detail: str, language: str) -> str:
        lower = (detail or "").lower()
        if "llm_api_key is not configured" in lower or "groq_api_key is not configured" in lower:
            return _pick(
                language,
                "🎙️ تحويل الصوت لنص مش متظبط: حط مفتاح Groq في GROQ_API_KEY (يبدأ بـ gsk_).",
                "🎙️ Voice transcription isn't configured: set GROQ_API_KEY to a Groq API key (starts with gsk_).",
            )
        if "groq rejected" in lower or "gsk_" in lower:
            return _pick(
                language,
                "🎙️ Groq رفض مفتاح GROQ_API_KEY. لازم يكون مفتاح Groq (gsk_...) عشان الصوت يتحول لنص.",
                "🎙️ Groq rejected GROQ_API_KEY. It must be a Groq API key (gsk_...) for voice transcription.",
            )
        if "too large" in lower:
            return _pick(
                language,
                "🎙️ الرسالة الصوتية كبيرة أوي على التحويل لنص. ابعت واحدة أقصر.",
                "🎙️ That voice note is too large to transcribe. Please send a shorter one.",
            )
        base = _pick(
            language,
            "🎙️ ما قدرتش أحوّل الرسالة الصوتية لنص. جرّب تاني أو اكتب الرسالة.",
            "🎙️ I couldn't transcribe that voice note. Please try again or type it.",
        )
        short = re.sub(r"\s+", " ", detail or "").strip()[:140]
        return f"{base} ({short})" if short else base

    # -- intent dispatch ----------------------------------------------------

    def _process_message(
        self,
        chat_id: Any,
        text: str,
        *,
        language: str | None = None,
    ) -> None:
        content = str(text or "").strip()
        if not content:
            return
        history = self._load_history()
        self._record_chat("user", content, brain.detect_language(content))
        try:
            snapshot = self.status_provider()
        except Exception:
            log.exception("Could not load status snapshot for router context")
            snapshot = None
        context = _compact_context(snapshot if isinstance(snapshot, dict) else None)

        try:
            route = self._route_with_history(content, context, history)
        except Exception:
            log.exception("Intent router failed unexpectedly; using safe fallback")
            route = None
        if not isinstance(route, dict):
            route = {
                "intent": "chat",
                "language": language or brain.detect_language(content),
                "queries": [],
                "location": "",
                "limit": config.TELEGRAM_DEFAULT_LIMIT,
                "reply": "",
                "fallback": True,
            }

        intent = str(route.get("intent") or "chat").strip().lower()
        if intent not in brain.TELEGRAM_INTENTS:
            intent = "chat"

        route_language = str(route.get("language") or "").strip().lower()
        if route_language in {"ar", "en"}:
            msg_language = route_language
        elif language in {"ar", "en"}:
            msg_language = language
        else:
            msg_language = brain.detect_language(content)
        self._set_language(msg_language)

        if intent == "hunt":
            self._handle_hunt(chat_id, route, msg_language)
        elif intent == "send":
            self._handle_send(chat_id, route, msg_language)
        elif intent == "followup":
            self._handle_followup(chat_id, route, msg_language)
        elif intent == "calls":
            self._handle_calls(chat_id, route, msg_language)
        elif intent == "status":
            self._handle_status(chat_id, msg_language)
        elif intent == "stop":
            self._handle_stop(chat_id, msg_language)
        else:
            reply = (
                str(route.get("reply") or "").strip()
                or brain.chat_fallback_reply(msg_language)
            )
            self._safe_deliver(chat_id, reply, msg_language)

    # -- intent handlers ----------------------------------------------------

    def _handle_hunt(self, chat_id: Any, route: dict[str, Any], language: str) -> None:
        running = self.jobs.current()
        if running:
            self._safe_deliver(chat_id, job_busy_text(running, language), language)
            return
        queries = normalize_queries(route.get("queries")) or list(
            config.TELEGRAM_HUNT_DEFAULT_QUERIES
        )
        location = str(route.get("location") or "").strip().upper()
        if location not in set(config.US_STATE_CODES.values()):
            location = config.TELEGRAM_HUNT_DEFAULT_LOCATION
        limit = clamp_limit(route.get("limit"), default=config.TELEGRAM_HUNT_DEFAULT_LIMIT)
        ack = str(route.get("reply") or "").strip() or brain.action_fallback_reply(
            "hunt", language, queries, location, limit
        )
        self._safe_deliver(chat_id, ack, language)
        started = self.jobs.start(
            "hunt",
            lambda stop_event: self._run_hunt_job(
                chat_id, language, queries, location, limit, stop_event
            ),
        )
        if not started:
            self._safe_deliver(
                chat_id, job_busy_text(self.jobs.current() or "hunt", language), language
            )

    def _send_hunt_progress(
        self,
        chat_id: Any,
        language: str,
        lead: dict[str, Any],
        saved: int,
        target: int,
    ) -> None:
        """Live text-only update as soon as one more valid lead is saved."""
        text = format_lead_progress(lead, saved, target, language)
        try:
            self._send_text(chat_id, text)
        except Exception:
            log.exception("Could not deliver hunt progress update")
        else:
            self._record_chat("assistant", text, language)

    def _run_hunt_job(
        self,
        chat_id: Any,
        language: str,
        queries: list[str],
        location: str,
        limit: int,
        stop_event: threading.Event,
    ) -> None:
        if stop_event.is_set():
            return
        log.info(
            "Telegram hunt job starting: queries=%s location=%r limit=%s",
            queries,
            location,
            limit,
        )
        try:
            hunter_kwargs: dict[str, Any] = {
                "queries": queries,
                "limit": limit,
                "location": location,
            }
            if self._hunter_accepts_stop:
                hunter_kwargs["stop_event"] = stop_event
            if self._hunter_accepts_progress:
                hunter_kwargs["progress_callback"] = (
                    lambda lead, saved, target: self._send_hunt_progress(
                        chat_id, language, lead, saved, target
                    )
                )
            hunter = self.hunter_factory(**hunter_kwargs)
            summary = hunter.run()
        except Exception as exc:
            log.exception("Telegram hunt job failed")
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    f"⚠️ الصيد وقف قبل ما يخلص: {_error_detail(exc)}",
                    f"⚠️ The hunt stopped before finishing: {_error_detail(exc)}",
                ),
                language,
            )
            return
        if not isinstance(summary, dict):
            summary = {}
        summary.setdefault("location", location)
        summary.setdefault("limit", limit)
        if stop_event.is_set():
            summary["stopped"] = True
        # Send the clean, copyable lead report as text right away, then the
        # normal voice summary.
        report = format_lead_report(summary, language)
        if report:
            self._safe_deliver(chat_id, report, language, text_only=True)
        self._safe_deliver(chat_id, format_hunt_summary(summary, language), language)

    def _handle_send(self, chat_id: Any, route: dict[str, Any], language: str) -> None:
        running = self.jobs.current()
        if running:
            self._safe_deliver(chat_id, job_busy_text(running, language), language)
            return
        ack = str(route.get("reply") or "").strip() or brain.action_fallback_reply(
            "send", language=language
        )
        self._safe_deliver(chat_id, ack, language)
        started = self.jobs.start(
            "send",
            lambda stop_event: self._run_send_job(chat_id, language, stop_event),
        )
        if not started:
            self._safe_deliver(
                chat_id, job_busy_text(self.jobs.current() or "send", language), language
            )

    def _run_send_job(
        self, chat_id: Any, language: str, stop_event: threading.Event
    ) -> None:
        try:
            result = self._execute_send_cycle(stop_event)
        except Exception as exc:
            log.exception("Telegram send job failed")
            result = {
                "status": "error",
                "reason": "unexpected",
                "detail": _error_detail(exc),
                "sent": 0,
                "cold": 0,
                "warmup": 0,
            }
        if stop_event.is_set():
            result["stopped"] = True
        self._safe_deliver(chat_id, format_send_summary(result, language), language)

    # -- manual follow-up run (/followup or voice) --------------------------

    def _handle_followup(
        self,
        chat_id: Any,
        route: dict[str, Any],
        language: str,
        *,
        text_only_ack: bool = False,
    ) -> None:
        running = self.jobs.current()
        if running:
            self._safe_deliver(
                chat_id,
                job_busy_text(running, language),
                language,
                text_only=text_only_ack,
            )
            return
        ack = str(route.get("reply") or "").strip() or brain.action_fallback_reply(
            "followup", language=language
        )
        self._safe_deliver(chat_id, ack, language, text_only=text_only_ack)
        started = self.jobs.start(
            "followup",
            lambda stop_event: self._run_followup_job(chat_id, language, stop_event),
        )
        if not started:
            self._safe_deliver(
                chat_id,
                job_busy_text(self.jobs.current() or "followup", language),
                language,
                text_only=text_only_ack,
            )

    def _run_followup_job(
        self, chat_id: Any, language: str, stop_event: threading.Event
    ) -> None:
        try:
            result = self._execute_followup_cycle(stop_event)
        except Exception as exc:
            log.exception("Telegram follow-up job failed")
            result = {
                "status": "error",
                "reason": "unexpected",
                "detail": _error_detail(exc),
                "sent": 0,
                "by_stage": {},
            }
        if stop_event.is_set():
            result["stopped"] = True
        self._safe_deliver(
            chat_id,
            format_followup_summary(result, language),
            language,
            text_only=True,
        )

    def _execute_followup_cycle(self, stop_event: Any) -> dict[str, Any]:
        """Send up to TELEGRAM_FOLLOWUP_MAX_PER_RUN due follow-ups (weekday 7-18 min, weekend 12-25 min pacing)."""
        result: dict[str, Any] = {
            "status": "ok",
            "reason": "",
            "sent": 0,
            "by_stage": {"stage_1": 0, "stage_2": 0, "stage_3": 0},
            "remaining_due": 0,
            "detail": "",
        }
        if not config.is_active_hours():
            result.update(status="blocked", reason="outside_hours")
            return result
        try:
            engine = self.sender_factory()
        except Exception as exc:
            log.exception("Could not create SenderEngine for follow-ups")
            result.update(
                status="error", reason="sender_init", detail=_error_detail(exc)
            )
            return result

        try:
            engine.stop_event = stop_event
        except Exception:
            log.exception("Could not propagate stop event to SenderEngine for follow-ups")

        runner = getattr(engine, "run_followup_cycle", None)
        if not callable(runner):
            result.update(status="error", reason="no_followup_support")
            return result

        max_runs = max(1, int(config.TELEGRAM_FOLLOWUP_MAX_PER_RUN))
        for index in range(max_runs):
            if stop_event.is_set():
                break
            try:
                if _callable_accepts_keyword(runner, "max_followups"):
                    sent = int(runner(max_followups=1) or 0)
                else:
                    sent = int(runner() or 0)
            except Exception as exc:
                log.exception("Sender follow-up cycle failed in Telegram job")
                result["detail"] = _error_detail(exc)
                if not result["sent"]:
                    result.update(status="error", reason="cycle_error")
                return result
            if sent <= 0:
                break
            result["sent"] = int(result["sent"]) + sent
            detail = getattr(engine, "last_followup_result", None)
            if isinstance(detail, dict):
                stage_counts = scheduler._stage_counts(detail.get("by_stage"))
                for key in ("stage_1", "stage_2", "stage_3"):
                    result["by_stage"][key] += stage_counts.get(key, 0)
            if index + 1 < max_runs and not stop_event.is_set():
                min_delay, max_delay = config.get_send_delays()
                delay = random.randint(
                    max(1, int(min_delay)),
                    max(1, int(max_delay)),
                )
                log.info(
                    "Telegram follow-up job: waiting %ss before the next follow-up",
                    delay,
                )
                if stop_event.wait(delay):
                    break
        try:
            result["remaining_due"] = len(db.get_due_followup_leads())
        except Exception:
            log.exception("Could not count remaining due follow-ups")
        result["waiting_accounts"] = _schedule_waiting_snapshot()
        return result

    def _handle_stop(self, chat_id: Any, language: str) -> None:
        # /stop is the emergency brake: stop any manual job AND AutoPilot
        # (persisted off, so a restart does not resume autonomous sending).
        self._set_autopilot_enabled(False)
        ap = self.auto_pilot
        if ap is not None:
            try:
                stopper = getattr(ap, "request_stop_tick", None)
                if callable(stopper):
                    stopper()
            except Exception:
                log.exception("Could not cancel the Auto-Pilot tick")
        running = self.jobs.current()
        if not running and self.jobs.is_running():
            running = "job"
        if running:
            self.jobs.request_stop()
            what_ar = "الصيد" if running == "hunt" else "الإرسال"
            what_en = "the hunt" if running == "hunt" else "the sender"
            log.info("Owner requested stop for active job: %s", running)
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    f"🛑 تمام، وقفت {what_ar} والطيار الآلي حالاً. "
                    "هبعتلك ملخص اللي اتحفظ لحد دلوقتي.",
                    f"🛑 Stopped {what_en} and Auto-Pilot right away. "
                    "I'll send a summary of what was saved so far.",
                ),
                language,
            )
            return
        self._safe_deliver(
            chat_id,
            _pick(
                language,
                "🛑 الطيار الآلي اتوقف. مفيش صيد أو إرسال أوتوماتيك هيحصل لحد ما ترجعه بـ /autopilot on.",
                "🛑 Auto-Pilot is now OFF. No automatic hunts or sends will run until you turn it back on with /autopilot on.",
            ),
            language,
        )

    def _execute_send_cycle(self, stop_event: threading.Event) -> dict[str, Any]:
        """Run up to TELEGRAM_SEND_MAX_CYCLES SenderEngine cycles safely."""
        result: dict[str, Any] = {
            "status": "ok",
            "reason": "",
            "sent": 0,
            "cold": 0,
            "warmup": 0,
            "cycles": 0,
            "detail": "",
        }
        if not config.is_active_hours():
            result.update(status="blocked", reason="outside_hours")
            return result
        try:
            engine = self.sender_factory()
        except Exception as exc:
            log.exception("Could not create SenderEngine")
            result.update(
                status="error", reason="sender_init", detail=_error_detail(exc)
            )
            return result
        try:
            engine.stop_event = stop_event
        except Exception:
            log.exception("Could not propagate stop event to SenderEngine for /send")

        max_cycles = max(1, int(config.TELEGRAM_SEND_MAX_CYCLES))
        for index in range(max_cycles):
            if stop_event.is_set():
                break
            result["cycles"] = int(result["cycles"]) + 1
            try:
                sent = bool(engine.run_cycle())
            except Exception as exc:
                log.exception("Sender cycle failed in Telegram job")
                result["detail"] = _error_detail(exc)
                if not result["sent"]:
                    result["status"] = "error"
                    result["reason"] = "cycle_error"
                return result
            if not sent:
                break

            result["sent"] = int(result["sent"]) + 1
            action = getattr(engine, "last_action", None)
            if action == "cold":
                result["cold"] = int(result["cold"]) + 1
            elif action == "warmup":
                result["warmup"] = int(result["warmup"]) + 1

            if index + 1 < max_cycles and not stop_event.is_set():
                min_delay, max_delay = config.get_send_delays()
                delay = random.randint(
                    max(1, int(min_delay)),
                    max(1, int(max_delay)),
                )
                log.info(
                    "Telegram send job: waiting %ss before the next cycle", delay
                )
                if stop_event.wait(delay):
                    break
        result["waiting_accounts"] = _schedule_waiting_snapshot()
        return result

    def _handle_calls(self, chat_id: Any, route: dict[str, Any], language: str) -> None:
        limit = clamp_limit(route.get("limit"))
        try:
            leads = self.call_list_provider(limit=limit)
        except Exception:
            log.exception("Call list query failed")
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    "⚠️ ما قدرتش أجيب قائمة الاتصال من الداتابيز.",
                    "⚠️ I couldn't load the call list from the database.",
                ),
                language,
            )
            return
        self._safe_deliver(
            chat_id,
            format_call_list(leads if isinstance(leads, list) else [], language),
            language,
            text_only=True,
        )

    def _handle_status(self, chat_id: Any, language: str) -> None:
        try:
            snapshot = self.status_provider()
        except Exception:
            log.exception("Status query failed")
            self._safe_deliver(
                chat_id,
                _pick(
                    language,
                    "⚠️ ما قدرتش أقرأ إحصائيات النهاردة.",
                    "⚠️ I couldn't load today's stats from the database.",
                ),
                language,
            )
            return
        self._safe_deliver(
            chat_id,
            format_status(snapshot if isinstance(snapshot, dict) else {}, language),
            language,
        )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _configure_logging(verbose: bool = False) -> None:
    level = (
        logging.DEBUG
        if verbose
        else getattr(logging, str(config.LOG_LEVEL).upper(), logging.INFO)
    )
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
        force=True,
    )
    for noisy in ("urllib3", "asyncio", "TeleBot", "edge_tts", "websockets"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    if verbose:
        logging.getLogger("urllib3").setLevel(logging.WARNING)


def _handle_shutdown_signal(signum: int, _frame: Any) -> None:
    """Translate SIGTERM into the clean ``KeyboardInterrupt`` shutdown path."""
    raise KeyboardInterrupt


def _install_shutdown_signal_handlers() -> None:
    """Handle SIGTERM when running in the main thread (e.g. PID 1 in Docker).

    PID 1 ignores default-action signals, so without an explicit handler
    ``docker stop``/orchestrator termination waits for the timeout and then
    sends SIGKILL.  Raising KeyboardInterrupt lets ``main()`` stop the
    Auto-Pilot and health server cleanly and exit with status 0.
    """
    if threading.current_thread() is not threading.main_thread():
        return
    sigterm = getattr(signal, "SIGTERM", None)
    if sigterm is None:
        return
    try:
        signal.signal(sigterm, _handle_shutdown_signal)
    except (ValueError, OSError):
        pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="jarvis_bot.py",
        description=(
            "Jarvis Phase 3 - Telegram voice & text command center "
            "(owner-only, Arabic/English voice notes via Groq Whisper + edge-tts)."
        ),
        epilog=(
            "Examples:\n"
            "  python jarvis_bot.py --check     # verify config/deps without polling\n"
            "  python jarvis_bot.py             # start the bot\n"
            "  python jarvis_bot.py --once      # one-shot batch (cron/GitHub Actions)\n"
            "  python jarvis_bot.py --verbose   # debug logging\n"
        ),
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="validate configuration and dependencies, then exit without polling",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help=(
            "one-shot/batch mode: process pending Telegram updates, run one "
            "bounded Auto-Pilot batch, then exit 0 (also enabled by RUN_ONCE=true)"
        ),
    )
    parser.add_argument("--verbose", "-v", action="store_true", help="enable DEBUG logging")
    args = parser.parse_args(argv)
    once_mode = bool(args.once or config.RUN_ONCE)

    _configure_logging(bool(args.verbose))
    for warning in config.validate_config():
        log.warning("CONFIG: %s", warning)

    if telebot is None:
        log.error(
            "pyTelegramBotAPI is not installed. Run: pip install -r requirements.txt"
        )
        return 1
    if edge_tts is None:
        log.warning(
            "edge-tts is not installed; replies will be text-only "
            "(run: pip install -r requirements.txt)."
        )
    try:
        token, allowed_user_id = config.require_telegram_config()
    except RuntimeError as exc:
        log.error("%s", exc)
        return 1
    voice_key = config.groq_api_key()
    if voice_key and not voice_key.startswith("gsk_"):
        log.warning(
            "GROQ_API_KEY (or the LLM_API_KEY fallback) does not start with "
            "'gsk_'; Groq voice transcription will reject it until it is a Groq API key."
        )

    if args.check:
        print("Telegram configuration OK")
        print(f"  allowed_user_id : {allowed_user_id}")
        print(
            f"  brain           : {config.LLM_PROVIDER} / {config.LLM_MODEL} "
            f"(LLM_API_KEY {'set' if config.LLM_API_KEY else 'MISSING'})"
        )
        print(
            "  voice replies   : "
            f"{'on' if config.TELEGRAM_VOICE_REPLIES else 'off'} "
            f"(edge-tts {'installed' if edge_tts is not None else 'MISSING'})"
        )
        print(
            f"  transcription   : {config.TELEGRAM_STT_MODEL} via Groq "
            f"(GROQ_API_KEY {'set' if voice_key else 'MISSING'})"
        )
        print(f"  gmail accounts  : {len(config.ACCOUNTS)}")
        print(f"  memory          : last {config.TELEGRAM_HISTORY_LIMIT} messages (SQLite chat_history)")
        print(f"  database        : {config.DB_PATH}")
        print(
            "  auto-pilot      : "
            f"{'on' if config.AUTO_PILOT else 'off'} | digest "
            f"{config.AUTO_PILOT_DIGEST_TIME.strftime('%H:%M')} ET | "
            f"follow-up after {config.FOLLOWUP_DELAY_BUSINESS_DAYS} business days | "
            f"reply check every {config.IMAP_REPLY_CHECK_INTERVAL_SECONDS}s"
        )
        print(
            f"  web/health srv  : http://{config.HEALTH_HOST}:{config.HEALTH_PORT}/ "
            "(GET / = \"Jarvis is alive\"; /health = detailed status)"
        )
        if getattr(config, "ON_RENDER", False):
            print("  platform        : Render detected (public bind on 0.0.0.0:$PORT)")
        print(
            f"  one-shot mode   : {'on' if once_mode else 'off'} "
            f"(RUN_ONCE={config.RUN_ONCE}, budget={config.RUN_ONCE_MAX_SECONDS}s)"
        )
        return 0

    db.init_db()
    if once_mode:
        # One-shot runs must dispatch Telegram handlers synchronously so the
        # batch waits for them before exiting (threaded=False -> no worker pool).
        bot_arg = telebot.TeleBot(token, threaded=False)
        service = JarvisBot(token, allowed_user_id, bot=bot_arg)
    else:
        service = JarvisBot(token, allowed_user_id)
    log.info(
        "Jarvis Telegram bot starting | allowed_user_id=%s | voice_replies=%s | stt=%s",
        allowed_user_id,
        config.TELEGRAM_VOICE_REPLIES,
        config.TELEGRAM_STT_MODEL,
    )
    _install_shutdown_signal_handlers()

    if once_mode:
        log.info(
            "Jarvis one-shot batch mode | budget=%ss | Telegram updates -> "
            "Auto-Pilot batch -> exit",
            config.RUN_ONCE_MAX_SECONDS,
        )
        try:
            summary = service.run_once()
            log.info("Jarvis one-shot finished: %s", summary)
        except KeyboardInterrupt:
            log.info("Shutdown requested; exiting cleanly.")
        except Exception:
            # Fail-soft: a batch error must not prevent the DB cache save step.
            log.exception("Jarvis one-shot run failed")
        finally:
            try:
                service.stop()
            except Exception:
                log.exception("Error while stopping one-shot service")
            # Fold the WAL into the main SQLite file before GitHub Actions
            # caches the database (also flushes everything committed above).
            db.checkpoint_database()
          wh = os.getenv("TELEGRAM_WEBHOOK_URL", "").strip()
        if wh and getattr(config, "TELEGRAM_BOT_TOKEN", ""):
            try: requests.post("https://" + "api.telegram.org/bot" + config.TELEGRAM_BOT_TOKEN + "/setWebhook", data={"url": wh}, timeout=10)
            except Exception: pass
        return 0

    health = None
    try:
        health = HealthServer(status_provider=service.health_status)
        health.start()
        service._health_server = health
        service.start_autopilot()
        service.run()
    except KeyboardInterrupt:
        log.info("Shutdown requested; exiting cleanly.")
    finally:
        service.stop()
        if health is not None:
            health.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
