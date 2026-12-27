"""
Jarvis Phase 2 - Autonomous Lead Hunter & Hyper-Personalization Engine.

Pipeline
--------
A. Meta Ad Library hunter
   Uses a stealth-configured Playwright Chromium session to search active US
   ads for HVAC keywords. Meta embeds the first batch of ads as JSON inside
   ``search_results_connection`` and lazy-loads more via GraphQL, so the parser
   reads that structured payload (scripts + network responses) instead of
   relying on brittle obfuscated CSS class names.

B. Optional BBB.org enrichment
   BBB is never a rejection filter. When the company is listed, the hunter
   reads its BBB search/profile record for rating, accreditation, phone,
   address, years in business and the principal/owner. If the company is not
   on BBB, inactive, non-US, blocked by Cloudflare or BBB errors out, the
   hunt continues with the Meta ad and company website data.

C. Website crawl, decision-maker email discovery & verification
   Crawls the prospect's website (homepage plus about/team/contact pages),
   extracts emails, owner names, phone numbers and postal addresses/state,
   then generates common owner-based addresses on the company domain when
   only a generic inbox (or nothing) is published, and verifies candidates
   with DNS MX lookup and a lightweight SMTP RCPT TO handshake. When outbound
   port 25 is blocked, a valid MX/domain check is the deliverability
   fallback. Queries are state-qualified when a state is requested (e.g.
   "HVAC Texas"); otherwise the hunter rotates through query variations and
   major US states/cities until the requested number of valid leads is saved
   (or the run is stopped). Only deliverable decision-maker addresses are
   inserted with ``database.add_lead()`` under ``source="MetaAds+BBB"`` and
   ``status="new"``.

CLI examples
------------
    python scraper.py --query "HVAC" --limit 15
    python scraper.py --query "Air Conditioning" --limit 10 --dry-run --verbose
    python scraper.py --query "Heating and Cooling" --limit 5 --headed

This module is intentionally single-process and lightweight so it runs on an
8 GB machine or a small free-tier cloud instance. Playwright pacing uses
random 4-12 second human-like pauses and scrolling by default.
"""

from __future__ import annotations

import argparse
import gc
import inspect
import json
import logging
import random
import re
import smtplib
import sys
import threading
import time
import unicodedata
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from difflib import SequenceMatcher
from html import unescape
from typing import Any, Callable, Iterator
from urllib.parse import parse_qs, unquote, urlencode, urljoin, urlsplit, urlunsplit

import dns.exception
import dns.resolver
import requests
from bs4 import BeautifulSoup

import config
import coordination
import database as db

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants / regexes
# ---------------------------------------------------------------------------

_EMAIL_RE = re.compile(
    r"^[A-Za-z0-9!#$%&'*+/=?^_`{|}~.-]+@"
    r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
    r"(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+$"
)
_TEXT_EMAIL_RE = re.compile(
    r"(?<![\w.+-])([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,24})(?![\w-])"
)
_PHONE_RE = re.compile(
    r"(?:\+?1[\s.-]?)?\(?\d{3}\)?[\s.-]?\d{3}[\s.-]?\d{4}\b"
)
_ZIP_RE = re.compile(r"\b\d{5}(?:-\d{4})?\b")
_PERSON_SUFFIX_RE = re.compile(r"\b(?:jr|sr|ii|iii|iv)\.?\s*$", re.I)

_US_STATES = frozenset(
    {
        "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA",
        "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA",
        "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY",
        "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC", "SD", "TN", "TX",
        "UT", "VT", "VA", "WA", "WV", "WI", "WY", "PR", "GU", "VI", "AS",
        "MP",
    }
)

_NON_COMPANY_EMAIL_DOMAINS = frozenset(
    {
        "gmail.com", "googlemail.com", "yahoo.com", "ymail.com", "hotmail.com",
        "outlook.com", "live.com", "msn.com", "aol.com", "icloud.com",
        "me.com", "mac.com", "protonmail.com", "proton.me", "comcast.net",
        "verizon.net", "att.net", "sbcglobal.net", "cox.net", "charter.net",
    }
)
_JUNK_EMAIL_DOMAINS = frozenset(
    {
        "example.com", "example.org", "example.net", "domain.com",
        "yourdomain.com", "email.com", "sentry.io", "sentry-next.wixpress.com",
        "wixpress.com", "w3.org", "schema.org", "squarespace.com",
        "godaddy.com", "cloudflare.com", "googleapis.com", "gstatic.com",
        "wordpress.org", "wordpress.com", "jquery.com", "bootstrapcdn.com",
        "fonts.googleapis.com", "sitename.com", "website.com", "company.com",
    }
)
_JUNK_EMAIL_SUFFIXES = (
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".css", ".js", ".woff",
    ".woff2", ".pdf", ".ico",
)

_GENERIC_LOCAL_PARTS = frozenset(
    {
        "info", "information", "contact", "contacts", "office", "service",
        "services", "support", "sales", "hello", "hey", "admin",
        "administration", "team", "help", "helpdesk", "billing", "accounts",
        "accounting", "dispatch", "scheduling", "schedule", "estimates",
        "estimate", "quotes", "quote", "inquiries", "inquiry", "enquiries",
        "customerservice", "customercare", "care", "careers", "jobs", "job",
        "hr", "hiring", "privacy", "legal", "webmaster", "postmaster",
        "noreply", "no-reply", "donotreply", "do-not-reply", "mail",
        "email", "marketing", "media", "press", "partners", "vendor",
        "vendors", "warranty", "warranties", "maintenance", "repair",
        "emergency", "247", "24hr", "ac", "hvac", "air", "heating", "cooling",
        # Brand/marketing words that are not people's names on an HVAC site.
        "comfort", "climate", "heat", "cool", "furnace", "plumbing",
        "electrical", "electric", "mechanical", "home", "homes", "pros",
        "expert", "experts", "solutions", "quality", "trusted",
    }
)

_STATE_NAMES = (
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado",
    "connecticut", "delaware", "florida", "georgia", "hawaii", "idaho",
    "illinois", "indiana", "iowa", "kansas", "kentucky", "louisiana", "maine",
    "maryland", "massachusetts", "michigan", "minnesota", "mississippi",
    "missouri", "montana", "nebraska", "nevada", "new hampshire", "new jersey",
    "new mexico", "new york", "north carolina", "north dakota", "ohio",
    "oklahoma", "oregon", "pennsylvania", "rhode island", "south carolina",
    "south dakota", "tennessee", "texas", "utah", "vermont", "virginia",
    "washington", "west virginia", "wisconsin", "wyoming",
)

# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class ScraperError(RuntimeError):
    """Fatal or per-stage lead-hunter error."""


class ScraperBlocked(ScraperError):
    """A site's anti-bot challenge prevented reading a page."""


# ---------------------------------------------------------------------------
# Dataclasses
# ---------------------------------------------------------------------------


@dataclass
class MetaAdvertiser:
    page_id: str = ""
    page_name: str = ""
    page_url: str = ""
    website: str = ""
    ad_text: str = ""
    ad_titles: list[str] = field(default_factory=list)
    categories: list[str] = field(default_factory=list)
    ad_ids: list[str] = field(default_factory=list)
    active_ad_count: int = 0
    start_date: str = ""
    ads: list[dict[str, Any]] = field(default_factory=list)
    # Evidence-backed Meta status. Only the run loop that actually queried the
    # Ad Library's active filter marks an advertiser VERIFIED_ACTIVE.
    meta_ads_status: str = config.META_ADS_NOT_VERIFIED
    meta_search_query: str = ""
    meta_search_url: str = ""
    meta_verified_at: str = ""


@dataclass
class BBBDirectoryResult:
    name: str
    url: str
    rating: str = ""
    accredited: bool = False
    phone: str = ""
    address: str = ""
    website: str = ""
    active: bool = True
    us_business: bool = True
    tob_text: str = ""
    business_id: str = ""
    snippet: str = ""


@dataclass
class BBBProfile:
    name: str
    url: str
    rating: str = ""
    accredited: bool = False
    phone: str = ""
    website: str = ""
    address: str = ""
    years_in_business: int | None = None
    principal_name: str = ""
    principal_title: str = ""
    us_business: bool = False
    active: bool = True
    source: str = "profile"


@dataclass
class WebsiteCrawl:
    url: str
    final_url: str = ""
    emails: list[str] = field(default_factory=list)
    owner_name: str = ""
    owner_title: str = ""
    pages_visited: list[str] = field(default_factory=list)
    title: str = ""
    phone: str = ""
    address: str = ""
    state: str = ""
    text: str = ""


@dataclass
class EmailVerification:
    email: str
    domain: str
    deliverable: bool
    method: str
    detail: str = ""
    mx_hosts: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Small shared helpers
# ---------------------------------------------------------------------------


def _accepts_keyword(func: Any, name: str) -> bool:
    """True when *func* accepts a keyword argument called *name*."""
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):
        return True
    if name in params:
        return True
    return any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


def human_delay(
    min_seconds: float | None = None,
    max_seconds: float | None = None,
    reason: str = "",
    stop_event: threading.Event | None = None,
) -> float:
    """
    Pause for a random human-like interval (4-12 seconds by default).

    Tests and callers can override ``min_seconds``/``max_seconds`` (or patch
    config) to zero; a zero-width range simply returns without sleeping. When
    ``stop_event`` is provided the pause wakes up immediately if the owner asks
    Jarvis to stop the hunt.
    """
    lo = config.SCRAPER_MIN_DELAY_SECONDS if min_seconds is None else min_seconds
    hi = config.SCRAPER_MAX_DELAY_SECONDS if max_seconds is None else max_seconds
    lo, hi = float(lo), float(hi)
    if hi < lo:
        lo, hi = hi, lo
    delay = random.uniform(lo, hi) if hi > 0 else 0.0
    if delay > 0:
        log.debug("Human pause %.1fs%s", delay, f" ({reason})" if reason else "")
        if stop_event is not None:
            stop_event.wait(delay)
        else:
            time.sleep(delay)
    return delay


def human_scroll(page: Any, steps: int | None = None) -> None:
    """Scroll the page in a few uneven wheel steps with tiny natural pauses."""
    count = steps if steps is not None else random.randint(2, 4)
    for _ in range(max(1, count)):
        try:
            if page.is_closed():
                return
            page.mouse.wheel(0, random.randint(380, 920))
            page.wait_for_timeout(random.randint(550, 1500))
        except Exception as exc:
            log.debug("Scroll interrupted: %s", exc)
            return


def _clean_text(value: Any) -> str:
    return re.sub(r"\s+", " ", unescape(str(value or ""))).strip()


def _strip_html_text(value: Any) -> str:
    """Strip tags/entities from strings like '<em>Next</em> Generation'."""
    raw = str(value or "").strip()
    if not raw:
        return ""
    if "<" in raw and ">" in raw:
        raw = BeautifulSoup(unescape(raw), "html.parser").get_text(" ", strip=False)
    return _clean_text(raw)


def extract_website_text(html: str, *, max_chars: int | None = None) -> str:
    """
    Strip HTML/JS/CSS from a company page and return clean plain text.

    Script/style/noscript/template/svg blocks are removed completely, visible
    text and the meta description are kept, and the result is capped at
    ``max_chars`` (``SCRAPER_MAX_WEBSITE_TEXT_CHARS`` = 2500 by default).
    """
    if not html:
        return ""
    limit = max(
        1,
        int(
            max_chars
            if max_chars is not None
            else getattr(config, "SCRAPER_MAX_WEBSITE_TEXT_CHARS", 2500)
        ),
    )
    soup = BeautifulSoup(html, "html.parser")
    parts: list[str] = []
    desc = soup.find("meta", attrs={"name": re.compile(r"^description$", re.I)})
    if desc and desc.get("content"):
        description = _clean_text(desc.get("content"))
        if description:
            parts.append(description)
    for tag in soup(["script", "style", "noscript", "template", "svg"]):
        tag.decompose()
    for line in soup.get_text("\n").splitlines():
        cleaned = _clean_text(line)
        if cleaned:
            parts.append(cleaned)
    return "\n".join(parts)[:limit].strip()


def _is_blocked_html(html: str) -> bool:
    """Detect common Cloudflare / robot challenge interstitials."""
    text = (html or "")[:120_000]
    lower = text.lower()
    title_match = re.search(r"<title[^>]*>(.*?)</title>", text, re.I | re.S)
    title = _clean_text(title_match.group(1)).lower() if title_match else ""
    if "just a moment" in title or "just a moment..." in lower:
        return True
    if "you have been blocked" in title or "attention required" in title:
        return True
    if "access denied" in title:
        return True
    if "cf-challenge" in lower or "challenge-platform" in lower:
        return True
    if "enable javascript and cookies to continue" in lower:
        return True
    if "verify you are human" in lower:
        return True
    return False


def _clean_phone(value: Any) -> str:
    """Normalize a US phone number to '(843) 358-2244' when possible."""
    raw = _strip_html_text(value)
    if not raw:
        return ""
    match = _PHONE_RE.search(raw)
    if not match:
        return raw[:40]
    digits = re.sub(r"\D", "", match.group(0))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"
    return _clean_text(match.group(0))


def _unwrap_redirect_url(url: Any) -> str:
    """Resolve l.facebook.com/l.php?u=... style redirects without network."""
    raw = str(url or "").strip()
    if not raw:
        return ""
    if raw.startswith("//"):
        raw = f"https:{raw}"
    for _ in range(2):
        try:
            parts = urlsplit(raw)
        except ValueError:
            return ""
        host = (parts.hostname or "").lower()
        if host.endswith("facebook.com") and parts.path.startswith("/l.php"):
            params = parse_qs(parts.query)
            target = (params.get("u") or params.get("url") or [""])[0]
            if target:
                raw = unescape(target)
                continue
        if host == "l.instagram.com":
            params = parse_qs(parts.query)
            target = (params.get("u") or [""])[0]
            if target:
                raw = unescape(target)
                continue
        break
    return _clean_text(raw)


def normalize_website_url(value: Any) -> str:
    """Return a clean https/http root URL for a company domain, or ''."""
    raw = _unwrap_redirect_url(value)
    if not raw:
        return ""
    if "://" not in raw:
        raw = f"https://{raw}"
    try:
        parts = urlsplit(raw)
    except ValueError:
        return ""
    if parts.scheme.lower() not in {"http", "https"}:
        return ""
    host = (parts.hostname or "").lower().rstrip(".")
    if host.startswith("www."):
        host = host[4:]
    if not host or "." not in host:
        return ""
    if not db.extract_domain(host):
        return ""
    scheme = parts.scheme.lower()
    netloc = host
    try:
        if parts.port and not (
            (scheme == "http" and parts.port == 80)
            or (scheme == "https" and parts.port == 443)
        ):
            netloc = f"{host}:{parts.port}"
    except ValueError:
        pass
    return f"{scheme}://{netloc}"


# ---------------------------------------------------------------------------
# Playwright browser session (stealth, realistic UA/viewport)
# ---------------------------------------------------------------------------

_STEALTH_INIT_SCRIPT = """
Object.defineProperty(navigator, 'webdriver', {get: () => undefined});
Object.defineProperty(navigator, 'languages', {get: () => ['en-US', 'en']});
Object.defineProperty(navigator, 'plugins', {get: () => [1, 2, 3, 4, 5]});
Object.defineProperty(navigator, 'mimeTypes', {get: () => [1, 2, 3]});
window.chrome = window.chrome || { runtime: {} };
try {
  const originalQuery = window.navigator.permissions && window.navigator.permissions.query;
  if (originalQuery) {
    window.navigator.permissions.query = (parameters) => (
      parameters && parameters.name === 'notifications'
        ? Promise.resolve({ state: Notification.permission })
        : originalQuery(parameters)
    );
  }
} catch (e) {}
"""

_LAUNCH_ARGS = [
    "--disable-blink-features=AutomationControlled",
    "--disable-dev-shm-usage",
    "--disable-gpu",
    "--no-first-run",
    "--no-default-browser-check",
    "--disable-background-timer-throttling",
]
if sys.platform.startswith("linux"):
    # Container/serverless Linux (Docker, Render, etc.) usually lacks the user
    # namespaces Chromium's sandbox needs; launch headless without it there.
    _LAUNCH_ARGS.append("--no-sandbox")
    _LAUNCH_ARGS.append("--disable-setuid-sandbox")


def _route_block_heavy(route: Any) -> None:
    try:
        if route.request.resource_type in {"image", "media", "font"}:
            route.abort()
        else:
            route.continue_()
    except Exception:
        try:
            route.continue_()
        except Exception:
            pass


class BrowserSession:
    """Context manager returning a stealth Chromium Playwright page."""

    def __init__(self, headless: bool | None = None) -> None:
        self.headless = config.SCRAPER_HEADLESS if headless is None else bool(headless)
        self._playwright: Any = None
        self._browser: Any = None
        self.context: Any = None
        self.page: Any = None
        self.user_agent = random.choice(config.SCRAPER_USER_AGENTS)
        self.viewport = {
            "width": random.randint(1280, 1600),
            "height": random.randint(820, 1000),
        }

    def __enter__(self) -> "BrowserSession":
        try:
            from playwright.sync_api import sync_playwright
        except ImportError as exc:
            raise ScraperError(
                "Playwright is not installed. Run: pip install -r requirements.txt"
            ) from exc

        try:
            self._playwright = sync_playwright().start()
            self._browser = self._playwright.chromium.launch(
                headless=self.headless,
                args=_LAUNCH_ARGS,
            )
        except Exception as exc:
            self.close()
            message = str(exc)
            if "Executable doesn't exist" in message or "playwright install" in message:
                raise ScraperError(
                    "Chromium is not installed for Playwright. Run once: "
                    "python -m playwright install chromium"
                ) from exc
            raise ScraperError(f"Could not launch Chromium: {message[:300]}") from exc

        try:
            self.context = self._browser.new_context(
                user_agent=self.user_agent,
                viewport=self.viewport,
                locale="en-US",
                timezone_id="America/New_York",
                extra_http_headers={
                    "Accept-Language": "en-US,en;q=0.9",
                    "DNT": "1",
                },
            )
            self.context.add_init_script(_STEALTH_INIT_SCRIPT)
            self.page = self.context.new_page()
            self.page.set_default_timeout(config.SCRAPER_NAV_TIMEOUT_MS)
            self.page.set_default_navigation_timeout(config.SCRAPER_NAV_TIMEOUT_MS)
            if config.SCRAPER_BLOCK_MEDIA:
                self.page.route("**/*", _route_block_heavy)
            return self
        except Exception as exc:
            self.close()
            raise ScraperError(f"Could not open browser page: {exc}") from exc

    def close(self) -> None:
        for closer in (
            lambda: self.context and self.context.close(),
            lambda: self._browser and self._browser.close(),
            lambda: self._playwright and self._playwright.stop(),
        ):
            try:
                closer()
            except Exception:
                pass
        self.context = None
        self._browser = None
        self._playwright = None
        self.page = None

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Step A: Meta Ad Library parsing & hunter
# ---------------------------------------------------------------------------

_HVAC_POSITIVE_RE = re.compile(
    r"\b(?:hvac|heating|cooling|air[\s-]?condition\w*|a/c|furnace|heat[\s-]?pump|"
    r"mechanical|refrigeration|duct\w*|boiler\w*|geo[\s-]?thermal|"
    r"ac\s+(?:repair|service|installation|replacement|maintenance))\b",
    re.I,
)
_TRADE_CATEGORY_RE = re.compile(
    r"\b(?:heating|air[\s-]?condition\w*|hvac|ventilat\w*|appliance\s+repair|"
    r"plumb\w*|electric\w*|contractor|mechanical|refrigeration)\b",
    re.I,
)
_NON_LOCAL_CATEGORY_RE = re.compile(
    r"\b(?:retail|brand|electronics?|motor\s+vehicle|school|university|artist|"
    r"industrial|household\s+supplies|residence|government|insurance|bank|"
    r"hotel|restaurant|news|media)\b",
    re.I,
)
_NON_LOCAL_NAME_RE = re.compile(
    r"\b(?:home\s+depot|lowe'?s|mr\.?\s*cool|infineon|homeserve|filtrete|"
    r"fluke|navien|openai|polaris|bry[\s-]?air|filterbuy|wellis|3m|amazon|"
    r"walmart|costco|best\s+buy|honeywell|carrier\s+corporation|"
    r"trane\s+technologies|lennox\s+international|google|nest|"
    r"academy|trade\s+school|training\s+center|university|college)\b",
    re.I,
)
_NON_LOCAL_DOMAINS = frozenset(
    {
        "homedepot.com", "lowes.com", "mrcooldiy.com", "infineon.com",
        "homeserve.com", "filtrete.com", "fluke.com", "navieninc.com",
        "polaris.com", "openai.com", "chatgpt.com", "bry-air.com",
        "filterbuy.com", "wellisairpure.com", "amazon.com", "walmart.com",
        "costco.com", "bestbuy.com", "honeywell.com", "carrier.com",
        "tranetechnologies.com", "lennox.com", "google.com", "nest.com",
        "homedepot.ca", "youtube.com", "play.google.com",
    }
)


def _snapshot_text(value: Any) -> str:
    if isinstance(value, dict):
        return str(value.get("text") or value.get("body") or "").strip()
    return str(value or "").strip()


def _first_meaningful_text(*values: Any, limit: int = 800) -> str:
    for value in values:
        text = _clean_text(_snapshot_text(value))
        if not text or ("{{" in text and "}}" in text):
            continue
        return text[:limit]
    return ""


def _extract_link_url_from_card(card: Any) -> str:
    if isinstance(card, dict):
        return str(card.get("link_url") or card.get("url") or "")
    return ""


def extract_website_from_ad(ad: dict[str, Any]) -> str:
    """Find the advertiser's own website hint from a normalized/raw Meta ad."""
    if not isinstance(ad, dict):
        return ""
    snapshot = ad.get("snapshot") if isinstance(ad.get("snapshot"), dict) else {}
    candidates: list[Any] = []
    for key in ("link_url", "website"):
        if snapshot.get(key):
            candidates.append(snapshot.get(key))
        if ad.get(key):
            candidates.append(ad.get(key))

    extra_links = snapshot.get("extra_links")
    if isinstance(extra_links, list):
        for item in extra_links:
            if isinstance(item, dict):
                candidates.append(item.get("link_url") or item.get("url"))
            else:
                candidates.append(item)

    for card in snapshot.get("cards") or []:
        if isinstance(card, dict):
            candidates.append(card.get("link_url"))
            candidates.append(card.get("url"))
            cards_extra = card.get("extra_links")
            if isinstance(cards_extra, list):
                candidates.extend(cards_extra)

    for raw in candidates:
        if not isinstance(raw, str) or not raw.strip():
            continue
        target = _unwrap_redirect_url(raw)
        if not target.lower().startswith(("http://", "https://")):
            continue
        normalized = normalize_website_url(target)
        if normalized:
            return normalized
    return ""


def normalize_meta_ad(ad: Any) -> dict[str, Any] | None:
    """Flatten one Meta Ad Library API ad into a stable dict."""
    if not isinstance(ad, dict):
        return None
    if ad.get("is_active") is False:
        return None
    snapshot = ad.get("snapshot") if isinstance(ad.get("snapshot"), dict) else {}

    page_name = _clean_text(
        ad.get("page_name") or snapshot.get("page_name") or ""
    )
    if not page_name:
        return None
    page_id = str(ad.get("page_id") or snapshot.get("page_id") or "").strip()
    archive_id = str(
        ad.get("ad_archive_id") or ad.get("ad_id") or ""
    ).strip()
    page_url = _clean_text(
        ad.get("page_profile_uri")
        or snapshot.get("page_profile_uri")
        or (f"https://www.facebook.com/{page_id}" if page_id else "")
    )

    body = _first_meaningful_text(snapshot.get("body"), snapshot.get("caption"))
    title = _first_meaningful_text(snapshot.get("title"))
    cards = snapshot.get("cards") if isinstance(snapshot.get("cards"), list) else []
    if not body:
        for card in cards:
            if isinstance(card, dict):
                body = _first_meaningful_text(card.get("body"))
                if body:
                    break
    if not title:
        for card in cards:
            if isinstance(card, dict):
                title = _first_meaningful_text(card.get("title"))
                if title:
                    break

    categories_raw = snapshot.get("page_categories") or ad.get("page_categories") or []
    categories: list[str] = []
    if isinstance(categories_raw, list):
        categories = [
            _clean_text(item) for item in categories_raw if _clean_text(item)
        ]

    raw_start = ad.get("start_date") or snapshot.get("start_date")
    start_date = ""
    if raw_start not in (None, ""):
        try:
            start_date = datetime.fromtimestamp(
                int(raw_start), tz=timezone.utc
            ).date().isoformat()
        except (TypeError, ValueError, OSError, OverflowError):
            start_date = str(raw_start)[:40]

    return {
        "archive_id": archive_id,
        "page_id": page_id,
        "page_name": page_name,
        "page_url": page_url,
        "website": extract_website_from_ad(ad),
        "body": body,
        "title": title,
        "categories": categories,
        "cta_text": _clean_text(snapshot.get("cta_text")),
        "start_date": start_date,
        "link_url": _clean_text(snapshot.get("link_url")),
    }


def _ad_dedupe_key(ad: dict[str, Any]) -> tuple[str, ...]:
    archive_id = str(ad.get("archive_id") or "").strip()
    if archive_id:
        return ("id", archive_id)
    return (
        "content",
        str(ad.get("page_id") or ad.get("page_name") or "").lower(),
        str(ad.get("body") or "")[:200].lower(),
        str(ad.get("title") or "")[:120].lower(),
        str(ad.get("start_date") or ""),
    )


def dedupe_meta_ads(ads: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[tuple[str, ...]] = set()
    unique: list[dict[str, Any]] = []
    for ad in ads:
        if not isinstance(ad, dict):
            continue
        key = _ad_dedupe_key(ad)
        if key in seen:
            continue
        seen.add(key)
        unique.append(ad)
    return unique


def extract_ads_from_payload(payload: Any) -> list[dict[str, Any]]:
    """
    Recursively find ``search_results_connection`` blocks in Meta JSON and
    normalize every ad inside them.
    """
    found: list[dict[str, Any]] = []

    def add_raw(raw: Any) -> None:
        normalized = normalize_meta_ad(raw)
        if normalized:
            found.append(normalized)

    def collect_connection(conn: Any) -> None:
        if not isinstance(conn, dict):
            return
        for edge in conn.get("edges") or []:
            if not isinstance(edge, dict):
                continue
            node = edge.get("node")
            if not isinstance(node, dict):
                continue
            collated = node.get("collated_results")
            if isinstance(collated, list):
                for raw in collated:
                    add_raw(raw)
            elif "snapshot" in node or "ad_archive_id" in node:
                add_raw(node)

    stack: list[Any] = [payload]
    visited = 0
    while stack and visited < 50_000:
        current = stack.pop()
        visited += 1
        if isinstance(current, dict):
            for key, value in current.items():
                if key == "search_results_connection":
                    collect_connection(value)
                elif isinstance(value, (dict, list)):
                    stack.append(value)
        elif isinstance(current, list):
            stack.extend(current)

    return dedupe_meta_ads(found)


def extract_ads_from_script_texts(script_texts: list[str]) -> list[dict[str, Any]]:
    ads: list[dict[str, Any]] = []
    for raw in script_texts:
        if not raw or "search_results_connection" not in raw:
            continue
        try:
            payload = json.loads(raw)
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            log.debug("Meta script JSON parse failed: %s", exc)
            continue
        ads.extend(extract_ads_from_payload(payload))
    return dedupe_meta_ads(ads)


def extract_ads_from_html(html: str) -> list[dict[str, Any]]:
    """Parse embedded JSON ad payloads from a saved Meta Ad Library page."""
    if not html:
        return []
    soup = BeautifulSoup(html, "html.parser")
    scripts: list[str] = []
    for tag in soup.find_all("script"):
        script_type = str(tag.get("type") or "").lower()
        raw = tag.string or tag.get_text() or ""
        if "search_results_connection" not in raw:
            continue
        if script_type in {"", "application/json"} or raw.lstrip().startswith(("{", "[")):
            scripts.append(raw)
    return extract_ads_from_script_texts(scripts)


def group_meta_ads(ads: list[dict[str, Any]]) -> list[MetaAdvertiser]:
    """Group unique ads by Meta advertiser page."""
    advertisers: dict[str, MetaAdvertiser] = {}
    order: list[str] = []
    if not isinstance(ads, (list, tuple)):
        return []
    for ad in ads:
        # Tolerate malformed scraper payloads (non-dict entries, odd field types)
        # without losing the valid advertisers in the same page.
        if not isinstance(ad, dict):
            continue
        page_name = _clean_text(ad.get("page_name"))
        if not page_name:
            continue
        key = str(ad.get("page_id") or "").strip() or page_name.lower()
        if key not in advertisers:
            advertisers[key] = MetaAdvertiser(
                page_id=str(ad.get("page_id") or ""),
                page_name=page_name,
                page_url=str(ad.get("page_url") or ""),
                website=normalize_website_url(ad.get("website") or ""),
            )
            order.append(key)
        adv = advertisers[key]
        if not adv.website and ad.get("website"):
            adv.website = normalize_website_url(ad.get("website"))
        if not adv.page_url and ad.get("page_url"):
            adv.page_url = str(ad.get("page_url"))
        if ad.get("archive_id"):
            adv.ad_ids.append(str(ad.get("archive_id")))
        title = _clean_text(ad.get("title"))
        if title and title not in adv.ad_titles:
            adv.ad_titles.append(title)
        raw_categories = ad.get("categories")
        if isinstance(raw_categories, str):
            raw_categories = [raw_categories]
        if not isinstance(raw_categories, (list, tuple)):
            raw_categories = []
        for category in raw_categories:
            if isinstance(category, str) and category and category not in adv.categories:
                adv.categories.append(category)
        if not adv.start_date and ad.get("start_date"):
            adv.start_date = str(ad.get("start_date"))
        body = _clean_text(ad.get("body"))
        if not adv.ad_text and body:
            adv.ad_text = body[:800]
        adv.ads.append(dict(ad))
        adv.active_ad_count = len(adv.ads)
    return [advertisers[key] for key in order]


def is_local_hvac_advertiser(advertiser: MetaAdvertiser) -> bool:
    """Cheap prefilter to drop national brands/retailers before BBB lookup."""
    name = _clean_text(advertiser.page_name)
    if not name:
        return False
    if _NON_LOCAL_NAME_RE.search(name):
        return False

    domain = db.extract_domain(advertiser.website)
    if domain:
        for blocked in _NON_LOCAL_DOMAINS:
            if domain == blocked or domain.endswith(f".{blocked}"):
                return False

    categories_text = " ".join(advertiser.categories)
    trade_category = bool(_TRADE_CATEGORY_RE.search(categories_text))
    if _NON_LOCAL_CATEGORY_RE.search(categories_text) and not trade_category:
        return False

    haystack = " ".join(
        [
            name,
            categories_text,
            advertiser.ad_text or "",
            " ".join(advertiser.ad_titles),
            domain,
        ]
    )
    return bool(_HVAC_POSITIVE_RE.search(haystack))


def build_meta_ads_url(query: str) -> str:
    params = {
        "active_status": "active",
        "ad_type": "all",
        "country": "US",
        "q": query,
        "search_type": "keyword_unordered",
        "media_type": "all",
        "locale": "en_US",
    }
    return f"https://www.facebook.com/ads/library/?{urlencode(params)}"


class MetaAdLibraryHunter:
    """Search Meta Ad Library in an existing Playwright page."""

    def __init__(
        self,
        page: Any,
        max_scrolls: int | None = None,
        stop_event: threading.Event | None = None,
        fast_mode: bool = False,
    ) -> None:
        self.page = page
        self.fast_mode = bool(fast_mode)
        if max_scrolls is None:
            max_scrolls = (
                config.SCRAPER_DISCOVERY_META_SCROLLS
                if self.fast_mode
                else config.SCRAPER_META_SCROLLS
            )
        self.max_scrolls = max(1, int(max_scrolls))
        self.stop_event = stop_event
        self.payloads: list[Any] = []
        self.last_search_evidence: dict[str, Any] = {}
        try:
            self.page.on("response", self._on_response)
        except Exception:
            log.debug("Could not attach Playwright response listener", exc_info=True)

    def _pause_ms(self, milliseconds: int) -> None:
        try:
            self.page.wait_for_timeout(max(0, int(milliseconds)))
        except Exception:
            time.sleep(max(0.0, int(milliseconds) / 1000.0))

    def _body_says_no_ads(self, timeout_ms: int = 750) -> bool:
        try:
            text = self.page.locator("body").inner_text(timeout=timeout_ms) or ""
        except Exception:
            return False
        return "no ads match" in str(text).lower()

    def _stopped(self) -> bool:
        return self.stop_event is not None and self.stop_event.is_set()

    def _on_response(self, response: Any) -> None:
        try:
            if len(self.payloads) >= 16:
                return
            request = response.request
            if request.resource_type not in {"xhr", "fetch"}:
                return
            headers = response.headers or {}
            content_type = str(headers.get("content-type") or "").lower()
            if "json" not in content_type:
                return
            text = response.text()
            if "search_results_connection" not in text:
                return
            self.payloads.append(json.loads(text))
        except Exception as exc:
            log.debug("Meta network payload ignored: %s", exc)

    def _collect_ads(self) -> list[dict[str, Any]]:
        scripts: list[str] = []
        try:
            scripts = self.page.locator(
                'script[type="application/json"]'
            ).all_text_contents()
        except Exception as exc:
            log.debug("Could not read Meta JSON scripts: %s", exc)
        ads = extract_ads_from_script_texts(scripts)
        for payload in list(self.payloads):
            ads.extend(extract_ads_from_payload(payload))
        return dedupe_meta_ads(ads)

    def fetch_query(self, query: str) -> list[dict[str, Any]]:
        self.payloads.clear()
        self.last_search_evidence = {}
        if self._stopped():
            return []
        url = build_meta_ads_url(query)
        log.info("Meta Ad Library search: %r", query)
        try:
            self.page.goto(
                url,
                wait_until="domcontentloaded",
                timeout=config.SCRAPER_NAV_TIMEOUT_MS,
            )
        except Exception as exc:
            raise ScraperError(f"Meta Ad Library navigation failed: {exc}") from exc
        if self._stopped():
            return []

        if self.fast_mode:
            self._pause_ms(config.SCRAPER_DISCOVERY_META_SETTLE_MS)
        else:
            human_delay(reason="Meta Ad Library results load", stop_event=self.stop_event)
        if self._stopped():
            return []
        ads = self._collect_ads()

        deadline = time.monotonic() + max(3, config.SCRAPER_CHALLENGE_WAIT_SECONDS)
        poll_count = 0
        while not ads and time.monotonic() < deadline and not self._stopped():
            poll_count += 1
            if self.fast_mode:
                self._pause_ms(config.SCRAPER_DISCOVERY_META_POLL_MS)
                ads = self._collect_ads()
                if not ads and self._body_says_no_ads(500):
                    break
            else:
                self.page.wait_for_timeout(1000)
                ads = self._collect_ads()
        if self._stopped():
            return []

        if not ads:
            if self._body_says_no_ads(2500):
                log.info("Meta Ad Library: no active ads matched %r", query)
            else:
                log.warning(
                    "Meta Ad Library returned no parseable ads for %r "
                    "(possible challenge/empty result).",
                    query,
                )
            self.last_search_evidence = {
                "query": query,
                "search_url": url,
                "active_status_filter": "active",
                "country": "US",
                "checked_at": _utc_now_iso(),
                "ads_returned": 0,
            }
            return []

        stagnant = 0
        for index in range(self.max_scrolls):
            if self._stopped():
                break
            before = len(ads)
            if self.fast_mode:
                human_scroll(self.page, steps=1)
                self._pause_ms(config.SCRAPER_DISCOVERY_META_POLL_MS)
            else:
                human_scroll(self.page)
                human_delay(
                    reason=f"Meta scroll batch {index + 1}",
                    stop_event=self.stop_event,
                )
            if self._stopped():
                break
            self.page.wait_for_timeout(350 if not self.fast_mode else 150)
            ads = self._collect_ads()
            if len(ads) > before:
                stagnant = 0
            elif not self.fast_mode:
                stagnant += 1
                if stagnant >= 2:
                    log.debug("Meta Ad Library stopped growing after scroll %s", index + 1)
                    break

        self.last_search_evidence = {
            "query": query,
            "search_url": url,
            "active_status_filter": "active",
            "country": "US",
            "checked_at": _utc_now_iso(),
            "ads_returned": len(ads),
        }
        log.info("Meta Ad Library query %r yielded %s ad(s)", query, len(ads))
        return ads


# ---------------------------------------------------------------------------
# Person / owner name helpers
# ---------------------------------------------------------------------------

_NAME_SUFFIX_WORDS = frozenset({"jr", "sr", "ii", "iii", "iv", "v"})
_NAME_TITLE_WORDS = (
    r"(?:Co[\s-]?Owner|Owner|Co[\s-]?Founder|Founder|President|CEO|"
    r"Chief\s+Executive\s+Officer|COO|CFO|Principal|Proprietor|"
    r"Managing\s+Partner|Partner|Managing\s+Member|General\s+Manager|"
    r"Operations\s+Manager|Office\s+Manager|Service\s+Manager|"
    r"Branch\s+Manager|Sales\s+Manager|Project\s+Manager|Manager|"
    r"Vice\s+President|VP|Director)"
)
_NAME_TOKEN = r"(?:[A-Z][a-zA-Z'\u2019\-]+|[A-Z]\.)"
_PERSON_NAME = (
    rf"{_NAME_TOKEN}(?:[ \t]+{_NAME_TOKEN}){{1,3}}"
    r"(?:[ \t]+(?:Jr|Sr|II|III|IV)\.?)?"
)
_TITLE_LINE_RE = re.compile(
    rf"^{_NAME_TITLE_WORDS}(?:\s*(?:&|and|/|,)\s*{_NAME_TITLE_WORDS})?$",
    re.IGNORECASE,
)
_ANY_NAME_LINE_RE = re.compile(
    r"^[A-Za-z][A-Za-z'\u2019.\-]+(?:\s+[A-Za-z][A-Za-z'\u2019.\-]+){1,2}"
    r"(?:\s+(?:Jr|Sr|II|III|IV)\.?)?$"
)
_NON_NAME_WORDS = frozenset(
    """
    about our your their the team staff meet contact us we welcome serving
    trusted local family owned operated certified licensed insured heating
    cooling air conditioning hvac plumbing electric electrical mechanical
    service services solutions company comfort home homes house energy
    contractor contractors construction repair repairs installation
    maintenance systems system group inc llc corp corporation co ltd and of
    for with near area county city state usa today call now free estimate
    estimates quote quotes schedule book online customer customers review
    reviews rated rating business businesses owners owner founder founders
    president ceo manager managers principal principals partner partners
    director directors vice general office operations sales project branch
    managing member read more learn view all new top best why how what when
    where who get start request click here see page site website privacy terms
    copyright rights reserved licensed bonded insured certified trained
    experienced professional professionals expert experts affordable reliable
    quality dedicated friendly honest trustworthy satisfaction guarantee
    commercial residential industrial emergency fast same day next your
    january february march april may june july august september october
    november december monday tuesday wednesday thursday friday saturday sunday
    """.split()
)
_TITLE_WORDS_I = rf"(?i:{_NAME_TITLE_WORDS})"
# Each entry: (pattern with group 1/2, True when the title comes first).
_NAME_TITLE_PATTERNS: tuple[tuple[re.Pattern[str], bool], ...] = (
    (
        re.compile(
            rf"({_PERSON_NAME})\s*(?:,|\||–|—|-|:|\n)\s*({_TITLE_WORDS_I})\b"
        ),
        False,
    ),
    (
        re.compile(rf"\b({_TITLE_WORDS_I})\s*[:\-–—]\s*({_PERSON_NAME})\b"),
        True,
    ),
    (
        re.compile(
            rf"\b(?i:Meet)[ \t]+({_PERSON_NAME})[ \t]*[,\-–—(][ \t]*({_TITLE_WORDS_I})\b"
        ),
        False,
    ),
    (
        re.compile(
            rf"({_PERSON_NAME})\s+(?i:is|serves\s+as|as)\s+"
            rf"(?:(?i:the|our|a|an)\s+)?({_TITLE_WORDS_I})\b"
        ),
        False,
    ),
    (
        re.compile(rf"\b({_TITLE_WORDS_I})[ \t]+({_PERSON_NAME})\b"),
        True,
    ),
)


def _titlecase_person_word(word: str) -> str:
    """Title-case one name token, keeping O'Brien / McDonald / Smith-Jones."""
    if word.lower() in {"jr", "sr"}:
        return word.capitalize()
    if word.lower() in {"ii", "iii", "iv", "v"}:
        return word.upper()

    def cap(part: str) -> str:
        if not part:
            return part
        if part.lower().startswith("mc") and len(part) > 3:
            return "Mc" + part[2].upper() + part[3:].lower()
        return part[0].upper() + part[1:].lower()

    pieces = re.split(r"(['\-\u2019])", word)
    return "".join(piece if piece in {"'", "-", "\u2019"} else cap(piece) for piece in pieces)


def normalize_person_name(value: Any) -> str:
    """Clean a person name and fix ALL CAPS / all-lowercase casing."""
    raw = _clean_text(value).replace("\u2019", "'")
    raw = re.sub(r"\s+", " ", raw).strip(" -–—,;:|")
    words = [word.strip(".,;:") for word in raw.split() if word.strip(".,;:")]
    normalized: list[str] = []
    for word in words:
        if (
            len(word) > 1
            and word[0].isupper()
            and any(ch.isupper() for ch in word[1:])
            and any(ch.islower() for ch in word[1:])
        ):
            normalized.append(word)  # preserve McDonald, O'Brien, DeLaCruz
        else:
            normalized.append(_titlecase_person_word(word))
    return " ".join(normalized)


def is_probable_person_name(name: Any) -> bool:
    """True when *name* looks like a real person's name rather than a company."""
    raw = _clean_text(name).replace("\u2019", "'")
    if not raw or len(raw) > 60:
        return False
    words = raw.split()
    if not (2 <= len(words) <= 5):
        return False
    core = list(words)
    if core[-1].lower().strip(".") in _NAME_SUFFIX_WORDS:
        core = core[:-1]
    if len(core) < 2:
        return False
    if all(len(word.strip(".")) <= 1 for word in core):
        return False
    for word in core:
        low = word.lower().strip(".")
        if low in _NON_NAME_WORDS or low in _STATE_NAMES:
            return False
        if any(ch.isdigit() for ch in word):
            return False
        if not re.fullmatch(r"[A-Za-z][A-Za-z'\u2019.\-]*", word):
            return False
        if word in {"&", "-", "|", "/"}:
            return False
    # A name should have at least two real (2+ letter) tokens or one initial.
    if sum(1 for word in core if len(word.strip(".")) >= 2) < 2:
        return False
    return True


def _normalize_title(value: Any) -> str:
    raw = _clean_text(value).replace("\u2019", "'")
    raw = re.sub(r"[\s\-_]+", " ", raw).strip(" ,;:|")
    if not raw:
        return ""
    acronyms = {"ceo", "cfo", "coo", "cto", "vp", "avp", "svp", "evp", "gm"}
    parts = [
        word.upper() if word.lower() in acronyms else word[:1].upper() + word[1:].lower()
        for word in raw.split()
    ]
    title = re.sub(r"\bCo (Owner|Founder|Partner)\b", r"Co-\1", " ".join(parts))
    return title


def _title_rank(title: str) -> int:
    low = (title or "").lower()
    if re.search(r"\b(?:owner|proprietor)\b", low):
        return 6
    if re.search(r"\bfounder\b", low):
        return 5
    if re.search(r"\b(?:president|ceo|chief executive|principal|partner|managing member)\b", low):
        return 4
    if re.search(r"\b(?:general manager|vice president|director|vp)\b", low):
        return 3
    if re.search(r"\bmanager\b", low):
        return 2
    return 1 if low else 0


def _add_person(
    people: list[dict[str, Any]],
    seen: set[tuple[str, str]],
    name: str,
    title: str,
) -> None:
    clean_name = normalize_person_name(name)
    if not is_probable_person_name(clean_name):
        return
    clean_title = _normalize_title(title)
    key = (clean_name.lower(), clean_title.lower())
    if key in seen:
        return
    seen.add(key)
    people.append({"name": clean_name, "title": clean_title})


def extract_people_from_text(text: str) -> list[dict[str, str]]:
    """
    Find ``Name, Title`` style people mentions in visible page text.

    Only owner/executive/manager titles are recognised so reviewer names,
    customer stories, and generic copy are ignored.
    """
    body = str(text or "").replace("\r\n", "\n").replace("\r", "\n")
    if not body.strip():
        return []
    people: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()

    # 1. Cards / bio lines where the title sits alone on the next line:
    #       Jane Doe
    #       Owner
    lines = [_clean_text(line) for line in body.split("\n")]
    lines = [line for line in lines if line]
    for index in range(1, len(lines)):
        current = lines[index].strip(" -–—,|")
        if not _TITLE_LINE_RE.match(current):
            continue
        previous = lines[index - 1].strip(" -–—,|")
        if not _ANY_NAME_LINE_RE.match(previous):
            continue
        _add_person(people, seen, previous, current)

    # 2. Inline patterns (comma/pipe/dash separated, title-first, "Meet ...").
    for pattern, title_first in _NAME_TITLE_PATTERNS:
        for match in pattern.finditer(body):
            if title_first:
                title, name = match.group(1), match.group(2)
            else:
                name, title = match.group(1), match.group(2)
            _add_person(people, seen, name, title)

    return people


def extract_owner_from_text(text: str) -> tuple[str, str]:
    """Pick the highest-ranking owner/executive/manager mention in *text*."""
    people = extract_people_from_text(text)
    if not people:
        return "", ""
    counts: dict[str, int] = {}
    for person in people:
        key = person["name"].lower()
        counts[key] = counts.get(key, 0) + 1
    best = max(
        people,
        key=lambda person: (
            _title_rank(person["title"]),
            counts.get(person["name"].lower(), 0),
        ),
    )
    return best["name"], best["title"]


def _pick_owner_from_people(people: list[dict[str, str]]) -> tuple[str, str]:
    """Pick the best person from a crawl-wide list of mentions."""
    if not people:
        return "", ""
    counts: dict[tuple[str, str], int] = {}
    for person in people:
        key = (person["name"].lower(), person["title"].lower())
        counts[key] = counts.get(key, 0) + 1
    best = max(
        people,
        key=lambda person: (
            _title_rank(person["title"]),
            counts.get((person["name"].lower(), person["title"].lower()), 0),
        ),
    )
    return best["name"], best["title"]


# ---------------------------------------------------------------------------
# Website fetching & email extraction
# ---------------------------------------------------------------------------

_PLACEHOLDER_LOCALS = frozenset(
    {
        "yourname", "youremail", "your", "name", "email", "user", "username",
        "example", "test", "firstname", "lastname", "first", "last",
    }
)
_OBFUSCATED_EMAIL_RE = re.compile(
    r"([A-Za-z0-9._%+\-]+)\s*(?:\[\s*at\s*\]|\(\s*at\s*\)|\{\s*at\s*\})\s*"
    r"([A-Za-z0-9\-]+(?:\s*(?:\[\s*dot\s*\]|\(\s*dot\s*\)|\{\s*dot\s*\})\s*[A-Za-z0-9\-]+)+)",
    re.IGNORECASE,
)
_OBFUSCATED_DOT_RE = re.compile(
    r"\s*(?:\[\s*dot\s*\]|\(\s*dot\s*\)|\{\s*dot\s*\})\s*", re.IGNORECASE
)


def _browser_request_headers(referer: str = "") -> dict[str, str]:
    headers = {
        "User-Agent": random.choice(config.SCRAPER_USER_AGENTS),
        "Accept": (
            "text/html,application/xhtml+xml,application/xml;q=0.9,"
            "image/avif,image/webp,*/*;q=0.8"
        ),
        "Accept-Language": "en-US,en;q=0.9",
        "Upgrade-Insecure-Requests": "1",
    }
    if referer:
        headers["Referer"] = referer
    return headers


def _http_get_html(
    session: Any,
    url: str,
    timeout: float | None = None,
    max_bytes: int | None = None,
    referer: str = "",
) -> tuple[str, str]:
    """GET a page as human-like HTML; raise ScraperBlocked/ScraperError."""
    timeout = float(timeout or config.SCRAPER_SITE_TIMEOUT_SECONDS)
    limit = int(max_bytes or config.SCRAPER_SITE_MAX_BYTES)
    try:
        response = session.get(
            url,
            headers=_browser_request_headers(referer),
            timeout=timeout,
            allow_redirects=True,
            stream=True,
        )
    except requests.RequestException as exc:
        raise ScraperError(f"Request failed for {url}: {exc}") from exc

    try:
        status = int(response.status_code)
        content_type = str(response.headers.get("Content-Type") or "").lower()
        final_url = str(response.url or url)
        chunks: list[bytes] = []
        size = 0
        for chunk in response.iter_content(chunk_size=32768):
            if not chunk:
                continue
            chunks.append(chunk)
            size += len(chunk)
            if size >= limit:
                break
    except requests.RequestException as exc:
        raise ScraperError(f"Could not read response from {url}: {exc}") from exc
    finally:
        try:
            response.close()
        except Exception:
            pass

    raw = b"".join(chunks)[:limit]
    html = ""
    for encoding in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            html = raw.decode(encoding)
            break
        except UnicodeDecodeError:
            continue

    lower = html[:20000].lower()
    if _is_blocked_html(html) or (
        status in {403, 429, 503}
        and ("captcha" in lower or "cloudflare" in lower or "just a moment" in lower)
    ):
        raise ScraperBlocked(f"Anti-bot challenge at {url} (HTTP {status})")
    if status >= 400:
        raise ScraperError(f"HTTP {status} for {url}")
    if content_type and not any(
        token in content_type
        for token in ("text/html", "application/xhtml", "text/plain")
    ):
        raise ScraperError(f"Non-HTML content ({content_type}) at {url}")
    return html, final_url


def _decode_cf_email(encoded: str) -> str:
    """Decode Cloudflare's ``data-cfemail`` XOR-obfuscated address."""
    try:
        data = bytes.fromhex(str(encoded or "").strip())
        if len(data) < 2:
            return ""
        key = data[0]
        return "".join(chr(byte ^ key) for byte in data[1:])
    except (ValueError, TypeError):
        return ""


def _deobfuscate_email_text(text: str) -> str:
    """Turn ``john [at] example [dot] com`` into a normal address."""

    def replace(match: re.Match[str]) -> str:
        domain = _OBFUSCATED_DOT_RE.sub(".", match.group(2))
        return f"{match.group(1)}@{domain}"

    return _OBFUSCATED_EMAIL_RE.sub(replace, text)


def is_usable_email(email: Any) -> bool:
    """Syntax/junk check for emails found in the wild (keeps free inboxes)."""
    value = str(email or "").strip().lower()
    if not value or len(value) > 254 or not _EMAIL_RE.match(value):
        return False
    local, _, domain = value.partition("@")
    if not local or not domain or len(local) > 64:
        return False
    if ".." in value or local.startswith(".") or local.endswith("."):
        return False
    if local in _PLACEHOLDER_LOCALS:
        return False
    if re.fullmatch(r"[0-9a-f]{24,}", local):
        return False
    if sum(ch.isdigit() for ch in local) > 8 and len(local) > 24:
        return False
    if any(domain.endswith(suffix) for suffix in _JUNK_EMAIL_SUFFIXES):
        return False
    for junk in _JUNK_EMAIL_DOMAINS:
        if domain == junk or domain.endswith(f".{junk}"):
            return False
    return True


def _collect_jsonld_emails(soup: BeautifulSoup) -> list[str]:
    emails: list[str] = []
    scripts = soup.find_all(
        "script", attrs={"type": re.compile(r"application/ld\+json", re.I)}
    )
    for script in scripts:
        raw = (script.string or script.get_text() or "").strip()
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            continue
        stack: list[Any] = [data]
        while stack:
            current = stack.pop()
            if isinstance(current, dict):
                for key, value in current.items():
                    if str(key).lower() == "email" and isinstance(value, str):
                        emails.append(value)
                    elif isinstance(value, (dict, list)):
                        stack.append(value)
            elif isinstance(current, list):
                stack.extend(current)
    return emails


def extract_emails_from_html(html: str, base_url: str = "") -> list[str]:
    """Extract unique, usable email addresses from an HTML page."""
    if not html:
        return []
    soup = BeautifulSoup(html, "html.parser")
    raw_candidates: list[str] = []

    for tag in soup.select("[data-cfemail]"):
        decoded = _decode_cf_email(str(tag.get("data-cfemail") or ""))
        if decoded:
            raw_candidates.append(decoded)

    for anchor in soup.find_all("a", href=True):
        href = str(anchor.get("href") or "").strip()
        if href.lower().startswith("mailto:"):
            address = unquote(href[7:].split("?", 1)[0]).strip()
            if address:
                raw_candidates.append(address)

    for attr in ("data-email", "data-mail", "data-contact-email"):
        for tag in soup.find_all(attrs={attr: True}):
            raw_candidates.append(str(tag.get(attr) or ""))

    raw_candidates.extend(_collect_jsonld_emails(soup))

    for tag in soup(["script", "style", "noscript", "template", "svg"]):
        tag.decompose()
    text = _deobfuscate_email_text(unescape(soup.get_text(" ", strip=True)))
    raw_candidates.extend(_TEXT_EMAIL_RE.findall(text))

    emails: list[str] = []
    seen: set[str] = set()
    for raw in raw_candidates:
        candidate = unquote(str(raw or "")).strip()
        if candidate.lower().startswith("mailto:"):
            candidate = candidate[7:]
        candidate = candidate.split("?", 1)[0].strip().strip("<>()[]{}\"'.,;:").lower()
        if not candidate or candidate in seen:
            continue
        if not is_usable_email(candidate):
            continue
        seen.add(candidate)
        emails.append(candidate)
    return emails


# ---------------------------------------------------------------------------
# Website crawling (homepage + about/team/contact pages)
# ---------------------------------------------------------------------------

_LINK_KEYWORDS: tuple[tuple[str, int], ...] = (
    ("our-team", 16),
    ("meet-the-team", 16),
    ("meet-our-team", 16),
    ("leadership", 15),
    ("owner", 14),
    ("team", 13),
    ("staff", 12),
    ("about", 12),
    ("management", 12),
    ("meet", 10),
    ("who-we-are", 10),
    ("our-story", 9),
    ("contact", 9),
    ("company", 8),
)
_EXCLUDED_LINK_SEGMENTS = (
    "privacy", "terms", "career", "employment", "job", "login", "signin",
    "sign-in", "cart", "checkout", "wp-admin", "wp-login", "feed", "sitemap",
    "blog", "news", "gallery", "financing", "promotion", "special", "coupon",
    "review", "testimonial", "portal", "payment", "bill-pay", "unsubscribe",
)


def _host_without_www(value: Any) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    if "://" not in raw:
        raw = f"//{raw}"
    try:
        host = (urlsplit(raw).hostname or "").strip().lower().rstrip(".")
    except ValueError:
        return ""
    return host[4:] if host.startswith("www.") else host


def _discover_site_links(html: str, base_url: str, limit: int = 3) -> list[str]:
    """Return same-site about/team/contact links ranked by usefulness."""
    if limit <= 0 or not html:
        return []
    soup = BeautifulSoup(html, "html.parser")
    base_host = _host_without_www(base_url)
    if not base_host:
        return []
    base_key = base_url.split("#", 1)[0].rstrip("/").lower()
    scored: list[tuple[int, int, int, str]] = []
    seen: set[str] = set()
    for order, anchor in enumerate(soup.find_all("a", href=True)):
        href = str(anchor.get("href") or "").strip()
        if not href or href.startswith(("#", "mailto:", "tel:", "javascript:", "data:")):
            continue
        try:
            absolute = urljoin(base_url, href)
        except ValueError:
            continue
        parts = urlsplit(absolute)
        if parts.scheme not in {"http", "https"}:
            continue
        if _host_without_www(absolute) != base_host:
            continue
        path = (parts.path or "/").lower()
        if re.search(
            r"\.(?:pdf|jpe?g|png|gif|webp|svg|zip|docx?|xlsx?|mp4|mp3|css|js|xml)$",
            path,
        ):
            continue
        if any(segment in path for segment in _EXCLUDED_LINK_SEGMENTS):
            continue
        anchor_text = _clean_text(anchor.get_text(" "))
        if not anchor_text:
            anchor_text = _clean_text(
                anchor.get("aria-label") or anchor.get("title") or ""
            )
        haystack = f"{path} {anchor_text.lower()}"
        score = 0
        for keyword, weight in _LINK_KEYWORDS:
            if keyword in haystack:
                score = max(score, weight)
        if score <= 0:
            continue
        canonical = urlunsplit(
            (parts.scheme, parts.netloc, parts.path or "/", parts.query, "")
        )
        key = canonical.rstrip("/").lower()
        if key == base_key or key in seen:
            continue
        seen.add(key)
        scored.append((score, len(path), order, canonical))
    scored.sort(key=lambda item: (-item[0], item[1], item[2]))
    return [item[3] for item in scored[:limit]]


def _fallback_contact_paths(base_url: str) -> list[str]:
    parts = urlsplit(base_url)
    root = f"{parts.scheme}://{parts.netloc}"
    return [
        urljoin(root, path)
        for path in ("/about", "/about-us", "/team", "/our-team", "/contact", "/contact-us")
    ]


def _fetch_site_home(session: Any, root: str, timeout: float) -> tuple[str, str]:
    """Fetch the homepage, trying scheme/www variants if the first fails."""
    parts = urlsplit(root)
    host = parts.hostname or ""
    variants: list[str] = [root]
    alt_scheme = "http" if parts.scheme == "https" else "https"
    variants.append(
        urlunsplit((alt_scheme, parts.netloc, parts.path or "/", parts.query, ""))
    )
    if host and not host.startswith("www."):
        variants.append(
            urlunsplit((parts.scheme, f"www.{parts.netloc}", parts.path or "/", parts.query, ""))
        )
    elif host.startswith("www."):
        variants.append(
            urlunsplit((parts.scheme, parts.netloc[4:], parts.path or "/", parts.query, ""))
        )
    errors: list[str] = []
    seen: set[str] = set()
    blocked_errors = 0
    for candidate in variants:
        if candidate in seen:
            continue
        seen.add(candidate)
        try:
            html, final_url = _http_get_html(
                session, candidate, timeout=timeout, max_bytes=config.SCRAPER_SITE_MAX_BYTES
            )
            if html:
                return html, final_url
            errors.append("empty response")
        except ScraperBlocked as exc:
            blocked_errors += 1
            errors.append(str(exc))
        except Exception as exc:
            errors.append(str(exc))
    if blocked_errors and blocked_errors == len(errors):
        raise ScraperBlocked(
            f"Company website is challenge-blocked at {root}: {'; '.join(errors)[:240]}"
        )
    raise ScraperError(f"Could not load {root}: {'; '.join(errors)[:300]}")


def _page_title(soup: BeautifulSoup) -> str:
    tag = soup.find("title")
    return _clean_text(tag.get_text(" "))[:200] if tag else ""


def _people_from_html(html: str) -> list[dict[str, str]]:
    soup = BeautifulSoup(html, "html.parser")
    parts = [soup.get_text("\n")]
    desc = soup.find("meta", attrs={"name": re.compile(r"^description$", re.I)})
    if desc and desc.get("content"):
        parts.append(str(desc.get("content")))
    return extract_people_from_text("\n".join(parts))


def _visible_html_lines(html: str) -> list[str]:
    """Readable text lines from a company page (scripts/styles removed)."""
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript", "template", "svg"]):
        tag.decompose()
    lines = [_clean_text(line) for line in soup.get_text("\n").splitlines()]
    return [line for line in lines if line]


def _phone_from_html(html: str) -> str:
    """Extract a company phone from tel: links, JSON-LD or visible page text."""
    if not html:
        return ""
    soup = BeautifulSoup(html, "html.parser")

    def ten_digit(value: str) -> str:
        candidate = _clean_phone(value)
        return candidate if len(re.sub(r"\D", "", candidate)) == 10 else ""

    for anchor in soup.find_all("a", href=True):
        href = str(anchor.get("href") or "").strip()
        if href.lower().startswith("tel:"):
            candidate = ten_digit(unquote(href[4:]))
            if candidate:
                return candidate
    for obj in _iter_jsonld_objects(soup):
        raw_phone = obj.get("telephone")
        if isinstance(raw_phone, list):
            raw_phone = raw_phone[0] if raw_phone else ""
        candidate = ten_digit(str(raw_phone or ""))
        if candidate:
            return candidate
    for match in _PHONE_RE.finditer(soup.get_text(" ")):
        candidate = ten_digit(match.group(0))
        if candidate:
            return candidate
    return ""


def _address_from_html(html: str) -> tuple[str, str]:
    """Extract a US postal address + state from JSON-LD or visible page text."""
    if not html:
        return "", ""
    soup = BeautifulSoup(html, "html.parser")
    for obj in _iter_jsonld_objects(soup):
        raw_address = obj.get("address")
        if not raw_address:
            continue
        full, state = _format_postal_address(raw_address)
        if full:
            resolved = state or _address_state(full)
            return full, resolved
    return _address_from_lines(_visible_html_lines(html))


def crawl_company_website(
    website: str,
    session: Any = None,
    max_pages: int | None = None,
    timeout: float | None = None,
) -> WebsiteCrawl:
    """
    Crawl a company homepage plus about/team/leadership/contact pages.

    Collects published emails, owner/manager mentions, and clean plain website
    text capped to ``SCRAPER_MAX_WEBSITE_TEXT_CHARS``. Network failures on
    secondary pages are non-fatal; a blocked/unreachable homepage raises
    ScraperError/ScraperBlocked so the caller skips the lead (strict grounding:
    no email copy is generated from missing website data).
    """
    root = normalize_website_url(website)
    if not root:
        raise ScraperError(f"Invalid company website: {website!r}")
    pages_limit = max(1, int(max_pages or config.SCRAPER_MAX_SITE_PAGES))
    request_timeout = float(timeout or config.SCRAPER_SITE_TIMEOUT_SECONDS)
    owns_session = session is None
    http = session if session is not None else requests.Session()
    crawl = WebsiteCrawl(url=root, final_url=root)
    all_emails: list[str] = []
    all_people: list[dict[str, str]] = []
    email_seen: set[str] = set()
    site_phone = ""
    site_address = ""
    site_state = ""
    text_parts: list[str] = []
    text_length = 0
    text_limit = max(
        int(
            getattr(
                config,
                "SCRAPER_MAX_WEBSITE_TEXT_CHARS",
                2500,
            )
        ),
        int(getattr(config, "SCRAPER_MIN_WEBSITE_TEXT_CHARS", 100)),
    )

    def absorb(html: str, page_url: str) -> None:
        nonlocal site_phone, site_address, site_state, text_length
        del page_url
        for email in extract_emails_from_html(html):
            if email not in email_seen:
                email_seen.add(email)
                all_emails.append(email)
        all_people.extend(_people_from_html(html))
        if not site_phone:
            site_phone = _phone_from_html(html)
        if not site_address:
            found_address, found_state = _address_from_html(html)
            if found_address:
                site_address = found_address
                site_state = found_state or _address_state(found_address)
        # Clean plain text for strict LLM grounding; cap the crawl-wide total.
        if text_length < text_limit:
            page_text = extract_website_text(html, max_chars=text_limit)
            if page_text:
                separator = "\n" if text_parts else ""
                room = text_limit - text_length - len(separator)
                if room > 0:
                    chunk = page_text[:room]
                    if chunk:
                        text_parts.append(chunk)
                        text_length += len(separator) + len(chunk)

    try:
        human_delay(reason="company website visit")
        home_html, home_final = _fetch_site_home(http, root, request_timeout)
        crawl.final_url = home_final
        crawl.pages_visited.append(home_final)
        crawl.title = _page_title(BeautifulSoup(home_html, "html.parser"))
        absorb(home_html, home_final)

        queue = _discover_site_links(home_html, home_final, pages_limit - 1)
        if len(queue) < pages_limit - 1:
            for fallback in _fallback_contact_paths(home_final):
                if fallback not in queue and fallback not in crawl.pages_visited:
                    queue.append(fallback)
                if len(queue) >= pages_limit - 1:
                    break

        queued_keys = {link.rstrip("/").lower() for link in queue}
        visited_keys = {link.rstrip("/").lower() for link in crawl.pages_visited}
        while queue and len(crawl.pages_visited) < pages_limit:
            next_url = queue.pop(0)
            key = next_url.rstrip("/").lower()
            if key in visited_keys:
                continue
            visited_keys.add(key)
            human_delay(reason="company website page visit")
            try:
                page_html, page_final = _http_get_html(
                    http,
                    next_url,
                    timeout=request_timeout,
                    max_bytes=config.SCRAPER_SITE_MAX_BYTES,
                    referer=home_final,
                )
            except Exception as exc:
                log.debug("Website page skipped (%s): %s", next_url, exc)
                continue
            if not page_html:
                continue
            crawl.pages_visited.append(page_final)
            absorb(page_html, page_final)
            # Follow deeper team/about links found on an about page, budget permitting.
            for deeper in _discover_site_links(page_html, page_final, pages_limit):
                deep_key = deeper.rstrip("/").lower()
                if deep_key not in queued_keys and deep_key not in visited_keys:
                    queued_keys.add(deep_key)
                    queue.append(deeper)
    finally:
        if owns_session:
            try:
                http.close()
            except Exception:
                pass

    crawl.emails = all_emails
    crawl.owner_name, crawl.owner_title = _pick_owner_from_people(all_people)
    crawl.phone = site_phone
    crawl.address = site_address
    crawl.state = site_state
    crawl.text = "\n".join(text_parts)[:text_limit].strip()
    log.debug(
        "Crawled %s: %s page(s), %s email(s), owner=%r, phone=%r, state=%r",
        root,
        len(crawl.pages_visited),
        len(crawl.emails),
        crawl.owner_name,
        crawl.phone,
        crawl.state,
    )
    return crawl


# ---------------------------------------------------------------------------
# High-volume discovery helpers: cheap qualification + one-page contact probe
# ---------------------------------------------------------------------------

_US_STATE_NAME_RE = re.compile(
    r"\b(?:"
    + "|".join(
        re.escape(name)
        for name in sorted(config.US_STATE_CODES, key=len, reverse=True)
    )
    + r")\b",
    re.IGNORECASE,
)
_FOREIGN_LOCATION_RE = re.compile(
    r"\b(?:canada|ontario|british\s+columbia|alberta|manitoba|saskatchewan|"
    r"nova\s+scotia|new\s+brunswick|newfoundland|quebec|qu[eé]bec|"
    r"united\s+kingdom|england|scotland|wales|australia|new\s+zealand|"
    r"india|pakistan|philippines|south\s+africa|mexico|germany|france)\b",
    re.IGNORECASE,
)
_FOREIGN_POSTAL_RE = re.compile(
    r"\b(?:[A-Z]\d[A-Z]\s?\d[A-Z]\d|[A-Z]{1,2}\d[A-Z\d]?\s?\d[A-Z]{2})\b"
)
_US_POSTAL_RE = re.compile(r"\b\d{5}(?:-\d{4})?\b")
_US_PHONE_TEXT_RE = re.compile(
    r"(?<!\d)(?:\+?1[\s.\-]?)?(?:\(\d{3}\)|\d{3})[\s.\-]?\d{3}[\s.\-]?\d{4}(?!\d)"
)


def _clean_us_state_set(values: Any) -> set[str]:
    return {state for state in (normalize_us_state(item) for item in values or []) if state}


def extract_us_location_from_text(text: Any) -> tuple[set[str], str]:
    """Cheaply read explicit US state names/codes and a major city from copy.

    Only unambiguous evidence counts: full state names, comma/zip-qualified
    two-letter codes, and major city names. This deliberately never guesses a
    state from a bare two-letter word such as ``IN`` or ``OR``.
    """
    raw = _clean_text(text)
    if not raw:
        return set(), ""
    states: set[str] = set()
    for match in _US_STATE_NAME_RE.finditer(raw):
        state = normalize_us_state(match.group(0))
        if state:
            states.add(state)
    for state in re.findall(r",\s*([A-Z]{2})(?=\s+\d{5}\b|\s*[,;.]|\s*$)", raw):
        if state in _US_STATES:
            states.add(state)
    for state in re.findall(r"\b([A-Z]{2})\s+\d{5}(?:-\d{4})?\b", raw):
        if state in _US_STATES:
            states.add(state)

    city_found = ""
    lowered = raw.lower()
    for city, state in _MAJOR_US_CITIES:
        if re.search(rf"\b{re.escape(city.lower())}\b", lowered):
            states.add(state)
            if not city_found:
                city_found = city
    if len(states) != 1:
        city_found = ""
    return states, city_found


def _city_from_address(address: Any) -> str:
    raw = _clean_text(address)
    if not raw:
        return ""
    match = re.search(
        r",\s*([^,]+?)\s*,\s*([A-Z]{2})\s+\d{5}(?:-\d{4})?\b", raw
    )
    if match:
        return match.group(1).strip(" ,")
    match = re.search(r",\s*([^,]+?)\s+([A-Z]{2})\s+\d{5}(?:-\d{4})?\b", raw)
    return match.group(1).strip(" ,") if match else ""


def _phone_from_text(text: Any) -> str:
    for match in _US_PHONE_TEXT_RE.finditer(str(text or "")):
        candidate = _clean_phone(match.group(0))
        if len(re.sub(r"\D", "", candidate)) == 10:
            return candidate
    return ""


def _primary_business_email(emails: list[str], ad_text: str = "") -> str:
    """Pick the first quickly available business email (verification is later)."""
    for email in list(emails or []) + _extract_emails_from_text(ad_text):
        candidate = _clean_text(email).lower()
        if is_usable_email(candidate):
            return candidate
    return ""


def _extract_emails_from_text(text: Any) -> list[str]:
    raw = _deobfuscate_email_text(str(text or ""))
    found: list[str] = []
    for match in _TEXT_EMAIL_RE.finditer(raw):
        value = match.group(0).strip(".,;:()[]<>").lower()
        if value not in found:
            found.append(value)
    return found


def fetch_company_homepage(
    website: str,
    session: Any = None,
    timeout: float | None = None,
    max_bytes: int | None = None,
) -> WebsiteCrawl:
    """One best-effort homepage GET for lightweight discovery contact collection.

    No human delay, retries, link discovery, or secondary pages. The caller
    treats every exception as an optional-data miss, never as a rejection.
    """
    root = normalize_website_url(website)
    if not root:
        raise ScraperError(f"Invalid company website: {website!r}")
    request_timeout = float(
        timeout
        if timeout is not None
        else getattr(config, "SCRAPER_DISCOVERY_HOMEPAGE_TIMEOUT_SECONDS", 3)
    )
    limit = int(
        max_bytes
        if max_bytes is not None
        else getattr(config, "SCRAPER_DISCOVERY_HOMEPAGE_MAX_BYTES", 350_000)
    )
    owns_session = session is None
    http = session if session is not None else requests.Session()
    try:
        html, final_url = _http_get_html(
            http, root, timeout=request_timeout, max_bytes=limit
        )
    finally:
        if owns_session:
            try:
                http.close()
            except Exception:
                pass
    crawl = WebsiteCrawl(url=root, final_url=final_url or root)
    if not html:
        return crawl
    crawl.pages_visited.append(crawl.final_url)
    crawl.title = _page_title(BeautifulSoup(html, "html.parser"))
    crawl.emails = extract_emails_from_html(html)
    people = _people_from_html(html)
    crawl.owner_name, crawl.owner_title = _pick_owner_from_people(people)
    crawl.phone = _phone_from_html(html)
    crawl.address, crawl.state = _address_from_html(html)
    if crawl.address and not crawl.state:
        crawl.state = _address_state(crawl.address)
    max_text = max(100, int(getattr(config, "SCRAPER_MAX_WEBSITE_TEXT_CHARS", 2500)))
    crawl.text = extract_website_text(html, max_chars=max_text).strip()
    return crawl


# ---------------------------------------------------------------------------
# Step B: BBB.org search parsing & verification
# ---------------------------------------------------------------------------

BBB_BASE_URL = "https://www.bbb.org"
BBB_SEARCH_API_URL = "https://www.bbb.org/api/search"
BBB_SEARCH_PAGE_URL = "https://www.bbb.org/search"
BBB_MATCH_THRESHOLD = 0.82


def build_bbb_search_url(query: str) -> str:
    params = {"find_country": "USA", "find_text": query, "page": 1}
    return f"{BBB_SEARCH_PAGE_URL}?{urlencode(params)}"


def normalize_bbb_rating(value: Any) -> str:
    """Normalize BBB letter grades like 'a+' -> 'A+' and keep NR."""
    raw = _clean_text(value).upper().replace(" ", "")
    if raw in {"N/R", "NR", "NOTRATED"}:
        return "NR"
    match = re.fullmatch(r"([ABCDF])([+-])?", raw)
    if match:
        return f"{match.group(1)}{match.group(2) or ''}"
    return ""


def _is_out_of_business_flag(value: Any) -> bool:
    if value is None or value is False:
        return False
    if value is True:
        return True
    text = _clean_text(value).lower()
    return bool(text) and text not in {"n", "no", "false", "0", "none", "active", "null"}


def parse_bbb_search_row(row: Any) -> BBBDirectoryResult | None:
    """Turn one /api/search JSON result into a directory result."""
    if not isinstance(row, dict):
        return None
    name = _strip_html_text(row.get("businessName") or row.get("name") or "")
    report = str(row.get("reportUrl") or row.get("url") or "").strip()
    if not name or not report:
        return None
    url = urljoin(f"{BBB_BASE_URL}/", report)
    path = urlsplit(url).path.lower()
    if "/profile/" not in path or "leave-a-review" in path:
        return None

    raw_phones = row.get("phone")
    raw_phone = ""
    if isinstance(raw_phones, list):
        raw_phone = next((str(p) for p in raw_phones if _clean_phone(p)), "")
    elif raw_phones:
        raw_phone = str(raw_phones)
    phone = _clean_phone(raw_phone)

    street = _clean_text(row.get("address"))
    city = _clean_text(row.get("city"))
    state = _clean_text(row.get("state")).upper()
    postal = _clean_text(row.get("postalcode"))
    mid = ", ".join(part for part in (street, city) if part)
    tail = " ".join(part for part in (state, postal) if part)
    address = f"{mid}, {tail}" if mid and tail else (mid or tail)

    tob_text = _clean_text(row.get("tobText"))
    if not tob_text:
        categories = row.get("categories")
        if isinstance(categories, list):
            tob_text = ", ".join(
                _clean_text(cat.get("name"))
                for cat in categories
                if isinstance(cat, dict) and cat.get("name")
            )

    us_business = (
        state in _US_STATES
        or path.startswith("/us/")
        or _clean_text(row.get("country")).upper() in {"US", "USA"}
    )
    active = not (
        _is_out_of_business_flag(row.get("outOfBusinessStatus"))
        or _is_out_of_business_flag(row.get("isOutOfBusiness"))
    )
    accredited = bool(
        row.get("bbbMember") or row.get("accredited") or row.get("isAccredited")
    )
    return BBBDirectoryResult(
        name=name,
        url=url,
        rating=normalize_bbb_rating(row.get("rating")),
        accredited=accredited,
        phone=phone,
        address=address,
        website="",
        active=active,
        us_business=us_business,
        tob_text=tob_text[:120],
        business_id=str(row.get("businessId") or "")[:40],
    )


def parse_bbb_search_payload(payload: Any) -> list[BBBDirectoryResult]:
    """Parse BBB's front-end JSON search response."""
    if not isinstance(payload, dict):
        return []
    rows = payload.get("results")
    if not isinstance(rows, list):
        return []
    results: list[BBBDirectoryResult] = []
    seen: set[str] = set()
    for row in rows:
        parsed = parse_bbb_search_row(row)
        if parsed is None or parsed.url in seen:
            continue
        seen.add(parsed.url)
        results.append(parsed)
    return results


def parse_bbb_search_html(html: str) -> list[BBBDirectoryResult]:
    """Best-effort parser for the browser-rendered BBB search page."""
    if not html:
        return []
    if _is_blocked_html(html):
        raise ScraperBlocked("BBB search page is showing an anti-bot challenge")
    soup = BeautifulSoup(html, "html.parser")
    results: list[BBBDirectoryResult] = []
    seen: set[str] = set()
    for anchor in soup.find_all("a", href=True):
        href = str(anchor.get("href") or "")
        if "/profile/" not in href.lower():
            continue
        url = urljoin(f"{BBB_BASE_URL}/", href)
        parts = urlsplit(url)
        base_path = re.sub(
            r"/(?:leave-a-review|write-a-review|reviews?)/?$",
            "",
            parts.path.rstrip("/"),
            flags=re.I,
        )
        if "/profile/" not in base_path.lower():
            continue
        key = base_path.lower()
        if key in seen:
            continue
        url = urlunsplit((parts.scheme, parts.netloc, base_path, "", ""))
        name = _clean_text(anchor.get_text(" "))
        if not name:
            slug = base_path.rsplit("/", 1)[-1]
            slug = re.sub(r"-\d{4,}-\d+$", "", slug)
            name = _clean_text(slug.replace("-", " ").title())
        if not name:
            continue

        card_text = name
        container = anchor
        for _ in range(6):
            parent = container.parent
            if parent is None or getattr(parent, "name", None) in (None, "[document]", "body", "html"):
                break
            targets: set[str] = set()
            for link in parent.find_all("a", href=re.compile(r"/profile/", re.I)):
                link_href = str(link.get("href") or "")
                if not link_href:
                    continue
                target_parts = urlsplit(urljoin(f"{BBB_BASE_URL}/", link_href))
                target_path = re.sub(
                    r"/(?:leave-a-review|write-a-review|reviews?)/?$",
                    "",
                    target_parts.path.rstrip("/"),
                    flags=re.I,
                )
                targets.add(
                    f"{target_parts.scheme}://{target_parts.netloc}{target_path}".lower()
                )
            if len(targets) > 1:
                break
            text = _clean_text(parent.get_text(" "))
            if not text:
                break
            container = parent
            card_text = text
            if _PHONE_RE.search(text) or len(text) > 1000:
                break

        phone = ""
        phone_match = _PHONE_RE.search(card_text)
        if phone_match:
            phone = _clean_phone(phone_match.group(0))
        rating = ""
        rating_match = re.search(
            r"(?:rated|rating)\s*:?\s*([A-F][+-]?|NR)(?![A-Za-z0-9])", card_text, re.I
        )
        if rating_match:
            rating = normalize_bbb_rating(rating_match.group(1))
        if not rating:
            grade_match = re.search(
                r"(?<![A-Za-z0-9])([A-F][+-])(?![A-Za-z0-9])", card_text
            )
            if grade_match:
                rating = normalize_bbb_rating(grade_match.group(1))

        low = card_text.lower()
        accredited = (
            "accredited business" in low
            or "accredited since" in low
            or "bbb accredited" in low
        ) and "not accredited" not in low and "not bbb accredited" not in low
        active = "out of business" not in low
        results.append(
            BBBDirectoryResult(
                name=name,
                url=url,
                rating=rating,
                accredited=accredited,
                phone=phone,
                address="",
                website="",
                active=active,
                us_business=urlsplit(url).path.lower().startswith("/us/"),
                business_id="",
            )
        )
        seen.add(key)
    return results


def _company_name_variants(company_name: str) -> list[str]:
    """Generate 1-3 conservative search variants from a Meta page name."""
    raw = _clean_text(company_name)
    if not raw:
        return []
    variants: list[str] = []
    seen: set[str] = set()

    def add(value: str) -> None:
        cleaned = _clean_text(value).strip(" -–—|,;:")
        key = cleaned.casefold()
        if cleaned and key not in seen:
            seen.add(key)
            variants.append(cleaned)

    add(raw)
    if "(" in raw:
        add(re.sub(r"\([^)]*\)", " ", raw))
    parts = re.split(r"\s+[|–—]\s+|\s+-\s+", raw)
    if len(parts) > 1:
        first = _clean_text(parts[0])
        if len(first.split()) >= 2 or len(first) >= 8:
            add(first)
    if raw.lower().startswith("the "):
        add(raw[4:])
    return variants[:3]


def _phrase_contains(haystack: str, needle: str) -> bool:
    return f" {needle} " in f" {haystack} "


def score_company_name_match(
    bbb_name: str, candidate_names: str | list[str] | tuple[str, ...]
) -> float:
    """Similarity (0-1) between a BBB business name and Meta page name(s)."""
    normalized_bbb = db.normalize_company_name(bbb_name)
    if not normalized_bbb:
        return 0.0
    if isinstance(candidate_names, str):
        raw_variants: list[str] = _company_name_variants(candidate_names)
    else:
        raw_variants = list(candidate_names)
    bbb_tokens = set(normalized_bbb.split())
    best = 0.0
    for raw_variant in raw_variants:
        variant = db.normalize_company_name(raw_variant)
        if not variant:
            continue
        if normalized_bbb == variant:
            score = 1.0
        else:
            short, long_ = (
                (normalized_bbb, variant)
                if len(normalized_bbb) <= len(variant)
                else (variant, normalized_bbb)
            )
            short_tokens = short.split()
            if (
                _phrase_contains(long_, short)
                and len(short_tokens) >= 2
                and len(short) >= 6
            ):
                score = 0.9 + 0.09 * (len(short) / max(1, len(long_)))
            else:
                variant_tokens = set(variant.split())
                union = bbb_tokens | variant_tokens
                intersection = bbb_tokens & variant_tokens
                jaccard = len(intersection) / len(union) if union else 0.0
                coverage = len(intersection) / max(1, min(len(bbb_tokens), len(variant_tokens)))
                ratio = SequenceMatcher(None, normalized_bbb, variant).ratio()
                score = 0.5 * ratio + 0.25 * jaccard + 0.25 * coverage
        best = max(best, score)
    return round(min(1.0, best), 4)


def select_best_bbb_result(
    results: list[BBBDirectoryResult],
    candidate_names: str | list[str] | tuple[str, ...],
    threshold: float = BBB_MATCH_THRESHOLD,
) -> BBBDirectoryResult | None:
    """Choose the strongest active US BBB match above *threshold*."""
    best: BBBDirectoryResult | None = None
    best_score = 0.0
    best_tie = (False, False)
    for result in results:
        if not result.us_business or not result.active:
            continue
        if not result.url or "/profile/" not in urlsplit(result.url).path.lower():
            continue
        score = score_company_name_match(result.name, candidate_names)
        if score < threshold:
            continue
        tie = (bool(result.rating), bool(result.phone))
        if (
            best is None
            or score > best_score + 0.01
            or (abs(score - best_score) <= 0.01 and tie > best_tie)
        ):
            best, best_score, best_tie = result, score, tie
    return best


_CITY_STATE_ZIP_RE = re.compile(
    r"^([A-Za-z][A-Za-z .'\-]{1,38}),\s*([A-Z]{2})\s+(\d{5}(?:-\d{4})?)$"
)
_INLINE_ADDRESS_RE = re.compile(
    r"^(\d{1,6}\s+.+?),\s*([A-Za-z][A-Za-z .'\-]{1,38}),\s*"
    r"([A-Z]{2})\s+(\d{5}(?:-\d{4})?)$"
)
_JSONLD_SKIP_TYPE_WORDS = (
    "review", "person", "breadcrumb", "website", "searchaction", "rating",
)


def _iter_jsonld_objects(soup: BeautifulSoup) -> Iterator[dict[str, Any]]:
    scripts = soup.find_all(
        "script", attrs={"type": re.compile(r"application/ld\+json", re.I)}
    )
    for script in scripts:
        raw = (script.string or script.get_text() or "").strip()
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            continue
        stack: list[Any] = [data]
        while stack:
            current = stack.pop()
            if isinstance(current, dict):
                yield current
                graph = current.get("@graph")
                if isinstance(graph, list):
                    stack.extend(graph)
            elif isinstance(current, list):
                stack.extend(current)


def _jsonld_people(obj: dict[str, Any]) -> list[tuple[str, str, int]]:
    """Extract founder/owner/employee people from a JSON-LD object."""
    people: list[tuple[str, str, int]] = []
    for field_name in (
        "founder", "founders", "owner", "owners", "employee", "employees",
        "member", "members", "principal",
    ):
        raw = obj.get(field_name)
        if not raw:
            continue
        items = raw if isinstance(raw, list) else [raw]
        for item in items:
            if isinstance(item, str):
                name = item
                title = "Founder" if "founder" in field_name else ""
            elif isinstance(item, dict):
                type_text = str(item.get("@type") or "").lower()
                if "organization" in type_text:
                    continue
                name = str(item.get("name") or "")
                title = str(item.get("jobTitle") or item.get("roleName") or "")
                if "founder" in field_name and not title:
                    title = "Founder"
            else:
                continue
            clean_name = normalize_person_name(name)
            if not is_probable_person_name(clean_name):
                continue
            clean_title = _normalize_title(title)
            people.append((clean_name, clean_title, _title_rank(clean_title)))
    return people


def _state_from_address(address: str) -> str:
    match = re.search(r",\s*([A-Za-z]{2})\s+\d{5}(?:-\d{4})?\b", address or "")
    return match.group(1).upper() if match else ""


def _address_state(address: str) -> str:
    """Best-effort 2-letter state extraction from a US address line."""
    state = _state_from_address(address)
    if state and state in _US_STATES:
        return state
    match = re.search(
        r",\s*([A-Z]{2})(?:\s+\d{5}(?:-\d{4})?)?\s*$", (address or "").strip()
    )
    if match and match.group(1) in _US_STATES:
        return match.group(1)
    return ""


def normalize_us_state(value: Any) -> str:
    """Normalize a US state name/code (e.g. 'Texas', 'tx', 'State of TX') to 'TX'."""
    raw = _clean_text(value)
    if not raw:
        return ""
    if len(raw) == 2 and raw.upper() in _US_STATES:
        return raw.upper()
    key = re.sub(r"[^a-z]+", " ", raw.lower()).strip()
    if not key:
        return ""
    key = re.sub(r"^(?:in|from|state of|the state of)\s+", "", key)
    if len(key) == 2 and key.upper() in _US_STATES:
        return key.upper()
    return config.US_STATE_CODES.get(key, "")


def _format_postal_address(value: Any) -> tuple[str, str]:
    """Format a JSON-LD PostalAddress dict or string into one line + state."""
    if isinstance(value, str):
        full = _clean_text(value)
        return full, _state_from_address(full)
    if not isinstance(value, dict):
        return "", ""

    def part(key: str) -> str:
        raw = value.get(key)
        if isinstance(raw, list):
            return _clean_text(" ".join(str(item) for item in raw))
        return _clean_text(raw)

    street = part("streetAddress")
    city = part("addressLocality")
    raw_region = part("addressRegion")
    region = normalize_us_state(raw_region) or raw_region.upper()
    postal = part("postalCode")
    tail = " ".join(item for item in (region, postal) if item)
    mid = ", ".join(item for item in (city, tail) if item)
    full = ", ".join(item for item in (street, mid) if item)
    state = region if len(region) == 2 and region.isalpha() else _state_from_address(full)
    return full, state


def _address_from_lines(lines: list[str]) -> tuple[str, str]:
    """Find a US street + 'City, ST ZIP' pair in visible page text lines."""
    limit = min(len(lines), 180)
    for index in range(limit):
        line = lines[index]
        if (
            not re.match(r"^\d{1,6}\s+\S", line)
            or len(line) > 90
            or "@" in line
            or _PHONE_RE.search(line)
        ):
            continue
        inline = _INLINE_ADDRESS_RE.match(line)
        if inline:
            street, city, state, postal = (
                inline.group(1).strip(),
                inline.group(2).strip(),
                inline.group(3),
                inline.group(4),
            )
            return f"{street}, {city}, {state} {postal}", state
        for offset in (1, 2):
            if index + offset >= limit:
                break
            city_match = _CITY_STATE_ZIP_RE.match(lines[index + offset])
            if not city_match:
                continue
            if offset == 2 and _CITY_STATE_ZIP_RE.match(lines[index + 1]):
                break
            city, state, postal = city_match.group(1), city_match.group(2), city_match.group(3)
            return f"{line}, {city.strip()}, {state} {postal}", state
    return "", ""


def _years_from_start_date(value: Any, today: Any = None) -> int | None:
    raw = _clean_text(value)
    if not raw:
        return None
    today_date = today or config.eastern_now().date()
    for fmt in (
        "%m/%d/%Y", "%Y-%m-%d", "%m/%d/%y", "%m-%d-%Y", "%B %d, %Y",
        "%b %d, %Y", "%B %Y", "%Y",
    ):
        try:
            if fmt == "%Y":
                year = int(raw[:4])
                age = today_date.year - year
            else:
                started = datetime.strptime(raw, fmt).date()
                age = today_date.year - started.year - (
                    (today_date.month, today_date.day) < (started.month, started.day)
                )
        except (ValueError, TypeError):
            continue
        if 0 <= age <= 150:
            return age
    year_match = re.search(r"\b(?:19|20)\d{2}\b", raw)
    if year_match:
        age = today_date.year - int(year_match.group(0))
        if 0 <= age <= 150:
            return age
    return None


def _extract_years_in_business(text: str, founding_date: str = "") -> int | None:
    match = re.search(
        r"Years?\s+in\s+(?:Business|Operation)\s*:?\s*(\d{1,3})\b", text, re.I
    )
    if match:
        years = int(match.group(1))
        if 0 <= years <= 150:
            return years
    match = re.search(
        r"(?:Business|Company)\s+(?:Started|Established|Founded|Incorporated)"
        r"\s*:?\s*([A-Za-z0-9/,.\- ]{4,32})",
        text,
        re.I,
    )
    if match:
        years = _years_from_start_date(match.group(1))
        if years is not None:
            return years
    if founding_date:
        years = _years_from_start_date(founding_date)
        if years is not None:
            return years
    return None


_PROFILE_WEBSITE_BLOCKLIST = frozenset(
    {
        "godaddy.com", "squarespace.com", "wix.com", "web.com", "yelp.com",
        "yellowpages.com", "trustpilot.com", "mapquest.com", "bbb.org",
    }
)


def parse_bbb_profile_html(html: str, url: str = "") -> BBBProfile:
    """
    Parse a BBB business profile page into a :class:`BBBProfile`.

    Combines schema.org JSON-LD (address, phone, founder) with visible-text
    extraction for the BBB letter grade, accreditation, years in business and
    Business Management / Principal Contacts names. Raises :class:`ScraperBlocked`
    if the page is an anti-bot challenge.
    """
    if not html:
        raise ScraperError("Empty BBB profile page")
    if _is_blocked_html(html):
        raise ScraperBlocked("BBB profile page is showing an anti-bot challenge")
    soup = BeautifulSoup(html, "html.parser")

    ld_name = ""
    ld_phone = ""
    ld_website = ""
    ld_address = ""
    ld_state = ""
    ld_founding = ""
    ld_people: list[tuple[str, str, int]] = []
    for obj in _iter_jsonld_objects(soup):
        raw_type = obj.get("@type")
        type_text = " ".join(
            str(item) for item in (raw_type if isinstance(raw_type, list) else [raw_type])
        ).lower()
        if any(word in type_text for word in _JSONLD_SKIP_TYPE_WORDS):
            continue
        if not ld_phone and obj.get("telephone"):
            ld_phone = _clean_phone(obj.get("telephone"))
        if not ld_website and obj.get("url"):
            candidate_site = normalize_website_url(obj.get("url"))
            if candidate_site and "bbb.org" not in _host_without_www(candidate_site):
                ld_website = candidate_site
        if not ld_address and obj.get("address"):
            full, state = _format_postal_address(obj.get("address"))
            if full:
                ld_address, ld_state = full, state
        if not ld_name and obj.get("name"):
            candidate_name = _clean_text(obj.get("name"))
            low_name = candidate_name.lower()
            if candidate_name and "better business bureau" not in low_name and low_name != "bbb":
                ld_name = candidate_name
        if not ld_founding:
            for key in ("foundingDate", "dateFounded", "foundingdate"):
                if obj.get(key):
                    ld_founding = str(obj.get(key))
                    break
        ld_people.extend(_jsonld_people(obj))

    for tag in soup(["script", "style", "noscript", "template", "svg"]):
        tag.decompose()
    lines = [_clean_text(line) for line in soup.get_text("\n").splitlines()]
    lines = [line for line in lines if line]
    display_text = "\n".join(lines)
    flat_text = " ".join(lines)
    low = flat_text.lower()
    top_low = " ".join(lines[:90])[:4500].lower()

    # --- Business name -----------------------------------------------------
    heading = soup.find("h1")
    name = _clean_text(heading.get_text(" ")) if heading else ""
    if not name:
        title_tag = soup.find("title")
        if title_tag:
            title_text = _clean_text(title_tag.get_text(" "))
            name = re.split(
                r"\s*[|\-–—]\s*(?:Better Business Bureau|BBB)",
                title_text,
                maxsplit=1,
                flags=re.IGNORECASE,
            )[0]
    name = name or ld_name
    if name.lower().startswith("bbb "):
        name = name[4:].strip()
    name = name.strip(" -|,:")

    # --- Letter rating -----------------------------------------------------
    rating = ""
    for element in soup.find_all(
        class_=re.compile(r"rating|letter.?grade|grade", re.IGNORECASE)
    ):
        candidate_rating = normalize_bbb_rating(element.get_text(" "))
        if candidate_rating:
            rating = candidate_rating
            break
    if not rating:
        for pattern in (
            r"BBB\s+(?:letter\s+)?(?:rating|grade)\s*(?:is|of|:|-)?\s*([A-F][+-]?|NR)(?![A-Za-z0-9])",
            r"\bRated\s+([A-F][+-]?)(?![A-Za-z0-9])",
            r"(?<![A-Za-z0-9])([A-F][+-])\s+BBB\s+(?:Rating|Grade)\b",
        ):
            match = re.search(pattern, flat_text, re.IGNORECASE)
            if match:
                rating = normalize_bbb_rating(match.group(1))
                if rating:
                    break

    # --- Accreditation -----------------------------------------------------
    accredited_since = bool(
        re.search(r"accredited\s+since\s*:?\s*[A-Za-z0-9]", low)
    )
    negative_accredited = bool(
        re.search(r"\bnot\s+(?:bbb\s+)?accredited\b|is\s+not\s+bbb\s+accredited", low)
    )
    badge = bool(re.search(r"\b(?:bbb\s+)?accredited\s+business\b", top_low)) or bool(
        re.search(r"\bbb\s+accredited\b", top_low)
    )
    accredited = bool((accredited_since or badge) and not negative_accredited)

    # --- Phone -------------------------------------------------------------
    phone = ""
    for anchor in soup.find_all("a", href=True):
        href = str(anchor.get("href") or "")
        if href.lower().startswith("tel:"):
            candidate_phone = _clean_phone(unquote(href[4:]))
            if candidate_phone and len(re.sub(r"\D", "", candidate_phone)) == 10:
                phone = candidate_phone
                break
    if not phone:
        match = _PHONE_RE.search(" ".join(lines[:120]))
        if match:
            phone = _clean_phone(match.group(0))
    if not phone:
        phone = ld_phone

    # --- Website -----------------------------------------------------------
    website = ld_website
    if not website:
        fallback_site = ""
        for anchor in soup.find_all("a", href=True):
            href = str(anchor.get("href") or "").strip()
            if not href.lower().startswith(("http://", "https://")):
                continue
            host = _host_without_www(href)
            if not host or not db.extract_domain(host):
                continue
            if any(
                host == blocked or host.endswith(f".{blocked}")
                for blocked in _PROFILE_WEBSITE_BLOCKLIST
            ):
                continue
            normalized = normalize_website_url(href)
            if not normalized:
                continue
            hint = " ".join(
                [
                    anchor.get_text(" "),
                    " ".join(str(cls) for cls in (anchor.get("class") or [])),
                    str(anchor.get("aria-label") or ""),
                    str(anchor.get("title") or ""),
                ]
            ).lower()
            if any(word in hint for word in ("website", "visit", "www.", "http", "site")):
                website = normalized
                break
            if not fallback_site:
                fallback_site = normalized
        if not website:
            website = fallback_site

    # --- Address -----------------------------------------------------------
    address, addr_state = _address_from_lines(lines)
    if not address and ld_address:
        address = ld_address
        addr_state = addr_state or ld_state or _state_from_address(ld_address)
    if not addr_state:
        addr_state = _state_from_address(address)

    years = _extract_years_in_business(flat_text, ld_founding)

    # --- Principal / owner -------------------------------------------------
    people = extract_people_from_text(display_text)
    for match in re.finditer(
        r"Business\s+Management|Principal\s+Contacts?|"
        r"Additional\s+Contact\s+Information|Owner\s+Information|"
        r"Management\s+Team|Meet\s+the\s+(?:Owner|Team)",
        display_text,
        re.IGNORECASE,
    ):
        snippet = display_text[match.end(): match.end() + 600]
        people.extend(extract_people_from_text(snippet))
    principal_name, principal_title = _pick_owner_from_people(people)
    if not principal_name and ld_people:
        best_ld = max(ld_people, key=lambda item: (item[2], len(item[0])))
        principal_name, principal_title = best_ld[0], best_ld[1]

    path = urlsplit(url).path.lower() if url else ""
    if path.startswith("/"):
        us_business = path.startswith("/us/")
    else:
        us_business = addr_state in _US_STATES
    active = not bool(re.search(r"\bout\s+of\s+business\b", top_low))

    return BBBProfile(
        name=name,
        url=url,
        rating=rating,
        accredited=accredited,
        phone=phone,
        website=website,
        address=address,
        years_in_business=years,
        principal_name=principal_name,
        principal_title=principal_title,
        us_business=us_business,
        active=active,
        source="profile",
    )


def _read_page_after_challenge(page: Any, wait_seconds: float) -> str:
    """Poll a Playwright page until a Cloudflare-style challenge clears."""
    deadline = time.monotonic() + max(1.0, float(wait_seconds))
    last_html = ""
    while True:
        try:
            last_html = page.content() or ""
        except Exception:
            last_html = last_html or ""
        if last_html and not _is_blocked_html(last_html):
            return last_html
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return last_html
        try:
            page.wait_for_timeout(int(min(1000, max(100, remaining * 1000))))
        except Exception:
            time.sleep(min(0.5, max(0.0, remaining)))


class BBBClient:
    """
    BBB.org lookup client.

    Search uses BBB's own front-end JSON endpoint (fast, no browser); when that
    is empty or blocked it falls back to the search page in Playwright. Profile
    pages sit behind Cloudflare, so they are fetched in the browser with a
    challenge wait. If the profile stays blocked, the search record (name,
    rating, phone, address, accreditation, BBB URL) is returned as a partial
    profile so the pipeline can continue with website owner discovery.
    """

    def __init__(self, browser: Any = None, session: Any = None) -> None:
        self.browser = browser
        self._owns_session = session is None
        self.session = session if session is not None else requests.Session()
        self._headless_profiles_blocked = False
        self._browser_search_blocked = False

    def close(self) -> None:
        """Close the HTTP session this client owns (never a caller's session)."""
        if self._owns_session and self.session is not None:
            try:
                self.session.close()
            except Exception:
                pass
            self.session = None

    def _api_search(self, query: str) -> list[BBBDirectoryResult]:
        headers = {
            "User-Agent": random.choice(config.SCRAPER_USER_AGENTS),
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": f"{BBB_BASE_URL}/",
        }
        params = {"find_country": "USA", "find_text": query, "page": 1}
        try:
            response = self.session.get(
                BBB_SEARCH_API_URL,
                params=params,
                headers=headers,
                timeout=config.SCRAPER_SITE_TIMEOUT_SECONDS,
            )
        except requests.RequestException as exc:
            raise ScraperError(f"BBB search request failed: {exc}") from exc
        try:
            status_code = int(response.status_code)
            body = str(getattr(response, "text", "") or "")[:3000]
        finally:
            closer = getattr(response, "close", None)
            if callable(closer):
                try:
                    closer()
                except Exception:
                    pass
        if status_code in {403, 429, 503} or _is_blocked_html(body):
            raise ScraperBlocked(f"BBB search API blocked (HTTP {status_code})")
        if status_code != 200:
            raise ScraperError(f"BBB search API returned HTTP {status_code}")
        try:
            payload = response.json()
        except ValueError as exc:
            raise ScraperError("BBB search API returned invalid JSON") from exc
        return parse_bbb_search_payload(payload)

    def _browser_search_html(self, query: str) -> str:
        if self._browser_search_blocked:
            raise ScraperBlocked("BBB search page was already blocked by a challenge")
        page = getattr(self.browser, "page", None) if self.browser is not None else None
        if page is None:
            raise ScraperBlocked("No Playwright page available for BBB search")
        log.info("Trying BBB search page in browser for %r", query)
        human_delay(reason="BBB search page")
        try:
            page.goto(
                build_bbb_search_url(query),
                wait_until="domcontentloaded",
                timeout=config.SCRAPER_NAV_TIMEOUT_MS,
            )
        except Exception as exc:
            raise ScraperError(f"BBB search page navigation failed: {exc}") from exc
        html = _read_page_after_challenge(page, config.SCRAPER_CHALLENGE_WAIT_SECONDS)
        if not html or _is_blocked_html(html):
            self._browser_search_blocked = True
            raise ScraperBlocked("BBB search page is still showing an anti-bot challenge")
        return html

    def search_company(self, company_name: str) -> BBBDirectoryResult | None:
        """Find the best active US BBB directory match for *company_name*."""
        variants = _company_name_variants(company_name)
        if not variants:
            return None
        pool: list[BBBDirectoryResult] = []
        seen_urls: set[str] = set()
        browser_tried = False

        def extend(results: list[BBBDirectoryResult]) -> None:
            for result in results:
                if result.url and result.url not in seen_urls:
                    seen_urls.add(result.url)
                    pool.append(result)

        for variant in variants:
            api_blocked = False
            results: list[BBBDirectoryResult] = []
            try:
                results = self._api_search(variant)
            except ScraperBlocked as exc:
                api_blocked = True
                log.info("BBB search API blocked for %r: %s", variant, exc)
            except ScraperError as exc:
                log.warning("BBB search API failed for %r: %s", variant, exc)
            extend(results)

            best = select_best_bbb_result(pool, company_name)
            if best is not None and score_company_name_match(best.name, company_name) >= 0.995:
                log.info("BBB match for %s: %s (%s)", company_name, best.name, best.rating or "no rating")
                return best

            if not results and not browser_tried and self.browser is not None:
                browser_tried = True
                try:
                    html = self._browser_search_html(variant)
                    extend(parse_bbb_search_html(html))
                    best = select_best_bbb_result(pool, company_name)
                    if best is not None:
                        log.info("BBB match for %s: %s (%s)", company_name, best.name, best.rating or "no rating")
                        return best
                except ScraperError as exc:
                    log.info("BBB browser search fallback unavailable: %s", exc)
            if api_blocked:
                break

        best = select_best_bbb_result(pool, company_name)
        if best is not None:
            log.info("BBB match for %s: %s (%s)", company_name, best.name, best.rating or "no rating")
        return best

    def fetch_profile(self, profile_url: str) -> BBBProfile:
        """Open a BBB profile in the shared Playwright page and parse it."""
        page = getattr(self.browser, "page", None) if self.browser is not None else None
        if page is None:
            raise ScraperBlocked("No browser session available for BBB profile pages")
        headless = bool(getattr(self.browser, "headless", True))
        if headless and self._headless_profiles_blocked:
            raise ScraperBlocked("BBB profile pages are challenge-blocked in headless mode")
        human_delay(reason="BBB profile page")
        try:
            page.goto(
                profile_url,
                wait_until="domcontentloaded",
                timeout=config.SCRAPER_NAV_TIMEOUT_MS,
            )
        except Exception as exc:
            log.debug("BBB profile navigation failed for %s: %s", profile_url, exc)
        html = _read_page_after_challenge(page, config.SCRAPER_CHALLENGE_WAIT_SECONDS)
        if not html or _is_blocked_html(html):
            if headless:
                self._headless_profiles_blocked = True
            raise ScraperBlocked("BBB profile page is still showing an anti-bot challenge")
        return parse_bbb_profile_html(html, profile_url)

    def lookup(self, company_name: str) -> tuple[BBBDirectoryResult | None, BBBProfile | None]:
        """Return ``(directory_match, merged_profile)`` or ``(None, None)``."""
        directory = self.search_company(company_name)
        if directory is None:
            return None, None
        base = BBBProfile(
            name=directory.name,
            url=directory.url,
            rating=directory.rating,
            accredited=directory.accredited,
            phone=directory.phone,
            website=directory.website,
            address=directory.address,
            years_in_business=None,
            principal_name="",
            principal_title="",
            us_business=directory.us_business,
            active=directory.active,
            source="search",
        )
        if self.browser is None:
            return directory, base
        try:
            live = self.fetch_profile(directory.url)
        except ScraperBlocked as exc:
            log.info(
                "BBB profile unavailable for %s (%s); using BBB search data + website",
                directory.name,
                exc,
            )
            return directory, base
        except ScraperError as exc:
            log.warning(
                "BBB profile fetch failed for %s: %s; using BBB search data",
                directory.name,
                exc,
            )
            return directory, base
        merged = BBBProfile(
            name=directory.name,
            url=directory.url or live.url,
            rating=live.rating or directory.rating,
            accredited=bool(live.accredited or directory.accredited),
            phone=live.phone or directory.phone,
            website=live.website or directory.website,
            address=live.address or directory.address,
            years_in_business=live.years_in_business,
            principal_name=live.principal_name,
            principal_title=live.principal_title,
            us_business=bool(live.us_business or directory.us_business),
            active=bool(live.active and directory.active),
            source="profile",
        )
        return directory, merged


# ---------------------------------------------------------------------------
# Step C: decision-maker email discovery candidates
# ---------------------------------------------------------------------------

_FREE_MAIL_DOMAINS = _NON_COMPANY_EMAIL_DOMAINS | {
    "pm.me", "bellsouth.net", "earthlink.net",
}
_SITE_BUILDER_DOMAINS = frozenset(
    {
        "wixsite.com", "squarespace.com", "godaddysites.com", "wordpress.com",
        "weebly.com", "webflow.io", "business.site", "myshopify.com",
        "site123.me", "jimdosite.com", "strikingly.com", "webnode.com",
        "webs.com", "yolasite.com", "wix.com", "godaddy.com",
    }
)
_NICKNAME_GROUPS: tuple[tuple[str, ...], ...] = (
    ("robert", "bob", "rob", "bobby", "robbie"),
    ("william", "will", "bill", "billy", "willy", "liam"),
    ("james", "jim", "jimmy", "jamie"),
    ("michael", "mike", "mikey", "mick"),
    ("richard", "rick", "rich", "dick", "ricky"),
    ("david", "dave", "davey"),
    ("joseph", "joe", "joey"),
    ("thomas", "tom", "tommy"),
    ("charles", "charlie", "chuck", "chas"),
    ("christopher", "chris", "topher"),
    ("daniel", "dan", "danny"),
    ("matthew", "matt", "matty"),
    ("anthony", "tony"),
    ("nicholas", "nick", "nicky"),
    ("patrick", "pat", "paddy"),
    ("steven", "stephen", "steve", "stevie"),
    ("edward", "ed", "eddie", "ted", "ned"),
    ("timothy", "tim", "timmy"),
    ("jeffrey", "jeff"),
    ("gregory", "greg"),
    ("kenneth", "ken", "kenny"),
    ("ronald", "ron", "ronnie"),
    ("donald", "don", "donnie"),
    ("andrew", "andy", "drew"),
    ("joshua", "josh"),
    ("jonathan", "jon", "jonny"),
    ("nathan", "nathaniel", "nate", "nat"),
    ("benjamin", "ben", "benny"),
    ("samuel", "sam", "sammy"),
    ("alexander", "alex", "xander"),
    ("zachary", "zach", "zack"),
    ("jacob", "jake"),
    ("peter", "pete"),
    ("lawrence", "larry"),
    ("gerald", "jerry", "gerry"),
    ("raymond", "ray"),
    ("henry", "hank"),
    ("harold", "hal", "harry"),
    ("walter", "walt", "wally"),
    ("frederick", "fred", "freddy"),
    ("albert", "al", "bert"),
    ("arthur", "art", "artie"),
    ("eugene", "gene"),
    ("martin", "marty"),
    ("philip", "phillip", "phil"),
    ("douglas", "doug"),
    ("bradley", "brad"),
    ("gabriel", "gabe"),
    ("theodore", "ted", "teddy", "theo"),
    ("leonard", "leo", "len", "lenny"),
    ("francis", "frank", "frankie"),
    ("victor", "vic"),
    ("vincent", "vince", "vinny"),
    ("jennifer", "jen", "jenny"),
    ("elizabeth", "liz", "beth", "betty", "eliza"),
    ("katherine", "catherine", "kate", "kathy", "katie", "cathy"),
    ("margaret", "maggie", "meg", "peggy"),
    ("patricia", "pat", "patty", "tricia"),
    ("susan", "sue", "susie"),
    ("deborah", "debbie", "deb"),
    ("rebecca", "becky", "becca"),
    ("jessica", "jess", "jessie"),
    ("amanda", "mandy"),
    ("christina", "christine", "chris", "tina"),
    ("victoria", "vicky", "tori"),
    ("dorothy", "dot", "dottie"),
    ("barbara", "barb", "babs"),
    ("sandra", "sandy"),
    ("pamela", "pam"),
    ("cynthia", "cindy"),
    ("valerie", "val"),
    ("teresa", "theresa", "terry", "tess"),
)
_NICKNAME_MAP: dict[str, set[str]] = {}
for _group in _NICKNAME_GROUPS:
    _group_set = set(_group)
    for _nickname in _group:
        _NICKNAME_MAP.setdefault(_nickname, set()).update(_group_set)


def _owner_name_tokens(owner_name: Any) -> list[str]:
    raw = unicodedata.normalize("NFKD", str(owner_name or ""))
    raw = raw.encode("ascii", "ignore").decode("ascii")
    tokens = [token.lower() for token in re.findall(r"[A-Za-z]+", raw)]
    honorifics = {"mr", "mrs", "ms", "miss", "dr", "prof", "sir"}
    return [
        token
        for token in tokens
        if token not in _NAME_SUFFIX_WORDS and token not in honorifics
    ]


def _split_owner_name(owner_name: Any) -> tuple[str, str]:
    tokens = _owner_name_tokens(owner_name)
    if not tokens:
        return "", ""
    first = tokens[0]
    rest = tokens[1:]
    last_candidates = [token for token in rest if len(token) > 1]
    last = last_candidates[-1] if last_candidates else (rest[-1] if rest else "")
    return first, last


def _registrable_domain(host: str) -> str:
    labels = [label for label in str(host or "").strip().lower().strip(".").split(".") if label]
    if len(labels) <= 2:
        return ".".join(labels)
    if labels[-2] in {"co", "com", "net", "org", "gov", "edu"} and len(labels[-1]) == 2:
        return ".".join(labels[-3:])
    return ".".join(labels[-2:])


def email_generation_domain(website: str, final_url: str = "") -> str:
    """Return the company domain suitable for owner email permutations, or ''."""
    for value in (final_url, website):
        host = _host_without_www(value)
        if not host or "." not in host:
            continue
        root = _registrable_domain(host)
        if root in _FREE_MAIL_DOMAINS or root in _SITE_BUILDER_DOMAINS:
            continue
        if root in _JUNK_EMAIL_DOMAINS or not db.extract_domain(root):
            continue
        return root
    return ""


def generate_owner_email_permutations(
    owner_name: Any, domain: Any, limit: int | None = None
) -> list[str]:
    """Generate common decision-maker addresses (first@, first.last@, ...)."""
    cleaned_domain = str(domain or "").strip().lower().strip(".")
    if not cleaned_domain or not re.fullmatch(
        r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)+",
        cleaned_domain,
    ):
        return []
    first, last = _split_owner_name(owner_name)
    if not first:
        return []
    if last:
        patterns = [
            f"{first}@{cleaned_domain}",
            f"{first}.{last}@{cleaned_domain}",
            f"{first}{last}@{cleaned_domain}",
            f"{first}{last[0]}@{cleaned_domain}",
            f"{first}_{last}@{cleaned_domain}",
            f"{first[0]}.{last}@{cleaned_domain}",
            f"{first[0]}{last}@{cleaned_domain}",
            f"{first}-{last}@{cleaned_domain}",
            f"{last}@{cleaned_domain}",
        ]
    else:
        patterns = [f"{first}@{cleaned_domain}"]
    maximum = max(1, int(limit if limit is not None else config.SCRAPER_MAX_EMAIL_CANDIDATES))
    result: list[str] = []
    for email in patterns:
        if email in result or not _EMAIL_RE.match(email):
            continue
        if len(email) > 254 or not is_usable_email(email):
            continue
        result.append(email)
        if len(result) >= maximum:
            break
    return result


def email_matches_owner(email: Any, owner_name: Any) -> bool:
    """True if an email's local part looks like the owner's first/last name."""
    local, separator, _ = str(email or "").strip().lower().partition("@")
    if not local or not separator:
        return False
    first, last = _split_owner_name(owner_name)
    if not first:
        return False
    firsts = set(_NICKNAME_MAP.get(first, set())) | {first}
    local_core = re.sub(r"[^a-z]", "", local)
    if not local_core:
        return False
    if not last:
        return local in firsts or local_core in firsts
    combos: set[str] = set()
    for name_part in firsts:
        combos.update(
            {
                name_part,
                last,
                f"{name_part}{last}",
                f"{last}{name_part}",
                f"{name_part}{last[0]}",
                f"{last}{name_part[0]}",
                f"{name_part[0]}{last}",
            }
        )
    return local in combos or local_core in combos


def _is_generic_email_local(local: str) -> bool:
    base = str(local or "").strip().lower().split("+", 1)[0]
    candidates = {base, base.replace(".", ""), base.replace("_", "").replace("-", "")}
    stripped = re.sub(r"\d+$", "", base)
    candidates.update(
        {stripped, stripped.replace(".", ""), stripped.replace("_", "").replace("-", "")}
    )
    return any(candidate in _GENERIC_LOCAL_PARTS for candidate in candidates if candidate)


def _is_personal_email_local(local: str) -> bool:
    value = str(local or "").strip().lower()
    if not value or _is_generic_email_local(value):
        return False
    if len(value) > 40 or not re.search(r"[a-z]", value):
        return False
    if re.fullmatch(r"[0-9a-f]{16,}", value):
        return False
    if sum(ch.isdigit() for ch in value) > 6:
        return False
    return True


def build_email_candidates(
    website_emails: list[str] | tuple[str, ...],
    company_domains: set[str] | list[str] | tuple[str, ...],
    owner_name: str = "",
    generation_domain: str = "",
) -> list[dict[str, Any]]:
    """
    Rank decision-maker email candidates.

    Priority: published owner-matched address (10-12), generated owner
    permutations on the company domain (20+), other personal addresses on the
    company domain (25), personal free-inbox addresses (30). Generic/role
    inboxes (info@, office@, sales@, ...) are never candidates.
    """
    domains = {
        _host_without_www(str(domain)).lower()
        for domain in (company_domains or [])
        if str(domain or "").strip()
    }
    domains.discard("")
    owner = str(owner_name or "").strip()
    candidates: list[dict[str, Any]] = []
    seen: set[str] = set()

    def add(email: str, source: str, priority: float) -> None:
        value = str(email or "").strip().lower()
        if not value or value in seen or not is_usable_email(value):
            return
        seen.add(value)
        candidates.append({"email": value, "source": source, "priority": round(float(priority), 3)})

    for raw_email in website_emails or []:
        email = str(raw_email or "").strip().lower()
        if not is_usable_email(email):
            continue
        local, _, domain = email.partition("@")
        if not _is_personal_email_local(local):
            continue
        matches_owner = bool(owner) and email_matches_owner(email, owner)
        if matches_owner:
            if domain in domains:
                add(email, "owner_site", 10)
            elif domain in _FREE_MAIL_DOMAINS:
                add(email, "owner_site", 11)
            else:
                add(email, "owner_site", 12)
        elif domain in domains:
            add(email, "site_personal", 25)
        elif domain in _FREE_MAIL_DOMAINS:
            add(email, "site_free_personal", 30)
        # Personal-looking addresses on unrelated custom domains are ignored.

    if owner and generation_domain:
        for index, email in enumerate(
            generate_owner_email_permutations(owner, generation_domain)
        ):
            add(email, "owner_generated", 20 + index * 0.05)

    candidates.sort(key=lambda item: (item["priority"], item["email"]))
    return candidates


# ---------------------------------------------------------------------------
# Email verification: DNS MX + lightweight SMTP RCPT handshake
# ---------------------------------------------------------------------------


def resolve_mx_hosts(domain: str, timeout: float | None = None) -> list[str]:
    """Return MX hostnames ordered by preference (implicit A fallback included)."""
    name = str(domain or "").strip().lower().rstrip(".")
    if not name or "." not in name:
        return []
    lifetime = float(timeout or config.SCRAPER_DNS_TIMEOUT_SECONDS)
    try:
        resolver = dns.resolver.Resolver(configure=True)
        resolver.lifetime = max(1.0, lifetime)
        resolver.timeout = max(1.0, min(3.0, lifetime))
    except Exception as exc:
        log.debug("Could not create DNS resolver: %s", exc)
        return []
    try:
        answers = resolver.resolve(name, "MX")
    except dns.resolver.NXDOMAIN:
        return []
    except dns.resolver.NoAnswer:
        # RFC 5321: with no MX record, the domain itself may be the mail host.
        try:
            resolver.resolve(name, "A")
            return [name]
        except Exception:
            return []
    except Exception as exc:
        log.debug("MX lookup failed for %s: %s", name, exc)
        return []

    records: list[tuple[int, str]] = []
    for record in answers:
        try:
            preference = int(getattr(record, "preference", 0))
            exchange = str(record.exchange).strip().rstrip(".").lower()
        except Exception:
            continue
        if exchange:  # null MX (".") becomes empty and is ignored
            records.append((preference, exchange))
    records.sort(key=lambda item: (item[0], item[1]))
    hosts: list[str] = []
    for _, host in records:
        if host not in hosts:
            hosts.append(host)
    return hosts


def smtp_probe_rcpt(
    email: str,
    mx_hosts: list[str],
    timeout: float | None = None,
    port: int | None = None,
    ehlo_domain: str | None = None,
) -> tuple[str, str]:
    """
    Try a polite SMTP RCPT TO check against up to three MX hosts.

    Returns ``(outcome, detail)`` where outcome is:
      * ``accepted``     - mailbox accepted (2xx on RCPT TO)
      * ``rejected``     - mailbox rejected (5xx on RCPT TO)
      * ``inconclusive`` - server answered 4xx (greylisting/temporary failure)
      * ``unreachable``  - no host completed a probe conversation (port 25
                           blocked, timeouts, EHLO/MAIL FROM refused, ...)
    """
    timeout_value = float(timeout or config.SCRAPER_SMTP_TIMEOUT_SECONDS)
    smtp_port = int(port or config.SCRAPER_SMTP_PORT)
    ehlo = str(ehlo_domain or config.SCRAPER_EHLO_DOMAIN or "localhost").strip()
    if not ehlo or "@" in ehlo:
        ehlo = "localhost"
    sender = f"verify@{ehlo}"
    connected_any = False
    temporary_detail = ""
    last_error = ""

    for host in (mx_hosts or [])[:3]:
        smtp: smtplib.SMTP | None = None
        try:
            smtp = smtplib.SMTP(local_hostname=ehlo, timeout=timeout_value)
            code, _ = smtp.connect(host, smtp_port)
            if int(code) >= 400:
                last_error = f"{host}: connect {code}"
                continue
            connected_any = True
            code, _ = smtp.ehlo()
            if int(code) >= 400:
                code, _ = smtp.helo()
            if int(code) >= 400:
                last_error = f"{host}: EHLO {code}"
                continue
            mail_code, _ = smtp.mail(sender)
            if int(mail_code) >= 400:
                last_error = f"{host}: MAIL FROM {mail_code}"
                continue
            rcpt_code, rcpt_message = smtp.rcpt(email)
            message = (
                rcpt_message.decode("utf-8", "replace")
                if isinstance(rcpt_message, bytes)
                else str(rcpt_message or "")
            )
            message = _clean_text(message)[:120]
            if 200 <= int(rcpt_code) < 300:
                return "accepted", f"{host}: RCPT {rcpt_code} {message}".strip()
            if int(rcpt_code) >= 500:
                return "rejected", f"{host}: RCPT {rcpt_code} {message}".strip()
            temporary_detail = f"{host}: RCPT {rcpt_code} {message}".strip()
        except (OSError, smtplib.SMTPException) as exc:
            last_error = f"{host}: {type(exc).__name__}: {exc}"
            log.debug("SMTP probe error for %s via %s: %s", email, host, exc)
        finally:
            if smtp is not None:
                try:
                    if smtp.sock is not None:
                        smtp.quit()
                    else:
                        smtp.close()
                except Exception:
                    try:
                        smtp.close()
                    except Exception:
                        pass

    if temporary_detail:
        return "inconclusive", temporary_detail
    if connected_any:
        return (
            "unreachable",
            f"SMTP conversation could not complete on port {smtp_port}: {last_error or 'no usable response'}",
        )
    return (
        "unreachable",
        f"could not connect to any MX on port {smtp_port}: {last_error or 'no MX hosts'}",
    )


def verify_email(
    email: str,
    skip_smtp: bool | None = None,
    mx_resolver: Any = None,
    smtp_probe: Any = None,
) -> EmailVerification:
    """Verify syntax, domain MX, and (when reachable) the SMTP mailbox."""
    normalized = str(email or "").strip().lower()
    if len(normalized) > 254 or not _EMAIL_RE.match(normalized):
        return EmailVerification(normalized, "", False, "syntax", "Invalid email syntax")
    local, _, domain = normalized.rpartition("@")
    if not is_usable_email(normalized):
        return EmailVerification(
            normalized, domain, False, "invalid_domain", "Placeholder/junk email address"
        )
    if _is_generic_email_local(local):
        return EmailVerification(
            normalized, domain, False, "role_account", "Generic role inbox, not a decision-maker email"
        )

    resolver_fn = mx_resolver or resolve_mx_hosts
    try:
        raw_hosts = resolver_fn(domain)
    except Exception as exc:
        log.debug("MX resolver raised for %s: %s", domain, exc)
        raw_hosts = []
    hosts: list[str] = []
    for raw_host in raw_hosts or []:
        host = str(raw_host or "").strip().rstrip(".").lower()
        if host and host not in hosts:
            hosts.append(host)
    if not hosts:
        return EmailVerification(
            normalized, domain, False, "mx", "No valid MX records found for domain", []
        )

    skip = config.SCRAPER_SKIP_SMTP_CHECK if skip_smtp is None else bool(skip_smtp)
    if skip:
        return EmailVerification(
            normalized, domain, True, "mx_only", "MX records valid; SMTP check skipped", hosts
        )

    probe_fn = smtp_probe or smtp_probe_rcpt
    try:
        outcome, detail = probe_fn(normalized, hosts)
    except Exception as exc:
        outcome, detail = "unreachable", f"SMTP probe error: {type(exc).__name__}: {exc}"
    outcome = str(outcome or "").lower()
    detail = _clean_text(detail)[:240]
    if outcome == "accepted":
        return EmailVerification(normalized, domain, True, "smtp_rcpt", detail, hosts)
    if outcome == "rejected":
        return EmailVerification(normalized, domain, False, "smtp_rcpt", detail, hosts)
    if outcome == "unreachable":
        return EmailVerification(
            normalized,
            domain,
            True,
            "mx_fallback",
            f"MX records valid; SMTP probe unreachable (port 25 blocked or probe refused), "
            f"using MX fallback ({detail})",
            hosts,
        )
    return EmailVerification(
        normalized,
        domain,
        False,
        "smtp_inconclusive",
        detail or "SMTP probe inconclusive (temporary 4xx response)",
        hosts,
    )


def verify_email_candidates(
    candidates: list[dict[str, Any]],
    skip_smtp: bool | None = None,
    max_candidates: int | None = None,
    verifier: Any = None,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Verify candidates in priority order; return first deliverable + attempts."""
    maximum = max(
        1,
        int(
            max_candidates
            if max_candidates is not None
            else config.SCRAPER_MAX_EMAIL_CANDIDATES
        ),
    )
    ordered = sorted(
        candidates or [],
        key=lambda item: (item.get("priority", 999), item.get("email", "")),
    )
    verify_fn = verifier or verify_email
    attempts: list[dict[str, Any]] = []
    seen: set[str] = set()
    for candidate in ordered:
        if len(seen) >= maximum:
            break
        email = str(candidate.get("email") or "").strip().lower()
        if not email or email in seen:
            continue
        seen.add(email)
        try:
            result = verify_fn(email, skip_smtp=skip_smtp)
        except Exception as exc:
            log.warning("Verification crashed for %s: %s", email, exc)
            result = EmailVerification(email, email.rpartition("@")[2], False, "error", str(exc)[:200])
        record = {
            "email": email,
            "source": candidate.get("source", ""),
            "priority": candidate.get("priority", 0),
            **asdict(result),
        }
        attempts.append(record)
        if result.deliverable:
            chosen = {
                "email": email,
                "source": candidate.get("source", ""),
                "priority": candidate.get("priority", 0),
                "verification": record,
            }
            return chosen, attempts
    return None, attempts


# ---------------------------------------------------------------------------
# LeadHunter orchestrator (Meta -> optional BBB -> website -> email verification -> DB)
# ---------------------------------------------------------------------------

_NON_COMPANY_WEBSITE_DOMAINS = frozenset(
    {
        "calendly.com", "cal.com", "acuityscheduling.com", "housecallpro.com",
        "servicetitan.com", "jobber.com", "thumbtack.com", "angi.com",
        "angieslist.com", "homeadvisor.com", "houzz.com", "porch.com",
        "hubspot.com", "hubspotlinks.com", "hubspotemail.net", "hs-sites.com",
        "leadconnectorhq.com", "gohighlevel.com", "msgsndr.com", "podium.com",
        "birdeye.com", "nicejob.com", "broadly.com", "mailchi.mp",
        "mailchimp.com", "constantcontact.com", "list-manage.com", "yelp.com",
        "mapquest.com", "yellowpages.com", "nextdoor.com", "craigslist.org",
        "google.com", "g.page", "bit.ly", "tinyurl.com", "ow.ly", "rb.gy",
        "t.co", "wa.me", "whatsapp.com", "facebook.com", "fb.me", "fb.com",
        "m.me", "messenger.com", "instagram.com", "youtube.com", "youtu.be",
        "tiktok.com", "twitter.com", "x.com", "linkedin.com", "pinterest.com",
        "linktr.ee",
    }
)


def is_company_website(value: Any) -> bool:
    """True if *value* normalizes to an advertiser-owned website, not a platform."""
    normalized = normalize_website_url(value)
    if not normalized:
        return False
    host = _host_without_www(normalized)
    root = _registrable_domain(host)
    if not host or not root:
        return False
    for blocked in _NON_COMPANY_WEBSITE_DOMAINS:
        if host == blocked or host.endswith(f".{blocked}") or root == blocked:
            return False
    return True


def _dedupe_queries(queries: Any) -> list[str]:
    if not queries:
        return []
    if isinstance(queries, str):
        items: list[str] = queries.split(",")
    else:
        items = []
        for item in queries:
            items.extend(str(item).split(","))
    result: list[str] = []
    seen: set[str] = set()
    for item in items:
        keyword = _clean_text(item)
        key = keyword.casefold()
        if keyword and key not in seen:
            seen.add(key)
            result.append(keyword)
    return result


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _advertiser_keys(advertiser: MetaAdvertiser) -> list[str]:
    keys: list[str] = []
    page_id = str(advertiser.page_id or "").strip()
    if page_id:
        keys.append(f"page:{page_id}")
    normalized = db.normalize_company_name(advertiser.page_name)
    if normalized:
        keys.append(f"name:{normalized}")
    domain = db.extract_domain(advertiser.website or "")
    if domain:
        keys.append(f"domain:{domain}")
    return keys


def _mark_meta_ads_verified(
    advertisers: list[MetaAdvertiser], evidence: dict[str, Any]
) -> int:
    """Attach active-search evidence to advertisers actually parsed from it.

    ``VERIFIED_ACTIVE`` is only assigned here, after a successful Meta Ad
    Library fetch whose URL had ``active_status=active``, ``country=US`` and
    returned at least one active ad for the advertiser. No other code path may
    infer activity from a company name or website.
    """
    if not isinstance(evidence, dict):
        return 0
    if evidence.get("active_status_filter") != "active":
        return 0
    if not str(evidence.get("search_url") or "").strip():
        return 0
    if int(evidence.get("ads_returned") or 0) <= 0:
        return 0
    verified = 0
    for advertiser in advertisers or []:
        if not isinstance(advertiser, MetaAdvertiser) or advertiser.active_ad_count <= 0:
            continue
        advertiser.meta_ads_status = config.META_ADS_VERIFIED_ACTIVE
        advertiser.meta_search_query = str(evidence.get("query") or "")
        advertiser.meta_search_url = str(evidence.get("search_url") or "")
        advertiser.meta_verified_at = str(evidence.get("checked_at") or _utc_now_iso())
        verified += 1
    return verified


def _ads_for_context(advertiser: MetaAdvertiser, limit: int = 5) -> list[dict[str, str]]:
    """Pick representative active ads to store for the personalization brain."""
    ads: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for raw_ad in advertiser.ads:
        if not isinstance(raw_ad, dict):
            continue
        text = _clean_text(
            raw_ad.get("body") or raw_ad.get("text") or raw_ad.get("ad_text") or ""
        )
        title = _clean_text(raw_ad.get("title") or "")
        if not text and not title:
            continue
        key = (text[:120].lower(), title[:80].lower())
        if key in seen:
            continue
        seen.add(key)
        item = {
            "text": text[:600],
            "title": title[:160],
            "start_date": str(raw_ad.get("start_date") or ""),
        }
        cta = _clean_text(raw_ad.get("cta_text") or "")
        if cta:
            item["cta_text"] = cta[:40]
        ads.append(item)
        if len(ads) >= limit:
            break
    return ads


_HVAC_QUERY_VARIATIONS: tuple[str, ...] = (
    "HVAC",
    "Air Conditioning",
    "Heating and Cooling",
    "AC Repair",
)
_MAJOR_US_STATES: tuple[str, ...] = (
    "TX", "CA", "FL", "NY", "GA", "AZ", "NC", "IL", "PA", "OH",
)
_MAJOR_US_CITIES: tuple[tuple[str, str], ...] = (
    ("Houston", "TX"), ("Dallas", "TX"), ("San Antonio", "TX"), ("Austin", "TX"),
    ("Los Angeles", "CA"), ("San Diego", "CA"), ("Phoenix", "AZ"),
    ("Atlanta", "GA"), ("Miami", "FL"), ("Tampa", "FL"), ("Orlando", "FL"),
    ("New York City", "NY"), ("Chicago", "IL"), ("Philadelphia", "PA"),
    ("Charlotte", "NC"), ("Las Vegas", "NV"), ("Seattle", "WA"),
    ("Denver", "CO"), ("Nashville", "TN"), ("Columbus", "OH"),
    ("Detroit", "MI"), ("Indianapolis", "IN"), ("Boston", "MA"),
    ("Oklahoma City", "OK"), ("Portland", "OR"),
)
_HVAC_QUERY_HINT_RE = re.compile(
    r"\b(?:hvac|heating|cooling|air\s*condition(?:ing|er)?|a/?c|furnace)\b",
    re.IGNORECASE,
)


def us_state_display_name(code: Any) -> str:
    """Full US state name for a 2-letter code (used to qualify Meta queries)."""
    target = normalize_us_state(code)
    if not target:
        return ""
    if target == "DC":
        return "Washington DC"
    for name, state_code in config.US_STATE_CODES.items():
        if state_code == target and not (target == "DC" and name != "district of columbia"):
            return " ".join(part.capitalize() for part in name.split())
    return target


def _expand_query_variations(queries: list[str]) -> list[str]:
    """Add the standard HVAC search variations when the request is HVAC-related."""
    result: list[str] = []
    seen: set[str] = set()

    def add(value: str) -> None:
        keyword = _clean_text(value)
        key = keyword.casefold()
        if keyword and key not in seen:
            seen.add(key)
            result.append(keyword)

    for query in queries:
        add(query)
    if not result or _HVAC_QUERY_HINT_RE.search(" ".join(result)):
        for variation in _HVAC_QUERY_VARIATIONS:
            add(variation)
    return result


def build_continuous_query_plan(
    queries: list[str] | tuple[str, ...] | str | None,
    location: str | None = None,
) -> list[str]:
    """
    Build the ordered Meta Ad Library search plan for continuous hunting.

    * When *location* is a US state, every variation is state-qualified
      (e.g. "HVAC Texas", "AC Repair Texas") plus major cities in that state,
      so Meta returns ads from that state directly.
    * When *location* is empty, the plan starts with the plain nationwide
      variations and then rotates through major US states and cities. No state
      filter is applied, so leads from ANY US state are accepted.
    """
    bases = _expand_query_variations(_dedupe_queries(queries))
    state = normalize_us_state(location)
    plan: list[str] = []
    seen: set[str] = set()

    def add(value: str) -> None:
        keyword = _clean_text(value)
        key = keyword.casefold()
        if keyword and key not in seen:
            seen.add(key)
            plan.append(keyword)

    if state:
        state_name = us_state_display_name(state)
        for base in bases:
            add(f"{base} {state_name}" if state_name else base)
        for city, city_state in _MAJOR_US_CITIES:
            if city_state == state:
                for base in bases:
                    add(f"{base} {city}")
        return plan

    for base in bases:
        add(base)
    for state_code in _MAJOR_US_STATES:
        state_name = us_state_display_name(state_code)
        for base in bases:
            add(f"{base} {state_name}" if state_name else base)
    for city, _city_state in _MAJOR_US_CITIES:
        for base in bases:
            add(f"{base} {city}")
    return plan


@dataclass
class HunterStats:
    queries_run: int = 0
    ads_seen: int = 0
    advertisers_seen: int = 0
    candidates_processed: int = 0
    leads_saved: int = 0
    would_save: int = 0
    duplicates: int = 0
    rejected: int = 0
    errors: int = 0
    reject_reasons: dict[str, int] = field(default_factory=dict)


class LeadHunter:
    """
    Autonomous Phase 2 lead hunter with continuous, persistent hunting.

    For each Meta advertiser: optionally enrich from BBB (never a rejection
    filter), crawl the company website for emails, owner, phone and address,
    generate owner-based addresses on the company domain when needed, verify
    deliverability (MX + SMTP RCPT with MX fallback when port 25 is
    unreachable), then insert the lead and its research context. The hunter
    keeps rotating through query variations x US states/cities until it saves
    the requested number of valid leads, hits the safety cap, or is stopped.
    """

    def __init__(
        self,
        queries: list[str] | tuple[str, ...] | str | None = None,
        limit: int = 15,
        dry_run: bool = False,
        skip_smtp: bool | None = None,
        headed: bool = False,
        max_candidates: int | None = None,
        browser_factory: Any = None,
        http_session: Any = None,
        bbb_factory: Any = None,
        verifier: Any = None,
        location: str | None = None,
        stop_event: threading.Event | None = None,
        progress_callback: Callable[[dict[str, Any], int, int], None] | None = None,
        max_rounds: int | None = None,
        discovery_mode: bool | None = None,
    ) -> None:
        self.queries = _dedupe_queries(queries) or list(config.DEFAULT_HVAC_QUERIES)
        self.limit = max(1, int(limit))
        self.dry_run = bool(dry_run)
        self.discovery_mode = bool(
            getattr(config, "SCRAPER_HIGH_VOLUME_MODE", True)
            if discovery_mode is None
            else discovery_mode
        )
        self._started_at: float | None = None
        self._finished_at: float | None = None
        self._homepages_attempted = 0
        self._homepages_succeeded = 0
        self.skip_smtp = (
            bool(config.SCRAPER_SKIP_SMTP_CHECK) if skip_smtp is None else bool(skip_smtp)
        )
        self.headed = bool(headed)
        self.location = normalize_us_state(location)
        if location and not self.location:
            log.warning(
                "Ignoring unknown location %r (use a US state name or 2-letter code)",
                location,
            )
        if max_candidates is None:
            self.max_candidates = max(int(config.SCRAPER_MAX_CANDIDATES), self.limit * 2)
        else:
            self.max_candidates = max(1, int(max_candidates))
        self.browser_factory = browser_factory or BrowserSession
        self.bbb_factory = bbb_factory or BBBClient
        self._verifier = verifier
        self.max_email_candidates = max(1, int(config.SCRAPER_MAX_EMAIL_CANDIDATES))
        self.stop_event = stop_event
        self.progress_callback = progress_callback
        if max_rounds is None:
            max_rounds = int(getattr(config, "SCRAPER_HUNT_MAX_ROUNDS", 3))
        self.max_rounds = max(1, int(max_rounds))
        self.stats = HunterStats()
        self.saved_leads: list[dict[str, Any]] = []
        self._seen_candidate_keys: set[str] = set()
        self._stopped = False
        self._session = http_session if http_session is not None else requests.Session()
        self._owns_session = http_session is None
        self._browser: Any = None
        self._bbb: Any = None

    def _stop_requested(self) -> bool:
        """True once the owner's stop flag has been raised."""
        if self.stop_event is not None and self.stop_event.is_set():
            self._stopped = True
            return True
        return False

    def _build_query_plan(self) -> list[str]:
        return build_continuous_query_plan(self.queries, self.location)

    def _notify_progress(self, lead: dict[str, Any]) -> None:
        """Tell the caller (e.g. Telegram) that one more valid lead was saved."""
        callback = self.progress_callback
        if callback is None:
            return
        saved = int(self.stats.leads_saved + self.stats.would_save)
        try:
            callback(dict(lead), saved, self.limit)
        except Exception as exc:
            log.warning("Progress callback failed after saving %s: %s", lead.get("company_name"), exc)

    def _target_reached(self) -> bool:
        return (self.stats.leads_saved + self.stats.would_save) >= self.limit

    def _reject(self, company: str, reason: str, detail: str = "") -> bool:
        self.stats.rejected += 1
        self.stats.reject_reasons[reason] = self.stats.reject_reasons.get(reason, 0) + 1
        suffix = f" ({detail})" if detail else ""
        log.info("Skipped %s: %s%s", company, reason, suffix)
        return False

    def summary(self) -> dict[str, Any]:
        data = asdict(self.stats)
        leads = [dict(lead) for lead in self.saved_leads]
        total = int(self.stats.leads_saved + self.stats.would_save)
        started = getattr(self, "_started_at", None)
        finished = getattr(self, "_finished_at", None)
        elapsed = 0.0
        if started is not None:
            elapsed = max(0.0, float((finished if finished is not None else time.monotonic()) - started))
        average = (elapsed / total) if total else 0.0
        attempts = int(self.stats.duplicates + total)

        def coverage(field: str, *, truthy: bool = True) -> tuple[int, float]:
            count = sum(1 for lead in leads if (bool(lead.get(field)) if truthy else lead.get(field)))
            rate = round((100.0 * count / total), 2) if total else 0.0
            return count, rate

        status_counts = {
            status: sum(1 for lead in leads if lead.get("meta_ads_status") == status)
            for status in (
                config.META_ADS_VERIFIED_ACTIVE,
                config.META_ADS_NOT_VERIFIED,
                config.META_ADS_NO_ACTIVE_ADS_FOUND,
            )
        }
        with_website, website_pct = coverage("website")
        with_email, email_pct = coverage("email")
        with_phone, phone_pct = coverage("phone")
        with_owner, owner_pct = coverage("owner_name")
        with_state, state_pct = coverage("state")
        data.update(
            {
                "dry_run": self.dry_run,
                "discovery_mode": "high_volume" if self.discovery_mode else "full",
                "limit": self.limit,
                "location": self.location,
                "queries": list(self.queries),
                "stopped": bool(self._stopped),
                "leads_discovered": total,
                "duration_seconds": round(elapsed, 3),
                "avg_seconds_per_company": round(average, 4),
                "companies_per_hour": round(3600.0 / average, 1) if average > 0 else 0.0,
                "duplicate_rate": round((self.stats.duplicates / attempts), 4) if attempts else 0.0,
                "homepages_attempted": int(getattr(self, "_homepages_attempted", 0)),
                "homepages_succeeded": int(getattr(self, "_homepages_succeeded", 0)),
                "with_website": with_website,
                "website_pct": website_pct,
                "with_email": with_email,
                "email_pct": email_pct,
                "with_phone": with_phone,
                "phone_pct": phone_pct,
                "with_owner": with_owner,
                "owner_pct": owner_pct,
                "with_state": with_state,
                "state_pct": state_pct,
                "verified_active_meta_ads": status_counts[config.META_ADS_VERIFIED_ACTIVE],
                "verified_active_meta_ads_pct": round(
                    (100.0 * status_counts[config.META_ADS_VERIFIED_ACTIVE] / total), 2
                )
                if total
                else 0.0,
                "meta_ads_status_counts": status_counts,
                "leads": leads,
            }
        )
        return data

    def _select_query_candidates(self, local: list[Any]) -> list[Any]:
        """Pick not-yet-seen advertisers, capped by remaining candidate budget."""
        selected: list[Any] = []
        for advertiser in local:
            if self._stop_requested():
                break
            if self.stats.candidates_processed + len(selected) >= self.max_candidates:
                break
            keys = _advertiser_keys(advertiser)
            if any(key in self._seen_candidate_keys for key in keys):
                self.stats.duplicates += 1
                log.debug("Advertiser already considered: %s", advertiser.page_name)
                continue
            self._seen_candidate_keys.update(keys)
            selected.append(advertiser)
        return selected

    def _process_advertiser_batch(self, advertisers: list[Any]) -> int:
        """Evaluate/save one small batch against the current browser/BBB client."""
        processed = 0
        for advertiser in advertisers:
            if (
                self._target_reached()
                or self.stats.candidates_processed >= self.max_candidates
                or self._stop_requested()
            ):
                break
            if advertiser is None:
                self.stats.errors += 1
                log.warning("Skipping malformed advertiser entry: %r", advertiser)
                continue
            self.stats.candidates_processed += 1
            processed += 1
            try:
                self.process_candidate(advertiser, self._bbb)
            except Exception as exc:
                self.stats.errors += 1
                label = getattr(advertiser, "page_name", None) or type(advertiser).__name__
                log.warning(
                    "Unexpected error processing %s: %s",
                    label,
                    exc,
                    exc_info=True,
                )
            if (
                not self._target_reached()
                and self.stats.candidates_processed < self.max_candidates
                and not self._stop_requested()
            ):
                if getattr(self, "discovery_mode", False):
                    delay_ms = max(
                        0,
                        int(getattr(config, "SCRAPER_DISCOVERY_PROSPECT_DELAY_MS", 0)),
                    )
                    if delay_ms > 0:
                        wait = delay_ms / 1000.0
                        if self.stop_event is not None:
                            self.stop_event.wait(wait)
                        else:
                            time.sleep(wait)
                else:
                    human_delay(reason="next prospect", stop_event=self.stop_event)
        return processed

    def run(self) -> dict[str, Any]:
        """Run the hunt; returns a JSON-serializable summary dict with timings."""
        self._started_at = time.monotonic()
        self._finished_at = None
        db.init_db()
        if self._stop_requested():
            if self._owns_session and self._session is not None:
                try:
                    self._session.close()
                except Exception:
                    pass
                self._session = None
            self._finished_at = time.monotonic()
            return self.summary()
        if self._session is None:
            self._session = requests.Session()
            self._owns_session = True
        headless = False if self.headed else None
        batch_size = min(15, max(1, int(getattr(config, "SCRAPER_BATCH_SIZE", 10))))
        plan = self._build_query_plan()
        log.info(
            "Continuous hunt plan: %s unique queries, target=%s lead(s), batch_size=%s, mode=%s%s",
            len(plan),
            self.limit,
            batch_size,
            "high_volume" if self.discovery_mode else "full",
            f", state={self.location}" if self.location else ", any US state",
        )
        meta_kwargs: dict[str, Any] = {}
        if _accepts_keyword(MetaAdLibraryHunter, "stop_event"):
            meta_kwargs["stop_event"] = self.stop_event
        if _accepts_keyword(MetaAdLibraryHunter, "fast_mode"):
            meta_kwargs["fast_mode"] = self.discovery_mode
        try:
            # The whole hunt holds the exclusive scrape lease and its browser
            # stays closed before any send/IMAP work can begin. Candidates are
            # scraped/saved in small batches (10-15 by default), with a fresh
            # gc.collect() after every batch to keep Playwright/parser memory low.
            with coordination.scrape_session():
                with self.browser_factory(headless=headless) as browser:
                    self._browser = browser
                    try:
                        # High-volume discovery never touches BBB: its lookup is
                        # slow and is not a qualification requirement.
                        if not self.discovery_mode:
                            self._bbb = self.bbb_factory(
                                browser=browser, session=self._session
                            )
                        meta = MetaAdLibraryHunter(
                            getattr(browser, "page", None), **meta_kwargs
                        )
                        for round_index in range(self.max_rounds):
                            if (
                                self._target_reached()
                                or self.stats.candidates_processed >= self.max_candidates
                                or self._stop_requested()
                            ):
                                break
                            new_advertisers = 0
                            for query in plan:
                                if (
                                    self._target_reached()
                                    or self.stats.candidates_processed
                                    >= self.max_candidates
                                    or self._stop_requested()
                                ):
                                    break
                                self.stats.queries_run += 1
                                log.info(
                                    "=== Meta Ad Library query %r (pass %s/%s) ===",
                                    query,
                                    round_index + 1,
                                    self.max_rounds,
                                )
                                try:
                                    ads = meta.fetch_query(query)
                                except ScraperError as exc:
                                    self.stats.errors += 1
                                    log.warning(
                                        "Meta query %r failed: %s", query, exc
                                    )
                                    continue
                                if self._stop_requested():
                                    break
                                self.stats.ads_seen += len(ads)
                                advertisers = group_meta_ads(ads)
                                self.stats.advertisers_seen += len(advertisers)
                                evidence = getattr(meta, "last_search_evidence", None)
                                if self.discovery_mode and isinstance(evidence, dict):
                                    _mark_meta_ads_verified(advertisers, evidence)
                                local = [
                                    a
                                    for a in advertisers
                                    if is_local_hvac_advertiser(a)
                                ]
                                local.sort(
                                    key=lambda a: (
                                        bool(a.website),
                                        a.active_ad_count,
                                        len(a.ad_text or ""),
                                    ),
                                    reverse=True,
                                )
                                log.info(
                                    "Query %r: %s advertiser(s), %s look like local HVAC prospects",
                                    query,
                                    len(advertisers),
                                    len(local),
                                )
                                selected = self._select_query_candidates(local)
                                for start in range(0, len(selected), batch_size):
                                    if (
                                        self._target_reached()
                                        or self.stats.candidates_processed
                                        >= self.max_candidates
                                        or self._stop_requested()
                                    ):
                                        break
                                    chunk = selected[start : start + batch_size]
                                    try:
                                        new_advertisers += (
                                            self._process_advertiser_batch(chunk)
                                        )
                                    finally:
                                        gc.collect()
                                if self._stop_requested():
                                    break
                            if new_advertisers == 0:
                                log.info(
                                    "Continuous hunt: pass %s produced no new advertisers; stopping",
                                    round_index + 1,
                                )
                                break
                    finally:
                        bbb_client = self._bbb
                        if bbb_client is not None:
                            closer = getattr(bbb_client, "close", None)
                            if callable(closer):
                                try:
                                    closer()
                                except Exception:
                                    pass
                        self._browser = None
                        self._bbb = None
        finally:
            self._browser = None
            self._bbb = None
            if self._owns_session and self._session is not None:
                try:
                    self._session.close()
                except Exception:
                    pass
                self._session = None
            gc.collect()
        if self.stop_event is not None and self.stop_event.is_set():
            self._stopped = True
        self._finished_at = time.monotonic()
        return self.summary()

    def _crawl_site(self, website: str) -> WebsiteCrawl:
        try:
            return crawl_company_website(website, session=self._session)
        except ScraperBlocked as exc:
            log.info("Company website blocked for %s: %s", website, exc)
        except Exception as exc:
            log.info("Could not crawl company website %s: %s", website, exc)
        return WebsiteCrawl(url=website, final_url=website)


    @staticmethod
    def _clean_owner_name(value: Any) -> str:
        normalized = normalize_person_name(value)
        return normalized if normalized and is_probable_person_name(normalized) else ""

    def _discover_candidate(self, advertiser: MetaAdvertiser) -> bool:
        """Stage 1: fast qualification + optional one-homepage contact collection.

        Saves a ``discovered`` lead with whatever fields were quickly available.
        Missing website, email, owner, phone, state, BBB record, emergency-service
        wording or Meta verification never rejects a qualified US HVAC company.
        """
        started = time.monotonic()
        company = _clean_text(getattr(advertiser, "page_name", ""))
        if not company:
            return self._reject("(unknown)", "invalid_company_name")
        meta_website = (
            advertiser.website if is_company_website(advertiser.website) else ""
        )
        if db.find_duplicate_lead(
            company_name=company, website=meta_website or ""
        ) is not None:
            self.stats.duplicates += 1
            log.info("Skipping %s: already in database", company)
            return False

        # Cheap minimum qualification: local HVAC business with Meta presence.
        if not is_local_hvac_advertiser(advertiser):
            return self._reject(company, "not_hvac_or_not_local_business")

        ad_blob = "\n".join(
            [
                company,
                advertiser.ad_text or "",
                " ".join(advertiser.ad_titles),
                " ".join(advertiser.categories),
                meta_website or "",
            ]
        )
        raw_states, ad_city = extract_us_location_from_text(ad_blob)
        phone = _phone_from_text(ad_blob)
        ad_emails = _extract_emails_from_text(ad_blob)
        has_us_hint = bool(
            raw_states or phone or _US_POSTAL_RE.search(ad_blob)
        )
        if not has_us_hint and (
            _FOREIGN_LOCATION_RE.search(ad_blob)
            or _FOREIGN_POSTAL_RE.search(ad_blob)
        ):
            return self._reject(company, "outside_us")
        if self.location and raw_states and self.location not in raw_states:
            return self._reject(
                company,
                "outside_requested_location",
                f"{'/'.join(sorted(raw_states))} != {self.location}",
            )
        real_business_signals = sum(
            bool(value)
            for value in (
                advertiser.page_id,
                advertiser.page_url,
                advertiser.ad_ids,
                advertiser.active_ad_count,
                meta_website,
                phone,
            )
        )
        if real_business_signals == 0:
            return self._reject(company, "insufficient_business_evidence")

        website = normalize_website_url(meta_website) if meta_website else ""
        emails: list[str] = list(ad_emails)
        address = ""
        owner_name = ""
        owner_title = ""
        website_text = ""
        homepage_attempted = False
        homepage_ok = False
        known_states = set(raw_states)
        site_state = ""
        if website and bool(
            getattr(config, "SCRAPER_DISCOVERY_FETCH_HOMEPAGE", True)
        ):
            homepage_attempted = True
            self._homepages_attempted += 1
            try:
                crawl = fetch_company_homepage(website, session=self._session)
            except Exception as exc:
                log.info(
                    "Discovery homepage skipped for %s (%s): %s",
                    company,
                    website,
                    exc,
                )
            else:
                if crawl.pages_visited:
                    homepage_ok = True
                    self._homepages_succeeded += 1
                    final_url = normalize_website_url(crawl.final_url)
                    if final_url and is_company_website(final_url):
                        website = final_url
                    emails.extend(crawl.emails)
                    phone = phone or _clean_phone(crawl.phone or "")
                    address = _clean_text(crawl.address)
                    site_state = normalize_us_state(
                        crawl.state
                    ) or _address_state(address)
                    if site_state:
                        known_states.add(site_state)
                    if crawl.owner_name:
                        cleaned_owner = self._clean_owner_name(crawl.owner_name)
                        if cleaned_owner:
                            owner_name = cleaned_owner
                            owner_title = _normalize_title(crawl.owner_title)
                    text_limit = max(
                        1,
                        int(
                            getattr(
                                config, "SCRAPER_MAX_WEBSITE_TEXT_CHARS", 2500
                            )
                        ),
                    )
                    website_text = _clean_text(crawl.text)[:text_limit].strip()

        # A site can reveal that an ad seen in a US query is actually foreign
        # or in another requested state. Unknown location is never a rejection.
        site_evidence = " ".join([ad_blob, address, website_text[:1200]])
        if not (known_states or phone or _US_POSTAL_RE.search(site_evidence)) and (
            _FOREIGN_LOCATION_RE.search(site_evidence)
            or _FOREIGN_POSTAL_RE.search(site_evidence)
        ):
            return self._reject(company, "outside_us")
        if self.location and known_states and self.location not in known_states:
            return self._reject(
                company,
                "outside_requested_location",
                f"{'/'.join(sorted(known_states))} != {self.location}",
            )

        if not owner_name:
            raw_owner, raw_title = extract_owner_from_text(ad_blob)
            cleaned_owner = self._clean_owner_name(raw_owner)
            if cleaned_owner:
                owner_name = cleaned_owner
                owner_title = _normalize_title(raw_title)
        state = site_state or (
            next(iter(known_states)) if len(known_states) == 1 else ""
        )
        city = _city_from_address(address) or (ad_city if state else "")

        website_emails: list[str] = []
        for raw_email in emails:
            candidate_email = _clean_text(raw_email).lower()
            if (
                candidate_email
                and candidate_email not in website_emails
                and is_usable_email(candidate_email)
            ):
                website_emails.append(candidate_email)
        primary_email = _primary_business_email(website_emails, ad_blob)

        requested_meta_status = _clean_text(
            getattr(advertiser, "meta_ads_status", "")
        ).upper()
        # VERIFIED_ACTIVE is accepted only with the active-only US search URL
        # evidence that _mark_meta_ads_verified attaches; a bare claim (or ad
        # ids without that observation) stays NOT_VERIFIED.
        verified_active = bool(
            requested_meta_status == config.META_ADS_VERIFIED_ACTIVE
            and advertiser.active_ad_count > 0
            and advertiser.meta_search_url
        )
        if verified_active:
            meta_status = config.META_ADS_VERIFIED_ACTIVE
        elif (
            requested_meta_status == config.META_ADS_NO_ACTIVE_ADS_FOUND
            and advertiser.active_ad_count <= 0
        ):
            meta_status = config.META_ADS_NO_ACTIVE_ADS_FOUND
        else:
            meta_status = config.META_ADS_NOT_VERIFIED
        meta_evidence: dict[str, Any] = {
            "status": meta_status,
            "active_ad_count": int(advertiser.active_ad_count or 0),
            "ad_archive_ids": list(advertiser.ad_ids[:10]),
            "query": advertiser.meta_search_query,
            "search_url": advertiser.meta_search_url,
            "active_status_filter": "active" if verified_active else "",
            "country": "US" if verified_active else "",
            "checked_at": advertiser.meta_verified_at,
            "reason": (
                "ad returned by Meta Ad Library active-only US search"
                if verified_active
                else (
                    "explicit Meta check returned no matching active ads"
                    if meta_status == config.META_ADS_NO_ACTIVE_ADS_FOUND
                    else "no active-ad observation attached; activity not claimed"
                )
            ),
        }
        discovered_at = _utc_now_iso()
        duration = max(0.0, time.monotonic() - started)
        source_url = (
            advertiser.page_url
            or advertiser.meta_search_url
            or website
            or ""
        )
        meta_ads = _ads_for_context(advertiser)
        context: dict[str, Any] = {
            "source": config.LEAD_SOURCE_DISCOVERY,
            "website": website or None,
            "bbb_url": "",
            "bbb_listed": False,
            "bbb_rating": "",
            "bbb_accredited": False,
            "years_in_business": None,
            "principal_name": owner_name,
            "principal_title": owner_title,
            "phone": phone,
            "address": address,
            "website_text": website_text or None,
            "meta_page_name": advertiser.page_name,
            "meta_page_url": advertiser.page_url,
            "meta_ads": meta_ads,
            "website_emails": website_emails[:30],
            "email_candidates": [],
            "verification": {
                "stage": "discovered",
                "chosen_email": None,
                "contact_status": "unverified",
                "meta_ads": meta_evidence,
                "discovery": {
                    "discovered_at": discovered_at,
                    "homepage_attempted": homepage_attempted,
                    "homepage_ok": homepage_ok,
                    "duration_seconds": round(duration, 4),
                    "query_location": self.location,
                    "website_emails": website_emails[:30],
                },
            },
        }
        lead_record: dict[str, Any] = {
            "company_name": company,
            "email": primary_email or None,
            "owner_name": owner_name or None,
            "phone": phone or None,
            "website": website or None,
            "city": city or None,
            "state": state or None,
            "source_url": source_url or None,
            "business_category": "HVAC",
            "meta_ads_status": meta_status,
            "status": config.LEAD_STATUS_DISCOVERED,
            "source": config.LEAD_SOURCE_DISCOVERY,
        }
        if self.dry_run:
            self.stats.would_save += 1
            self.saved_leads.append(
                {
                    "lead_id": None,
                    **lead_record,
                    "dry_run": True,
                    "meta_page_url": advertiser.page_url,
                    "duration_seconds": round(duration, 4),
                }
            )
            log.info(
                "[dry-run] Would discover: %s | email=%r website=%r state=%r meta=%s",
                company,
                primary_email or None,
                website or None,
                state or None,
                meta_status,
            )
            self._notify_progress(self.saved_leads[-1])
            return True

        lead_id = db.add_lead(
            company_name=company,
            email=primary_email or None,
            owner_name=owner_name or None,
            phone=phone or None,
            website=website or None,
            source=config.LEAD_SOURCE_DISCOVERY,
            city=city or None,
            state=state or None,
            source_url=source_url or None,
            business_category="HVAC",
            meta_ads_status=meta_status,
            status=config.LEAD_STATUS_DISCOVERED,
            discovered_at=discovered_at,
        )
        if lead_id is None:
            self.stats.duplicates += 1
            log.info("Skipping %s: strict dedup says this lead already exists", company)
            return False
        if not db.save_lead_context(lead_id, context):
            log.warning(
                "Lead #%s discovered but research context could not be stored",
                lead_id,
            )
        self.stats.leads_saved += 1
        self.saved_leads.append(
            {
                "lead_id": lead_id,
                **lead_record,
                "dry_run": False,
                "meta_page_url": advertiser.page_url,
                "duration_seconds": round(duration, 4),
            }
        )
        log.info(
            "Discovered #%s: %s | email=%r website=%r state=%r phone=%r owner=%r meta=%s",
            lead_id,
            company,
            primary_email or None,
            website or None,
            state or None,
            phone or None,
            owner_name or None,
            meta_status,
        )
        self._notify_progress(self.saved_leads[-1])
        return True

    def process_candidate(self, advertiser: MetaAdvertiser, bbb: BBBClient) -> bool:
        """Run high-volume discovery or the legacy deep pipeline for one advertiser."""
        if getattr(self, "discovery_mode", False):
            return self._discover_candidate(advertiser)
        company = _clean_text(advertiser.page_name)
        if not company:
            return self._reject("(unknown)", "invalid_company_name")
        meta_website = advertiser.website if is_company_website(advertiser.website) else ""
        if db.find_duplicate_lead(company_name=company, website=meta_website or "") is not None:
            self.stats.duplicates += 1
            log.info("Skipping %s: already in database", company)
            return False

        log.info(
            "Evaluating prospect: %s%s",
            company,
            f" ({meta_website})" if meta_website else "",
        )

        # --- Step B: OPTIONAL BBB enrichment (never a rejection filter) ----
        # BBB.org is only used to enrich the lead (rating, owner, phone,
        # address). If the company is not listed, inactive, non-US, blocked
        # or BBB crashes, we simply continue with the website crawl.
        directory = None
        profile = None
        try:
            directory, profile = bbb.lookup(company)
        except Exception as exc:
            self.stats.errors += 1
            log.warning("BBB enrichment unavailable for %s: %s", company, exc)
            directory, profile = None, None
        if directory is None and profile is None:
            log.info(
                "Not found on BBB (optional) — continuing with website crawl: %s",
                company,
            )

        profile_website = profile.website if profile is not None else ""
        directory_website = directory.website if directory is not None else ""
        profile_url = (profile.url if profile is not None else "") or (
            directory.url if directory is not None else ""
        )
        website = ""
        for candidate_site in (profile_website, meta_website, directory_website):
            if candidate_site and is_company_website(candidate_site):
                website = normalize_website_url(candidate_site)
                break
        if not website:
            return self._reject(company, "no_company_website")
        if db.find_duplicate_lead(website=website) is not None:
            self.stats.duplicates += 1
            log.info(
                "Skipping %s: domain %s is already in database",
                company,
                db.extract_domain(website),
            )
            return False

        # --- Step C: website crawl, owner discovery, email candidates ------
        crawl = self._crawl_site(website)
        text_limit = max(1, int(getattr(config, "SCRAPER_MAX_WEBSITE_TEXT_CHARS", 2500)))
        min_text = max(1, int(getattr(config, "SCRAPER_MIN_WEBSITE_TEXT_CHARS", 100)))
        website_text = _clean_text(crawl.text)[:text_limit].strip()
        if len(website_text) < min_text:
            # Empty/failed/short crawl: skip the lead instead of letting the
            # LLM write from missing data.
            return self._reject(
                company,
                "insufficient_website_text",
                f"{len(website_text)} chars < {min_text}",
            )
        primary_url = crawl.final_url or website
        company_domains: set[str] = set()
        for candidate_site in (website, primary_url):
            host = _host_without_www(candidate_site)
            if host:
                company_domains.add(host)
        generation_domain = email_generation_domain(primary_url) or email_generation_domain(website)

        # Optional state filter: reject ONLY when we actually know the
        # company's state(s) from BBB or its website and none match. Unknown
        # state is accepted (the Meta query was already state-qualified).
        if self.location:
            bbb_state = ""
            for raw_address in (
                profile.address if profile is not None else "",
                directory.address if directory is not None else "",
            ):
                bbb_state = bbb_state or _address_state(raw_address)
            site_state = normalize_us_state(crawl.state) or _address_state(crawl.address)
            known_states = sorted({state for state in (bbb_state, site_state) if state})
            if known_states and self.location not in known_states:
                return self._reject(
                    company,
                    "outside_requested_location",
                    f"{'/'.join(known_states)} != {self.location}",
                )

        bbb_owner = self._clean_owner_name(
            profile.principal_name if profile is not None else ""
        )
        if bbb_owner:
            owner_name = bbb_owner
            owner_title = _normalize_title(profile.principal_title)
        else:
            site_owner = self._clean_owner_name(crawl.owner_name)
            owner_name = site_owner
            owner_title = _normalize_title(crawl.owner_title) if site_owner else ""

        website_emails = list(crawl.emails)
        candidates = build_email_candidates(
            website_emails, company_domains, owner_name, generation_domain
        )
        if not candidates:
            detail = (
                "only generic/role inboxes or no published email, and no owner name/domain for smart generation"
                if website_emails
                else "no owner name or email found on website"
            )
            return self._reject(company, "no_decision_maker_email_candidates", detail)

        chosen, attempts = verify_email_candidates(
            candidates,
            skip_smtp=self.skip_smtp,
            max_candidates=self.max_email_candidates,
            verifier=self._verifier,
        )
        if chosen is None:
            return self._reject(
                company, "no_deliverable_email", f"tried {len(attempts)} candidate(s)"
            )

        phone = _clean_phone(
            (profile.phone if profile is not None else "")
            or (directory.phone if directory is not None else "")
            or crawl.phone
            or ""
        )
        address = _clean_text(
            (profile.address if profile is not None else "")
            or (directory.address if directory is not None else "")
            or crawl.address
            or ""
        )
        years = profile.years_in_business if profile is not None else None
        rating = (
            (profile.rating if profile is not None else "")
            or (directory.rating if directory is not None else "")
            or ""
        )
        accredited = bool(
            (profile.accredited if profile is not None else False)
            or (directory.accredited if directory is not None else False)
        )
        meta_ads = _ads_for_context(advertiser)
        chosen_verification = chosen["verification"]

        context: dict[str, Any] = {
            "source": config.LEAD_SOURCE,
            "website": website,
            "bbb_url": profile_url,
            "bbb_listed": bool(directory is not None or profile is not None),
            "bbb_rating": rating,
            "bbb_accredited": accredited,
            "years_in_business": years,
            "principal_name": owner_name,
            "principal_title": owner_title,
            "phone": phone,
            "address": address,
            "website_text": website_text,
            "meta_page_name": advertiser.page_name,
            "meta_page_url": advertiser.page_url,
            "meta_ads": meta_ads,
            "website_emails": website_emails[:30],
            "email_candidates": [
                {
                    "email": item["email"],
                    "source": item["source"],
                    "priority": item["priority"],
                }
                for item in candidates[: self.max_email_candidates]
            ],
            "verification": {
                "chosen_email": chosen["email"],
                "method": chosen_verification["method"],
                "detail": chosen_verification["detail"],
                "mx_hosts": chosen_verification.get("mx_hosts", []),
                "attempts": attempts,
                "skip_smtp": self.skip_smtp,
                "checked_at": _utc_now_iso(),
            },
        }

        # --- Save verified lead + research context -------------------------
        lead_record = {
            "company_name": company,
            "email": chosen["email"],
            "owner_name": owner_name,
            "phone": phone,
            "website": website,
            "source": config.LEAD_SOURCE,
        }
        if self.dry_run:
            self.stats.would_save += 1
            self.saved_leads.append(
                {
                    "lead_id": None,
                    **lead_record,
                    "status": config.LEAD_STATUS_NEW,
                    "dry_run": True,
                    "verification_method": chosen_verification["method"],
                }
            )
            log.info(
                "[dry-run] Would save lead: %s <%s> owner=%r phone=%r website=%s via %s",
                company,
                chosen["email"],
                owner_name,
                phone,
                website,
                chosen_verification["method"],
            )
            self._notify_progress(self.saved_leads[-1])
            return True

        lead_id = db.add_lead(
            company_name=company,
            email=chosen["email"],
            owner_name=owner_name or None,
            phone=phone or None,
            website=website,
            source=config.LEAD_SOURCE,
        )
        if lead_id is None:
            self.stats.duplicates += 1
            log.info(
                "Skipping %s <%s>: strict dedup says this lead already exists",
                company,
                chosen["email"],
            )
            return False
        if not db.save_lead_context(lead_id, context):
            log.warning("Lead #%s saved but research context could not be stored", lead_id)
        self.stats.leads_saved += 1
        self.saved_leads.append(
            {
                "lead_id": lead_id,
                **lead_record,
                "status": config.LEAD_STATUS_NEW,
                "dry_run": False,
                "verification_method": chosen_verification["method"],
            }
        )
        log.info(
            "Saved lead #%s: %s <%s> | owner=%r | phone=%r | BBB %s%s | verified by %s",
            lead_id,
            company,
            chosen["email"],
            owner_name,
            phone,
            rating or "n/a",
            " Accredited" if accredited else "",
            chosen_verification["method"],
        )
        self._notify_progress(self.saved_leads[-1])
        return True


# ---------------------------------------------------------------------------
# Stage 2/3: enrichment, contact verification/promotion, Meta status checks
# ---------------------------------------------------------------------------


def _merge_email_lists(*groups: Any) -> list[str]:
    merged: list[str] = []
    for group in groups:
        if isinstance(group, str):
            group = [group]
        if not isinstance(group, (list, tuple, set)):
            continue
        for raw in group:
            email = _clean_text(raw).lower()
            if email and email not in merged and is_usable_email(email):
                merged.append(email)
    return merged


def _verification_dict(context: dict[str, Any] | None) -> dict[str, Any]:
    raw = (context or {}).get("verification")
    return dict(raw) if isinstance(raw, dict) else {}


def enrich_discovered_lead(
    lead_id: int,
    *,
    session: Any = None,
    timeout: float | None = None,
    save: bool = True,
) -> dict[str, Any]:
    """Stage 2: one-homepage contact enrichment for a ``discovered`` lead.

    Never verifies email and never promotes the lead to the sender queue.
    Failures leave the lead and its existing data untouched.
    """
    db.init_db()
    lead = db.get_lead(lead_id)
    if not lead:
        return {"lead_id": lead_id, "enriched": False, "reason": "lead_not_found"}
    if lead.get("status") != config.LEAD_STATUS_DISCOVERED:
        return {"lead_id": lead_id, "enriched": False, "reason": "not_discovered"}
    context = db.get_lead_context(lead_id) or {}
    verification = _verification_dict(context)
    website = normalize_website_url(
        lead.get("website") or context.get("website") or ""
    )
    context_website = normalize_website_url(context.get("website") or "")
    if context_website and not website:
        website = context_website
    emails = _merge_email_lists(context.get("website_emails"), lead.get("email"))
    owner_name = _clean_text(lead.get("owner_name") or context.get("principal_name"))
    owner_title = _clean_text(context.get("principal_title"))
    phone = _clean_text(lead.get("phone") or context.get("phone"))
    address = _clean_text(context.get("address"))
    state = _clean_text(lead.get("state"))
    city = _clean_text(lead.get("city"))
    website_text = _clean_text(context.get("website_text"))

    homepage_attempted = False
    homepage_ok = False
    if website:
        homepage_attempted = True
        try:
            crawl = fetch_company_homepage(
                website, session=session, timeout=timeout
            )
        except Exception as exc:
            log.info("Enrichment homepage skipped for %s: %s", website, exc)
        else:
            if crawl.pages_visited:
                homepage_ok = True
                final_url = normalize_website_url(crawl.final_url)
                if final_url and is_company_website(final_url):
                    website = final_url
                emails = _merge_email_lists(emails, crawl.emails)
                phone = phone or _clean_phone(crawl.phone or "")
                address = address or _clean_text(crawl.address)
                state = (
                    state
                    or normalize_us_state(crawl.state)
                    or _address_state(address)
                )
                city = city or _city_from_address(address)
                if crawl.owner_name:
                    candidate_owner = normalize_person_name(crawl.owner_name)
                    if candidate_owner and is_probable_person_name(candidate_owner):
                        owner_name = owner_name or candidate_owner
                        owner_title = owner_title or _normalize_title(
                            crawl.owner_title
                        )
                text_limit = max(
                    1, int(getattr(config, "SCRAPER_MAX_WEBSITE_TEXT_CHARS", 2500))
                )
                website_text = website_text or _clean_text(crawl.text)[
                    :text_limit
                ].strip()

    primary_email = _clean_text(lead.get("email")) or (
        emails[0] if emails else ""
    )
    updates = {
        "owner_name": owner_name if owner_name != _clean_text(lead.get("owner_name")) else "",
        "phone": phone if phone != _clean_text(lead.get("phone")) else "",
        "website": website if website != _clean_text(lead.get("website")) else "",
        "email": primary_email
        if primary_email and primary_email != _clean_text(lead.get("email"))
        else "",
        "city": city if city != _clean_text(lead.get("city")) else "",
        "state": state if state != _clean_text(lead.get("state")) else "",
    }
    contact_changed = any(updates.values())
    saved = False
    if save and (contact_changed or homepage_attempted):
        if contact_changed:
            saved = db.update_lead_contact(lead_id, **updates)
        context.update(
            {
                "website": website or context.get("website"),
                "principal_name": owner_name or context.get("principal_name"),
                "principal_title": owner_title or context.get("principal_title"),
                "phone": phone or context.get("phone"),
                "address": address or context.get("address"),
                "website_text": website_text or context.get("website_text"),
                "website_emails": emails[:30],
            }
        )
        discovery = dict(verification.get("discovery") or {})
        discovery["enrichment"] = {
            "attempted_at": _utc_now_iso(),
            "homepage_attempted": homepage_attempted,
            "homepage_ok": homepage_ok,
        }
        verification["discovery"] = discovery
        context["verification"] = verification
        saved = db.save_lead_context(lead_id, context) or saved

    return {
        "lead_id": lead_id,
        "enriched": bool(contact_changed or (homepage_attempted and homepage_ok)),
        "contact_changed": bool(contact_changed),
        "saved": bool(saved),
        "homepage_attempted": homepage_attempted,
        "homepage_ok": homepage_ok,
        "website": website,
        "website_text_chars": len(website_text),
        "emails": emails[:30],
        "lead": db.get_lead(lead_id),
    }


def enrich_discovered_leads(limit: int = 50, **kwargs: Any) -> dict[str, Any]:
    """Stage 2 batch over the oldest ``discovered`` leads (never sends)."""
    db.init_db()
    results = []
    for lead in db.get_discovered_leads(limit=limit):
        try:
            results.append(enrich_discovered_lead(int(lead["id"]), **kwargs))
        except Exception as exc:
            results.append(
                {
                    "lead_id": int(lead["id"]),
                    "enriched": False,
                    "reason": "error",
                    "detail": f"{type(exc).__name__}: {exc}"[:240],
                }
            )
    return {
        "processed": len(results),
        "enriched": sum(1 for item in results if item.get("enriched")),
        "contact_changed": sum(1 for item in results if item.get("contact_changed")),
        "results": results,
    }


def verify_discovered_lead(
    lead_id: int,
    *,
    skip_smtp: bool | None = None,
    verifier: Any = None,
    promote: bool = True,
) -> dict[str, Any]:
    """Stage 3: verify a decision-maker email and optionally promote to ``new``.

    Promotion requires both a deliverable decision-maker address and enough
    stored website text for grounded personalization, so the existing sender
    contract is never weakened. Failure keeps the lead in ``discovered``.
    """
    db.init_db()
    lead = db.get_lead(lead_id)
    if not lead:
        return {"lead_id": lead_id, "verified": False, "promoted": False, "reason": "lead_not_found"}
    if lead.get("status") != config.LEAD_STATUS_DISCOVERED:
        return {"lead_id": lead_id, "verified": False, "promoted": False, "reason": "not_discovered"}
    context = db.get_lead_context(lead_id) or {}
    verification = _verification_dict(context)
    website = normalize_website_url(
        lead.get("website") or context.get("website") or ""
    )
    website_emails = _merge_email_lists(
        context.get("website_emails"), lead.get("email")
    )
    owner_name = _clean_text(
        lead.get("owner_name") or context.get("principal_name")
    )
    domains: set[str] = set()
    for candidate_site in (website, _clean_text(context.get("website"))):
        host = _host_without_www(candidate_site)
        if host:
            domains.add(host)
    generation_domain = email_generation_domain(website)
    candidates = build_email_candidates(
        website_emails, domains, owner_name, generation_domain
    )
    checked_at = _utc_now_iso()
    max_candidates = max(
        1, int(getattr(config, "SCRAPER_MAX_EMAIL_CANDIDATES", 8))
    )
    context["website_emails"] = website_emails[:30]
    context["email_candidates"] = [
        {
            "email": item["email"],
            "source": item["source"],
            "priority": item["priority"],
        }
        for item in candidates[:max_candidates]
    ]

    if not candidates:
        contact = {
            "status": "no_decision_maker_email_candidates",
            "checked_at": checked_at,
            "attempts": [],
        }
        verification["chosen_email"] = None
        verification["contact_verification"] = contact
        context["verification"] = verification
        db.save_lead_context(lead_id, context)
        return {
            "lead_id": lead_id,
            "verified": False,
            "promoted": False,
            "reason": "no_decision_maker_email_candidates",
            "attempts": [],
        }

    chosen, attempts = verify_email_candidates(
        candidates,
        skip_smtp=skip_smtp,
        max_candidates=max_candidates,
        verifier=verifier,
    )
    context["verification"] = verification
    context["website_emails"] = website_emails[:30]
    if chosen is None:
        contact = {
            "status": "no_deliverable_email",
            "checked_at": checked_at,
            "attempts": attempts,
        }
        verification["chosen_email"] = None
        verification["method"] = ""
        verification["attempts"] = attempts
        verification["skip_smtp"] = bool(
            config.SCRAPER_SKIP_SMTP_CHECK if skip_smtp is None else skip_smtp
        )
        verification["contact_verification"] = contact
        context["verification"] = verification
        db.save_lead_context(lead_id, context)
        return {
            "lead_id": lead_id,
            "verified": False,
            "promoted": False,
            "reason": "no_deliverable_email",
            "attempts": attempts,
        }

    chosen_email = chosen["email"]
    chosen_record = chosen["verification"]
    contact = {
        "status": "verified_deliverable",
        "checked_at": checked_at,
        "chosen_email": chosen_email,
        "method": chosen_record["method"],
        "detail": chosen_record["detail"],
        "attempts": attempts,
    }
    verification.update(
        {
            "chosen_email": chosen_email,
            "method": chosen_record["method"],
            "detail": chosen_record["detail"],
            "mx_hosts": chosen_record.get("mx_hosts", []),
            "attempts": attempts,
            "skip_smtp": bool(
                config.SCRAPER_SKIP_SMTP_CHECK if skip_smtp is None else skip_smtp
            ),
            "checked_at": checked_at,
            "contact_verification": contact,
        }
    )
    context["verification"] = verification
    db.save_lead_context(lead_id, context)

    website_text = _clean_text(context.get("website_text") or "")
    minimum_text = max(
        1, int(getattr(config, "SCRAPER_MIN_WEBSITE_TEXT_CHARS", 100))
    )
    contact_fields = {
        "email": chosen_email,
        "owner_name": owner_name or None,
        "phone": _clean_text(lead.get("phone") or context.get("phone")) or None,
        "website": website or None,
        "city": _clean_text(lead.get("city")) or None,
        "state": _clean_text(lead.get("state")) or None,
    }
    if len(website_text) < minimum_text:
        db.update_lead_contact(lead_id, **contact_fields)
        contact["status"] = "verified_waiting_for_website_grounding"
        context["verification"] = verification
        db.save_lead_context(lead_id, context)
        return {
            "lead_id": lead_id,
            "verified": True,
            "promoted": False,
            "email": chosen_email,
            "method": chosen_record["method"],
            "reason": "insufficient_website_text",
            "attempts": attempts,
        }
    if not promote:
        db.update_lead_contact(lead_id, **contact_fields)
        return {
            "lead_id": lead_id,
            "verified": True,
            "promoted": False,
            "email": chosen_email,
            "method": chosen_record["method"],
            "reason": "promotion_disabled",
            "attempts": attempts,
        }
    promoted = db.promote_discovered_lead(
        lead_id,
        chosen_email,
        owner_name=owner_name or None,
        phone=_clean_text(lead.get("phone") or context.get("phone")) or None,
        website=website or None,
        city=_clean_text(lead.get("city")) or None,
        state=_clean_text(lead.get("state")) or None,
    )
    if not promoted:
        contact["status"] = "verified_promotion_conflict"
        context["verification"] = verification
        db.save_lead_context(lead_id, context)
        return {
            "lead_id": lead_id,
            "verified": True,
            "promoted": False,
            "email": chosen_email,
            "method": chosen_record["method"],
            "reason": "promotion_conflict",
            "attempts": attempts,
        }
    contact["status"] = "verified_and_promoted"
    contact["promoted_at"] = _utc_now_iso()
    verification["stage"] = config.LEAD_STATUS_NEW
    context["verification"] = verification
    db.save_lead_context(lead_id, context)
    return {
        "lead_id": lead_id,
        "verified": True,
        "promoted": True,
        "email": chosen_email,
        "method": chosen_record["method"],
        "attempts": attempts,
    }


def verify_discovered_leads(limit: int = 50, **kwargs: Any) -> dict[str, Any]:
    """Stage 3 batch over ``discovered`` leads; promotes only verified ones."""
    db.init_db()
    results = []
    for lead in db.get_discovered_leads(limit=limit):
        try:
            results.append(verify_discovered_lead(int(lead["id"]), **kwargs))
        except Exception as exc:
            results.append(
                {
                    "lead_id": int(lead["id"]),
                    "verified": False,
                    "promoted": False,
                    "reason": "error",
                    "detail": f"{type(exc).__name__}: {exc}"[:240],
                }
            )
    return {
        "processed": len(results),
        "verified": sum(1 for item in results if item.get("verified")),
        "promoted": sum(1 for item in results if item.get("promoted")),
        "results": results,
    }


def _meta_evidence_from_advertiser(
    advertiser: MetaAdvertiser, query: str, evidence: dict[str, Any] | None
) -> dict[str, Any]:
    search = evidence if isinstance(evidence, dict) else {}
    return {
        "status": advertiser.meta_ads_status,
        "active_ad_count": int(advertiser.active_ad_count or 0),
        "ad_archive_ids": list(advertiser.ad_ids[:10]),
        "query": advertiser.meta_search_query or query,
        "search_url": advertiser.meta_search_url or str(search.get("search_url") or ""),
        "active_status_filter": "active"
        if advertiser.meta_ads_status == config.META_ADS_VERIFIED_ACTIVE
        else "",
        "country": "US"
        if advertiser.meta_ads_status == config.META_ADS_VERIFIED_ACTIVE
        else "",
        "checked_at": advertiser.meta_verified_at
        or str(search.get("checked_at") or _utc_now_iso()),
        "reason": "ad returned by Meta Ad Library active-only US search",
    }


def _verify_lead_meta_ads_with_hunter(
    lead: dict[str, Any],
    meta_hunter: Any,
    *,
    query: str | None = None,
    save: bool = True,
) -> dict[str, Any]:
    lead_id = int(lead["id"])
    company = _clean_text(lead.get("company_name"))
    search_query = _clean_text(query) or company
    try:
        ads = meta_hunter.fetch_query(search_query)
    except Exception as exc:
        log.info("Meta ads check unavailable for %s: %s", company, exc)
        return {
            "lead_id": lead_id,
            "updated": False,
            "status": lead.get("meta_ads_status")
            or config.META_ADS_NOT_VERIFIED,
            "reason": "meta_lookup_failed",
            "detail": f"{type(exc).__name__}: {exc}"[:200],
        }
    raw_evidence = getattr(meta_hunter, "last_search_evidence", None)
    search_evidence = raw_evidence if isinstance(raw_evidence, dict) else {}
    advertisers = group_meta_ads(ads or [])
    _mark_meta_ads_verified(advertisers, search_evidence)
    target = db.normalize_company_name(company)
    matches: list[MetaAdvertiser] = []
    if target:
        for advertiser in advertisers:
            key = db.normalize_company_name(advertiser.page_name)
            if not key:
                continue
            if key == target or (len(target) >= 5 and (target in key or key in target)):
                matches.append(advertiser)
    verified_match = next(
        (
            advertiser
            for advertiser in matches
            if advertiser.meta_ads_status == config.META_ADS_VERIFIED_ACTIVE
        ),
        None,
    )
    if verified_match is not None:
        status = config.META_ADS_VERIFIED_ACTIVE
        evidence = _meta_evidence_from_advertiser(
            verified_match, search_query, search_evidence
        )
    elif matches:
        status = config.META_ADS_NOT_VERIFIED
        evidence = {
            "status": status,
            "active_ad_count": 0,
            "ad_archive_ids": [],
            "query": search_query,
            "search_url": str(search_evidence.get("search_url") or ""),
            "active_status_filter": "",
            "country": "",
            "checked_at": str(search_evidence.get("checked_at") or _utc_now_iso()),
            "reason": "advertiser matched but no verifiable active-ad evidence was returned",
        }
    else:
        status = config.META_ADS_NO_ACTIVE_ADS_FOUND
        evidence = {
            "status": status,
            "active_ad_count": 0,
            "ad_archive_ids": [],
            "query": search_query,
            "search_url": str(search_evidence.get("search_url") or ""),
            "active_status_filter": "active",
            "country": "US",
            "checked_at": str(search_evidence.get("checked_at") or _utc_now_iso()),
            "reason": "explicit active-only US Meta check returned no matching active ads",
        }

    updated = False
    if save:
        updated = db.update_lead_meta_status(lead_id, status)
        context = db.get_lead_context(lead_id) or {}
        verification = _verification_dict(context)
        verification["meta_ads"] = evidence
        context["verification"] = verification
        if verified_match is not None:
            context["meta_ads"] = _ads_for_context(verified_match)
            if verified_match.page_url:
                context["meta_page_url"] = verified_match.page_url
            if verified_match.page_name:
                context["meta_page_name"] = verified_match.page_name
        updated = db.save_lead_context(lead_id, context) and updated
    return {
        "lead_id": lead_id,
        "updated": bool(updated),
        "status": status,
        "matched_advertisers": len(matches),
        "query": search_query,
        "evidence": evidence,
    }


def verify_lead_meta_ads(
    lead_id: int,
    *,
    meta_hunter: Any = None,
    browser_factory: Any = None,
    headed: bool = False,
    query: str | None = None,
    save: bool = True,
) -> dict[str, Any]:
    """Stage 3: explicitly check Meta Ad Library and persist an evidence status.

    A failed lookup never downgrades an existing status. ``NO_ACTIVE_ADS_FOUND``
    is recorded only after a completed active-only US search with no matching
    advertiser; it is not a rejection and the lead stays in its current queue.
    """
    db.init_db()
    lead = db.get_lead(lead_id)
    if not lead:
        return {"lead_id": lead_id, "updated": False, "reason": "lead_not_found"}
    if meta_hunter is not None:
        return _verify_lead_meta_ads_with_hunter(
            lead, meta_hunter, query=query, save=save
        )
    factory = browser_factory or BrowserSession
    headless = False if headed else None
    with factory(headless=headless) as browser:
        hunter = MetaAdLibraryHunter(
            getattr(browser, "page", None), fast_mode=True
        )
        return _verify_lead_meta_ads_with_hunter(
            lead, hunter, query=query, save=save
        )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="scraper.py",
        description=(
            "Jarvis Phase 2 - Autonomous Lead Hunter: finds active US HVAC "
            "advertisers in Meta Ad Library, optionally enriches them from "
            "BBB.org, runs them through a continuous query-variation hunt, "
            "extracts owner/phone/email from company websites, verifies "
            "decision-maker emails, and saves qualified leads."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  python scraper.py --query \"HVAC\" --limit 15\n"
            "  python scraper.py --query \"Air Conditioning\" -q \"Heating and Cooling\" --limit 10\n"
            "  python scraper.py --query \"HVAC\" --location TX --limit 15\n"
            "  python scraper.py --limit 5 --dry-run --verbose\n"
            "  python scraper.py --limit 5 --headed   # solve a BBB Cloudflare check manually\n"
            "\n"
            "Notes:\n"
            "  * Delays between actions are random 4-12s on purpose (human-like).\n"
            "  * Chromium must be installed once: python -m playwright install chromium\n"
            "  * If outbound port 25 is blocked, verified MX records are used as the\n"
            "    deliverability fallback (or pass --skip-smtp to skip the SMTP probe).\n"
            "  * BBB.org is optional enrichment only; missing/inactive BBB listings\n"
            "    never reject a lead (website crawl + Meta data are enough).\n"
            "  * Without --location the hunter accepts any US state and rotates\n"
            "    through query variations and major states/cities until the target\n"
            "    number of valid leads is saved.\n"
            "  * Tune timeouts/limits in .env (see .env.example).\n"
        ),
    )
    parser.add_argument(
        "--query", "-q",
        action="append",
        metavar="KEYWORD",
        help=(
            "Meta Ad Library search keyword; repeat the flag or comma-separate. "
            "Defaults: HVAC, Air Conditioning, Heating and Cooling."
        ),
    )
    parser.add_argument(
        "--location",
        metavar="STATE",
        default="",
        help=(
            "Target this US state (name or 2-letter code, e.g. TX or Texas): "
            "Meta queries are state-qualified (\"HVAC Texas\") and only leads "
            "known to be outside the state are skipped. Empty = any US state."
        ),
    )
    parser.add_argument(
        "--limit", "-n",
        type=int,
        default=15,
        metavar="N",
        help="Target number of verified leads to save (default: 15).",
    )
    parser.add_argument(
        "--max-candidates",
        type=int,
        default=None,
        metavar="N",
        help=(
            "Safety cap on Meta advertisers fully evaluated "
            f"(default: max({config.SCRAPER_MAX_CANDIDATES}, 2 x limit))."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run the hunt without writing leads to the database.",
    )
    parser.add_argument(
        "--full-pipeline",
        action="store_true",
        help=(
            "Opt out of high-volume discovery and use the legacy slow pipeline "
            "(BBB lookup + multi-page crawl + verified email required)."
        ),
    )
    parser.add_argument(
        "--skip-smtp",
        action="store_true",
        help="Skip the SMTP RCPT probe and accept candidates with valid MX records.",
    )
    parser.add_argument(
        "--enrich-discovered",
        type=int,
        default=0,
        metavar="N",
        help="Stage 2: fetch one homepage for up to N discovered leads, then exit.",
    )
    parser.add_argument(
        "--verify-discovered",
        type=int,
        default=0,
        metavar="N",
        help=(
            "Stage 3: verify contact emails for up to N discovered leads and "
            "promote send-ready ones to status 'new', then exit."
        ),
    )
    parser.add_argument(
        "--headed",
        action="store_true",
        help=(
            "Show Chromium so a Cloudflare challenge can be solved manually "
            "(also useful when debugging on a desktop)."
        ),
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable DEBUG logging.",
    )
    return parser


def _configure_logging(verbose: bool) -> None:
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
    for noisy in ("urllib3", "asyncio", "charset_normalizer", "dns.resolver"):
        logging.getLogger(noisy).setLevel(logging.WARNING if verbose else logging.INFO)
    if verbose:
        logging.getLogger("urllib3").setLevel(logging.WARNING)


def _split_query_args(values: list[str] | None) -> list[str]:
    return _dedupe_queries(values) or list(config.DEFAULT_HVAC_QUERIES)


def _print_summary(summary: dict[str, Any]) -> None:
    print()
    print("Lead hunt summary")
    print(f"  Queries searched ........ {summary.get('queries_run', 0)}")
    print(f"  Meta ads seen ........... {summary.get('ads_seen', 0)}")
    print(f"  Advertisers found ....... {summary.get('advertisers_seen', 0)}")
    print(f"  Prospects evaluated ..... {summary.get('candidates_processed', 0)}")
    discovery_mode = summary.get("discovery_mode") == "high_volume"
    if summary.get("location"):
        print(f"  State filter ............ {summary.get('location')}")
    if summary.get("dry_run"):
        label = "Would discover" if discovery_mode else "Would save (verified)"
        print(f"  {label:<24} . {summary.get('would_save', 0)}")
    else:
        label = "Companies discovered" if discovery_mode else "Verified leads saved"
        print(f"  {label:<24} . {summary.get('leads_saved', 0)}")
    print(f"  Existing duplicates ..... {summary.get('duplicates', 0)}")
    print(f"  Rejected ................ {summary.get('rejected', 0)}")
    print(f"  Errors .................. {summary.get('errors', 0)}")
    if discovery_mode:
        print(f"  Elapsed seconds ......... {summary.get('duration_seconds', 0)}")
        print(f"  Avg seconds / company ... {summary.get('avg_seconds_per_company', 0)}")
        print(f"  Companies / hour ........ {summary.get('companies_per_hour', 0)}")
        print(f"  Duplicate rate .......... {summary.get('duplicate_rate', 0)}")
        print(f"  With website ............ {summary.get('website_pct', 0)}%")
        print(f"  With email .............. {summary.get('email_pct', 0)}%")
        print(f"  Verified active Meta ads  {summary.get('verified_active_meta_ads_pct', 0)}%")
    reasons = summary.get("reject_reasons") or {}
    if reasons:
        ordered = sorted(reasons.items(), key=lambda item: (-item[1], item[0]))
        print("    rejection reasons ..... " + ", ".join(f"{key}={value}" for key, value in ordered))
    for lead in summary.get("leads") or []:
        ident = f"#{lead.get('lead_id')}" if lead.get("lead_id") else "(dry-run)"
        owner = lead.get("owner_name") or "owner unknown"
        print(
            f"  + {ident} {lead.get('company_name')} | {lead.get('email') or '-'} | "
            f"{owner} | {lead.get('state') or '?'} | {lead.get('meta_ads_status') or '-'}"
        )
    print()


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.limit < 1:
        parser.error("--limit must be at least 1")
    if args.max_candidates is not None and args.max_candidates < 1:
        parser.error("--max-candidates must be at least 1")

    _configure_logging(bool(args.verbose))
    if args.enrich_discovered or args.verify_discovered:
        if args.enrich_discovered and args.verify_discovered:
            parser.error("choose either --enrich-discovered or --verify-discovered")
        try:
            db.init_db()
            if args.enrich_discovered:
                result = enrich_discovered_leads(limit=args.enrich_discovered)
                print(
                    f"Enriched {result['enriched']}/{result['processed']} discovered lead(s); "
                    f"contact fields changed for {result['contact_changed']}."
                )
            else:
                result = verify_discovered_leads(
                    limit=args.verify_discovered,
                    skip_smtp=True if args.skip_smtp else None,
                )
                print(
                    f"Verified {result['verified']}/{result['processed']} discovered lead(s); "
                    f"promoted {result['promoted']} to send-ready status 'new'."
                )
        except Exception as exc:
            log.error("Discovery stage failed: %s", exc, exc_info=bool(args.verbose))
            return 1
        return 0

    queries = _split_query_args(args.query)
    log.info(
        "Lead hunt starting: target=%s dry_run=%s location=%s mode=%s queries=%s",
        args.limit,
        args.dry_run,
        args.location or "any",
        "full" if args.full_pipeline else "high_volume",
        ", ".join(queries),
    )
    try:
        db.init_db()
        hunter = LeadHunter(
            queries=queries,
            limit=args.limit,
            dry_run=args.dry_run,
            skip_smtp=True if args.skip_smtp else None,
            headed=args.headed,
            location=args.location or None,
            max_candidates=args.max_candidates,
            discovery_mode=not args.full_pipeline,
        )
        summary = hunter.run()
    except ScraperError as exc:
        log.error("Lead hunt could not run: %s", exc)
        return 2
    except KeyboardInterrupt:
        log.warning("Lead hunt interrupted by user")
        return 130
    except Exception as exc:
        log.error("Unexpected lead hunt failure: %s", exc, exc_info=bool(args.verbose))
        return 1

    _print_summary(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
