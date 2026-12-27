"""
Cross-thread coordination for Jarvis network work.

SMTP sends, IMAP checks and lead scraping must never overlap on the small
(512 MB-safe) deployment: Playwright/BeautifulSoup scraping is memory hungry
and Gmail SMTP/IMAP sessions should not run while a scrape batch is active.
Bot jobs and the Auto-Pilot loop run on separate threads, so a process-wide
re-entrant lease is used instead of relying on any single job runner.

``scrape_session`` and ``network_session`` are context managers yielding
``True`` when the lease was acquired. ``network_session`` defaults to
non-blocking: when a scrape batch is active the sender/IMAP caller simply
skips this cycle and retries later. The same thread may nest leases of the
same kind (for example ``run_cycle`` -> ``_daily_maintenance``), but not mix
scrape and network work on one thread.
"""

from __future__ import annotations

import contextlib
import threading
import time
from typing import Iterator

_cond = threading.Condition()
_owner_thread: int | None = None
_owner_kind: str | None = None
_depth = 0


@contextlib.contextmanager
def _lease(
    kind: str,
    *,
    wait: bool = True,
    timeout: float | None = None,
) -> Iterator[bool]:
    global _owner_thread, _owner_kind, _depth
    thread_id = threading.get_ident()
    acquired = False
    with _cond:
        if _owner_thread == thread_id and _owner_kind == kind:
            _depth += 1
            acquired = True
        elif _owner_thread == thread_id and _owner_kind != kind:
            # A non-blocking caller on the same thread (e.g. a test holding a
            # scrape lease and calling run_cycle) simply skips. Waiting here
            # would deadlock, so blocking opposite-kind calls raise loudly.
            if wait:
                raise RuntimeError(
                    f"Cannot start {kind} work while {_owner_kind} work is active "
                    "on the same thread"
                )
        elif not wait:
            if _owner_thread is None:
                _owner_thread = thread_id
                _owner_kind = kind
                _depth = 1
                acquired = True
        else:
            deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
            while _owner_thread is not None:
                if deadline is None:
                    _cond.wait()
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    _cond.wait(remaining)
            if _owner_thread is None:
                _owner_thread = thread_id
                _owner_kind = kind
                _depth = 1
                acquired = True
    try:
        yield acquired
    finally:
        if acquired:
            with _cond:
                if _owner_thread == thread_id and _owner_kind == kind:
                    _depth -= 1
                    if _depth <= 0:
                        _owner_thread = None
                        _owner_kind = None
                        _depth = 0
                        _cond.notify_all()


def scrape_session(
    *, wait: bool = True, timeout: float | None = None
) -> contextlib.AbstractContextManager[bool]:
    """Exclusive lease for a scraping batch (waits for active send/IMAP work)."""
    return _lease("scrape", wait=wait, timeout=timeout)


def network_session(
    *, wait: bool = False, timeout: float | None = None
) -> contextlib.AbstractContextManager[bool]:
    """Lease for SMTP sending or IMAP checking (skips if a scrape is active)."""
    return _lease("network", wait=wait, timeout=timeout)


def active_kind() -> str:
    """Return the currently active lease kind ('' when idle). Used in logs/tests."""
    with _cond:
        return _owner_kind or ""


def is_scraping() -> bool:
    with _cond:
        return _owner_kind == "scrape"


def is_network_busy() -> bool:
    with _cond:
        return _owner_kind == "network"
