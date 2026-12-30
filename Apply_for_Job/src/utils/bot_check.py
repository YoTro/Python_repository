"""
bot_check.py - detect bot-check interstitials in the shared debug Chrome (port 9222).

ZipRecruiter (and at times Indeed) answer automated sessions with a Cloudflare
"Just a moment..." page (HTTP 403). It does not clear by itself: a person has to finish
the check in the visible debug Chrome window, after which the real page loads.
"""
from __future__ import annotations

import logging
import time

logger = logging.getLogger(__name__)

# Lower-cased <title> fragments of known interstitials.
_CHECK_TITLES = (
    "just a moment",        # Cloudflare managed challenge
    "attention required",   # Cloudflare block page
    "security check",       # Indeed
    "verify you are human",
    "请稍候",                # Cloudflare, zh-CN
)


class BotCheckBlocked(RuntimeError):
    """A bot check was shown and not completed in time."""


class LoginRequired(RuntimeError):
    """The site redirected to its sign-in page."""


def page_title(tab) -> str:
    try:
        return (tab.title or "").strip()
    except Exception:
        return ""


def is_bot_check(tab) -> bool:
    title = page_title(tab).lower()
    return any(fragment in title for fragment in _CHECK_TITLES)


def wait_for_human_check(tab, site: str, timeout: float = 180, poll: float = 3) -> bool:
    """
    If the current page is a bot check, ask the user to complete it in the debug Chrome
    window and wait for it to clear.

    Returns True when the page is clear (at once if there was no check), or False if the
    check is still shown after `timeout` seconds.
    """
    if not is_bot_check(tab):
        return True
    print(f"[{site}] Bot check shown ({page_title(tab)!r}). Complete it in the debug Chrome "
          f"window; waiting up to {int(timeout)}s ...")
    deadline = time.time() + timeout
    while time.time() < deadline:
        time.sleep(poll)
        if not is_bot_check(tab):
            print(f"[{site}] Bot check passed, continuing.")
            time.sleep(2)  # let the real page finish rendering
            return True
    logger.error("[%s] bot check still shown after %ds", site, int(timeout))
    return False
