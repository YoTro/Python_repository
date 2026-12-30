"""
scraper.py - ZipRecruiter job scraper via DrissionPage

Actual page architecture (discovered via live testing):
  - Search results page is Next.js SSR HTML (~270KB).
    Job data is NOT in a separate XHR JSON API.
    Job URLs are embedded in a JSON-LD <script type="application/ld+json">
    ItemList block inside the SSR HTML.
  - Each detail page (/jobs/<company>/<slug>?lvk=...) renders the job in
    [data-testid="job-details-scroll-container"] with the structure:
      Title\nLocation\nCompany\n…\n[Salary]\n[Employment type]\n[Posted]\nJob description\n<full JD>

Scrape strategy:
  1. Intercept the SSR HTML response of the search page.
  2. Extract job list from JSON-LD ItemList → (name, url) pairs.
  3. For each job URL, navigate the browser and parse the job-details block.
  4. Save to CSV.

Login: job search now requires a signed-in session (as of 2026-12, /jobs-search
redirects to /authn/login), so sign in to ZipRecruiter in the debug Chrome first.
ZipRecruiter may also show a Cloudflare check ("Just a moment...", HTTP 403) to automated
sessions. It does not clear by itself: when it appears the scraper waits for you to
complete it in the debug Chrome window.

Prerequisites:
  Chrome running with remote debugging:
    /Applications/Google Chrome.app/Contents/MacOS/Google Chrome \\
        --remote-debugging-port=9222 \\
        --user-data-dir=/tmp/chrome-debug-profile

Usage:
    python3 main.py ziprecruiter "amazon operations manager" "Remote" 3
"""
from __future__ import annotations
import re
import json
import time
import random
import logging
import os
from urllib.parse import quote_plus
from typing import Optional

import pandas as pd
from tqdm import tqdm

from src.utils.bot_check import BotCheckBlocked, LoginRequired, page_title, wait_for_human_check

logger = logging.getLogger(__name__)

_BASE_URL = "https://www.ziprecruiter.com/jobs-search"


def _is_sign_in_page(tab) -> bool:
    """True if ZipRecruiter redirected the current page to its login form."""
    try:
        url = tab.url or ""
    except Exception:
        url = ""
    return "/authn/login" in url or "job seeker login" in page_title(tab).lower()


def _build_search_url(query: str, location: str, page: int) -> str:
    return (
        f"{_BASE_URL}"
        f"?search={quote_plus(query)}"
        f"&location={quote_plus(location)}"
        f"&page={page}"
    )


# ══════════════════════════════════════════════════════════════════════
# Step 1 — Extract job URLs from search page SSR HTML
# ══════════════════════════════════════════════════════════════════════

def _extract_jobs_from_search_html(html: str) -> list[dict]:
    """
    Parse the SSR HTML of a search results page.
    Returns a list of {'title': ..., 'url': ...} dicts from the JSON-LD
    ItemList block. Returns [] if none found.
    """
    ld_blocks = re.findall(
        r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
        html, re.DOTALL
    )
    for blk in ld_blocks:
        try:
            data = json.loads(blk)
        except json.JSONDecodeError:
            continue
        if data.get("@type") == "ItemList":
            items = data.get("itemListElement", [])
            return [
                {"title": item.get("name", ""), "url": item.get("url", "")}
                for item in items
                if item.get("url")
            ]
    return []


def _fetch_search_page_html(tab, url: str, timeout: int = 25) -> str:
    """
    Navigate to a search URL and return its HTML.

    Strategy:
      1. Try to intercept the SSR HTML response via network listener
         (fastest path, gives raw pre-render HTML with JSON-LD intact).
      2. If the intercepted body is missing or non-string (e.g. redirect
         or gzip bytes), fall back to tab.html after a render wait.
      3. If JSON-LD is still absent from the network body, also try
         tab.html as a final fallback.
    """
    html_from_network = ""
    try:
        tab.listen.start(targets=["jobs-search"])
        tab.get(url)
        pkt = tab.listen.wait(timeout=timeout)
        tab.listen.stop()
        if pkt and pkt.response and isinstance(pkt.response.body, str):
            html_from_network = pkt.response.body
    except Exception as exc:
        logger.debug("Network interception failed: %s", exc)
        try:
            tab.listen.stop()
        except Exception:
            pass

    # The login page carries JSON-LD too, so check for the redirect first.
    if _is_sign_in_page(tab):
        raise LoginRequired("ZipRecruiter redirected the search to its login page")

    # If network HTML looks good (has JSON-LD), use it directly
    if html_from_network and "application/ld+json" in html_from_network:
        return html_from_network

    # A Cloudflare check (403 "Just a moment...") needs a person to complete it.
    if not wait_for_human_check(tab, "ZipRecruiter"):
        raise BotCheckBlocked("ZipRecruiter bot check was not completed")

    # Otherwise wait for the JS-rendered DOM and use that
    logger.debug("Network HTML missing JSON-LD — waiting for DOM render")
    time.sleep(6)
    if _is_sign_in_page(tab):  # passing the check can land on the login page
        raise LoginRequired("ZipRecruiter redirected the search to its login page")
    return tab.html


# ══════════════════════════════════════════════════════════════════════
# Step 2 — Extract full job detail from detail page DOM
# ══════════════════════════════════════════════════════════════════════

_SALARY_RE = re.compile(
    r'\$[\d,]+(?:\.\d+)?[Kk]?(?:\s*[-–]\s*\$[\d,]+(?:\.\d+)?[Kk]?)?'
    r'(?:\s*/\s*(?:hr|yr|hour|year|an hour|a year))?',
    re.IGNORECASE,
)
_EMPLOYMENT_TYPES = {
    "full-time", "part-time", "contract", "contractor",
    "temporary", "internship", "per diem", "other",
}
_POSTED_RE = re.compile(r'posted|just posted|\d+\s*(day|hour|week|month)s?\s+ago', re.IGNORECASE)


def _parse_detail_text(text: str, title: str = "", company: str = "") -> dict:
    """
    Parse the text of the job-details block. Current layout (2026-12), one item per line:

      Title
      Location            e.g. "Jacksonville, FL • Remote"
      Company             followed by company facts ("• IT Services •", "51 - 200 employees", ...)
      [Salary]            e.g. "$50 - $55/hr", "$74K - $84K/yr"
      [Employment type]   e.g. "Contractor"
      [Posted]            e.g. "Re-posted 16 days ago"
      Job description
      <full JD>

    `title` / `company` come from their own elements when available and win over the text.
    """
    lines = [ln.strip() for ln in (text or "").split("\n") if ln.strip()]
    try:
        jd_idx = next(i for i, ln in enumerate(lines) if ln.lower() == "job description")
    except StopIteration:
        jd_idx = len(lines)
    header, body = lines[:jd_idx], lines[jd_idx + 1:]

    title = title or (header[0] if header else "")
    loc_raw = header[1] if len(header) > 1 else ""
    if company and loc_raw == company:  # no location line
        loc_raw = ""
    company = company or (header[2] if len(header) > 2 else "")

    salary_raw = employment_type = posted_time = ""
    for ln in header[2:]:
        if not salary_raw and _SALARY_RE.search(ln):
            salary_raw = ln
        elif not employment_type and ln.lower() in _EMPLOYMENT_TYPES:
            employment_type = ln
        elif not posted_time and _POSTED_RE.search(ln):
            posted_time = ln

    return {
        "title":           title,
        "company":         company,
        "location":        loc_raw.replace(" •", ",").strip(),
        "salary_raw":      salary_raw,
        "description":     "\n".join(body),
        "employment_type": employment_type,
        "is_remote":       "remote" in loc_raw.lower(),
        "posted_time":     posted_time,
    }


def _parse_detail_page(tab, url: str) -> dict:
    """
    Navigate to a job URL and parse the job-details block.

    Selectors of the current layout (verified 2026-12 on live, signed-in pages):
      [data-testid="job-details-scroll-container"]  ← whole detail block (see _parse_detail_text)
      [data-testid="serp-job-details-title"]        ← title
      [data-testid="employer-details-section"]      ← company name on its first line
    The first <section> on the page is now a "Trending keywords" sidebar, so the old
    section/main heuristic is not used. Returns empty fields when the block is missing,
    and the caller keeps the search-page values.
    """
    tab.get(url)
    time.sleep(random.uniform(2.0, 3.5))
    if not wait_for_human_check(tab, "ZipRecruiter"):
        raise BotCheckBlocked("ZipRecruiter bot check was not completed")
    if _is_sign_in_page(tab):
        raise LoginRequired("ZipRecruiter redirected the job page to its login page")

    def _text(sel: str, timeout: float) -> str:
        try:
            el = tab.ele(sel, timeout=timeout)
            return (el.text or "").strip() if el else ""
        except Exception:
            return ""

    block = _text('css:[data-testid="job-details-scroll-container"]', 8)
    if not block:
        logger.debug("No job-details block on %s", tab.url)
        return {}
    title = _text('css:[data-testid="serp-job-details-title"]', 1)
    employer = _text('css:[data-testid="employer-details-section"]', 1)
    company = employer.split("\n")[0].strip() if employer else ""

    detail = _parse_detail_text(block, title=title, company=company)
    detail["url"] = tab.url  # may have redirected
    return detail


# ══════════════════════════════════════════════════════════════════════
# Main public function
# ══════════════════════════════════════════════════════════════════════

def scrape_ziprecruiter(
    query: str,
    location: str,
    output_filename: str,
    max_pages: int = 5,
    proxy_url: Optional[str] = None,
    fetch_descriptions: bool = True,
    desc_limit: int = 50,
) -> None:
    """
    Scrape ZipRecruiter job listings and save to CSV.

    Parameters
    ----------
    query              : Job search keyword, e.g. "amazon operations manager"
    location           : Location string, e.g. "Remote", "New York, NY"
    output_filename    : Path to output CSV file
    max_pages          : Number of search result pages (default 5, ~7 jobs/page)
    proxy_url          : HTTP proxy — must be set at Chrome launch, not here
    fetch_descriptions : If True (default), visit each detail page for full JD
    desc_limit         : Max detail pages to fetch per run (guards against long runs)
    """
    os.environ["no_proxy"] = "127.0.0.1,localhost"

    if proxy_url:
        print(
            "[WARN] ZipRecruiter uses an existing Chrome session on port 9222.\n"
            f"[WARN] Proxy ({proxy_url}) must be set when launching Chrome."
        )

    try:
        from DrissionPage import ChromiumPage
    except ImportError as exc:
        raise ImportError("DrissionPage required: pip install DrissionPage") from exc

    chrome = ChromiumPage(addr_or_opts="localhost:9222")
    tab = chrome.new_tab()
    if not tab:
        print("[ERROR] Could not open a new Chrome tab.")
        return

    all_jobs: list[dict] = []

    try:
        # ── Phase 1: collect job URLs from all search pages ────────────
        for page_num in range(1, max_pages + 1):
            search_url = _build_search_url(query, location, page_num)
            print(f"\n[ZipRecruiter] Search page {page_num}/{max_pages}")

            try:
                html = _fetch_search_page_html(tab, search_url)
            except BotCheckBlocked:
                print("  Bot check not completed — stopping the search.")
                break
            except LoginRequired:
                print("  ZipRecruiter now requires sign-in to search: log in to ZipRecruiter in the "
                      "debug Chrome window, then rerun.")
                break
            page_jobs = _extract_jobs_from_search_html(html)

            print(f"  Found {len(page_jobs)} job listings")
            all_jobs.extend(page_jobs)

            if not page_jobs:
                print("  No more results, stopping early.")
                break

            if page_num < max_pages:
                time.sleep(random.uniform(1.5, 3.0))

        print(f"\n[ZipRecruiter] Total listings collected: {len(all_jobs)}")

        # ── Phase 2: fetch detail pages for full data ──────────────────
        if fetch_descriptions and all_jobs:
            to_fetch = all_jobs[:desc_limit]
            print(f"[ZipRecruiter] Fetching details for {len(to_fetch)} jobs...")
            for job in tqdm(to_fetch, desc="Detail pages"):
                if not job.get("url"):
                    continue
                try:
                    detail = _parse_detail_page(tab, job["url"])
                    # Detail wins, but empty values never overwrite search-page data.
                    job.update({k: v for k, v in detail.items() if v not in ("", None)})
                except BotCheckBlocked:
                    print("\n[ZipRecruiter] Bot check not completed — skipping the remaining detail pages.")
                    break
                except LoginRequired:
                    print("\n[ZipRecruiter] Job pages require sign-in — skipping the remaining detail pages.")
                    break
                except Exception as exc:
                    logger.warning("Detail fetch failed for %s: %s", job.get("url"), exc)

    finally:
        print("\n[ZipRecruiter] Done. Browser tab left open.")

    # ── Save CSV ───────────────────────────────────────────────────────
    if not all_jobs:
        print("[ZipRecruiter] No jobs collected — nothing saved.")
        return

    os.makedirs(os.path.dirname(output_filename) or ".", exist_ok=True)
    df = pd.DataFrame(all_jobs)
    if "url" in df.columns:
        df = df.drop_duplicates(subset=["url"])

    df.to_csv(output_filename, index=False, encoding="utf-8-sig")
    print(f"[ZipRecruiter] Saved {len(df)} jobs → {output_filename}")
