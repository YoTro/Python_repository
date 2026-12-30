"""
common.py - helpers shared by the 51job API scraper and the DrissionPage scraper.
"""
from __future__ import annotations

import json
from typing import Any, Optional

# Markers of Aliyun WAF interstitials served instead of search JSON. The current one is a JS
# challenge (renderData / _waf_<hash>) that only a real browser can pass; the NC slider
# emulation in nc_env cannot solve it.
_WAF_MARKERS = ("renderData", "_waf_", "aliyunwaf_")


def is_waf_challenge(text: Optional[str]) -> bool:
    """True if a response body is an Aliyun WAF challenge page rather than search data."""
    return bool(text) and any(m in text for m in _WAF_MARKERS)


def parse_search_body(body: Any) -> Optional[dict]:
    """
    Decode a search-pc response body (dict or JSON string) into a dict.
    Returns None for WAF challenge pages and anything that is not a JSON object.
    """
    if isinstance(body, (bytes, bytearray)):
        body = body.decode("utf-8", errors="replace")
    if isinstance(body, str):
        if is_waf_challenge(body):
            return None
        try:
            body = json.loads(body)
        except ValueError:
            return None
    return body if isinstance(body, dict) else None


def search_items(data: Optional[dict]) -> list:
    """Job items from a decoded search-pc response."""
    if not isinstance(data, dict):
        return []
    return ((data.get("resultbody") or {}).get("job") or {}).get("items") or []


def welfare_text(item: dict) -> str:
    """
    Pipe-joined welfare names for one job item.

    51job dropped the `jobWelfare` field; welfare now comes as `jobWelfareCodeDataList`
    ([{"chineseTitle": "五险一金", ...}, ...]). `jobTags` is not used because it mixes
    welfare with experience, degree and skill tags.
    """
    names = [
        (w.get("chineseTitle") or w.get("typeTitle") or "").strip()
        for w in item.get("jobWelfareCodeDataList") or []
        if isinstance(w, dict)
    ]
    names = [n for n in names if n]
    if names:
        return "|".join(dict.fromkeys(names))
    legacy = item.get("jobWelfare")
    if isinstance(legacy, list):
        return "|".join(str(x) for x in legacy if x)
    return legacy or ""
