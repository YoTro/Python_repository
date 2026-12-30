# -*- coding: utf-8 -*-
"""
proxy.py - normalise the --proxy-url option.

The automatic free-proxy mode was removed: its only source (proxylist.fatezero.org)
is gone (HTTP 502), and argparse never passed it a bare --proxy-url anyway.
Pass an explicit proxy instead, e.g. --proxy-url http://127.0.0.1:7890.
"""
from __future__ import annotations


def proxies(proxy_url: str) -> dict:
    """Return a requests-style proxies dict; a URL without a scheme is treated as http://."""
    proxy_url = (proxy_url or "").strip()
    if not proxy_url:
        raise ValueError("proxy_url is empty; pass e.g. http://127.0.0.1:7890")
    if "://" not in proxy_url:
        proxy_url = f"http://{proxy_url}"
    return {"http": proxy_url, "https": proxy_url}
