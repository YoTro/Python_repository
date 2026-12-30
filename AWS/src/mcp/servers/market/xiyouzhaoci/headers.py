"""Browser-like request headers shared by the Xiyouzhaoci API client and its login flow."""

from __future__ import annotations

import os

# Build version of the xydc.com web app, sent as the `web-version` header. When it falls behind
# the live site, the API answers {"code": "RouterDeprecated"} ("旧版类目已失效，请强制刷新页面").
# The current value is in the public bundle (https://www.xydc.com → index.*.js); set
# XIYOU_WEB_VERSION to override it without a code change.
DEFAULT_WEB_VERSION = "4.0.105"


def web_version() -> str:
    return os.getenv("XIYOU_WEB_VERSION") or DEFAULT_WEB_VERSION


def common_headers() -> dict[str, str]:
    """Headers the web app sends on every API call. It no longer sends `krs-ver`."""
    return {
        "accept": "application/json, text/plain, */*",
        "accept-language": "en,zh-CN;q=0.9,zh;q=0.8",
        "content-type": "application/json",
        "select-lang": "zh-cn",
        "web-version": web_version(),
        "cache-control": "no-cache",
        "pragma": "no-cache",
        "priority": "u=1, i",
        "origin": "https://www.xydc.com",
        "referer": "https://www.xydc.com/",
        "sec-ch-ua": '"Google Chrome";v="149", "Chromium";v="149", "Not)A;Brand";v="24"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"macOS"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "user-agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/149.0.0.0 Safari/537.36"
        ),
    }
