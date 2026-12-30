from __future__ import annotations

import json
import logging
import os
import random
import time
from urllib.parse import quote

from curl_cffi import requests

from src.core.errors import (
    ErrorCode,
    FatalError,
    RetryableError,
    classify_api_code,
    classify_http,
    is_auth_error,
    is_retryable,
)
from src.core.utils.rate_headers import observe_response
from src.gateway.rate_limit import RateLimiter

from .auth import XiyouZhaociAuth
from .headers import common_headers

logger = logging.getLogger(__name__)


class XiyouAuthRequiredError(FatalError):
    """Raised when Xiyouzhaoci token is missing or expired and interactive re-auth is needed."""

    def __init__(self, message="Xiyouzhaoci token expired or invalid. Re-authentication required."):
        super().__init__(message, code=ErrorCode.AUTH_REQUIRED)


class XiyouRouterDeprecatedError(FatalError):
    """Raised when the API answers code=RouterDeprecated.

    Either the `web-version` header is older than the live web app, or the route itself has
    been retired.
    """

    def __init__(self, message: str):
        super().__init__(message, code=ErrorCode.INVALID_HEADER)


# Errors the data methods let through instead of returning {}: callers (the MCP tool layer,
# workflows) need them to ask for re-login or to report a broken endpoint.
_PROPAGATE = (XiyouAuthRequiredError, XiyouRouterDeprecatedError)


def _to_float(value) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _traffic_score_entity(entity: dict) -> dict:
    """Map a /v4/asins/traffic/distribution entity onto the old /v4/asins/trafficScore fields.

    displayPosition.summary holds one row per traffic source ("organic", "advertising") with
    current / last (this and the previous 7 days), ratio (share of the total) and growthRate;
    the API sends ratio and growthRate as strings.
    """
    rows = (entity.get("displayPosition") or {}).get("summary") or []
    by_source = {row.get("position"): row for row in rows}
    organic = by_source.get("organic") or {}
    advertising = by_source.get("advertising") or {}
    total = previous = None
    if by_source:
        total = (organic.get("current") or 0) + (advertising.get("current") or 0)
        previous = (organic.get("last") or 0) + (advertising.get("last") or 0)
    return {
        "asin": entity.get("asin"),
        "country": entity.get("country"),
        "organicTrafficScore": organic.get("current"),
        "advertisingTrafficScore": advertising.get("current"),
        "totalTrafficScore": total,
        "previous7DaysOrganicTrafficScore": organic.get("last"),
        "previous7DaysAdvertisingTrafficScore": advertising.get("last"),
        "previous7DaysTotalTrafficScore": previous,
        "organicTrafficScoreRatio": _to_float(organic.get("ratio")),
        "advertisingTrafficScoreRatio": _to_float(advertising.get("ratio")),
        "organicTrafficScoreGrowthRate": _to_float(organic.get("growthRate")),
        "advertisingTrafficScoreGrowthRate": _to_float(advertising.get("growthRate")),
        "totalTrafficScoreGrowthRate": (total - previous) / previous if previous else None,
        "trafficScoreExceed": _to_float(entity.get("exceed")),
        "displayPosition": entity.get("displayPosition"),
    }


class XiyouZhaociAPI:
    """
    API client for Xiyou Zhaoci (西柚找词).
    Supports ASIN reverse-lookup and keyword (search term) analysis.
    """

    # Calculate project root relative to this file
    _PROJECT_ROOT = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "..")
    )

    # Default paths based on project root
    _DEFAULT_DATA_DIR = os.path.join(_PROJECT_ROOT, "data")

    def __init__(self, tenant_id: str = "default", token_file: str = None):
        self.tenant_id = tenant_id

        # Identity-based token isolation
        config_dir = os.path.join(self._PROJECT_ROOT, "config", "auth")
        os.makedirs(config_dir, exist_ok=True)

        self.token_file = token_file or os.path.join(config_dir, f"xiyou_{tenant_id}_token.json")
        self.session = requests.Session(impersonate="chrome")
        self.base_url = "https://api.xydc.com"
        self.auth_token = self._load_token()

        self.common_headers = common_headers()
        if self.auth_token:
            self.common_headers["authorization"] = self.auth_token

        self.auth = XiyouZhaociAuth(tenant_id=tenant_id, token_file=self.token_file)

    def _load_token(self) -> str:
        if os.path.exists(self.token_file):
            try:
                with open(self.token_file, encoding="utf-8") as f:
                    data = json.load(f)
                    return data.get("token", "")
            except Exception as e:
                logger.error(f"Failed to load token from {self.token_file}: {e}")
        return ""

    def _request(self, method: str, url: str, **kwargs) -> requests.Response:
        """
        Make an HTTP request with:
          - Layer 3 token-bucket acquisition before each attempt
          - Exponential backoff on 429 Too Many Requests (up to 3 retries)
          - Token reload and retry on 401 Unauthorized
          - XiyouRouterDeprecatedError when the API answers code=RouterDeprecated
        """
        limiter = RateLimiter()

        for attempt in range(3):
            # Layer 3: acquire source token before calling external API
            if not limiter.acquire_source("xiyouzhaoci"):
                raise RetryableError(
                    "xiyouzhaoci source rate limit timeout",
                    retry_after_seconds=60,
                )

            response = self.session.request(method, url, **kwargs)
            hdrs = observe_response(response, "xiyouzhaoci")
            code = classify_http(response.status_code, "xiyouzhaoci")

            if is_retryable(code) and not is_auth_error(code):
                wait = hdrs.retry_after or 2 ** (attempt + 1)
                jitter = random.uniform(0, 1)
                total_wait = wait + jitter
                logger.warning(
                    f"[xiyouzhaoci] {response.status_code} rate limited — waiting {total_wait:.1f}s "
                    f"(attempt {attempt + 1}/3)"
                )
                time.sleep(total_wait)
                continue

            if is_auth_error(code):
                logger.warning(
                    f"[xiyouzhaoci] {response.status_code} Unauthorized. Attempting to reload token..."
                )
                new_token = self._load_token()
                if new_token and new_token != self.auth_token:
                    self.auth_token = new_token
                    self.common_headers["authorization"] = self.auth_token
                    if "headers" in kwargs:
                        kwargs["headers"] = kwargs["headers"].copy()
                        kwargs["headers"]["authorization"] = self.auth_token
                    logger.info("Retrying request with reloaded token.")
                    response = self.session.request(method, url, **kwargs)
                else:
                    logger.error(
                        "Unauthorized: Token is missing or invalid. Please re-authenticate."
                    )
                    raise XiyouAuthRequiredError(
                        "Xiyouzhaoci token expired or invalid. Re-authentication required."
                    )

            self._raise_if_deprecated(response, kwargs.get("headers") or self.common_headers)
            return response

        raise RetryableError(
            "xiyouzhaoci still rate limited after 3 retries",
            retry_after_seconds=120,
        )

    @staticmethod
    def _raise_if_deprecated(response: requests.Response, sent_headers: dict) -> None:
        """Raise XiyouRouterDeprecatedError if the body is the API's RouterDeprecated reply.

        Without this the reply only surfaces as an HTTP 4xx, and the data methods turn it into {}.
        """
        try:
            body = response.json()
        except Exception:
            return
        if not isinstance(body, dict):
            return
        code = body.get("code")
        if not isinstance(code, (str, int)):
            return
        if classify_api_code(code, "xiyouzhaoci") != ErrorCode.INVALID_HEADER:
            return
        raise XiyouRouterDeprecatedError(
            f"Xiyouzhaoci answered RouterDeprecated ({body.get('msg', '')}) with "
            f"web-version={sent_headers.get('web-version')}. Set XIYOU_WEB_VERSION (or update "
            f"DEFAULT_WEB_VERSION in xiyouzhaoci/headers.py) to the version the live web app "
            f"sends; if the error persists, the route itself was retired."
        )

    @property
    def needs_auth(self) -> bool:
        return not self.auth_token

    def request_sms_code(self, phone_num: str = None) -> bool:
        """Send SMS verification code. Returns True if sent."""
        return self.auth.send_sms_code(phone_num)

    def verify_sms_code(self, sms_code: str, phone_num: str = None) -> bool:
        """Verify SMS code and save token. Returns True on success."""
        if self.auth.login_with_sms(sms_code, phone_num):
            self.auth_token = self._load_token()
            if self.auth_token:
                self.common_headers["authorization"] = self.auth_token
            return True
        return False

    def get_login_qr(self) -> dict:
        """Initiate WeChat QR code login."""
        return self.auth.get_wechat_qr()

    def check_qr_login_status(self, ticket: str = None) -> dict:
        """Check the status of a pending QR code login.

        `ticket` — when supplied (from the card button value) the state file is
        bypassed entirely, so verification works even if the file was lost or expired.
        """
        res = self.auth.check_wechat_login(ticket=ticket)
        # If login is successful, refresh the client's own token
        if res.get("status") == "SUCCESS":
            self.auth_token = self._load_token()
            if self.auth_token:
                self.common_headers["authorization"] = self.auth_token
        return res

    # ── Shared: poll + download ──────────────────────────────────────────

    def _poll_and_download(
        self,
        resource_id: str,
        status_url: str,
        status_payload: dict,
        request_url_header: str,
        output_path: str,
        max_retries: int = 30,
        poll_interval: int = 2,
    ) -> str:
        """
        Poll resource status until Done, then download the xlsx.
        Returns the local file path on success, empty string on failure.
        """
        headers = self.common_headers.copy()
        headers["request-url"] = request_url_header

        for i in range(max_retries):
            try:
                response = self._request("POST", status_url, headers=headers, json=status_payload)
                response.raise_for_status()
                status_res = response.json()
            except _PROPAGATE:
                raise
            except Exception as e:
                logger.error(f"Error polling resource status: {e}")
                time.sleep(poll_interval)
                continue

            data = status_res.get("data", status_res)
            status = data.get("status")

            if status == "Done":
                resource_url = data.get("resourceUrl")
                if resource_url:
                    if self._download_file(resource_url, output_path):
                        return output_path
                logger.error(f"Status is Done but no resourceUrl found: {status_res}")
                return ""
            elif status == "Failed":
                logger.error(f"Resource generation failed: {status_res}")
                return ""

            logger.info(f"Status: {status}, waiting {poll_interval}s... ({i + 1}/{max_retries})")
            time.sleep(poll_interval)

        logger.error(f"Timeout waiting for resource {resource_id}")
        return ""

    def _download_file(self, resource_url: str, output_path: str) -> bool:
        """Download a file from OSS to local disk."""
        headers = {
            "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "accept-language": "zh-CN,zh;q=0.9,en;q=0.8",
            "sec-fetch-dest": "document",
            "sec-fetch-mode": "navigate",
            "upgrade-insecure-requests": "1",
        }
        logger.info(f"Downloading {resource_url[:80]}... → {output_path}")
        try:
            # Download doesn't need _request with 401 handling usually
            response = self.session.get(resource_url, headers=headers)
            response.raise_for_status()
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            with open(output_path, "wb") as f:
                f.write(response.content)
            logger.info(f"Downloaded to {output_path}")
            return True
        except Exception as e:
            logger.error(f"Download failed: {e}")
            return False

    # ── ASIN reverse-lookup ──────────────────────────────────────────────

    def lookup_asin(self, country: str, asin: str) -> dict:
        """Start an export of an ASIN's reverse-lookup keywords (v4 research API).

        The v3 route answers RouterDeprecated. v4 takes the same flat body as
        get_asin_keywords; the status poll is /v4/resource/status.
        """
        url = f"{self.base_url}/v4/asins/research/list/resource"
        payload = {
            "resource": {"country": country, "asin": asin},
            "asin": asin,
            "country": country,
            "page": 1,
            "pageSize": 50,
            "query": "",
            "orders": [{"field": "follow", "order": "desc"}],
            "filters": [{"field": "asinResearchType", "filter": ["all"]}],
            "rangeFilters": [],
            "cycleFilter": {
                "cycle": "daily",
                "period": "last7days",
                "startCycle": {"startDate": "", "endDate": ""},
                "endCycle": {"startDate": "", "endDate": ""},
            },
        }
        headers = self.common_headers.copy()
        headers["request-url"] = f"/detail/asin/look_up/{country}/{asin}"

        logger.info(f"Looking up ASIN {asin} in {country}")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"Error looking up ASIN {asin}: {e}")
            return {}

    def export_asin_data(self, country: str, asin: str, output_dir: str = None) -> str:
        """
        Full ASIN export flow: lookup → poll → download xlsx.
        Returns path to downloaded file, or empty string on failure.
        """
        if output_dir is None:
            output_dir = self._DEFAULT_DATA_DIR
        elif not os.path.isabs(output_dir):
            output_dir = os.path.join(self._DEFAULT_DATA_DIR, output_dir)

        output_dir = os.path.normpath(output_dir)

        lookup_result = self.lookup_asin(country, asin)
        if not lookup_result:
            return ""

        resource_id = lookup_result.get("data", {}).get("resourceId") or lookup_result.get(
            "resourceId"
        )
        if not resource_id:
            logger.error(f"No resourceId in response for ASIN {asin}: {lookup_result}")
            return ""

        logger.info(f"Got resourceId {resource_id} for ASIN {asin}, polling...")

        return self._poll_and_download(
            resource_id=resource_id,
            status_url=f"{self.base_url}/v4/resource/status",
            status_payload={
                "resource": {"country": country, "asin": asin},
                "resourceId": str(resource_id),
            },
            request_url_header=f"/detail/asin/look_up/{country}/{asin}",
            output_path=os.path.join(output_dir, f"{country}_{asin}_{resource_id}.xlsx"),
        )

    # ── Keyword (search term) analysis ───────────────────────────────────

    def analyze_keyword(self, country: str, keyword: str) -> dict:
        """
        Request keyword analysis resource (v4; the v3 route answers RouterDeprecated).
        v4 takes the former "biz" fields at the top level of the body.
        Returns the raw API response containing a resourceId.
        """
        url = f"{self.base_url}/v4/searchTerms/analysis/list/resource"
        encoded_keyword = quote(keyword, safe="")
        payload = {
            "resource": {"country": country, "searchTerm": keyword},
            "query": "",
            "keyword": keyword,
            "searchTerm": keyword,
            "country": country,
            "page": 1,
            "pageSize": 50,
            "orders": [{"field": "traffic", "order": "desc"}],
            "filters": [],
            "rangeFilters": [],
            "cycleFilter": {
                "cycle": "daily",
                "period": "last7days",
                "startCycle": {"startDate": "", "endDate": ""},
                "endCycle": {"startDate": "", "endDate": ""},
            },
        }
        headers = self.common_headers.copy()
        headers["request-url"] = f"/detail/search_term/look_up/{country}/{encoded_keyword}"

        logger.info(f"Analyzing keyword '{keyword}' in {country}")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"Error analyzing keyword '{keyword}': {e}")
            return {}

    def check_keyword_status(self, country: str, keyword: str, resource_id: str) -> dict:
        """Poll the status of a keyword analysis resource."""
        url = f"{self.base_url}/v4/resource/status"
        encoded_keyword = quote(keyword, safe="")
        payload = {
            "resource": {"country": country, "searchTerm": keyword},
            "resourceId": str(resource_id),
        }
        headers = self.common_headers.copy()
        headers["request-url"] = f"/detail/search_term/look_up/{country}/{encoded_keyword}"

        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"Error checking keyword status for '{keyword}': {e}")
            return {}

    def export_keyword_data(self, country: str, keyword: str, output_dir: str = None) -> str:
        """
        Full keyword analysis flow: analyze → poll → download xlsx.
        Returns path to downloaded file, or empty string on failure.
        """
        if output_dir is None:
            output_dir = self._DEFAULT_DATA_DIR
        elif not os.path.isabs(output_dir):
            output_dir = os.path.join(self._DEFAULT_DATA_DIR, output_dir)

        output_dir = os.path.normpath(output_dir)

        analyze_result = self.analyze_keyword(country, keyword)
        if not analyze_result:
            return ""

        resource_id = analyze_result.get("data", {}).get("resourceId") or analyze_result.get(
            "resourceId"
        )
        if not resource_id:
            logger.error(f"No resourceId for keyword '{keyword}': {analyze_result}")
            return ""

        logger.info(f"Got resourceId {resource_id} for keyword '{keyword}', polling...")

        encoded_keyword = quote(keyword, safe="")
        return self._poll_and_download(
            resource_id=resource_id,
            status_url=f"{self.base_url}/v4/resource/status",
            status_payload={
                "resource": {"country": country, "searchTerm": keyword},
                "resourceId": str(resource_id),
            },
            request_url_header=f"/detail/search_term/look_up/{country}/{encoded_keyword}",
            output_path=os.path.join(
                output_dir, f"{country}_{keyword.replace(' ', '_')}_{resource_id}.xlsx"
            ),
        )

    # ── Multi-ASIN Comparison (v4) ──────────────────────────────────────

    def compare_asins(self, country: str, asins: list[str], period: str = "last7days") -> dict:
        """
        Compare multiple ASINs (max 20) for common keywords.
        Period options: 'last7days', 'last30days', etc.
        """
        if len(asins) > 20:
            logger.warning(f"Comparing {len(asins)} ASINs, but max supported is 20. Truncating.")
            asins = asins[:20]

        url = f"{self.base_url}/v4/asins/compare/list/resource"
        asins_str = ",".join(asins)

        payload = {
            "resource": {"country": country, "asins": asins},
            "asins": asins,
            "country": country,
            "query": "",
            "page": 1,
            "pageSize": 50,
            "orders": [{"field": "follow", "order": "desc", "value": ""}],
            "filters": [],
            "rangeFilters": [],
            "cycleFilter": {
                "cycle": "daily",
                "period": period,
                "startCycle": {"startDate": "", "endDate": ""},
                "endCycle": {"startDate": "", "endDate": ""},
            },
            "tableType": "multiAsinsComparisonList",
        }

        headers = self.common_headers.copy()
        headers["request-url"] = f"/detail/asin_compare/look_up/{country}/{asins_str}"

        logger.info(f"Comparing {len(asins)} ASINs in {country} for period {period}")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"Error initiating ASIN comparison: {e}")
            return {}

    def export_compare_data(
        self, country: str, asins: list[str], period: str = "last7days", output_dir: str = None
    ) -> str:
        """
        Full Multi-ASIN comparison export flow: compare → poll → download xlsx.
        Returns path to downloaded file, or empty string on failure.
        """
        if output_dir is None:
            output_dir = self._DEFAULT_DATA_DIR
        elif not os.path.isabs(output_dir):
            output_dir = os.path.join(self._DEFAULT_DATA_DIR, output_dir)

        output_dir = os.path.normpath(output_dir)

        compare_result = self.compare_asins(country, asins, period)
        if not compare_result:
            return ""

        resource_id = compare_result.get("data", {}).get("resourceId") or compare_result.get(
            "resourceId"
        )
        if not resource_id:
            logger.error(f"No resourceId in comparison response: {compare_result}")
            return ""

        logger.info(f"Got resourceId {resource_id} for ASIN comparison, polling...")

        asins_str = ",".join(asins)
        return self._poll_and_download(
            resource_id=resource_id,
            status_url=f"{self.base_url}/v4/resource/status",
            status_payload={
                "resource": {"country": country, "asins": asins},
                "resourceId": str(resource_id),
            },
            request_url_header=f"/detail/asin_compare/look_up/{country}/{asins_str}",
            output_path=os.path.join(
                output_dir, f"{country}_compare_{asins[0]}_{resource_id}.xlsx"
            ),
        )

    # ── ABA Ranking Data ────────────────────────────────────────────────

    def get_aba_top_asins(self, country: str, search_terms: list[str]) -> dict:
        """
        Query top ASINs for the given search terms based on ABA ranking data.
        """
        url = f"{self.base_url}/v2/searchTerms/topAsins"

        terms_payload = [{"country": country, "searchTerm": term} for term in search_terms]

        payload = {"biz": {"searchTerms": terms_payload}}

        headers = self.common_headers.copy()
        headers["request-url"] = "/detail/ranking_list"

        logger.info(f"Querying ABA top ASINs for {len(search_terms)} search terms in {country}")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"Error querying ABA top ASINs: {e}")
            return {}

    def get_search_terms_ranking(
        self,
        country: str,
        query: str,
        page: int = 1,
        page_size: int = 100,
        field: str = "week",
        rank_pattern: str = "aba",
    ) -> dict:
        """
        Query ranking list for search terms based on a query string.
        """
        url = f"{self.base_url}/v3/rankingList/searchTerms"

        payload = {
            "biz": {
                "country": country,
                "filed": field,  # Note: The API misspells 'field' as 'filed'
                "page": page,
                "pageSize": page_size,
                "rankPattern": rank_pattern,
                "query": query,
            }
        }

        headers = self.common_headers.copy()
        headers["request-url"] = "/detail/ranking_list"

        logger.info(f"Querying search terms ranking for query '{query}' in {country}")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"Error querying search terms ranking for '{query}': {e}")
            return {}

    def get_traffic_scores(self, country: str, asins: list[str]) -> dict:
        """
        Fetch 7-day traffic scores for a list of ASINs.

        Reads POST /v4/asins/traffic/distribution, which the web app now uses for these numbers;
        /v4/asins/trafficScore answers RouterDeprecated. The organic/advertising summary is mapped
        onto the old trafficScore field names, so callers keep working:

            {"entities": [{"asin", "country",
                           "organicTrafficScore", "advertisingTrafficScore", "totalTrafficScore",
                           "previous7DaysOrganicTrafficScore",
                           "previous7DaysAdvertisingTrafficScore",
                           "previous7DaysTotalTrafficScore",
                           "organicTrafficScoreRatio", "advertisingTrafficScoreRatio",
                           "organicTrafficScoreGrowthRate", "advertisingTrafficScoreGrowthRate",
                           "totalTrafficScoreGrowthRate", "trafficScoreExceed",
                           "displayPosition": {...}}]}

        Useful fields: advertisingTrafficScoreRatio (ad dependency, 0–1) and
        totalTrafficScoreGrowthRate (last 7 days vs. the 7 days before). displayPosition keeps
        the raw per-placement breakdown.
        """
        if not asins:
            return {"entities": []}

        url = f"{self.base_url}/v4/asins/traffic/distribution"
        payload = {
            "resource": {"country": country, "asin": asins[0]},
            "asins": asins,
            "country": country,
        }

        headers = self.common_headers.copy()
        headers["request-url"] = f"/detail/asin/look_up/{country}/{asins[0]}"

        logger.info(f"Querying traffic scores for {len(asins)} ASINs in {country}")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            raw = response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"Error querying traffic scores: {e}")
            return {}
        return {"entities": [_traffic_score_entity(e) for e in raw.get("entities") or []]}

    def get_asin_keywords(
        self,
        country: str,
        asin: str,
        start_date: str,
        end_date: str,
        page: int = 1,
        page_size: int = 50,
    ) -> dict:
        """
        Fetch keywords that drive traffic to an ASIN, with topAsins per keyword.

        Uses the synchronous /v4/asins/research/list endpoint (not the async
        /resource export variant) — returns JSON directly, no polling needed.

        Each record in ``list`` contains:
          searchTerm, searchTermReport.weeklySearchVolume,
          topAsins.list[{asin, clickShare, conversionShare}],
          trafficRatio.{total, organic, advertising}

        Args:
            start_date / end_date: YYYY-MM-DD boundaries for the cycleFilter
                                   (monthly cycle, typically last 30 days).
        """
        url = f"{self.base_url}/v4/asins/research/list"

        # Use daily cycle to allow precise date ranges without automatic month alignment
        start_cycle = {"startDate": start_date, "endDate": start_date}
        end_cycle = {"startDate": end_date, "endDate": end_date}

        payload = {
            "resource": {"country": country, "asin": asin},
            "asin": asin,
            "country": country,
            "page": page,
            "pageSize": page_size,
            "orders": [{"field": "follow", "order": "desc"}],
            "filters": [{"field": "asinResearchType", "filter": ["all"]}],
            "cycleFilter": {
                "cycle": "daily",
                "period": "",
                "startCycle": start_cycle,
                "endCycle": end_cycle,
            },
            "query": "",
            "rangeFilters": [],
        }

        headers = self.common_headers.copy()
        headers["request-url"] = f"/detail/asin/look_up/{country}/{asin}?listType=dataList"

        logger.info(f"[xiyouzhaoci] get_asin_keywords: {asin} {country} {start_date}→{end_date}")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"[xiyouzhaoci] get_asin_keywords error for {asin}: {e}")
            return {}

    def get_asin_daily_trends(
        self, country: str, asin: str, start_date: str, end_date: str
    ) -> dict:
        """
        Fetch daily trends (price, ratings, stars) for an ASIN.

        :param start_date: YYYY-MM-DD or full ISO string. Earliest: 2023-02-01.
        :param end_date: YYYY-MM-DD or full ISO string. Range limit: ~25 months.
        """
        url = f"{self.base_url}/v2/asins/info/trends/daily"

        # Format dates to ISO if only YYYY-MM-DD is provided
        if len(start_date) == 10:
            start_date += "T00:00:00.000-07:00"
        if len(end_date) == 10:
            end_date += "T00:00:00.000-07:00"

        payload = {
            "resource": {"country": country, "asin": asin},
            "biz": {
                "entities": [
                    {"asin": asin, "country": country, "startDate": start_date, "endDate": end_date}
                ]
            },
        }

        headers = self.common_headers.copy()
        headers["request-url"] = f"/detail/asin/look_up/{country}/{asin}"

        logger.info(f"Querying daily trends for {asin} ({start_date} to {end_date})")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"Error querying ASIN daily trends: {e}")
            return {}

    def get_asin_search_term_rank_trends(
        self,
        country: str,
        asin: str,
        search_terms: list[str],
        start_date: str,
        end_date: str,
    ) -> dict:
        """
        Fetch daily organic rank trends for an ASIN × keyword combination.

        POST /v4/asinSearchTerms/rank/trends/daily — the endpoint the web app uses. The v3 route
        was kept for the browser plugin and now answers RouterDeprecated. Unlike v3, the
        entities sit at the top level of the body, not under "biz".

        Supports up to 24 calendar months of history per request.

        Response shape (per entity):
            {"country": "US", "asin": "B0XX", "searchTerm": "keyword",
             "trends": [{"localDate": "2026-01-01T00:00:00-08:00",
                         "displayPositions": {
                             "or": {"page": 1, "pageRank": 5, "totalRank": 5,
                                    "campaignId": "", "adId": "", ...},
                             # plus ad placements (e.g. "sp", "sb") on days with ads
                         }}, ...]}

        :param search_terms: list of keyword strings (≤5 per call recommended).
        :param start_date:   YYYY-MM-DD or full ISO string.
        :param end_date:     YYYY-MM-DD or full ISO string.
                             Max span: 24 calendar months (e.g. 2024-04-21 → 2026-04-21).
        :returns:            Raw JSON response or {} on error.
        """
        if len(start_date) == 10:
            start_date += "T00:00:00.000-07:00"
        if len(end_date) == 10:
            end_date += "T00:00:00.000-07:00"

        url = f"{self.base_url}/v4/asinSearchTerms/rank/trends/daily"
        payload = {
            "resource": {"country": country, "asin": asin},
            "entities": [
                {
                    "asin": asin,
                    "country": country,
                    "searchTerm": term,
                    "startDate": start_date,
                    "endDate": end_date,
                }
                for term in search_terms
            ],
        }
        headers = self.common_headers.copy()
        headers["request-url"] = f"/detail/asin/look_up/{country}/{asin}"

        logger.info(
            f"[xiyouzhaoci] rank trends: asin={asin} terms={search_terms} "
            f"({start_date[:10]} → {end_date[:10]})"
        )
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"[xiyouzhaoci] rank trends error: {e}")
            return {}

    def get_asin_bsr_trends(self, country: str, asin: str, start_date: str, end_date: str) -> dict:
        """
        Fetch daily Best Sellers Rank history for an ASIN, root and leaf categories.

        POST /v3/asins/info/extend/trends. get_asin_daily_trends carries price and ratings only.

        Response shape:
            {"entities": [{"country": "US", "asin": "B0XX", "cycle": "daily",
                           "categoryTree": [{"categoryId": "2972638011",
                                             "name": "Patio, Lawn & Garden",
                                             "root": true, "level": 0}, ...],
                           "trends": [{"cycleDate": {"startDate": "2026-12-20",
                                                     "endDate": "2026-12-20"},
                                       "values": [{"categoryId": "2972638011",
                                                   "rank": 498}, ...]}, ...]}]}

        :param start_date: YYYY-MM-DD (a full ISO string is cut to its date).
        :param end_date:   YYYY-MM-DD (a full ISO string is cut to its date).
        :returns:          Raw JSON response or {} on error.
        """
        start, end = start_date[:10], end_date[:10]
        url = f"{self.base_url}/v3/asins/info/extend/trends"
        payload = {
            "resource": {"country": country, "asin": asin},
            "biz": {
                "entities": [
                    {
                        "asin": asin,
                        "country": country,
                        "cycle": "daily",
                        "startCycle": {"startDate": start, "endDate": start},
                        "endCycle": {"startDate": end, "endDate": end},
                    }
                ]
            },
        }
        headers = self.common_headers.copy()
        headers["request-url"] = f"/detail/asin/look_up/{country}/{asin}"

        logger.info(f"[xiyouzhaoci] BSR trends: asin={asin} ({start} → {end})")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"[xiyouzhaoci] BSR trends error for {asin}: {e}")
            return {}

    def get_search_term_trends(
        self,
        country: str,
        search_term: str,
        weeks: int | None = None,
        week_interval: list[str] | None = None,
    ) -> dict:
        """
        Fetch weekly historical ABA search-volume trends for a single keyword.

        POST /v3/searchTerms/trends

        Each record in the response represents one calendar week and contains
        the keyword's search frequency rank (SFR) and related metrics.
        Lower SFR = higher search volume that week.

        Args:
            country:       Marketplace country code (e.g. "US").
            search_term:   The keyword to query (e.g. "nebulizer").
            weeks:         Number of recent weeks to return (None = API default,
                           typically 52).
            week_interval: Optional explicit list of ISO week strings to filter
                           (e.g. ["2024-W01", "2024-W52"]).  Pass ``[]`` for
                           the default range.

        Returns:
            Raw API response dict with top-level key ``searchTerms`` (list,
            one entry per requested keyword).  Each entry contains::

                {
                    "country":    "US",
                    "searchTerm": "nebulizer",
                    "values": {                          # current-week snapshot
                        "searchFrequencyRank": 1,
                        "weekSearch":          980077,
                        "clickShare":          0.13,
                        "conversionShare":     0.01,
                    },
                    "trends": {
                        "searchFrequencyRank": [...],   # weekly SFR array, oldest→newest
                        "weekSearch":          [...],   # weekly search-volume, oldest→newest
                    }
                }

            The ``trends`` arrays have no date labels.  To recover calendar
            dates assign position ``i`` the date
            ``today - (len - 1 - i) * 7 days``.
        """
        url = f"{self.base_url}/v3/searchTerms/trends"
        payload = {
            "biz": {
                "searchTerms": [{"country": country, "searchTerm": search_term}],
                "weeks": weeks,
                "weekInterval": week_interval if week_interval is not None else [],
            }
        }

        headers = self.common_headers.copy()
        headers["request-url"] = "/detail/ranking_list"

        logger.info(f"[xiyouzhaoci] search-term trends: '{search_term}' country={country}")
        try:
            response = self._request("POST", url, headers=headers, json=payload)
            response.raise_for_status()
            return response.json()
        except _PROPAGATE:
            raise
        except Exception as e:
            logger.error(f"[xiyouzhaoci] search_term_trends error: {e}")
            return {}


if __name__ == "__main__":
    api = XiyouZhaociAPI()
    if not api.auth_token:
        print("No token found. Run auth.py to authenticate first.")
        raise SystemExit(1)

    import sys

    mode = sys.argv[1] if len(sys.argv) > 1 else "keyword"

    if mode == "asin":
        path = api.export_asin_data("US", sys.argv[2] if len(sys.argv) > 2 else "B0BSYD2VV6")
    elif mode == "compare":
        asins = sys.argv[2].split(",") if len(sys.argv) > 2 else ["B08X4615SC", "B07BJN11KV"]
        path = api.export_compare_data("US", asins)
    elif mode == "traffic":
        asins = sys.argv[2].split(",") if len(sys.argv) > 2 else ["B07T869RNY", "B0CKY689WQ"]
        res = api.get_traffic_scores("US", asins)
        print(json.dumps(res, indent=2, ensure_ascii=False))
        sys.exit(0)
    else:
        path = api.export_keyword_data("US", sys.argv[2] if len(sys.argv) > 2 else "iphone case")

    if path:
        print(f"Export successful: {path}")
    else:
        print("Export failed.")
