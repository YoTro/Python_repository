from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest
from mcp.types import TextContent

from src.mcp.servers.market.tools import handle_market_tool, market_tools
from src.mcp.servers.market.xiyouzhaoci.client import (
    XiyouAuthRequiredError,
    XiyouRouterDeprecatedError,
    XiyouZhaociAPI,
)
from src.mcp.servers.market.xiyouzhaoci.headers import DEFAULT_WEB_VERSION, common_headers

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_api():
    """XiyouZhaociAPI with a mocked requests.Session."""
    with patch("src.mcp.servers.market.xiyouzhaoci.client.requests.Session") as mock_session:
        mock_request = MagicMock()
        mock_session.return_value.request = mock_request

        api = XiyouZhaociAPI()
        api.auth_token = "fake-token"
        api.session = mock_session.return_value

        yield api, mock_request


@pytest.fixture
def mock_api_authed():
    """XiyouZhaociAPI with pre-loaded token (no real auth call)."""
    with (
        patch("src.mcp.servers.market.xiyouzhaoci.client.requests.Session") as mock_session,
        patch(
            "src.mcp.servers.market.xiyouzhaoci.client.XiyouZhaociAPI._load_token",
            return_value="fake-token",
        ),
    ):
        mock_request = MagicMock()
        mock_session.return_value.request = mock_request

        api = XiyouZhaociAPI()
        api.session = mock_session.return_value

        yield api, mock_request


# ---------------------------------------------------------------------------
# Client — export_compare_data & 401 retry
# ---------------------------------------------------------------------------


class TestExportCompareData:
    def test_full_flow(self, mock_api, tmpdir):
        api, mock_request = mock_api

        mock_response_init = MagicMock()
        mock_response_init.status_code = 200
        mock_response_init.json.return_value = {"resourceId": "123456789"}
        mock_response_init.raise_for_status.return_value = None

        mock_response_pending = MagicMock()
        mock_response_pending.status_code = 200
        mock_response_pending.json.return_value = {"status": "Pending"}
        mock_response_pending.raise_for_status.return_value = None

        mock_response_done = MagicMock()
        mock_response_done.status_code = 200
        mock_response_done.json.return_value = {
            "status": "Done",
            "resourceUrl": "https://fake-oss-url.com/report.xlsx",
        }
        mock_response_done.raise_for_status.return_value = None

        mock_request.side_effect = [
            mock_response_init,
            mock_response_pending,
            mock_response_done,
        ]

        with patch.object(api, "_download_file", return_value=True) as mock_download:
            asins = ["ASIN1", "ASIN2"]
            output_dir = str(tmpdir)
            result_path = api.export_compare_data(
                country="US", asins=asins, period="last30days", output_dir=output_dir
            )

            assert result_path.endswith("US_compare_ASIN1_123456789.xlsx")
            assert mock_request.call_count == 3

            init_call = mock_request.call_args_list[0]
            assert init_call.args[1] == "https://api.xydc.com/v4/asins/compare/list/resource"
            assert init_call.kwargs["json"]["cycleFilter"]["period"] == "last30days"
            assert init_call.kwargs["json"]["asins"] == asins

            status_call_done = mock_request.call_args_list[2]
            assert status_call_done.args[1] == "https://api.xydc.com/v4/resource/status"
            assert status_call_done.kwargs["json"]["resourceId"] == "123456789"

            mock_download.assert_called_once_with(
                "https://fake-oss-url.com/report.xlsx", result_path
            )

    def test_401_unauthorized_retry(self, mock_api):
        api, mock_request = mock_api

        mock_response_401 = MagicMock()
        mock_response_401.status_code = 401

        mock_response_200 = MagicMock()
        mock_response_200.status_code = 200
        mock_response_200.json.return_value = {"resourceId": "retry-success"}
        mock_response_200.raise_for_status.return_value = None

        mock_request.side_effect = [mock_response_401, mock_response_200]

        new_token = "new-fake-token"
        with patch.object(api, "_load_token", return_value=new_token):
            result = api.lookup_asin("US", "B0BSYD2VV6")

            assert result == {"resourceId": "retry-success"}
            assert api.auth_token == new_token
            assert api.common_headers["authorization"] == new_token
            assert mock_request.call_count == 2

            second_call = mock_request.call_args_list[1]
            assert second_call.kwargs["headers"]["authorization"] == new_token


# ---------------------------------------------------------------------------
# Client — get_traffic_scores
# ---------------------------------------------------------------------------


def _distribution_entity(asin, organic, advertising, exceed="0.99"):
    """A /v4/asins/traffic/distribution entity; organic/advertising = (current, last, ratio, growth)."""

    def row(position, values):
        current, last, ratio, growth = values
        return {
            "position": position,
            "current": current,
            "last": last,
            "ratio": ratio,
            "growthRate": growth,
            "searchTermCount": 10,
        }

    return {
        "asin": asin,
        "country": "US",
        "displayPosition": {
            "summary": [row("organic", organic), row("advertising", advertising)],
            "positions": [],
        },
        "searchTerm": {},
        "exceed": exceed,
    }


class TestGetTrafficScores:
    def test_maps_distribution_to_traffic_score_fields(self, mock_api_authed):
        api, mock_request = mock_api_authed

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "entities": [
                _distribution_entity(
                    "B07T869RNY", (700, 800, "0.7", "-0.125"), (300, 200, "0.3", "0.5")
                ),
                _distribution_entity("B0CKY689WQ", (90, 100, "0.9", "-0.1"), (10, 0, "0.1", "")),
            ]
        }
        mock_response.raise_for_status.return_value = None
        mock_request.return_value = mock_response

        asins = ["B07T869RNY", "B0CKY689WQ"]
        result = api.get_traffic_scores("US", asins)

        first, second = result["entities"]
        assert first["asin"] == "B07T869RNY"
        assert first["advertisingTrafficScoreRatio"] == 0.3
        assert first["organicTrafficScoreRatio"] == 0.7
        assert first["totalTrafficScore"] == 1000
        assert first["previous7DaysTotalTrafficScore"] == 1000
        assert first["totalTrafficScoreGrowthRate"] == 0.0
        assert first["advertisingTrafficScoreGrowthRate"] == 0.5
        assert first["trafficScoreExceed"] == 0.99
        assert second["totalTrafficScoreGrowthRate"] == 0.0
        assert second["advertisingTrafficScoreGrowthRate"] is None

        method, url = mock_request.call_args[0]
        assert method == "POST"
        assert url == "https://api.xydc.com/v4/asins/traffic/distribution"
        assert mock_request.call_args[1]["json"] == {
            "resource": {"country": "US", "asin": "B07T869RNY"},
            "asins": asins,
            "country": "US",
        }

    def test_empty_asins_skips_request(self, mock_api_authed):
        api, mock_request = mock_api_authed

        assert api.get_traffic_scores("US", []) == {"entities": []}
        assert mock_request.call_count == 0

    def test_error(self, mock_api_authed):
        api, mock_request = mock_api_authed

        mock_request.side_effect = Exception("Network error")

        result = api.get_traffic_scores("US", ["B07T869RNY"])

        assert result == {}
        assert mock_request.call_count == 1


# ---------------------------------------------------------------------------
# MCP tool registration & dispatch
# ---------------------------------------------------------------------------


class TestXiyouToolDispatch:
    @pytest.mark.asyncio
    async def test_tool_registration(self):
        tool = next((t for t in market_tools if t.name == "xiyou_get_traffic_scores"), None)
        assert tool is not None
        assert tool.description.startswith("[Xiyouzhaoci]")
        assert "asins" in tool.input_schema["properties"]

    @pytest.mark.asyncio
    async def test_handle_traffic_scores(self):
        asins = ["B07T869RNY"]
        mock_response = {
            "success": True,
            "data": [{"asin": "B07T869RNY", "advertisingTrafficScoreRatio": 0.5}],
        }

        with patch("src.mcp.servers.market.tools._get_xiyou_api") as mock_get_api:
            mock_api_instance = MagicMock()
            mock_api_instance.get_traffic_scores.return_value = mock_response
            mock_get_api.return_value = mock_api_instance

            result = await handle_market_tool(
                "xiyou_get_traffic_scores", {"asins": asins, "country": "US"}
            )

            assert len(result) == 1
            assert isinstance(result[0], TextContent)

            data = json.loads(result[0].text)
            assert data == mock_response

            mock_api_instance.get_traffic_scores.assert_called_once_with(country="US", asins=asins)


# ---------------------------------------------------------------------------
# Client — headers, v4 rank trends, BSR trends, typed errors
# ---------------------------------------------------------------------------


def _ok(body):
    resp = MagicMock()
    resp.status_code = 200
    resp.json.return_value = body
    resp.raise_for_status.return_value = None
    return resp


class TestHeaders:
    def test_default_web_version_without_krs_ver(self, monkeypatch):
        monkeypatch.delenv("XIYOU_WEB_VERSION", raising=False)
        headers = common_headers()
        assert headers["web-version"] == DEFAULT_WEB_VERSION
        assert "krs-ver" not in headers

    def test_web_version_env_override(self, monkeypatch):
        monkeypatch.setenv("XIYOU_WEB_VERSION", "9.9.9")
        assert common_headers()["web-version"] == "9.9.9"

    def test_requests_carry_no_krs_ver(self, mock_api_authed):
        api, mock_request = mock_api_authed
        mock_request.return_value = _ok({"searchTerms": []})

        api.get_search_term_trends("US", "mouse repellent")

        sent = mock_request.call_args.kwargs["headers"]
        assert "krs-ver" not in sent
        assert sent["web-version"] == api.common_headers["web-version"]


class TestRankTrendsV4:
    def test_posts_top_level_entities_to_v4(self, mock_api_authed):
        api, mock_request = mock_api_authed
        body = {"entities": [{"searchTerm": "mouse repellent", "trends": []}]}
        mock_request.return_value = _ok(body)

        result = api.get_asin_search_term_rank_trends(
            "US", "B0FXFGMD7Z", ["mouse repellent", "rat repellent"], "2026-04-01", "2026-06-30"
        )

        assert result == body
        method, url = mock_request.call_args.args
        assert method == "POST"
        assert url == "https://api.xydc.com/v4/asinSearchTerms/rank/trends/daily"
        payload = mock_request.call_args.kwargs["json"]
        assert "biz" not in payload
        assert payload["resource"] == {"country": "US", "asin": "B0FXFGMD7Z"}
        assert [e["searchTerm"] for e in payload["entities"]] == [
            "mouse repellent",
            "rat repellent",
        ]
        assert payload["entities"][0]["startDate"].startswith("2026-04-01T00:00:00")


class TestBsrTrends:
    def test_daily_cycle_payload(self, mock_api_authed):
        api, mock_request = mock_api_authed
        body = {"entities": [{"asin": "B0FXFGMD7Z", "categoryTree": [], "trends": []}]}
        mock_request.return_value = _ok(body)

        result = api.get_asin_bsr_trends(
            "US", "B0FXFGMD7Z", "2026-01-01T00:00:00.000-08:00", "2026-12-28"
        )

        assert result == body
        method, url = mock_request.call_args.args
        assert method == "POST"
        assert url == "https://api.xydc.com/v3/asins/info/extend/trends"
        entity = mock_request.call_args.kwargs["json"]["biz"]["entities"][0]
        assert entity["cycle"] == "daily"
        assert entity["startCycle"] == {"startDate": "2026-01-01", "endDate": "2026-01-01"}
        assert entity["endCycle"] == {"startDate": "2026-12-28", "endDate": "2026-12-28"}


class TestTypedErrors:
    def test_router_deprecated_raises(self, mock_api_authed):
        api, mock_request = mock_api_authed
        resp = MagicMock()
        resp.status_code = 400
        resp.json.return_value = {
            "code": "RouterDeprecated",
            "msg": "非常抱歉，旧版类目已失效，请强制刷新页面～",
            "msgType": "warning",
        }
        mock_request.return_value = resp

        with pytest.raises(XiyouRouterDeprecatedError, match="web-version="):
            api.get_asin_keywords("US", "B0FXFGMD7Z", "2026-12-01", "2026-12-28")

    def test_other_error_codes_still_return_empty(self, mock_api_authed):
        api, mock_request = mock_api_authed
        resp = MagicMock()
        resp.status_code = 400
        resp.json.return_value = {"code": "InvalidParams", "msg": "Internal Server Error"}
        resp.raise_for_status.side_effect = Exception("400 Client Error")
        mock_request.return_value = resp

        assert api.get_asin_bsr_trends("US", "B0FXFGMD7Z", "2026-12-01", "2026-12-28") == {}

    def test_auth_error_propagates_from_data_method(self, mock_api_authed):
        api, mock_request = mock_api_authed
        resp = MagicMock()
        resp.status_code = 401
        mock_request.return_value = resp

        with patch.object(api, "_load_token", return_value=api.auth_token):
            with pytest.raises(XiyouAuthRequiredError):
                api.get_traffic_scores("US", ["B07T869RNY"])


class TestBsrToolDispatch:
    @pytest.mark.asyncio
    async def test_tool_registration(self):
        tool = next((t for t in market_tools if t.name == "xiyou_get_asin_bsr_trends"), None)
        assert tool is not None
        assert tool.description.startswith("[Xiyouzhaoci]")
        assert set(tool.input_schema["required"]) == {"asin", "start_date", "end_date"}

    @pytest.mark.asyncio
    async def test_dispatch(self):
        body = {"entities": []}
        args = {
            "asin": "B0FXFGMD7Z",
            "country": "US",
            "start_date": "2026-01-01",
            "end_date": "2026-12-28",
        }
        with patch("src.mcp.servers.market.tools._get_xiyou_api") as mock_get_api:
            inst = MagicMock()
            inst.get_asin_bsr_trends.return_value = body
            mock_get_api.return_value = inst

            result = await handle_market_tool("xiyou_get_asin_bsr_trends", dict(args))

            assert json.loads(result[0].text) == body
            inst.get_asin_bsr_trends.assert_called_once_with(**args)

    @pytest.mark.asyncio
    async def test_auth_required_status(self):
        with patch("src.mcp.servers.market.tools._get_xiyou_api") as mock_get_api:
            inst = MagicMock()
            inst.get_asin_bsr_trends.side_effect = XiyouAuthRequiredError()
            mock_get_api.return_value = inst

            result = await handle_market_tool(
                "xiyou_get_asin_bsr_trends",
                {"asin": "B0FXFGMD7Z", "start_date": "2026-01-01", "end_date": "2026-12-28"},
            )

            assert json.loads(result[0].text)["status"] == "AUTH_REQUIRED"


class TestExportsV4:
    def test_lookup_asin_uses_v4_flat_body(self, mock_api_authed):
        api, mock_request = mock_api_authed
        mock_request.return_value = _ok({"resourceId": "r1"})

        assert api.lookup_asin("US", "B0FXFGMD7Z") == {"resourceId": "r1"}

        assert mock_request.call_args.args[1] == (
            "https://api.xydc.com/v4/asins/research/list/resource"
        )
        payload = mock_request.call_args.kwargs["json"]
        assert "biz" not in payload
        assert payload["asin"] == "B0FXFGMD7Z"
        assert payload["resource"] == {"country": "US", "asin": "B0FXFGMD7Z"}

    def test_keyword_export_and_status_use_v4(self, mock_api_authed):
        api, mock_request = mock_api_authed
        mock_request.return_value = _ok({"resourceId": "r2"})

        api.analyze_keyword("US", "mouse repellent")

        assert mock_request.call_args.args[1] == (
            "https://api.xydc.com/v4/searchTerms/analysis/list/resource"
        )
        payload = mock_request.call_args.kwargs["json"]
        assert "biz" not in payload
        assert payload["searchTerm"] == "mouse repellent"

        mock_request.return_value = _ok({"status": "Done"})
        api.check_keyword_status("US", "mouse repellent", "r2")

        assert mock_request.call_args.args[1] == "https://api.xydc.com/v4/resource/status"
        assert mock_request.call_args.kwargs["json"] == {
            "resource": {"country": "US", "searchTerm": "mouse repellent"},
            "resourceId": "r2",
        }
