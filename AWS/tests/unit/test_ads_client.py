"""Offline tests for AmazonAdsClient campaign parsing/paging, change-history batching and SB/SD columns."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

import src.mcp.servers.amazon.ads.client as ads_client
from src.mcp.servers.amazon.ads.client import AmazonAdsClient, _parse_campaign


def _client() -> AmazonAdsClient:
    client = AmazonAdsClient.__new__(AmazonAdsClient)  # no credentials needed
    client.auth = SimpleNamespace(
        store_id="test",
        client_id="cid",
        _token_cache={},
        get_access_token=lambda: "token",
        get_profile_id=lambda: "123",
    )
    client.base_url = "https://ads.example"
    return client


class TestParseCampaign:
    @pytest.mark.parametrize(
        "strategy,label",
        [
            ("LEGACY_FOR_SALES", "Dynamic bids - down only"),
            ("AUTO_FOR_SALES", "Dynamic bids - up and down"),
            ("MANUAL", "Fixed bids"),
            ("RULE_BASED", "Rule-based bidding"),
        ],
    )
    def test_bidding_strategy_labels(self, strategy, label):
        parsed = _parse_campaign({"campaignId": "1", "dynamicBidding": {"strategy": strategy}})
        assert parsed["bidding_strategy"] == label

    def test_placements(self):
        parsed = _parse_campaign({
            "campaignId": "1",
            "dynamicBidding": {
                "strategy": "AUTO_FOR_SALES",
                "placementBidding": [{"placement": "PLACEMENT_TOP", "percentage": 50}],
            },
        })
        assert parsed["placement_top_of_search_pct"] == 50
        assert parsed["placement_product_page_pct"] is None


class TestListCampaigns:
    @staticmethod
    def _pages(n_pages: int, per_page: int = 100):
        calls = []

        async def fake_post_list(path, media_type, body, operation=""):
            calls.append(dict(body))
            page = len(calls)
            data = {"campaigns": [{"campaignId": f"{page}-{i}"} for i in range(per_page)]}
            if page < n_pages:
                data["nextToken"] = f"t{page}"
            return data

        return calls, fake_post_list

    @pytest.mark.asyncio
    async def test_default_follows_every_page(self):
        client = _client()
        calls, client._post_list = self._pages(29)
        campaigns = await client.list_campaigns(states=["enabled", "paused"])
        assert len(campaigns) == 2900
        assert len(calls) == 29
        assert calls[0]["maxResults"] == 100
        assert calls[0]["stateFilter"] == {"include": ["ENABLED", "PAUSED"]}
        assert calls[1]["nextToken"] == "t1"

    @pytest.mark.asyncio
    async def test_explicit_cap(self):
        client = _client()
        calls, client._post_list = self._pages(29)
        campaigns = await client.list_campaigns(max_results=150)
        assert len(campaigns) == 150
        assert len(calls) == 2

    @pytest.mark.asyncio
    async def test_small_cap_sets_page_size(self):
        client = _client()
        calls, client._post_list = self._pages(5, per_page=20)
        campaigns = await client.list_campaigns(max_results=20)
        assert len(campaigns) == 20
        assert calls == [{"maxResults": 20}]


class TestChangeHistoryBatching:
    @pytest.mark.asyncio
    async def test_campaign_events_use_event_type_ids(self, monkeypatch):
        bodies = []

        def fake_post(url, data=None, headers=None, **kwargs):
            import json
            bodies.append(json.loads(data))
            return SimpleNamespace(
                status_code=200, ok=True, text="",
                raise_for_status=lambda: None,
                json=lambda: {"events": [{"changedAt": len(bodies)}], "totalRecords": 1},
            )

        class FakeLimiter:
            async def async_acquire_source(self, *args, **kwargs):
                return None

        monkeypatch.setattr(ads_client.requests, "post", fake_post)
        monkeypatch.setattr(ads_client, "RateLimiter", FakeLimiter)

        ids = [str(i) for i in range(12)]
        result = await _client().get_change_history(from_date=0, to_date=86_400_000, campaign_ids=ids)

        assert result["total"] == 2
        assert len(bodies) == 2  # 10 + 2 campaigns
        first, second = (b["eventTypes"] for b in bodies)
        assert first["CAMPAIGN"]["eventTypeIds"] == ids[:10]
        assert "parents" not in first["CAMPAIGN"]
        assert first["CAMPAIGN"]["filters"] == [
            "SMART_BIDDING_STRATEGY", "PLACEMENT_GROUP", "BUDGET_AMOUNT", "STATUS"
        ]
        assert first["AD_GROUP"]["parents"] == [{"campaignId": c} for c in ids[:10]]
        assert "eventTypeIds" not in first["KEYWORD"]
        assert second["CAMPAIGN"]["eventTypeIds"] == ids[10:]


class TestAdTypeConfig:
    def test_sb_sd_campaign_reports_use_v3_columns(self):
        cfg = AmazonAdsClient._AD_TYPE_CONFIG
        assert cfg["SB"]["metrics"][-2:] == ["purchases", "sales"]
        assert (cfg["SB"]["orders_field"], cfg["SB"]["sales_field"]) == ("purchases", "sales")
        assert cfg["SD"]["metrics"][-2:] == ["purchasesClicks", "salesClicks"]
        assert (cfg["SD"]["orders_field"], cfg["SD"]["sales_field"]) == ("purchasesClicks", "salesClicks")
        for ad_type in ("SB", "SD"):
            assert not any(m.endswith("14d") for m in cfg[ad_type]["metrics"])
