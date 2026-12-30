"""Offline tests for the 51job packet/welfare helpers, bot-check and sign-in detection, and proxy parsing."""
import json
import unittest
from types import SimpleNamespace

from src.job51.common import is_waf_challenge, parse_search_body, search_items, welfare_text
from src.job51.drission_scraper import JobSpider
from src.indeed.scraper import _is_sign_in_page, _split_company_metadata
from src.ziprecruiter.scraper import _is_sign_in_page as _zr_is_sign_in_page, _parse_detail_text
from src.zhipin.scraper import _apply_detail, _card_order, _zp_body
from src.utils.bot_check import is_bot_check, wait_for_human_check
from src.utils.proxy import proxies

WAF_HTML = '<html><script>var renderData = {}; _waf_bd8ce2ce37("x")</script></html>'
SEARCH_JSON = {"resultbody": {"job": {"items": [{"jobName": "运营"}]}}}


class TestJob51Common(unittest.TestCase):
    def test_waf_detection(self):
        self.assertTrue(is_waf_challenge(WAF_HTML))
        self.assertFalse(is_waf_challenge(json.dumps(SEARCH_JSON)))
        self.assertFalse(is_waf_challenge(None))

    def test_parse_search_body(self):
        self.assertEqual(parse_search_body(SEARCH_JSON), SEARCH_JSON)
        self.assertEqual(parse_search_body(json.dumps(SEARCH_JSON)), SEARCH_JSON)
        self.assertEqual(parse_search_body(json.dumps(SEARCH_JSON).encode()), SEARCH_JSON)
        self.assertIsNone(parse_search_body(WAF_HTML))
        self.assertIsNone(parse_search_body("<html>not json</html>"))
        self.assertIsNone(parse_search_body("[1, 2]"))

    def test_search_items(self):
        self.assertEqual(search_items(SEARCH_JSON), [{"jobName": "运营"}])
        self.assertEqual(search_items({"resultbody": None}), [])
        self.assertEqual(search_items(None), [])

    def test_welfare_from_code_list(self):
        item = {
            "jobWelfareCodeDataList": [
                {"code": "100234", "chineseTitle": "五险一金", "typeTitle": "五险一金"},
                {"code": "100835", "chineseTitle": "", "typeTitle": "年终奖金"},
                {"code": "100234", "chineseTitle": "五险一金"},
            ],
            "jobTags": ["2年及以上", "本科", "五险一金"],
        }
        self.assertEqual(welfare_text(item), "五险一金|年终奖金")

    def test_welfare_legacy_and_empty(self):
        self.assertEqual(welfare_text({"jobWelfare": ["双休", "包住"]}), "双休|包住")
        self.assertEqual(welfare_text({"jobWelfare": "双休 包住"}), "双休 包住")
        self.assertEqual(welfare_text({"jobWelfareCodeDataList": [], "jobTags": ["本科"]}), "")


class _FakeListener:
    def __init__(self, bodies):
        self._bodies = list(bodies)

    def wait(self, timeout=None):
        if not self._bodies:
            return False
        return SimpleNamespace(response=SimpleNamespace(body=self._bodies.pop(0)))


class TestJob51PacketLoop(unittest.TestCase):
    def _spider(self, bodies):
        spider = JobSpider.__new__(JobSpider)  # no browser
        spider.page = SimpleNamespace(listen=_FakeListener(bodies))
        return spider

    def test_skips_waf_packet(self):
        spider = self._spider([WAF_HTML, SEARCH_JSON])
        self.assertEqual(spider._wait_for_items(timeout=5), [{"jobName": "运营"}])

    def test_no_json_packet(self):
        self.assertEqual(self._spider([WAF_HTML])._wait_for_items(timeout=5), [])


class _FakeTab:
    def __init__(self, titles, url=""):
        self._titles = list(titles)
        self.url = url

    @property
    def title(self):
        return self._titles.pop(0) if len(self._titles) > 1 else self._titles[0]


class TestBotCheck(unittest.TestCase):
    def test_detects_cloudflare(self):
        self.assertTrue(is_bot_check(_FakeTab(["Just a moment..."])))
        self.assertFalse(is_bot_check(_FakeTab(["Amazon Operations Jobs | ZipRecruiter"])))

    def test_wait_returns_when_clear(self):
        self.assertTrue(wait_for_human_check(_FakeTab(["Jobs"]), "test", timeout=1, poll=0))

    def test_wait_until_passed(self):
        tab = _FakeTab(["Just a moment...", "Just a moment...", "Jobs"])
        self.assertTrue(wait_for_human_check(tab, "test", timeout=5, poll=0))

    def test_wait_times_out(self):
        self.assertFalse(wait_for_human_check(_FakeTab(["Just a moment..."]), "test", timeout=0.05, poll=0.01))


class TestIndeedSignIn(unittest.TestCase):
    def test_auth_redirect(self):
        tab = _FakeTab(["Sign In | Indeed Accounts"], url="https://secure.indeed.com/auth?continue=x")
        self.assertTrue(_is_sign_in_page(tab))

    def test_job_page(self):
        tab = _FakeTab(["Amazon Operations Manager - Remote | Indeed.com"],
                       url="https://www.indeed.com/viewjob?jk=abc")
        self.assertFalse(_is_sign_in_page(tab))


class TestIndeedDetailHeader(unittest.TestCase):
    def test_company_metadata(self):
        self.assertEqual(_split_company_metadata("PillPack, LLC\n (part of Amazon.com)\n·\n3.1\nRemote"),
                         ("PillPack, LLC", "Remote"))
        self.assertEqual(_split_company_metadata("Acme\n·\nSeattle, WA 98109"), ("Acme", "Seattle, WA 98109"))
        self.assertEqual(_split_company_metadata("Acme"), ("Acme", ""))
        self.assertEqual(_split_company_metadata(""), ("", ""))


class TestZipRecruiterSignIn(unittest.TestCase):
    def test_login_redirect(self):
        tab = _FakeTab(["ZipRecruiter Job Seeker Login | Sign-In Today"],
                       url="https://www.ziprecruiter.com/authn/login?next_url=%2Fjobs-search")
        self.assertTrue(_zr_is_sign_in_page(tab))

    def test_search_page(self):
        tab = _FakeTab(["Amazon Operations Jobs, Employment | ZipRecruiter"],
                       url="https://www.ziprecruiter.com/jobs-search?search=amazon")
        self.assertFalse(_zr_is_sign_in_page(tab))


class TestZipRecruiterDetail(unittest.TestCase):
    TEXT = ("Amazon Connect Developer\n\nJacksonville, FL • Remote\n\nSmartIPlace\n • IT Services • \n"
            "51 - 200 employees\nLearn more about SmartIPlace\n\n$57.75 - $79/hr\n\nContractor\n\n"
            "Re-posted 16 days ago\n\nJob description\n\nWe are hiring.\n\n• Build things")

    def test_current_layout(self):
        d = _parse_detail_text(self.TEXT, title="Amazon Connect Developer", company="SmartIPlace")
        self.assertEqual(d["company"], "SmartIPlace")
        self.assertEqual(d["location"], "Jacksonville, FL, Remote")
        self.assertTrue(d["is_remote"])
        self.assertEqual(d["salary_raw"], "$57.75 - $79/hr")
        self.assertEqual(d["employment_type"], "Contractor")
        self.assertEqual(d["posted_time"], "Re-posted 16 days ago")
        self.assertEqual(d["description"], "We are hiring.\n• Build things")

    def test_title_and_company_from_text(self):
        d = _parse_detail_text(self.TEXT)
        self.assertEqual((d["title"], d["company"]), ("Amazon Connect Developer", "SmartIPlace"))

    def test_empty(self):
        self.assertEqual(_parse_detail_text("")["description"], "")


def _packet(body):
    return SimpleNamespace(response=SimpleNamespace(body=body))


class TestZhipinDetail(unittest.TestCase):
    def test_card_order_puts_active_card_last(self):
        self.assertEqual(_card_order(4), [1, 2, 3, 0])
        self.assertEqual(_card_order(1), [0])
        self.assertEqual(_card_order(0), [])

    def test_apply_detail_by_encrypt_id(self):
        job_map = {"a": {"jobName": "运营"}}
        body = {"zpData": {"jobInfo": {"encryptId": "a", "postDescription": "JD", "address": "深圳"},
                           "brandComInfo": {"introduce": "公司简介"}}}
        self.assertTrue(_apply_detail(_packet(body), job_map))
        self.assertEqual(job_map["a"]["jobDescription"], "JD")
        self.assertEqual(job_map["a"]["jobAddress"], "深圳")
        self.assertEqual(job_map["a"]["brandIntroduce"], "公司简介")

    def test_apply_detail_ignores_bad_packets(self):
        job_map = {"a": {}}
        self.assertFalse(_apply_detail(False, job_map))
        self.assertFalse(_apply_detail(_packet("<html>verify</html>"), job_map))
        self.assertFalse(_apply_detail(_packet({"zpData": {"jobInfo": {"encryptId": "zzz"}}}), job_map))
        self.assertEqual(job_map, {"a": {}})
        self.assertEqual(_zp_body(_packet("not json")), {})


class TestProxy(unittest.TestCase):
    def test_adds_scheme(self):
        self.assertEqual(proxies("127.0.0.1:7890"),
                         {"http": "http://127.0.0.1:7890", "https": "http://127.0.0.1:7890"})

    def test_keeps_scheme(self):
        self.assertEqual(proxies("socks5://127.0.0.1:1080")["https"], "socks5://127.0.0.1:1080")

    def test_empty(self):
        with self.assertRaises(ValueError):
            proxies("")


if __name__ == "__main__":
    unittest.main()
