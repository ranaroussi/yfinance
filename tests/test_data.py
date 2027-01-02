"""Tests for yfinance.data internal helpers."""
import unittest
from functools import lru_cache
from unittest.mock import MagicMock, patch

from yfinance._http import new_session
from yfinance.config import YfConfig
from yfinance.data import SingletonMeta, YfData, _normalize_proxy, lru_cache_freezeargs
from yfinance.exceptions import YFDataException
from yfinance.utils import frozendict


class TestProxyConfig(unittest.TestCase):
    def test_proxy_string_applies_to_http_and_https(self):
        proxy = "http://user:pass@example.com:8080"

        self.assertEqual(
            _normalize_proxy(proxy),
            {"http": proxy, "https": proxy},
        )

    def test_proxy_mapping_is_preserved(self):
        proxy = {"http": "http://proxy:8080", "https": "https://proxy:8443"}

        self.assertIs(_normalize_proxy(proxy), proxy)

    def test_proxy_none_is_preserved(self):
        self.assertIsNone(_normalize_proxy(None))

    def test_proxy_function_is_called_each_time(self):
        proxies = iter(["http://proxy1:8080", "http://proxy2:8080"])

        def get_proxy():
            return next(proxies)

        self.assertEqual(
            _normalize_proxy(get_proxy),
            {"http": "http://proxy1:8080", "https": "http://proxy1:8080"},
        )
        self.assertEqual(
            _normalize_proxy(get_proxy),
            {"http": "http://proxy2:8080", "https": "http://proxy2:8080"},
        )

    def test_proxy_function_can_return_none(self):
        self.assertEqual(_normalize_proxy(lambda: None), {})

    def test_config_with_proxy_function_can_be_printed(self):
        old = YfConfig.network.proxy
        try:
            YfConfig.network.proxy = lambda: "http://proxy:8080"
            self.assertIn("proxy", repr(YfConfig))
            self.assertIn("proxy", repr(YfConfig.network))
        finally:
            YfConfig.network.proxy = old


class TestFrozenDict(unittest.TestCase):
    def test_is_dict_subclass(self):
        d = frozendict({"a": 1, "b": 2})
        self.assertEqual(d["a"], 1)
        self.assertEqual(d.get("b"), 2)
        self.assertEqual(set(d.keys()), {"a", "b"})
        self.assertIsInstance(d, dict)

    def test_is_hashable(self):
        d1 = frozendict({"a": 1, "b": 2})
        d2 = frozendict({"b": 2, "a": 1})
        self.assertEqual(hash(d1), hash(d2))
        self.assertEqual(len({d1, d2}), 1)

    def test_mutation_raises(self):
        d = frozendict({"a": 1})
        with self.assertRaises(TypeError):
            d["b"] = 2
        with self.assertRaises(TypeError):
            del d["a"]
        with self.assertRaises(AttributeError):
            d.pop("a")
        with self.assertRaises(AttributeError):
            d.clear()
        with self.assertRaises(AttributeError):
            d.update({"x": 9})

    def test_lru_cache_integration(self):
        call_count = {"n": 0}

        @lru_cache_freezeargs
        @lru_cache(maxsize=8)
        def fn(params):
            call_count["n"] += 1
            return sum(params.values())

        self.assertEqual(fn({"a": 1, "b": 2}), 3)
        self.assertEqual(fn({"a": 1, "b": 2}), 3)
        self.assertEqual(call_count["n"], 1)
        self.assertEqual(fn({"a": 1, "b": 3}), 4)
        self.assertEqual(call_count["n"], 2)


class TestYfDataLoginCookies(unittest.TestCase):
    def test_set_login_cookies_invalidates_crumb(self):
        # Logging in (or switching accounts) must drop a crumb minted under a
        # different login state so the next request re-mints a matched crumb.
        # Use a throwaway instance (YfData is a singleton) to avoid leaking the
        # test cookies into the shared session other tests rely on.
        SingletonMeta._instances.pop(YfData, None)
        try:
            data = YfData()
            data._crumb = "stale-crumb-sentinel"
            data.set_login_cookies("T-test-value", "Y-test-value")
            self.assertIsNone(data._crumb)
        finally:
            SingletonMeta._instances.pop(YfData, None)


class TestCookieStrategyLoginPreservation(unittest.TestCase):
    """The csrf->basic strategy toggle must not wipe user-set login cookies.

    Uses a throwaway YfData (the class is a SingletonMeta singleton) so the test
    cookies / login flag don't leak into the shared session other tests use.
    """

    def setUp(self):
        SingletonMeta._instances.pop(YfData, None)
        self.data = YfData()
        self.data._cookie_strategy = 'csrf'
        self.data._cookie = None
        self.data._crumb = None
        self.data._logged_in = False
        self.data._session.cookies.clear()
        self.data._session.cookies.update({"T": "tval", "Y": "yval", "A3": "a3val"})

    def tearDown(self):
        SingletonMeta._instances.pop(YfData, None)

    def test_logged_in_switch_keeps_login_cookies(self):
        self.data._logged_in = True
        self.data._set_cookie_strategy('basic')  # csrf->basic == the clearing branch
        self.assertEqual(self.data._session.cookies.get("T"), "tval")
        self.assertEqual(self.data._session.cookies.get("Y"), "yval")

    def test_logged_out_switch_still_clears_jar(self):
        # Not logged in: the toggle clears as before, so a bad/anonymous session
        # can recover a fresh anonymous cookie.
        self.data._logged_in = False
        self.data._set_cookie_strategy('basic')
        self.assertIsNone(self.data._session.cookies.get("T"))
        self.assertIsNone(self.data._session.cookies.get("Y"))

    def test_switch_resets_crumb_even_when_logged_in(self):
        # The anonymous cookie/crumb refresh path must stay intact.
        self.data._logged_in = True
        self.data._crumb = "stale-crumb"
        self.data._set_cookie_strategy('basic')
        self.assertIsNone(self.data._crumb)

    def test_set_login_cookies_marks_logged_in(self):
        self.data._logged_in = False
        self.data.set_login_cookies("T-v", "Y-v")
        self.assertTrue(self.data._logged_in)

    def test_optimistic_login_survives_strategy_toggle(self):
        # set_login_cookies marks _logged_in True optimistically; a strategy
        # toggle that fires before check_login confirms (e.g. the subscriptions
        # request itself 4xx-ing) must still keep the freshly-set T/Y.
        self.data._session.cookies.clear()
        self.data.set_login_cookies("T-opt", "Y-opt")  # -> _logged_in = True
        self.data._cookie_strategy = 'csrf'
        self.data._set_cookie_strategy('basic')
        self.assertEqual(self.data._session.cookies.get("T"), "T-opt")
        self.assertEqual(self.data._session.cookies.get("Y"), "Y-opt")


class TestPostHeaders(unittest.TestCase):
    """post() forwards extra request headers, merged with the JSON header for raw data."""

    def setUp(self):
        SingletonMeta._instances.pop(YfData, None)
        self.data = YfData()
        self.session_post = MagicMock(return_value=MagicMock(status_code=200))
        self.data._session.post = self.session_post
        patcher = patch.object(YfData, "_get_cookie_and_crumb", return_value=(None, "basic"))
        patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self):
        SingletonMeta._instances.pop(YfData, None)

    def test_no_headers_by_default(self):
        self.data.post("https://example.com/", body={"a": 1})
        self.assertNotIn("headers", self.session_post.call_args.kwargs)

    def test_headers_forwarded(self):
        self.data.post("https://example.com/", body={"a": 1}, headers={"x-test": "1"})
        self.assertEqual(self.session_post.call_args.kwargs["headers"], {"x-test": "1"})

    def test_headers_merged_with_data_header(self):
        self.data.post("https://example.com/", data="{}", headers={"x-test": "1"})
        self.assertEqual(self.session_post.call_args.kwargs["headers"],
                         {"Content-Type": "application/json", "x-test": "1"})


class TestEmptyResponseRetry(unittest.TestCase):
    """An empty 200 body (Yahoo throttling) is retried within network.retries."""

    def setUp(self):
        SingletonMeta._instances.pop(YfData, None)
        self.addCleanup(SingletonMeta._instances.pop, YfData, None)
        self.data = YfData()
        self._retries = YfConfig.network.retries
        YfConfig.network.retries = 2
        self.addCleanup(setattr, YfConfig.network, "retries", self._retries)
        self.session_get = MagicMock()
        for patcher in (patch.object(self.data._session, "get", self.session_get),
                        patch.object(YfData, "_get_cookie_and_crumb", return_value=(None, "basic")),
                        patch("yfinance.data._time.sleep")):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_empty_body_retried_until_content(self):
        empty, full = MagicMock(status_code=200, content=b""), MagicMock(status_code=200, content=b"{}")
        self.session_get.side_effect = [empty, full]
        self.assertIs(self.data.get("https://example.com/"), full)
        self.assertEqual(self.session_get.call_count, 2)

    def test_empty_body_retried_after_cookie_strategy_switch(self):
        forbidden = MagicMock(status_code=403)
        empty, full = MagicMock(status_code=200, content=b""), MagicMock(status_code=200, content=b"{}")
        self.session_get.side_effect = [forbidden, empty, full]
        self.assertIs(self.data.get("https://example.com/"), full)
        self.assertEqual(self.data._cookie_strategy, "csrf")
        self.assertEqual(self.session_get.call_count, 3)

    def test_empty_body_returned_when_retries_exhausted(self):
        empty = MagicMock(status_code=200, content=b"")
        self.session_get.return_value = empty
        self.assertIs(self.data.get("https://example.com/"), empty)
        self.assertEqual(self.session_get.call_count, 3)


class TestSetSessionCacheDetection(unittest.TestCase):
    """A session is caching only when a cache is active, not when `.cache` merely exists.

    curl_cffi >= 0.16 Sessions always expose `.cache` (None when disabled).
    """

    def setUp(self):
        SingletonMeta._instances.pop(YfData, None)
        self.data = YfData()

    def tearDown(self):
        SingletonMeta._instances.pop(YfData, None)

    def test_session_with_disabled_cache_is_accepted(self):
        session = new_session()
        session.cache = None
        self.data._set_session(session)
        self.assertIs(self.data._session, session)

    def test_session_with_active_cache_is_rejected(self):
        session = new_session()
        session.cache = object()
        with self.assertRaises(YFDataException):
            self.data._set_session(session)


class TestCookieStrategyLockHandling(unittest.TestCase):
    """_set_cookie_strategy must only release _cookie_lock when it acquired it."""

    def setUp(self):
        SingletonMeta._instances.pop(YfData, None)
        self.data = YfData()
        self.data._cookie_strategy = 'csrf'
        self.data._logged_in = False
        self.data._session = MagicMock()

    def tearDown(self):
        SingletonMeta._instances.pop(YfData, None)

    def test_have_lock_true_exception_keeps_lock_held_for_caller(self):
        self.data._session.cookies.clear.side_effect = ValueError("jar error")

        with self.data._cookie_lock:
            with self.assertRaisesRegex(ValueError, "jar error"):
                self.data._set_cookie_strategy('basic', have_lock=True)
            self.assertTrue(self.data._cookie_lock.locked())

        self.assertFalse(self.data._cookie_lock.locked())

    def test_get_cookie_and_crumb_propagates_original_error(self):
        self.data._session.cookies.clear.side_effect = ValueError("jar error")

        with patch.object(YfData, "_get_crumb_csrf", return_value=None):
            with self.assertRaisesRegex(ValueError, "jar error"):
                self.data._get_cookie_and_crumb(timeout=5)

        self.assertFalse(self.data._cookie_lock.locked())

    def test_have_lock_false_acquires_and_releases_on_success(self):
        lock_held_during_clear = []

        def record_lock_state():
            lock_held_during_clear.append(self.data._cookie_lock.locked())

        self.data._session.cookies.clear.side_effect = record_lock_state
        self.assertFalse(self.data._cookie_lock.locked())

        self.data._set_cookie_strategy('basic', have_lock=False)

        self.assertEqual(lock_held_during_clear, [True])
        self.assertFalse(self.data._cookie_lock.locked())
        self.assertEqual(self.data._cookie_strategy, 'basic')

    def test_have_lock_false_releases_lock_on_error(self):
        lock_held_during_clear = []

        def fail_while_locked():
            lock_held_during_clear.append(self.data._cookie_lock.locked())
            raise ValueError("jar error")

        self.data._session.cookies.clear.side_effect = fail_while_locked
        self.assertFalse(self.data._cookie_lock.locked())

        with self.assertRaisesRegex(ValueError, "jar error"):
            self.data._set_cookie_strategy('basic', have_lock=False)

        self.assertEqual(lock_held_during_clear, [True])
        self.assertFalse(self.data._cookie_lock.locked())


class TestCacheGet(unittest.TestCase):
    def setUp(self):
        SingletonMeta._instances.pop(YfData, None)
        self.data = YfData()

    def tearDown(self):
        SingletonMeta._instances.pop(YfData, None)

    def test_transient_failure_is_not_cached(self):
        ok = MagicMock(status_code=200, text="{}")
        for status, text in ((401, ""), (403, ""), (408, ""), (429, ""), (500, ""), (503, ""), (200, "Will be right back..."), (200, "")):
            failure = MagicMock(status_code=status, text=text, content=text.encode())
            with self.subTest(status=status, text=text), patch.object(self.data, "get", side_effect=[failure, ok]) as get:
                url = f"https://example.com/{status}/{text}"
                self.assertIs(self.data.cache_get(url), failure)
                self.assertIs(self.data.cache_get(url), ok)  # the retry reaches Yahoo
                self.assertIs(self.data.cache_get(url), ok)  # from cache
                self.assertEqual(get.call_count, 2)

    def test_unknown_symbol_is_cached(self):
        # Asking again would cost requests and return the same 404
        not_found = MagicMock(status_code=404, text="{}")
        with patch.object(self.data, "get", return_value=not_found) as get:
            for _ in range(2):
                self.assertIs(self.data.cache_get("https://example.com/404"), not_found)
        get.assert_called_once()


if __name__ == "__main__":
    unittest.main()
