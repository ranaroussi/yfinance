"""Tests for the HTTP backend abstraction.

Verifies the fallback to plain ``requests`` when ``curl_cffi`` is
unavailable, and the ``YF_DISABLE_CURL_CFFI`` env-var opt-out.
"""
import importlib
import os
import sys
import unittest
from unittest.mock import MagicMock, patch


def _reload_http(
    curl_cffi_available: bool,
    disable_env: bool,
    requests_available: bool = True,
):
    """Reload ``yfinance._http`` simulating curl_cffi / requests availability."""
    # Ensure yfinance and its real _http module are already loaded before
    # mutating sys.modules so parent-package imports don't capture a mocked
    # backend for the rest of the test process.
    import yfinance
    import yfinance._http as _orig_http

    saved_env = os.environ.get("YF_DISABLE_CURL_CFFI")
    if disable_env:
        os.environ["YF_DISABLE_CURL_CFFI"] = "1"
    elif "YF_DISABLE_CURL_CFFI" in os.environ:
        del os.environ["YF_DISABLE_CURL_CFFI"]

    saved_curl = sys.modules.get("curl_cffi")
    if not curl_cffi_available:
        sys.modules["curl_cffi"] = None  # type: ignore[assignment]

    saved_requests = sys.modules.get("requests")
    if not requests_available:
        sys.modules["requests"] = None  # type: ignore[assignment]

    try:
        sys.modules.pop("yfinance._http", None)
        return importlib.import_module("yfinance._http")
    finally:
        # Restore originals so other tests aren't affected.
        if saved_curl is not None:
            sys.modules["curl_cffi"] = saved_curl
        elif not curl_cffi_available:
            sys.modules.pop("curl_cffi", None)
        if saved_requests is not None:
            sys.modules["requests"] = saved_requests
        elif not requests_available:
            sys.modules.pop("requests", None)
        if saved_env is None:
            os.environ.pop("YF_DISABLE_CURL_CFFI", None)
        else:
            os.environ["YF_DISABLE_CURL_CFFI"] = saved_env
        sys.modules["yfinance._http"] = _orig_http
        yfinance._http = _orig_http


class TestHttpBackend(unittest.TestCase):

    def test_fallback_when_curl_cffi_missing(self):
        import requests as _stdlib_requests
        mod = _reload_http(curl_cffi_available=False, disable_env=False)
        self.assertFalse(mod.HAS_CURL_CFFI)
        session = mod.new_session()
        self.assertIsInstance(session, _stdlib_requests.Session)
        self.assertIn("Chrome", session.headers["User-Agent"])

    def test_disable_env_var_forces_fallback(self):
        import requests as _stdlib_requests
        mod = _reload_http(curl_cffi_available=True, disable_env=True)
        self.assertFalse(mod.HAS_CURL_CFFI)
        self.assertIsInstance(mod.new_session(), _stdlib_requests.Session)

    def test_cookie_jar_works_for_requests_session(self):
        mod = _reload_http(curl_cffi_available=False, disable_env=False)
        session = mod.new_session()
        jar = mod.cookie_jar(session)
        # requests.Session.cookies subclasses CookieJar directly.
        from http.cookiejar import CookieJar
        self.assertIsInstance(jar, CookieJar)

    def test_is_supported_session_accepts_requests_session(self):
        import requests as _stdlib_requests
        mod = _reload_http(curl_cffi_available=False, disable_env=False)
        self.assertTrue(mod.is_supported_session(_stdlib_requests.Session()))
        self.assertFalse(mod.is_supported_session(object()))

    def test_http_error_includes_requests_when_curl_cffi_active(self):
        try:
            from curl_cffi import requests as _curl_requests
        except ImportError:
            self.skipTest("curl_cffi not installed")
        import requests as _stdlib_requests

        mod = _reload_http(curl_cffi_available=True, disable_env=False)
        self.assertTrue(mod.HAS_CURL_CFFI)
        self.assertIsInstance(mod.HTTPError, tuple)
        self.assertIn(_curl_requests.exceptions.HTTPError, mod.HTTPError)
        self.assertIn(_stdlib_requests.exceptions.HTTPError, mod.HTTPError)

        for exc in (
            _curl_requests.exceptions.HTTPError("curl error"),
            _stdlib_requests.exceptions.HTTPError("requests error"),
        ):
            with self.assertRaises(mod.HTTPError):
                raise exc
            try:
                raise exc
            except (*mod.HTTPError, TypeError) as caught:
                self.assertIs(caught, exc)

    def test_http_error_without_requests_when_curl_cffi_active(self):
        try:
            from curl_cffi import requests as _curl_requests
        except ImportError:
            self.skipTest("curl_cffi not installed")

        mod = _reload_http(
            curl_cffi_available=True,
            disable_env=False,
            requests_available=False,
        )
        self.assertTrue(mod.HAS_CURL_CFFI)
        self.assertEqual(mod.HTTPError, (_curl_requests.exceptions.HTTPError,))

    def test_http_error_in_fallback_mode(self):
        import requests as _stdlib_requests

        for disable_env in (False, True):
            mod = _reload_http(curl_cffi_available=disable_env, disable_env=disable_env)
            self.assertFalse(mod.HAS_CURL_CFFI)
            self.assertEqual(mod.HTTPError, (_stdlib_requests.exceptions.HTTPError,))
            with self.assertRaises(mod.HTTPError):
                raise _stdlib_requests.exceptions.HTTPError("fallback error")

    def test_requests_session_http_error_caught_by_scrapers_when_curl_cffi_active(self):
        import requests as _stdlib_requests
        from yfinance import _http
        from yfinance.config import YfConfig
        from yfinance.data import SingletonMeta, YfData
        from yfinance.scrapers.analysis import Analysis
        from yfinance.scrapers.fundamentals import Fundamentals

        if not _http.HAS_CURL_CFFI:
            self.skipTest("curl_cffi not active")

        session = _stdlib_requests.Session()
        resp = _stdlib_requests.Response()
        resp.status_code = 404
        resp._content = b"Not Found"
        resp.url = "https://query2.finance.yahoo.com/v10/finance/quoteSummary/AAPL"
        session.get = MagicMock(return_value=resp)

        prev_hide = YfConfig.debug.hide_exceptions
        SingletonMeta._instances.pop(YfData, None)
        try:
            data = YfData(session=session)
            with patch.object(YfData, "_get_cookie_and_crumb", return_value=(None, "basic")):
                YfConfig.debug.hide_exceptions = True
                self.assertIsNone(Analysis(data, "AAPL")._fetch(["earningsTrend"]))
                earnings = Fundamentals(data, "AAPL")._fetch_earnings()
                self.assertTrue(earnings["yearly"].empty)
                self.assertTrue(earnings["quarterly"].empty)

                YfConfig.debug.hide_exceptions = False
                with self.assertRaises(_stdlib_requests.exceptions.HTTPError):
                    Analysis(data, "AAPL")._fetch(["earningsTrend"])
                with self.assertRaises(_stdlib_requests.exceptions.HTTPError):
                    Fundamentals(data, "AAPL")._fetch_earnings()
        finally:
            YfConfig.debug.hide_exceptions = prev_hide
            SingletonMeta._instances.pop(YfData, None)


if __name__ == "__main__":
    unittest.main()
