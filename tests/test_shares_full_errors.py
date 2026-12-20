"""Regression tests for Yahoo error envelopes in Ticker.get_shares_full()."""

import unittest
from unittest.mock import MagicMock

import yfinance as yf
from yfinance._http import requests
from yfinance.config import YfConfig


def _make_ticker(payload):
    ticker = yf.Ticker("BRK/B")
    ticker._get_ticker_tz = MagicMock(return_value="America/New_York")
    response = MagicMock()
    response.json.return_value = payload
    data = MagicMock()
    data.cache_get.return_value = response
    ticker._data = data
    return ticker


class TestGetSharesFullErrors(unittest.TestCase):
    def test_error_codes_log_and_return_none_when_hidden(self):
        payloads = (
            {"finance": {"result": None, "error": {"code": "Not Found", "description": "HTTP 404 Not Found"}}},
            {"timeseries": {"result": None, "error": {"code": "Service Unavailable"}}},
        )
        prev = YfConfig.debug.hide_exceptions
        try:
            YfConfig.debug.hide_exceptions = True
            for payload in payloads:
                with self.assertLogs("yfinance", level="ERROR") as logs:
                    self.assertIsNone(_make_ticker(payload).get_shares_full())
                self.assertEqual(len(logs.output), 1)
                self.assertIn("BRK/B: Yahoo web request for share count failed", logs.output[0])
        finally:
            YfConfig.debug.hide_exceptions = prev

    def test_error_codes_raise_http_error_when_visible(self):
        cases = (
            ({"finance": {"result": None, "error": {"code": "Not Found"}}}, "Not Found"),
            ({"finance": {"result": None, "error": {"code": "Bad Request"}}}, "Bad Request"),
            ({"timeseries": {"result": None, "error": {"code": "Service Unavailable"}}}, "Service Unavailable"),
        )
        prev = YfConfig.debug.hide_exceptions
        try:
            YfConfig.debug.hide_exceptions = False
            for payload, code in cases:
                with self.assertRaisesRegex(
                    requests.exceptions.HTTPError,
                    f"^Yahoo web request for share count returned '{code}'$",
                ):
                    _make_ticker(payload).get_shares_full()
        finally:
            YfConfig.debug.hide_exceptions = prev

    def test_missing_timeseries_without_error_still_raises(self):
        payload = {"finance": {"result": None, "error": None}}
        prev = YfConfig.debug.hide_exceptions
        try:
            YfConfig.debug.hide_exceptions = True
            with self.assertRaises(KeyError) as cm:
                _make_ticker(payload).get_shares_full()
            self.assertEqual(cm.exception.args, ("timeseries",))
        finally:
            YfConfig.debug.hide_exceptions = prev


if __name__ == "__main__":
    unittest.main()
