"""Offline unit tests for Holders._fetch_and_parse() error and null-payload handling."""

import unittest
from unittest.mock import MagicMock

import pandas as pd

from yfinance._http import HTTPError
from yfinance.config import YfConfig
from yfinance.exceptions import YFDataException, YFRateLimitError
from yfinance.scrapers.holders import Holders


class TestHoldersFetchAndParse(unittest.TestCase):
    def setUp(self):
        self._orig_hide_exceptions = YfConfig.debug.hide_exceptions
        YfConfig.debug.hide_exceptions = True

    def tearDown(self):
        YfConfig.debug.hide_exceptions = self._orig_hide_exceptions

    @staticmethod
    def _make_holders(payload=None, side_effect=None):
        mock_data = MagicMock()
        if side_effect is not None:
            mock_data.get_raw_json.side_effect = side_effect
        else:
            mock_data.get_raw_json.return_value = payload
        return Holders(mock_data, "TEST")

    def test_null_quotesummary_result_raises_yf_data_exception(self):
        payload = {
            "quoteSummary": {
                "result": None,
                "error": {
                    "code": "Not Found",
                    "description": "No fundamentals data found for symbol: TEST",
                },
            }
        }
        holders = self._make_holders(payload=payload)
        with self.assertRaises(YFDataException):
            _ = holders.major

    def test_null_quotesummary_result_reraises_type_error_when_not_hiding(self):
        YfConfig.debug.hide_exceptions = False
        payload = {
            "quoteSummary": {
                "result": None,
                "error": {"code": "Not Found", "description": "No fundamentals data found"},
            }
        }
        holders = self._make_holders(payload=payload)
        with self.assertRaises(TypeError):
            _ = holders.major

    def test_none_payload_and_null_container_variants(self):
        bad_payloads = [
            None,
            {"quoteSummary": None},
            {"quoteSummary": {"result": [None]}},
        ]
        for payload in bad_payloads:
            with self.subTest(payload=payload):
                YfConfig.debug.hide_exceptions = True
                with self.assertRaises(YFDataException):
                    _ = self._make_holders(payload=payload).major

                YfConfig.debug.hide_exceptions = False
                with self.assertRaises(TypeError):
                    _ = self._make_holders(payload=payload).major

    def test_empty_result_list_handling(self):
        payload = {"quoteSummary": {"result": []}}
        with self.assertRaises(YFDataException):
            _ = self._make_holders(payload=payload).major

        YfConfig.debug.hide_exceptions = False
        with self.assertRaises(IndexError):
            _ = self._make_holders(payload=payload).major

    def test_missing_keys_handling(self):
        for payload in ({}, {"quoteSummary": {}}):
            with self.subTest(payload=payload):
                YfConfig.debug.hide_exceptions = True
                with self.assertRaises(YFDataException):
                    _ = self._make_holders(payload=payload).major

                YfConfig.debug.hide_exceptions = False
                with self.assertRaises(KeyError):
                    _ = self._make_holders(payload=payload).major

    def test_null_submodule_values_default_to_empty(self):
        payload = {
            "quoteSummary": {
                "result": [
                    {
                        "institutionOwnership": None,
                        "fundOwnership": None,
                        "majorHoldersBreakdown": {
                            "maxAge": 1,
                            "insidersPercentHeld": 0.05,
                        },
                        "insiderTransactions": None,
                        "insiderHolders": None,
                        "netSharePurchaseActivity": None,
                    }
                ]
            }
        }
        holders = self._make_holders(payload=payload)
        self.assertIsInstance(holders.major, pd.DataFrame)
        self.assertEqual(holders.major.loc["insidersPercentHeld", "Value"], 0.05)
        self.assertTrue(holders.institutional.empty)
        self.assertTrue(holders.mutualfund.empty)
        self.assertTrue(holders.insider_transactions.empty)
        self.assertTrue(holders.insider_roster.empty)
        self.assertIsInstance(holders.insider_purchases, pd.DataFrame)

    def test_rate_limit_error_propagates(self):
        for hide in (True, False):
            with self.subTest(hide_exceptions=hide):
                YfConfig.debug.hide_exceptions = hide
                holders = self._make_holders(side_effect=YFRateLimitError())
                with self.assertRaises(YFRateLimitError):
                    _ = holders.major

    def test_http_error_handling(self):
        response = MagicMock()
        response.text = "Not Found"
        err = HTTPError("404 Client Error", response=response)

        holders = self._make_holders(side_effect=err)
        self.assertTrue(holders.major.empty)
        self.assertTrue(holders.institutional.empty)
        self.assertTrue(holders.mutualfund.empty)
        self.assertTrue(holders.insider_transactions.empty)
        self.assertTrue(holders.insider_purchases.empty)
        self.assertTrue(holders.insider_roster.empty)

        YfConfig.debug.hide_exceptions = False
        holders_raise = self._make_holders(side_effect=err)
        with self.assertRaises(HTTPError):
            _ = holders_raise.major


if __name__ == "__main__":
    unittest.main()
