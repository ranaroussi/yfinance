"""Offline tests for Fundamentals._fetch_earnings handling of null payloads."""

import unittest
from unittest import mock

import pandas as pd

from yfinance.config import YfConfig
from yfinance.scrapers.fundamentals import Fundamentals


def _make_fundamentals(payload):
    data = mock.Mock()
    data.get_raw_json.return_value = payload
    return Fundamentals(data, "TEST")


class TestFundamentalsEarningsNullPayloads(unittest.TestCase):
    def test_null_financials_chart(self):
        payload = {
            "quoteSummary": {
                "result": [
                    {
                        "earnings": {
                            "financialCurrency": "EUR",
                            "financialsChart": None,
                        }
                    }
                ]
            }
        }
        result = _make_fundamentals(payload).earnings

        self.assertEqual(result["financialCurrency"], "EUR")
        self.assertIsInstance(result["yearly"], pd.DataFrame)
        self.assertIsInstance(result["quarterly"], pd.DataFrame)
        self.assertTrue(result["yearly"].empty)
        self.assertTrue(result["quarterly"].empty)

    def test_null_earnings_module(self):
        payload = {"quoteSummary": {"result": [{"earnings": None}]}}
        result = _make_fundamentals(payload).earnings

        self.assertEqual(result["financialCurrency"], "USD")
        self.assertTrue(result["yearly"].empty)
        self.assertTrue(result["quarterly"].empty)

    def test_null_earnings_and_chart_with_hide_exceptions_disabled(self):
        orig = YfConfig.debug.hide_exceptions
        YfConfig.debug.hide_exceptions = False
        try:
            for earnings_val in (None, {"financialsChart": None}):
                payload = {"quoteSummary": {"result": [{"earnings": earnings_val}]}}
                result = _make_fundamentals(payload).earnings
                self.assertEqual(result["financialCurrency"], "USD")
                self.assertTrue(result["yearly"].empty)
                self.assertTrue(result["quarterly"].empty)
        finally:
            YfConfig.debug.hide_exceptions = orig

    def test_null_freq_series_and_null_currency(self):
        payload = {
            "quoteSummary": {
                "result": [
                    {
                        "earnings": {
                            "financialCurrency": None,
                            "financialsChart": {
                                "yearly": None,
                                "quarterly": None,
                            },
                        }
                    }
                ]
            }
        }
        result = _make_fundamentals(payload).earnings

        self.assertEqual(result["financialCurrency"], "USD")
        self.assertTrue(result["yearly"].empty)
        self.assertTrue(result["quarterly"].empty)

    def test_null_entries_in_freq_list_are_ignored(self):
        payload = {
            "quoteSummary": {
                "result": [
                    {
                        "earnings": {
                            "financialCurrency": "USD",
                            "financialsChart": {
                                "yearly": [
                                    None,
                                    {"date": 2025, "revenue": 120, "earnings": 30},
                                ],
                                "quarterly": [None],
                            },
                        }
                    }
                ]
            }
        }
        result = _make_fundamentals(payload).earnings

        self.assertEqual(result["yearly"].index.name, "Year")
        self.assertEqual(list(result["yearly"].columns), ["Revenue", "Earnings"])
        self.assertEqual(result["yearly"].loc[2025, "Revenue"], 120)
        self.assertTrue(result["quarterly"].empty)

    def test_valid_payload_still_parsed(self):
        payload = {
            "quoteSummary": {
                "result": [
                    {
                        "earnings": {
                            "financialCurrency": "JPY",
                            "financialsChart": {
                                "yearly": [
                                    {"date": 2024, "revenue": 100, "earnings": 25},
                                ],
                                "quarterly": [
                                    {"date": "4Q2025", "revenue": 40, "earnings": 11},
                                ],
                            },
                        }
                    }
                ]
            }
        }
        result = _make_fundamentals(payload).earnings

        self.assertEqual(result["financialCurrency"], "JPY")
        self.assertEqual(result["yearly"].index.name, "Year")
        self.assertEqual(result["yearly"].loc[2024, "Earnings"], 25)
        self.assertEqual(result["quarterly"].index.name, "Quarter")
        self.assertEqual(result["quarterly"].loc["4Q2025", "Revenue"], 40)


if __name__ == "__main__":
    unittest.main()
