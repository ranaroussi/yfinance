"""Offline unit tests for Financials._get_financials_time_series() trailing handling."""

import json
import unittest
from unittest.mock import MagicMock

import pandas as pd

from yfinance.config import YfConfig
from yfinance.scrapers.fundamentals import Financials


class TestFinancialsTrailingTimeSeries(unittest.TestCase):
    def setUp(self):
        self._orig_hide_exceptions = YfConfig.debug.hide_exceptions
        YfConfig.debug.hide_exceptions = True

    def tearDown(self):
        YfConfig.debug.hide_exceptions = self._orig_hide_exceptions

    @staticmethod
    def _make_financials(payload: dict) -> Financials:
        mock_data = MagicMock()
        mock_data.fundamentals_use_chunked = False
        resp = MagicMock()
        resp.text = json.dumps(payload)
        mock_data.cache_get.return_value = resp
        return Financials(mock_data, "TEST")

    def test_trailing_metadata_only_returns_empty_dataframe(self):
        payload = {
            "timeseries": {
                "result": [
                    {"meta": {"symbol": ["TEST"], "type": ["trailingTotalRevenue"]}}
                ]
            }
        }
        fin = self._make_financials(payload)
        df = fin._get_financials_time_series("trailing", ["TotalRevenue"])
        self.assertIsInstance(df, pd.DataFrame)
        self.assertTrue(df.empty)
        self.assertEqual(len(df.columns), 0)

    def test_trailing_metadata_only_with_hide_exceptions_false(self):
        YfConfig.debug.hide_exceptions = False
        payload = {
            "timeseries": {
                "result": [
                    {"meta": {"symbol": ["TEST"], "type": ["trailingTotalRevenue"]}}
                ]
            }
        }
        fin = self._make_financials(payload)
        income_df = fin.get_income_time_series(freq="trailing")
        cashflow_df = fin.get_cash_flow_time_series(freq="trailing")
        for df in (income_df, cashflow_df):
            self.assertIsInstance(df, pd.DataFrame)
            self.assertTrue(df.empty)
            self.assertEqual(len(df.columns), 0)

    def test_trailing_single_column_returns_that_column(self):
        ts = 1743379200  # 2025-03-31
        payload = {
            "timeseries": {
                "result": [
                    {
                        "meta": {"symbol": ["TEST"], "type": ["trailingTotalRevenue"]},
                        "timestamp": [ts],
                        "trailingTotalRevenue": [
                            {"asOfDate": "2025-03-31", "reportedValue": {"raw": 123.0}}
                        ],
                    }
                ]
            }
        }
        fin = self._make_financials(payload)
        df = fin._get_financials_time_series("trailing", ["TotalRevenue"])
        self.assertIsInstance(df, pd.DataFrame)
        self.assertEqual(list(df.columns), [pd.Timestamp("2025-03-31")])
        self.assertEqual(df.loc["TotalRevenue", pd.Timestamp("2025-03-31")], 123.0)

    def test_trailing_multiple_columns_returns_latest_column_only(self):
        ts1, ts2 = 1711843200, 1743379200  # 2024-03-31, 2025-03-31
        payload = {
            "timeseries": {
                "result": [
                    {
                        "meta": {"symbol": ["TEST"], "type": ["trailingTotalRevenue"]},
                        "timestamp": [ts1, ts2],
                        "trailingTotalRevenue": [
                            {"asOfDate": "2024-03-31", "reportedValue": {"raw": 100.0}},
                            {"asOfDate": "2025-03-31", "reportedValue": {"raw": 200.0}},
                        ],
                    }
                ]
            }
        }
        fin = self._make_financials(payload)
        df = fin._get_financials_time_series("trailing", ["TotalRevenue"])
        self.assertIsInstance(df, pd.DataFrame)
        self.assertEqual(list(df.columns), [pd.Timestamp("2025-03-31")])
        self.assertEqual(df.loc["TotalRevenue", pd.Timestamp("2025-03-31")], 200.0)


if __name__ == "__main__":
    unittest.main()
