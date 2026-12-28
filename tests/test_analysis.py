"""Offline tests for Analysis null trend objects and empty quoteSummary.result lists."""

import unittest
from unittest import mock

import pandas as pd

from yfinance.config import YfConfig
from yfinance.scrapers.analysis import Analysis


def _make_analysis(responses):
    data = mock.MagicMock()
    data.get_raw_json.side_effect = list(responses)
    return Analysis(data, "TEST")


class TestAnalysisNullTrendsAndEmptyResult(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.dict(YfConfig.debug.data, {"hide_exceptions": True})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_growth_estimates_skips_null_industry_trend(self):
        analysis = _make_analysis([
            {
                "quoteSummary": {
                    "result": [
                        {
                            "earningsTrend": {
                                "trend": [
                                    {"period": "0q", "growth": {"raw": 0.12}},
                                ]
                            }
                        }
                    ]
                }
            },
            {
                "quoteSummary": {
                    "result": [
                        {
                            "industryTrend": None,
                            "sectorTrend": {
                                "estimates": [{"period": "0q", "growth": 0.08}]
                            },
                            "indexTrend": None,
                        }
                    ]
                }
            },
        ])

        df = analysis.growth_estimates
        self.assertIsInstance(df, pd.DataFrame)
        self.assertAlmostEqual(df.loc["0q", "stockTrend"], 0.12)
        self.assertAlmostEqual(df.loc["0q", "sectorTrend"], 0.08)
        self.assertNotIn("industryTrend", df.columns)
        self.assertNotIn("indexTrend", df.columns)

    def test_growth_estimates_handles_null_growth_object(self):
        analysis = _make_analysis([
            {
                "quoteSummary": {
                    "result": [
                        {
                            "earningsTrend": {
                                "trend": [
                                    {"period": "0q", "growth": None},
                                    {"period": "+1q", "growth": {"raw": 0.25}},
                                ]
                            }
                        }
                    ]
                }
            },
            {
                "quoteSummary": {
                    "result": [
                        {
                            "industryTrend": {"estimates": []},
                            "sectorTrend": {
                                "estimates": [{"period": "0q", "growth": 0.05}]
                            },
                        }
                    ]
                }
            },
        ])

        df = analysis.growth_estimates
        self.assertTrue(pd.isna(df.loc["0q", "stockTrend"]))
        self.assertAlmostEqual(df.loc["0q", "sectorTrend"], 0.05)
        self.assertAlmostEqual(df.loc["+1q", "stockTrend"], 0.25)

    def test_growth_estimates_all_null_growth_and_empty_trends(self):
        analysis = _make_analysis([
            {
                "quoteSummary": {
                    "result": [
                        {
                            "earningsTrend": {
                                "trend": [{"period": "0q", "growth": None}]
                            }
                        }
                    ]
                }
            },
            {
                "quoteSummary": {
                    "result": [
                        {"industryTrend": None, "sectorTrend": None, "indexTrend": None}
                    ]
                }
            },
        ])

        df = analysis.growth_estimates
        self.assertIsInstance(df, pd.DataFrame)
        self.assertTrue(df.empty)

    def test_growth_estimates_handles_null_trend_list_and_null_result_entry(self):
        analysis = _make_analysis([
            {"quoteSummary": {"result": [{"earningsTrend": {"trend": None}}]}},
            {"quoteSummary": {"result": [None]}},
        ])

        df = analysis.growth_estimates
        self.assertIsInstance(df, pd.DataFrame)
        self.assertTrue(df.empty)

    def test_growth_estimates_empty_result_list_hide_exceptions_true(self):
        analysis = _make_analysis([
            {"quoteSummary": {"result": [{"earningsTrend": {"trend": []}}]}},
            {"quoteSummary": {"result": []}},
        ])

        df = analysis.growth_estimates
        self.assertIsInstance(df, pd.DataFrame)
        self.assertTrue(df.empty)

    def test_growth_estimates_empty_result_list_hide_exceptions_false(self):
        analysis = _make_analysis([
            {"quoteSummary": {"result": [{"earningsTrend": {"trend": []}}]}},
            {"quoteSummary": {"result": []}},
        ])

        with mock.patch.dict(YfConfig.debug.data, {"hide_exceptions": False}):
            with self.assertRaises(IndexError):
                _ = analysis.growth_estimates

    def test_analyst_price_targets_empty_result_list(self):
        analysis = _make_analysis([{"quoteSummary": {"result": []}}])
        self.assertEqual(analysis.analyst_price_targets, {})

        analysis_raise = _make_analysis([{"quoteSummary": {"result": []}}])
        with mock.patch.dict(YfConfig.debug.data, {"hide_exceptions": False}):
            with self.assertRaises(IndexError):
                _ = analysis_raise.analyst_price_targets

    def test_analyst_price_targets_null_financial_data(self):
        analysis = _make_analysis([
            {"quoteSummary": {"result": [{"financialData": None}]}}
        ])
        self.assertEqual(analysis.analyst_price_targets, {})

    def test_analyst_price_targets_parses_valid_data(self):
        analysis = _make_analysis([
            {
                "quoteSummary": {
                    "result": [
                        {
                            "financialData": {
                                "currentPrice": 150.0,
                                "targetHighPrice": 200.0,
                                "targetLowPrice": 120.0,
                                "targetMeanPrice": 175.0,
                                "targetMedianPrice": 170.0,
                            }
                        }
                    ]
                }
            }
        ])
        self.assertEqual(
            analysis.analyst_price_targets,
            {
                "current": 150.0,
                "high": 200.0,
                "low": 120.0,
                "mean": 175.0,
                "median": 170.0,
            },
        )

    def test_earnings_history_empty_result_list(self):
        analysis = _make_analysis([{"quoteSummary": {"result": []}}])
        df = analysis.earnings_history
        self.assertIsInstance(df, pd.DataFrame)
        self.assertTrue(df.empty)

        analysis_raise = _make_analysis([{"quoteSummary": {"result": []}}])
        with mock.patch.dict(YfConfig.debug.data, {"hide_exceptions": False}):
            with self.assertRaises(IndexError):
                _ = analysis_raise.earnings_history

    def test_earnings_history_null_history_and_null_quarter(self):
        analysis_null_history = _make_analysis([
            {"quoteSummary": {"result": [{"earningsHistory": {"history": None}}]}}
        ])
        self.assertTrue(analysis_null_history.earnings_history.empty)

        analysis_null_quarter = _make_analysis([
            {
                "quoteSummary": {
                    "result": [
                        {
                            "earningsHistory": {
                                "history": [
                                    {
                                        "quarter": None,
                                        "epsActual": {"raw": 1.5},
                                    }
                                ]
                            }
                        }
                    ]
                }
            }
        ])
        df = analysis_null_quarter.earnings_history
        self.assertEqual(len(df), 1)
        self.assertAlmostEqual(df["epsActual"].iloc[0], 1.5)

    def test_fetch_earnings_trend_empty_result_list(self):
        analysis = _make_analysis([{"quoteSummary": {"result": []}}])
        self.assertEqual(analysis._fetch_earnings_trend(), {})
        self.assertTrue(analysis.earnings_estimate.empty)

        analysis_raise = _make_analysis([{"quoteSummary": {"result": []}}])
        with mock.patch.dict(YfConfig.debug.data, {"hide_exceptions": False}):
            with self.assertRaises(IndexError):
                analysis_raise._fetch_earnings_trend()

    def test_fetch_earnings_trend_null_module(self):
        analysis = _make_analysis([
            {"quoteSummary": {"result": [{"earningsTrend": None}]}}
        ])
        self.assertEqual(analysis._fetch_earnings_trend(), {})
        self.assertTrue(analysis.earnings_estimate.empty)


if __name__ == "__main__":
    unittest.main()
