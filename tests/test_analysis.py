"""Offline unit tests for Analysis._get_periodic_df null/missing field handling."""

import unittest
from unittest import mock

import pandas as pd

from yfinance.scrapers.analysis import Analysis


def _make_analysis(earnings_trend_payload):
    data = mock.MagicMock()
    data.get_raw_json.return_value = {
        "quoteSummary": {
            "result": [
                {
                    "earningsTrend": earnings_trend_payload,
                }
            ]
        }
    }
    return Analysis(data, "TEST")


class TestAnalysisPeriodicDf(unittest.TestCase):
    def test_null_trend_returns_empty_dataframe(self):
        analysis = _make_analysis({"trend": None})
        for attr in ("earnings_estimate", "revenue_estimate", "eps_trend", "eps_revisions"):
            df = getattr(analysis, attr)
            self.assertIsInstance(df, pd.DataFrame)
            self.assertTrue(df.empty)

    def test_null_earnings_trend_module_returns_empty_dataframe(self):
        analysis = _make_analysis(None)
        df = analysis.earnings_estimate
        self.assertIsInstance(df, pd.DataFrame)
        self.assertTrue(df.empty)

    def test_missing_raw_key_returns_none_instead_of_keyerror(self):
        analysis = _make_analysis(
            {
                "defaultMethodology": "nongaap",
                "trend": [
                    {
                        "period": "0q",
                        "earningsEstimate": {
                            "avg": {"fmt": "1.25", "longFmt": "1.25"},
                            "low": {"raw": 1.10, "fmt": "1.10"},
                            "high": {"raw": 0.0, "fmt": "0.00"},
                            "earningsCurrency": "USD",
                        },
                    }
                ],
            }
        )

        df = analysis.earnings_estimate
        self.assertEqual(list(df.index), ["0q"])
        self.assertTrue(pd.isna(df.loc["0q", "avg"]))
        self.assertEqual(df.loc["0q", "low"], 1.10)
        self.assertEqual(df.loc["0q", "high"], 0.0)
        self.assertEqual(df.loc["0q", "currency"], "USD")
        self.assertEqual(df.loc["0q", "methodology"], "normalized")

    def test_non_dict_and_none_values_in_section_are_skipped(self):
        analysis = _make_analysis(
            {
                "trend": [
                    {
                        "period": "0q",
                        "revenueEstimate": {
                            "avg": {"raw": 1000},
                            "low": None,
                            "high": {},
                            "maxAge": 1,
                            "note": "N/A",
                            "revenueCurrency": "EUR",
                        },
                    }
                ]
            }
        )

        df = analysis.revenue_estimate
        self.assertEqual(list(df.columns), ["avg", "currency"])
        self.assertEqual(df.loc["0q", "avg"], 1000)
        self.assertEqual(df.loc["0q", "currency"], "EUR")

    def test_null_or_missing_section_does_not_crash_and_finds_later_currency(self):
        analysis = _make_analysis(
            {
                "trend": [
                    {"period": "0q", "earningsEstimate": None},
                    {"period": "+1q"},
                    {
                        "period": "0y",
                        "earningsEstimate": {
                            "avg": {"raw": 5.5},
                            "earningsCurrency": "USD",
                        },
                    },
                ]
            }
        )

        df = analysis.earnings_estimate
        self.assertEqual(list(df.index), ["0q", "+1q", "0y"])
        self.assertTrue(pd.isna(df.loc["0q", "avg"]))
        self.assertTrue(pd.isna(df.loc["+1q", "avg"]))
        self.assertEqual(df.loc["0y", "avg"], 5.5)
        self.assertEqual(df.loc["0y", "currency"], "USD")

    def test_null_trend_entries_and_limit_to_four(self):
        analysis = _make_analysis(
            {
                "trend": [
                    None,
                    {"period": "0q", "epsTrend": {"current": {"raw": 1.0}}},
                    {"epsTrend": {"current": {"raw": 9.9}}},
                    {"period": "+1q", "epsTrend": {"current": {"raw": 2.0}}},
                    {"period": "0y", "epsTrend": {"current": {"raw": 3.0}}},
                ]
            }
        )

        df = analysis.eps_trend
        # Slice [:4] takes first 4 items; None and missing-period entries are skipped.
        self.assertEqual(list(df.index), ["0q", "+1q"])
        self.assertEqual(df.loc["0q", "current"], 1.0)
        self.assertEqual(df.loc["+1q", "current"], 2.0)


if __name__ == "__main__":
    unittest.main()
