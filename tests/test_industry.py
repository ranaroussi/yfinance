import unittest

import pandas as pd

from yfinance.config import YfConfig
from yfinance.domain.industry import Industry


def _base_industry_payload(**extra):
    data = {
        "name": "Software - Infrastructure",
        "symbol": "^YH31130020",
        "sectorKey": "technology",
        "sectorName": "Technology",
        "overview": {},
        "topCompanies": [],
        "researchReports": [],
    }
    data.update(extra)
    return {"data": data}


class TestIndustryNullTopCompanies(unittest.TestCase):
    def setUp(self):
        self._orig_hide_exceptions = YfConfig.debug.hide_exceptions
        YfConfig.debug.hide_exceptions = False

    def tearDown(self):
        YfConfig.debug.hide_exceptions = self._orig_hide_exceptions

    def _make_industry(self, payload):
        ind = Industry("software-infrastructure")
        ind._fetch = lambda _url: payload
        return ind

    def test_missing_top_company_keys(self):
        ind = self._make_industry(_base_industry_payload())
        ind._fetch_and_parse()

        self.assertEqual(ind._sector_key, "technology")
        self.assertEqual(ind._sector_name, "Technology")
        self.assertIsNone(ind._top_performing_companies)
        self.assertIsNone(ind._top_growth_companies)

    def test_null_top_company_lists(self):
        ind = self._make_industry(
            _base_industry_payload(
                topPerformingCompanies=None,
                topGrowthCompanies=None,
            )
        )
        ind._fetch_and_parse()

        self.assertEqual(ind._sector_key, "technology")
        self.assertEqual(ind._sector_name, "Technology")
        self.assertIsNone(ind._top_performing_companies)
        self.assertIsNone(ind._top_growth_companies)

    def test_null_nested_metric_dicts_and_zero_preservation(self):
        ind = self._make_industry(
            _base_industry_payload(
                topPerformingCompanies=[
                    {
                        "symbol": "NULL1",
                        "name": "Null Metrics Corp",
                        "ytdReturn": None,
                        "lastPrice": None,
                        "targetPrice": None,
                    },
                    {
                        "symbol": "ZERO1",
                        "name": "Zero Metrics Corp",
                        "ytdReturn": {"raw": 0.0},
                        "lastPrice": {"raw": 0.0},
                        "targetPrice": {"raw": 125.5},
                    },
                ],
                topGrowthCompanies=[
                    {
                        "symbol": "NULL2",
                        "name": "Null Growth Corp",
                        "ytdReturn": None,
                        "growthEstimate": None,
                    },
                    {
                        "symbol": "ZERO2",
                        "name": "Zero Growth Corp",
                        "ytdReturn": {"raw": 0.0},
                        "growthEstimate": {"raw": 0.0},
                    },
                ],
            )
        )
        ind._fetch_and_parse()

        perf = ind._top_performing_companies
        self.assertIsInstance(perf, pd.DataFrame)
        assert perf is not None
        self.assertEqual(list(perf.index), ["NULL1", "ZERO1"])
        self.assertTrue(pd.isna(perf.loc["NULL1", "ytd return"]))
        self.assertTrue(pd.isna(perf.loc["NULL1", "last price"]))
        self.assertTrue(pd.isna(perf.loc["NULL1", "target price"]))
        self.assertEqual(perf.loc["ZERO1", "ytd return"], 0.0)
        self.assertEqual(perf.loc["ZERO1", "last price"], 0.0)
        self.assertEqual(perf.loc["ZERO1", "target price"], 125.5)

        growth = ind._top_growth_companies
        self.assertIsInstance(growth, pd.DataFrame)
        assert growth is not None
        self.assertEqual(list(growth.index), ["NULL2", "ZERO2"])
        self.assertTrue(pd.isna(growth.loc["NULL2", "ytd return"]))
        self.assertTrue(pd.isna(growth.loc["NULL2", "growth estimate"]))
        self.assertEqual(growth.loc["ZERO2", "ytd return"], 0.0)
        self.assertEqual(growth.loc["ZERO2", "growth estimate"], 0.0)

    def test_parse_helpers_handle_none_and_null_entries(self):
        ind = Industry("software-infrastructure")

        self.assertIsNone(ind._parse_top_performing_companies(None))
        self.assertIsNone(ind._parse_top_growth_companies(None))
        self.assertIsNone(ind._parse_top_performing_companies([None]))
        self.assertIsNone(ind._parse_top_growth_companies([None]))

        perf = ind._parse_top_performing_companies(
            [
                None,
                {
                    "symbol": "MSFT",
                    "name": "Microsoft",
                    "ytdReturn": {"raw": 0.12},
                    "lastPrice": {"raw": 410.0},
                    "targetPrice": None,
                },
            ]
        )
        self.assertIsInstance(perf, pd.DataFrame)
        assert perf is not None
        self.assertEqual(list(perf.index), ["MSFT"])
        self.assertEqual(perf.loc["MSFT", "ytd return"], 0.12)
        self.assertEqual(perf.loc["MSFT", "last price"], 410.0)
        self.assertTrue(pd.isna(perf.loc["MSFT", "target price"]))

        growth = ind._parse_top_growth_companies(
            [
                None,
                {
                    "symbol": "MSFT",
                    "name": "Microsoft",
                    "ytdReturn": None,
                    "growthEstimate": {"raw": 0.18},
                },
            ]
        )
        self.assertIsInstance(growth, pd.DataFrame)
        assert growth is not None
        self.assertEqual(list(growth.index), ["MSFT"])
        self.assertTrue(pd.isna(growth.loc["MSFT", "ytd return"]))
        self.assertEqual(growth.loc["MSFT", "growth estimate"], 0.18)


if __name__ == "__main__":
    unittest.main()
