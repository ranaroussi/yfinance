"""Offline unit tests for Domain and Sector ticker/parser handling."""

import unittest
from unittest.mock import patch

import pandas as pd

from yfinance._http import new_session
from yfinance.domain.industry import Industry
from yfinance.domain.sector import Sector
from yfinance.ticker import Ticker


class TestDomainTicker(unittest.TestCase):
    def test_ticker_forwards_session(self):
        session = new_session()
        sector = Sector("technology", session=session)
        with patch.object(sector, "_fetch", return_value={"data": {"name": "Technology", "symbol": "^YH311"}}):
            ticker = sector.ticker
        self.assertIsInstance(ticker, Ticker)
        assert ticker is not None
        self.assertEqual(ticker.ticker, "^YH311")
        self.assertIs(ticker.session, session)

    def test_industry_ticker_forwards_session(self):
        session = new_session()
        industry = Industry("semiconductors", session=session)
        industry._symbol = "^YH31110010"

        ticker = industry.ticker
        self.assertIsInstance(ticker, Ticker)
        assert ticker is not None
        self.assertEqual(ticker.ticker, "^YH31110010")
        self.assertIs(ticker.session, session)

    def test_ticker_returns_none_when_symbol_is_none(self):
        sector = Sector("technology")
        with patch.object(sector, "_fetch", return_value={"data": {"name": "Technology", "symbol": None}}):
            self.assertIsNone(sector.ticker)


class TestDomainAndSectorParsers(unittest.TestCase):
    def test_parse_overview_handles_null_nested_dicts(self):
        sector = Sector("technology")
        overview = sector._parse_overview({
            "companiesCount": 10,
            "marketCap": None,
            "messageBoardId": "finmb_1",
            "description": "Tech",
            "industriesCount": 5,
            "marketWeight": None,
            "employeeCount": None,
        })
        self.assertEqual(overview, {
            "companies_count": 10,
            "market_cap": None,
            "message_board_id": "finmb_1",
            "description": "Tech",
            "industries_count": 5,
            "market_weight": None,
            "employee_count": None,
        })

    def test_parse_overview_preserves_zero_values(self):
        sector = Sector("technology")
        overview = sector._parse_overview({
            "marketCap": {"raw": 0},
            "marketWeight": {"raw": 0.0},
            "employeeCount": {"raw": 0},
        })
        self.assertEqual(overview["market_cap"], 0)
        self.assertEqual(overview["market_weight"], 0.0)
        self.assertEqual(overview["employee_count"], 0)

    def test_parse_overview_handles_none_input(self):
        sector = Sector("technology")
        overview = sector._parse_overview(None)
        self.assertEqual(overview["market_cap"], None)
        self.assertEqual(overview["market_weight"], None)
        self.assertEqual(overview["employee_count"], None)

    def test_parse_top_companies_handles_null_market_weight_and_entries(self):
        sector = Sector("technology")
        df = sector._parse_top_companies([
            {"symbol": "AAPL", "name": "Apple", "rating": "Buy", "marketWeight": None},
            None,
            {"symbol": "ZERO", "name": "ZeroWeight", "rating": "Hold", "marketWeight": {"raw": 0.0}},
            {"symbol": "MSFT", "name": "Microsoft", "rating": "Strong Buy", "marketWeight": {"raw": 0.25}},
        ])
        self.assertIsNotNone(df)
        assert df is not None
        self.assertEqual(list(df.index), ["AAPL", "ZERO", "MSFT"])
        self.assertTrue(pd.isna(df.loc["AAPL", "market weight"]))
        self.assertEqual(df.loc["ZERO", "market weight"], 0.0)
        self.assertEqual(df.loc["MSFT", "market weight"], 0.25)

    def test_parse_top_companies_handles_none_input(self):
        sector = Sector("technology")
        self.assertIsNone(sector._parse_top_companies(None))

    def test_parse_industries_handles_null_market_weight_and_entries(self):
        sector = Sector("technology")
        df = sector._parse_industries([
            {"key": "all", "name": "All Industries", "symbol": "^ALL", "marketWeight": {"raw": 1.0}},
            {"key": "semiconductors", "name": "Semiconductors", "symbol": "^YH31110010", "marketWeight": None},
            None,
            {"key": "zero", "name": "Zero", "symbol": "^ZERO", "marketWeight": {"raw": 0.0}},
            {"key": "software", "name": "Software", "symbol": "^YH31110020", "marketWeight": {"raw": 0.4}},
        ])
        self.assertEqual(list(df.index), ["semiconductors", "zero", "software"])
        self.assertTrue(pd.isna(df.loc["semiconductors", "market weight"]))
        self.assertEqual(df.loc["zero", "market weight"], 0.0)
        self.assertEqual(df.loc["software", "market weight"], 0.4)

    def test_parse_industries_handles_none_input(self):
        sector = Sector("technology")
        df = sector._parse_industries(None)
        self.assertTrue(df.empty)
        self.assertEqual(df.index.name, "key")

    def test_sector_fetch_and_parse_handles_null_sections(self):
        sector = Sector("technology")
        payload = {
            "data": {
                "name": "Technology",
                "symbol": None,
                "overview": None,
                "topCompanies": None,
                "topETFs": None,
                "topMutualFunds": None,
                "industries": None,
                "researchReports": None,
            }
        }
        with patch.object(sector, "_fetch", return_value=payload):
            sector._fetch_and_parse()
        self.assertEqual(sector._overview["market_cap"], None)
        self.assertIsNone(sector._top_companies)
        self.assertEqual(sector._top_etfs, {})
        self.assertEqual(sector._top_mutual_funds, {})
        self.assertTrue(sector._industries.empty)


if __name__ == "__main__":
    unittest.main()
