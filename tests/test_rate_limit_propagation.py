"""YFRateLimitError must propagate under default hide_exceptions=True."""

import unittest
from unittest.mock import MagicMock, patch

from yfinance.config import YfConfig
from yfinance.data import SingletonMeta, YfData
from yfinance.domain.industry import Industry
from yfinance.domain.sector import Sector
from yfinance.exceptions import YFRateLimitError
from yfinance.scrapers.fundamentals import Financials


class TestRateLimitPropagation(unittest.TestCase):
    def setUp(self):
        self._orig_hide = YfConfig.debug.hide_exceptions
        YfConfig.debug.hide_exceptions = True
        SingletonMeta._instances.pop(YfData, None)

    def tearDown(self):
        YfConfig.debug.hide_exceptions = self._orig_hide
        SingletonMeta._instances.pop(YfData, None)

    def _mock_data_rate_limited(self, chunked=False):
        mock_data = MagicMock(spec=YfData)
        mock_data.fundamentals_use_chunked = chunked
        mock_data.cache_get.side_effect = YFRateLimitError()
        mock_data.get_raw_json.side_effect = YFRateLimitError()
        return mock_data

    def test_financials_income_propagates_rate_limit(self):
        mock_data = self._mock_data_rate_limited(chunked=False)
        fin = Financials(mock_data, "AAPL")
        with self.assertRaises(YFRateLimitError):
            fin.get_income_time_series()
        # Should not fall back to chunked requests when rate-limited
        self.assertEqual(mock_data.cache_get.call_count, 1)
        self.assertFalse(mock_data.fundamentals_use_chunked)
        # Must not cache an empty DataFrame after a rate-limit error
        self.assertNotIn("yearly", fin._income_time_series)

    def test_financials_balance_sheet_propagates_rate_limit(self):
        mock_data = self._mock_data_rate_limited(chunked=False)
        fin = Financials(mock_data, "AAPL")
        with self.assertRaises(YFRateLimitError):
            fin.get_balance_sheet_time_series()

    def test_financials_cash_flow_propagates_rate_limit(self):
        mock_data = self._mock_data_rate_limited(chunked=True)
        fin = Financials(mock_data, "AAPL")
        with self.assertRaises(YFRateLimitError):
            fin.get_cash_flow_time_series()

    def test_financials_non_rate_limit_still_hidden(self):
        mock_data = MagicMock(spec=YfData)
        mock_data.fundamentals_use_chunked = False
        mock_data.cache_get.side_effect = RuntimeError("network error")
        fin = Financials(mock_data, "AAPL")
        df = fin.get_income_time_series()
        self.assertTrue(df.empty)

    def test_sector_propagates_rate_limit(self):
        mock_data = self._mock_data_rate_limited()
        with patch("yfinance.domain.domain.YfData", return_value=mock_data):
            sector = Sector("technology")
            with self.assertRaises(YFRateLimitError):
                _ = sector.overview

    def test_sector_non_rate_limit_still_hidden(self):
        mock_data = MagicMock(spec=YfData)
        mock_data.get_raw_json.side_effect = RuntimeError("boom")
        with patch("yfinance.domain.domain.YfData", return_value=mock_data):
            sector = Sector("technology")
            self.assertIsNone(sector.overview)

    def test_industry_propagates_rate_limit(self):
        mock_data = self._mock_data_rate_limited()
        with patch("yfinance.domain.domain.YfData", return_value=mock_data), \
             patch("yfinance.domain.industry.YfData", return_value=mock_data):
            industry = Industry("semiconductors")
            with self.assertRaises(YFRateLimitError):
                _ = industry.overview

    def test_industry_non_rate_limit_still_hidden(self):
        mock_data = MagicMock(spec=YfData)
        mock_data.get_raw_json.side_effect = RuntimeError("boom")
        with patch("yfinance.domain.domain.YfData", return_value=mock_data), \
             patch("yfinance.domain.industry.YfData", return_value=mock_data):
            industry = Industry("semiconductors")
            self.assertIsNone(industry.overview)


if __name__ == "__main__":
    unittest.main()
