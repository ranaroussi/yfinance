"""PriceHistory.history() checks `data is None` before reading `data.text`."""

import unittest
from unittest.mock import MagicMock

from yfinance.config import YfConfig
from yfinance.exceptions import YFDataException
from yfinance.scrapers.history import PriceHistory


class TestHistoryNoneResponseGuard(unittest.TestCase):
    def setUp(self):
        self._orig_hide_exceptions = YfConfig.debug.hide_exceptions

    def tearDown(self):
        YfConfig.debug.hide_exceptions = self._orig_hide_exceptions

    def _make_price_history(self, get_return=None, cache_get_return=None):
        mock_data = MagicMock()
        mock_data.get.return_value = get_return
        mock_data.cache_get.return_value = cache_get_return
        return PriceHistory(mock_data, "AAPL", "America/New_York", session=MagicMock()), mock_data

    def test_none_response_raises_yf_data_exception(self):
        YfConfig.debug.hide_exceptions = False
        ph, mock_data = self._make_price_history(get_return=None)

        with self.assertRaisesRegex(YFDataException, "YAHOO! FINANCE IS CURRENTLY DOWN"):
            ph.history(period="1mo")

        mock_data.get.assert_called_once()

    def test_none_cached_response_raises_yf_data_exception(self):
        YfConfig.debug.hide_exceptions = False
        ph, mock_data = self._make_price_history(cache_get_return=None)

        with self.assertRaisesRegex(YFDataException, "YAHOO! FINANCE IS CURRENTLY DOWN"):
            ph.history(start="2020-01-01", end="2020-01-10")

        mock_data.cache_get.assert_called_once()

    def test_none_response_returns_empty_df_when_exceptions_hidden(self):
        YfConfig.debug.hide_exceptions = True
        ph, mock_data = self._make_price_history(get_return=None)

        df = ph.history(period="1mo")

        self.assertTrue(df.empty)
        self.assertIsNotNone(ph._last_error)
        mock_data.get.assert_called_once()

    def test_will_be_right_back_raises_yf_data_exception(self):
        YfConfig.debug.hide_exceptions = False
        response = MagicMock()
        response.text = "<html>Will be right back</html>"
        ph, mock_data = self._make_price_history(get_return=response)

        with self.assertRaisesRegex(YFDataException, "YAHOO! FINANCE IS CURRENTLY DOWN"):
            ph.history(period="1mo")

        mock_data.get.assert_called_once()


if __name__ == "__main__":
    unittest.main()
