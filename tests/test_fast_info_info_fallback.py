"""fast_info falls back to info[] when it cannot compute a value itself."""

import unittest
from types import SimpleNamespace

import pandas as pd

from yfinance.scrapers.quote import FastInfo


def _fast_info(info):
    # Ticker without share count or price history, e.g. crypto like 'BTC-USD'
    tkr = SimpleNamespace(info=info, get_shares_full=lambda start=None: None,
                          _quote=SimpleNamespace(_retired_info=None))
    fi = FastInfo(tkr)
    fi._prices_1wk_1h_prepost = pd.DataFrame()
    fi._prices_1y = pd.DataFrame()
    fi._prices_1wk_1h_reg = pd.DataFrame()
    return fi


class TestFastInfoInfoFallback(unittest.TestCase):
    def test_market_cap_without_shares(self):
        self.assertEqual(_fast_info({"marketCap": 123}).market_cap, 123)

    def test_previous_close_without_prices(self):
        self.assertEqual(_fast_info({"previousClose": 9.5}).previous_close, 9.5)

    def test_regular_market_previous_close_without_prices(self):
        fi = _fast_info({"regularMarketPreviousClose": 9.5})
        self.assertEqual(fi.regular_market_previous_close, 9.5)

    def test_missing_key_stays_none(self):
        self.assertIsNone(_fast_info({}).market_cap)


if __name__ == "__main__":
    unittest.main()
