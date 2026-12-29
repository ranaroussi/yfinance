"""A failed price fetch returns a table with the same columns as a successful one.

Offline: no request is made to Yahoo.
"""
import itertools
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

from tests.context import yfinance as yf
from yfinance import utils
from yfinance.scrapers.history import PriceHistory


def _expected_columns(auto_adjust, back_adjust, actions, repair):
    # Columns history() returns for a normal stock with these arguments
    cols = ['Open', 'High', 'Low', 'Close']
    if not (auto_adjust or back_adjust):
        cols.append('Adj Close')
    cols.append('Volume')
    if actions:
        cols += ['Dividends', 'Stock Splits']
    if repair:
        cols.append('Repaired?')
    return cols


class TestEmptyDf(unittest.TestCase):
    def test_default_unchanged(self):
        df = utils.empty_df()
        self.assertEqual(list(df.columns), ['Open', 'High', 'Low', 'Close', 'Adj Close', 'Volume'])
        self.assertEqual(df.index.name, 'Date')
        self.assertTrue(df.empty)

    def test_columns_follow_arguments(self):
        for aa, ba, ac, rp in itertools.product([True, False], repeat=4):
            with self.subTest(auto_adjust=aa, back_adjust=ba, actions=ac, repair=rp):
                df = utils.empty_df(auto_adjust=aa, back_adjust=ba, actions=ac, repair=rp)
                self.assertEqual(list(df.columns), _expected_columns(aa, ba, ac, rp))

    def test_intraday_index_name(self):
        self.assertEqual(utils.empty_df(intraday=True).index.name, 'Datetime')

    def test_index(self):
        idx = pd.DatetimeIndex(['2024-01-02', '2024-01-03'])
        df = utils.empty_df(index=idx, auto_adjust=True)
        self.assertEqual(len(df), 2)
        self.assertTrue(df.isna().all().all())


class TestFailedHistoryColumns(unittest.TestCase):
    def _failed_history(self, **kwargs):
        # No timezone means Yahoo does not know the ticker, so history() gives up
        ph = PriceHistory(MagicMock(), 'NOTATICKERX', tz=None)
        return ph.history(start='2024-01-01', end='2024-02-01', **kwargs)

    def test_columns_match_arguments(self):
        for aa, ba, ac in itertools.product([True, False], repeat=3):
            with self.subTest(auto_adjust=aa, back_adjust=ba, actions=ac):
                df = self._failed_history(auto_adjust=aa, back_adjust=ba, actions=ac)
                self.assertTrue(df.empty)
                self.assertEqual(list(df.columns), _expected_columns(aa, ba, ac, False))
                self.assertEqual(df.index.name, 'Date')

    def test_repair(self):
        with patch('yfinance.utils.require_repair_dependencies'):
            df = self._failed_history(repair=True)
        self.assertEqual(list(df.columns), _expected_columns(True, False, True, True))

    def test_intraday(self):
        df = self._failed_history(interval='1h')
        self.assertEqual(df.index.name, 'Datetime')


class TestDownloadFailedTicker(unittest.TestCase):
    def _download(self, **kwargs):
        idx = pd.DatetimeIndex(['2024-01-02', '2024-01-03'], tz='America/New_York')

        def fake_history(self_, **kw):
            if self_.ticker == 'BAD':
                raise ValueError('no data')
            cols = _expected_columns(kw['auto_adjust'], kw['back_adjust'], kw['actions'], kw['repair'])
            return pd.DataFrame({c: [1.0, 2.0] for c in cols}, index=idx)

        with patch('yfinance.multi.Ticker.history', new=fake_history), \
             patch('yfinance.multi.YfData'):
            return yf.download(['GOOD', 'BAD'], start='2024-01-01', threads=False, progress=False, **kwargs)

    def test_failed_ticker_has_same_columns(self):
        for kwargs in [{}, {'auto_adjust': False}, {'actions': True}, {'actions': True, 'auto_adjust': False}]:
            with self.subTest(**kwargs):
                df = self._download(**kwargs)
                good = df.xs('GOOD', axis=1, level='Ticker').columns.tolist()
                bad = df.xs('BAD', axis=1, level='Ticker').columns.tolist()
                self.assertEqual(good, bad)
                self.assertTrue(df.xs('BAD', axis=1, level='Ticker').isna().all().all())

    def test_no_adj_close_when_adjusted(self):
        df = self._download()
        self.assertNotIn('Adj Close', df.columns.get_level_values('Price'))


class TestResampleColumnOrder(unittest.TestCase):
    def test_order_kept(self):
        idx = pd.date_range('2024-01-01', periods=10, freq='B', tz='America/New_York')
        cols = ['Open', 'High', 'Low', 'Close', 'Adj Close', 'Volume', 'Dividends', 'Stock Splits',
                'Capital Gains', 'Repaired?']
        df = pd.DataFrame({c: np.arange(10, dtype=float) for c in cols}, index=idx)
        df['Repaired?'] = False
        ph = PriceHistory(MagicMock(), 'X', tz='America/New_York')
        for target in ['1wk', '1mo']:
            with self.subTest(interval=target):
                res = ph._resample(df.copy(), '1d', target)
                self.assertEqual(list(res.columns), cols)


if __name__ == '__main__':
    unittest.main()
