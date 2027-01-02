from tests.context import yfinance as yf
from tests.context import session_gbl
from yfinance.scrapers.history import PriceHistory

import unittest
from unittest import mock
import pytest
import socket

import datetime as _dt
import pytz as _tz
import numpy as _np
import pandas as _pd


class TestPriceHistory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.session = session_gbl

    @classmethod
    def tearDownClass(cls):
        if cls.session is not None:
            cls.session.close()

    @pytest.mark.network
    def test_daily_index(self):
        tkrs = ["BHP.AX", "IMP.JO", "BP.L", "PNL.L", "INTC"]
        intervals = ["1d", "1wk", "1mo"]
        for tkr in tkrs:
            dat = yf.Ticker(tkr, session=self.session)

            for interval in intervals:
                df = dat.history(period="5y", interval=interval)

                f = df.index.time == _dt.time(0)
                self.assertTrue(f.all())

    @pytest.mark.network
    def test_regular_interval_freq(self):
        # Regular-interval data should expose a meaningful frequency so that
        # downstream libraries (e.g. sktime) can rely on it (issue #1083).
        tkrs = ["BHP.AX", "IMP.JO", "BP.L", "PNL.L", "INTC"]
        expected_freq = {
            "1m": _pd.offsets.Minute(1),
            "5m": _pd.offsets.Minute(5),
            "15m": _pd.offsets.Minute(15),
            "30m": _pd.offsets.Minute(30),
            "60m": _pd.offsets.Minute(60),
            "1h": _pd.offsets.Hour(1),
            "1d": _pd.offsets.BDay(),
            "1wk": _pd.offsets.Week(weekday=0),
            "1mo": _pd.offsets.MonthBegin(),
            "3mo": _pd.offsets.QuarterBegin(),
        }
        for interval, freq in expected_freq.items():
            with self.subTest(interval=interval):
                for tkr in tkrs:
                    dat = yf.Ticker(tkr, session=self.session)
                    df = dat.history(period="1y", interval=interval)
                    if df.empty:
                        continue
                    if interval == "3mo":
                        freq = _pd.offsets.QuarterBegin(startingMonth=df.index[0].month)
                    self.assertIsNotNone(
                        df.index.freq,
                        f"{interval} freq missing for {tkr}",
                    )
                    self.assertEqual(
                        df.index.freq,
                        freq,
                        f"{interval} freq wrong for {tkr}: {df.index.freq}",
                    )

    @pytest.mark.network
    def test_download_multi_large_interval(self):
        tkrs = ["BHP.AX", "IMP.JO", "BP.L", "PNL.L", "INTC"]
        intervals = ["1d", "1wk", "1mo"]
        for interval in intervals:
            with self.subTest(interval):
                df = yf.download(tkrs, period="5y", interval=interval)

                f = df.index.time == _dt.time(0)
                self.assertTrue(f.all())

                df_tkrs = df.columns.levels[1]
                self.assertEqual(sorted(tkrs), sorted(df_tkrs))

    @pytest.mark.network
    def test_download_multi_small_interval(self):
        use_tkrs = ["AAPL", "0Q3.DE", "ATVI"]
        df = yf.download(use_tkrs, period="1d", interval="5m", auto_adjust=True)
        # Compare tz keys not objects: pandas 3 returns zoneinfo, pandas <3 pytz
        self.assertEqual(str(df.index.tz), "America/New_York")

    @pytest.mark.network
    def test_download_with_invalid_ticker(self):
        #Checks if using an invalid symbol gives the same output as not using an invalid symbol in combination with a valid symbol (AAPL)
        #Checks to make sure that invalid symbol handling for the date column is the same as the base case (no invalid symbols)

        invalid_tkrs = ["AAPL", "ATVI"] #AAPL exists and ATVI does not exist
        valid_tkrs = ["AAPL", "INTC"] #AAPL and INTC both exist

        start_d = _dt.date.today() - _dt.timedelta(days=30)
        data_invalid_sym = yf.download(invalid_tkrs, start=start_d, auto_adjust=True)
        data_valid_sym = yf.download(valid_tkrs, start=start_d, auto_adjust=True)
        dt_compare = data_valid_sym.index[0]
        self.assertEqual(data_invalid_sym['Close']['AAPL'][dt_compare],data_valid_sym['Close']['AAPL'][dt_compare])

    @pytest.mark.network
    def test_duplicatingHourly(self):
        tkrs = ["IMP.JO", "BHG.JO", "SSW.JO", "BP.L", "INTC"]
        for tkr in tkrs:
            dat = yf.Ticker(tkr, session=self.session)
            tz = dat._get_ticker_tz(timeout=None)

            dt_utc = _pd.Timestamp.now('UTC')
            dt = dt_utc.astimezone(_tz.timezone(tz))
            start_d = dt.date() - _dt.timedelta(days=7)
            df = dat.history(start=start_d, interval="1h")

            dt0 = df.index[-2]
            dt1 = df.index[-1]
            try:
                self.assertNotEqual(dt0.hour, dt1.hour)
            except AssertionError:
                print("Ticker = ", tkr)
                raise

    @pytest.mark.network
    def test_duplicatingDaily(self):
        tkrs = ["IMP.JO", "BHG.JO", "SSW.JO", "BP.L", "INTC"]
        test_run = False
        for tkr in tkrs:
            dat = yf.Ticker(tkr, session=self.session)
            tz = dat._get_ticker_tz(timeout=None)

            dt_utc = _pd.Timestamp.now('UTC')
            dt = dt_utc.astimezone(_tz.timezone(tz))
            if dt.time() < _dt.time(17, 0):
                continue
            test_run = True

            df = dat.history(start=dt.date() - _dt.timedelta(days=7), interval="1d")

            dt0 = df.index[-2]
            dt1 = df.index[-1]
            try:
                self.assertNotEqual(dt0, dt1)
            except AssertionError:
                print("Ticker = ", tkr)
                raise

        if not test_run:
            self.skipTest("Skipping test_duplicatingDaily() because only expected to fail just after market close")

    @pytest.mark.network
    def test_duplicatingWeekly(self):
        tkrs = ['MSFT', 'IWO', 'VFINX', '^GSPC', 'BTC-USD']
        test_run = False
        for tkr in tkrs:
            dat = yf.Ticker(tkr, session=self.session)
            tz = dat._get_ticker_tz(timeout=None)

            dt = _tz.timezone(tz).localize(_dt.datetime.now())
            if dt.date().weekday() not in [1, 2, 3, 4]:
                continue
            test_run = True

            df = dat.history(start=dt.date() - _dt.timedelta(days=7), interval="1wk")
            dt0 = df.index[-2]
            dt1 = df.index[-1]
            try:
                self.assertNotEqual(dt0.week, dt1.week)
            except AssertionError:
                print("Ticker={}: Last two rows within same week:".format(tkr))
                print(df.iloc[df.shape[0] - 2:])
                raise

        if not test_run:
            self.skipTest("Skipping test_duplicatingWeekly() because not possible to fail Monday/weekend")

    @pytest.mark.network
    def test_pricesEventsMerge(self):
        # Test case: dividend occurs after last row in price data
        tkr = 'INTC'
        start_d = _dt.date(2022, 1, 1)
        end_d = _dt.date(2023, 1, 1)
        df = yf.Ticker(tkr, session=self.session).history(interval='1d', start=start_d, end=end_d)
        div = 1.0
        future_div_dt = df.index[-1] + _dt.timedelta(days=1)
        if future_div_dt.weekday() in [5, 6]:
            future_div_dt += _dt.timedelta(days=1) * (7 - future_div_dt.weekday())
        divs = _pd.DataFrame(data={"Dividends":[div]}, index=[future_div_dt])
        df2 = yf.utils.safe_merge_dfs(df.drop(['Dividends', 'Stock Splits'], axis=1), divs, '1d')
        self.assertIn(future_div_dt, df2.index)
        self.assertIn("Dividends", df2.columns)
        self.assertEqual(df2['Dividends'].iloc[-1], div)

    def test_pricesEventsMerge_bug(self):
        # Reproduce exception when merging intraday prices with future dividend
        interval = '30m'
        df_index = []
        d = 13
        for h in range(0, 16):
            for m in [0, 30]:
                df_index.append(_dt.datetime(2023, 9, d, h, m))
        df_index.append(_dt.datetime(2023, 9, d, 16))
        df = _pd.DataFrame(index=df_index)
        df.index = _pd.to_datetime(df.index)
        df['Close'] = 1.0

        div = 1.0
        future_div_dt = _dt.datetime(2023, 9, 14, 10)
        divs = _pd.DataFrame(data={"Dividends":[div]}, index=[future_div_dt])

        yf.utils.safe_merge_dfs(df, divs, interval)
        # No exception = test pass

        # Same with a future split: must not overwrite merged dividends
        splits = _pd.DataFrame(data={"Stock Splits":[2.0]}, index=[future_div_dt])
        df2 = yf.utils.safe_merge_dfs(df.assign(Dividends=0.5), splits, interval)
        self.assertTrue((df2['Dividends'] == 0.5).all())
        self.assertTrue((df2['Stock Splits'] == 0.0).all())

    def test_pricesEventsMerge_hourly(self):
        # '1h' must merge events exactly like '60m'. An event stamped before
        # the open belongs to that day's first bar, not the previous day's
        # last bar, and must not be dropped if before the first bar.
        tz = "America/New_York"
        df_index = [_pd.Timestamp(_dt.datetime(2024, 1, d, h, 30)).tz_localize(tz) for d in (2, 3) for h in range(9, 16)]
        df = _pd.DataFrame(data={"Close": 1.0}, index=_pd.DatetimeIndex(df_index))

        for div_dt, expected_dt in [(_dt.datetime(2024, 1, 3), _dt.datetime(2024, 1, 3, 9, 30)),
                                    (_dt.datetime(2024, 1, 2), _dt.datetime(2024, 1, 2, 9, 30))]:
            divs = _pd.DataFrame(data={"Dividends": [0.5]}, index=[_pd.Timestamp(div_dt).tz_localize(tz)])
            expected = [_pd.Timestamp(expected_dt).tz_localize(tz)]
            for interval in ["60m", "1h"]:
                df_merged = yf.utils.safe_merge_dfs(df.copy(), divs.copy(), interval)
                self.assertEqual(df_merged.index[df_merged["Dividends"].notna()].tolist(), expected, interval)

    @pytest.mark.network
    def test_intraday_30m_keepna_no_empty_bins(self):
        # 30m bars are resampled from 15m bars. Resampling must not add a row
        # for every 30 minutes without a 15m bar, e.g. all weekend.
        dat = yf.Ticker("MSFT", session=self.session)
        for prepost in [False, True]:
            df30 = dat.history(period="5d", interval="30m", prepost=prepost, keepna=True)
            df15 = dat.history(period="5d", interval="15m", prepost=prepost, keepna=True)
            self.assertFalse(df30.empty)
            self.assertTrue((df30.index.dayofweek < 5).all(), f"prepost={prepost}")
            self.assertTrue(set(df30.index).issubset(set(df15.index.floor("30min"))), f"prepost={prepost}")

    @pytest.mark.network
    def test_intraday_30m_aligned_to_session_open(self):
        # NSE opens at 09:15, so 30m bars must start at hh:15 and hh:45
        dat = yf.Ticker("RELIANCE.NS", session=self.session)
        df = dat.history(period="5d", interval="30m")
        self.assertEqual(set(df.index.minute), {15, 45})

    @pytest.mark.network
    def test_intraDayWithEvents(self):
        tkrs = ["BHP.AX", "IMP.JO", "BP.L", "PNL.L", "INTC"]
        test_run = False
        for tkr in tkrs:
            start_d = _dt.date.today() - _dt.timedelta(days=59)
            end_d = None
            df_daily = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="1d", actions=True)
            df_daily_divs = df_daily["Dividends"][df_daily["Dividends"] != 0]
            if df_daily_divs.shape[0] == 0:
                continue

            start_d = df_daily_divs.index[0].date()
            end_d = df_daily_divs.index[-1].date() + _dt.timedelta(days=1)
            df_intraday = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="15m", actions=True)
            self.assertTrue((df_intraday["Dividends"] != 0.0).any())

            df_intraday_divs = df_intraday["Dividends"][df_intraday["Dividends"] != 0]
            df_intraday_divs.index = df_intraday_divs.index.floor('D')
            self.assertTrue(df_daily_divs.index.equals(df_intraday_divs.index))

            test_run = True

        if not test_run:
            self.skipTest("Skipping test_intraDayWithEvents() because no tickers had a dividend in last 60 days")

    @pytest.mark.network
    def test_intraDayWithEvents_tase(self):
        # TASE dividend release pre-market, doesn't merge nicely with intra-day data so check still present

        tase_tkrs = ["ICL.TA", "ESLT.TA", "ONE.TA", "MGDL.TA"]
        test_run = False
        for tkr in tase_tkrs:
            start_d = _dt.date.today() - _dt.timedelta(days=59)
            end_d = None
            df_daily = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="1d", actions=True)
            df_daily_divs = df_daily["Dividends"][df_daily["Dividends"] != 0]
            if df_daily_divs.shape[0] == 0:
                continue

            start_d = df_daily_divs.index[0].date()
            end_d = df_daily_divs.index[-1].date() + _dt.timedelta(days=1)
            df_intraday = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="15m", actions=True)
            self.assertTrue((df_intraday["Dividends"] != 0.0).any())

            df_intraday_divs = df_intraday["Dividends"][df_intraday["Dividends"] != 0]
            df_intraday_divs.index = df_intraday_divs.index.floor('D')
            self.assertTrue(df_daily_divs.index.equals(df_intraday_divs.index))

            test_run = True

        if not test_run:
            self.skipTest("Skipping test_intraDayWithEvents_tase() because no tickers had a dividend in last 60 days")

    @pytest.mark.network
    def test_dailyWithEvents(self):
        start_d = _dt.date(2022, 1, 1)
        end_d = _dt.date(2023, 1, 1)

        tkr_div_dates = {'BHP.AX': [_dt.date(2022, 9, 1), _dt.date(2022, 2, 24)],
                         'IMP.JO': [_dt.date(2022, 9, 21), _dt.date(2022, 3, 16)],
                         'BP.L': [_dt.date(2022, 11, 10), _dt.date(2022, 8, 11), _dt.date(2022, 5, 12),
                                  _dt.date(2022, 2, 17)],
                         'INTC': [_dt.date(2022, 11, 4), _dt.date(2022, 8, 4), _dt.date(2022, 5, 5),
                                  _dt.date(2022, 2, 4)]}

        for tkr, dates in tkr_div_dates.items():
            df = yf.Ticker(tkr, session=self.session).history(interval='1d', start=start_d, end=end_d)
            df_divs = df[df['Dividends'] != 0].sort_index(ascending=False)
            try:
                self.assertTrue((df_divs.index.date == dates).all())
            except AssertionError:
                print(f'- ticker = {tkr}')
                print('- response:')
                print(df_divs.index.date)
                print('- answer:')
                print(dates)
                raise

    @pytest.mark.network
    def test_dailyWithEvents_bugs(self):
        # Reproduce issue #521
        tkr1 = "QQQ"
        tkr2 = "GDX"
        start_d = "2014-12-29"
        end_d = "2020-11-29"
        df1 = yf.Ticker(tkr1).history(start=start_d, end=end_d, interval="1d", actions=True)
        df2 = yf.Ticker(tkr2).history(start=start_d, end=end_d, interval="1d", actions=True)
        self.assertTrue(((df1["Dividends"] > 0) | (df1["Stock Splits"] > 0)).any())
        self.assertTrue(((df2["Dividends"] > 0) | (df2["Stock Splits"] > 0)).any())
        try:
            self.assertTrue(df1.index.equals(df2.index))
        except AssertionError:
            missing_from_df1 = df2.index.difference(df1.index)
            missing_from_df2 = df1.index.difference(df2.index)
            print("{} missing these dates: {}".format(tkr1, missing_from_df1))
            print("{} missing these dates: {}".format(tkr2, missing_from_df2))
            raise

        # Test that index same with and without events:
        tkrs = [tkr1, tkr2]
        for tkr in tkrs:
            df1 = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="1d", actions=True)
            df2 = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="1d", actions=False)
            self.assertTrue(((df1["Dividends"] > 0) | (df1["Stock Splits"] > 0)).any())
            try:
                self.assertTrue(df1.index.equals(df2.index))
            except AssertionError:
                missing_from_df1 = df2.index.difference(df1.index)
                missing_from_df2 = df1.index.difference(df2.index)
                print("{}-with-events missing these dates: {}".format(tkr, missing_from_df1))
                print("{}-without-events missing these dates: {}".format(tkr, missing_from_df2))
                raise

        # Reproduce issue #1634 - 1d dividend out-of-range, should be prepended to prices
        div_dt = _pd.Timestamp(2022, 7, 21).tz_localize("America/New_York")
        df_dividends = _pd.DataFrame(data={"Dividends":[1.0]}, index=[div_dt])
        df_prices = _pd.DataFrame(data={c:[1.0] for c in yf.const._PRICE_COLNAMES_}|{'Volume':0}, index=[div_dt+_dt.timedelta(days=1)])
        df_merged = yf.utils.safe_merge_dfs(df_prices, df_dividends, '1d')
        self.assertEqual(df_merged.shape[0], 2)
        self.assertTrue(df_merged[df_prices.columns].iloc[1:].equals(df_prices))
        self.assertEqual(df_merged.index[0], div_dt)

    @pytest.mark.network
    def test_weeklyWithEvents(self):
        # Reproduce issue #521
        tkr1 = "QQQ"
        tkr2 = "GDX"
        start_d = "2014-12-29"
        end_d = "2020-11-29"
        df1 = yf.Ticker(tkr1).history(start=start_d, end=end_d, interval="1wk", actions=True)
        df2 = yf.Ticker(tkr2).history(start=start_d, end=end_d, interval="1wk", actions=True)
        self.assertTrue(((df1["Dividends"] > 0) | (df1["Stock Splits"] > 0)).any())
        self.assertTrue(((df2["Dividends"] > 0) | (df2["Stock Splits"] > 0)).any())
        try:
            self.assertTrue(df1.index.equals(df2.index))
        except AssertionError:
            missing_from_df1 = df2.index.difference(df1.index)
            missing_from_df2 = df1.index.difference(df2.index)
            print("{} missing these dates: {}".format(tkr1, missing_from_df1))
            print("{} missing these dates: {}".format(tkr2, missing_from_df2))
            raise

        # Test that index same with and without events:
        tkrs = [tkr1, tkr2]
        for tkr in tkrs:
            df1 = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="1wk", actions=True)
            df2 = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="1wk", actions=False)
            self.assertTrue(((df1["Dividends"] > 0) | (df1["Stock Splits"] > 0)).any())
            try:
                self.assertTrue(df1.index.equals(df2.index))
            except AssertionError:
                missing_from_df1 = df2.index.difference(df1.index)
                missing_from_df2 = df1.index.difference(df2.index)
                print("{}-with-events missing these dates: {}".format(tkr, missing_from_df1))
                print("{}-without-events missing these dates: {}".format(tkr, missing_from_df2))
                raise

    @pytest.mark.network
    def test_monthlyWithEvents(self):
        tkr1 = "QQQ"
        tkr2 = "GDX"
        start_d = "2014-12-29"
        end_d = "2020-11-29"
        df1 = yf.Ticker(tkr1).history(start=start_d, end=end_d, interval="1mo", actions=True)
        df2 = yf.Ticker(tkr2).history(start=start_d, end=end_d, interval="1mo", actions=True)
        self.assertTrue(((df1["Dividends"] > 0) | (df1["Stock Splits"] > 0)).any())
        self.assertTrue(((df2["Dividends"] > 0) | (df2["Stock Splits"] > 0)).any())
        try:
            self.assertTrue(df1.index.equals(df2.index))
        except AssertionError:
            missing_from_df1 = df2.index.difference(df1.index)
            missing_from_df2 = df1.index.difference(df2.index)
            print("{} missing these dates: {}".format(tkr1, missing_from_df1))
            print("{} missing these dates: {}".format(tkr2, missing_from_df2))
            raise

        # Test that index same with and without events:
        tkrs = [tkr1, tkr2]
        for tkr in tkrs:
            df1 = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="1mo", actions=True)
            df2 = yf.Ticker(tkr, session=self.session).history(start=start_d, end=end_d, interval="1mo", actions=False)
            self.assertTrue(((df1["Dividends"] > 0) | (df1["Stock Splits"] > 0)).any())
            try:
                self.assertTrue(df1.index.equals(df2.index))
            except AssertionError:
                missing_from_df1 = df2.index.difference(df1.index)
                missing_from_df2 = df1.index.difference(df2.index)
                print("{}-with-events missing these dates: {}".format(tkr, missing_from_df1))
                print("{}-without-events missing these dates: {}".format(tkr, missing_from_df2))
                raise

    @pytest.mark.network
    def test_monthlyWithEvents2(self):
        # Simply check no exception from internal merge
        dfm = yf.Ticker("ABBV").history(period="max", interval="1mo")
        dfd = yf.Ticker("ABBV").history(period="max", interval="1d")
        dfd = dfd[dfd.index > dfm.index[0]]
        dfm_divs = dfm[dfm['Dividends'] != 0]
        dfd_divs = dfd[dfd['Dividends'] != 0]
        self.assertEqual(dfm_divs.shape[0], dfd_divs.shape[0])

    @unittest.expectedFailure
    @pytest.mark.network
    def test_tz_dst_ambiguous(self):
        # Reproduce issue #1100 — DST ambiguity on ESLT.TA is not yet resolved
        try:
            yf.Ticker("ESLT.TA", session=self.session).history(start="2002-10-06", end="2002-10-09", interval="1d")
        except _tz.exceptions.AmbiguousTimeError:
            raise Exception("Ambiguous DST issue not resolved")

    @pytest.mark.network
    def test_dst_fix(self):
        # Daily intervals should start at time 00:00. But for some combinations of date and timezone,
        # Yahoo has time off by few hours (e.g. Brazil 23:00 around Jan-2022). Suspect DST problem.
        # The clue is (a) minutes=0 and (b) hour near 0.
        # Obviously Yahoo meant 00:00, so ensure this doesn't affect date conversion.

        # The correction is successful if no days are weekend, and weekly data begins Monday

        tkr = "AGRO3.SA"
        dat = yf.Ticker(tkr, session=self.session)
        start = "2021-01-11"
        end = "2022-11-05"

        interval = "1d"
        df = dat.history(start=start, end=end, interval=interval)
        self.assertTrue(((df.index.weekday >= 0) & (df.index.weekday <= 4)).all())

        interval = "1wk"
        df = dat.history(start=start, end=end, interval=interval)
        try:
            self.assertTrue((df.index.weekday == 0).all())
        except AssertionError:
            print("Weekly data not aligned to Monday")
            raise

    @pytest.mark.network
    def test_prune_post_intraday_us(self):
        # Half-day at USA Thanksgiving. Yahoo normally
        # returns an interval starting when regular trading closes,
        # even if prepost=False.

        # Setup
        tkr = "AMZN"
        special_day = _dt.date(2024, 11, 29)
        time_early_close = _dt.time(13)
        dat = yf.Ticker(tkr, session=self.session)

        # Run
        start_d = special_day - _dt.timedelta(days=7)
        end_d = special_day + _dt.timedelta(days=7)
        df = dat.history(start=start_d, end=end_d, interval="1h", prepost=False, keepna=True)
        tg_last_dt = df.loc[str(special_day)].index[-1]
        self.assertTrue(tg_last_dt.time() < time_early_close)

        # Test no other afternoons (or mornings) were pruned
        start_d = _dt.date(special_day.year, 1, 1)
        end_d = _dt.date(special_day.year+1, 1, 1)
        df = dat.history(start=start_d, end=end_d, interval="1h", prepost=False, keepna=True)
        if df.empty:
            self.skipTest("TEST NEEDS UPDATE: 'special_day' needs to be LATEST Thanksgiving date")
        last_dts = _pd.Series(df.index).groupby(df.index.date).last()
        dfd = dat.history(start=start_d, end=end_d, interval='1d', prepost=False, keepna=True)
        self.assertTrue(_np.equal(dfd.index.date, _pd.to_datetime(last_dts.index).date).all())

    @pytest.mark.network
    def test_prune_post_intraday_asx(self):
        # Setup
        tkr = "BHP.AX"
        dat = yf.Ticker(tkr, session=self.session)

        today = _dt.date.today()
        end_d = today - _dt.timedelta(days=30)
        start_d = end_d - _dt.timedelta(days=60)

        df = dat.history(start=start_d, end=end_d, interval="1h", prepost=False, keepna=True)
        if df.empty or not isinstance(df.index, _pd.DatetimeIndex):
            self.skipTest("No hourly data available for BHP.AX in the test window")
        last_dts = _pd.Series(df.index).groupby(df.index.date).last()
        dfd = dat.history(start=start_d, end=end_d, interval='1d', prepost=False, keepna=True)
        self.assertTrue(_np.equal(dfd.index.date, _pd.to_datetime(last_dts.index).date).all())

    @pytest.mark.network
    def test_weekly_2rows_fix(self):
        tkr = "AMZN"
        start = _dt.date.today() - _dt.timedelta(days=14)
        start -= _dt.timedelta(days=start.weekday())

        dat = yf.Ticker(tkr)
        df = dat.history(start=start, interval="1wk")
        self.assertTrue((df.index.weekday == 0).all())

    @pytest.mark.network
    def test_aggregate_capital_gains(self):
        # Setup
        tkr = "FXAIX"
        dat = yf.Ticker(tkr, session=self.session)
        start = "2017-12-31"
        end = "2019-12-31"
        interval = "3mo"

        dat.history(start=start, end=end, interval=interval)

    @pytest.mark.network
    def test_rounding_keeps_events(self):
        # rounding=True rounds prices, not split ratios or dividends
        dat = yf.Ticker("GE", session=self.session)
        df = dat.history(start="2021-07-28", end="2021-08-04", rounding=True)
        self.assertEqual(df.loc[df['Stock Splits'] != 0, 'Stock Splits'].tolist(), [0.125])

        dat = yf.Ticker("T", session=self.session)
        df = dat.history(start="2024-01-05", end="2024-01-12", rounding=True)
        self.assertEqual(df.loc[df['Dividends'] != 0, 'Dividends'].tolist(), [0.278])
        self.assertTrue((df['Close'] == df['Close'].round(2)).all())

    def test_transient_error_detection(self):
        """Test that _is_transient_error correctly identifies transient vs permanent errors"""
        from yfinance.data import _is_transient_error
        from yfinance.exceptions import YFPricesMissingError

        # Transient errors (should retry)
        self.assertTrue(_is_transient_error(socket.error("Network error")))
        self.assertTrue(_is_transient_error(TimeoutError("Timeout")))
        self.assertTrue(_is_transient_error(OSError("OS error")))

        # Permanent errors (should NOT retry)
        self.assertFalse(_is_transient_error(ValueError("Invalid")))
        self.assertFalse(_is_transient_error(YFPricesMissingError('INVALID', '')))
        self.assertFalse(_is_transient_error(KeyError("key")))

    @pytest.mark.network
    def test_invalid_ticker_raises_prices_missing_not_type_error(self):
        # Regression for #2670: when Yahoo returns {"chart": null},
        # history() must raise YFPricesMissingError not TypeError.
        from yfinance.exceptions import YFPricesMissingError
        yf.config.debug.hide_exceptions = False
        dat = yf.Ticker("TICKER_DOES_NOT_EXIST_XYZ", session=self.session)
        with self.assertRaises(YFPricesMissingError):
            dat.history(period="1mo")

    @pytest.mark.network
    def test_30m_interval_error_mentions_requested_interval(self):
        # Regression for #1029: yfinance fetches 15m data from Yahoo to build
        # 30m bars, but the internal 15m interval leaked into error messages.
        from yfinance.exceptions import YFPricesMissingError
        yf.config.debug.hide_exceptions = False
        dat = yf.Ticker("SPY", session=self.session)
        start_d = _dt.date.today() - _dt.timedelta(days=120)
        end_d = start_d + _dt.timedelta(days=7)
        with self.assertRaises(YFPricesMissingError) as cm:
            dat.history(start=start_d, end=end_d, interval="30m")
        msg = str(cm.exception)
        self.assertIn("(30m ", msg)
        self.assertNotIn("(15m ", msg)

    def test_prices_missing_error_message_formats(self):
        # Offline check of YFPricesMissingError message formats. Without a
        # Yahoo reason, the message speculates about delisting and reports
        # the request context. With one, Yahoo's reason is the whole message.
        from yfinance.exceptions import YFPricesMissingError
        e = YFPricesMissingError("AAA", "(1d 2020-01-01 -> 2020-01-02)")
        self.assertEqual(str(e), "$AAA: possibly delisted; no price data found (1d 2020-01-01 -> 2020-01-02)")
        e = YFPricesMissingError("AAA", "(1d 2020-01-01 -> 2020-01-02)", yahoo_reason="No data found, symbol may be delisted")
        self.assertEqual(str(e), "$AAA: No data found, symbol may be delisted")

    @pytest.mark.network
    def test_range_error_surfaces_yahoo_reason(self):
        # A request Yahoo rejects with an explicit reason is not delisting
        # evidence, so the message must not speculate 'possibly delisted' or
        # bury Yahoo's reason under generic 'no price data found' text. The
        # #2900 resample note must still append so 30m failures do not read
        # as a 15m request.
        from yfinance.exceptions import YFPricesMissingError
        yf.config.debug.hide_exceptions = False
        dat = yf.Ticker("SPY", session=self.session)
        start_d = _dt.date.today() - _dt.timedelta(days=120)
        end_d = start_d + _dt.timedelta(days=7)
        with self.assertRaises(YFPricesMissingError) as cm:
            dat.history(start=start_d, end=end_d, interval="30m")
        msg = str(cm.exception)
        self.assertNotIn("possibly delisted", msg)
        self.assertNotIn("no price data found", msg)
        self.assertIn("data not available", msg)
        self.assertIn("(30m resampled from 15m)", msg)


class TestPriceHistoryOffline(unittest.TestCase):
    def test_intraday_no_trading_periods(self):
        # Yahoo omits 'tradingPeriods' for some tickers, e.g. mutual funds.
        # The pre/post filter must then be skipped, not raise KeyError.
        ts = _pd.date_range("2026-11-16 14:30", periods=7, freq="1h", tz="UTC")
        n = len(ts)
        chart = {"chart": {"result": [{
            "meta": {"currency": "USD", "symbol": "VFIAX",
                     "instrumentType": "MUTUALFUND",
                     "exchangeTimezoneName": "America/New_York",
                     "gmtoffset": -18000, "dataGranularity": "1h",
                     "range": "5d", "validRanges": ["1d", "5d", "1mo", "max"]},
            "timestamp": [int(t.timestamp()) for t in ts],
            "indicators": {"quote": [{"open": [500.0] * n, "high": [501.0] * n,
                                       "low": [499.0] * n, "close": [500.5] * n,
                                       "volume": [0] * n}]},
        }], "error": None}}
        response = mock.MagicMock(text="")
        response.json.return_value = chart
        data = mock.MagicMock()
        data.get.return_value = response
        data.cache_get.return_value = response

        ph = PriceHistory(data, "VFIAX", "America/New_York")
        df = ph.history(period="5d", interval="1h", prepost=False, raise_errors=True)
        self.assertEqual(len(df), n)

    def test_max_period_with_truncated_valid_ranges(self):
        # Regression for #2014: Yahoo sometimes returns a truncated
        # validRanges (e.g. ['1d', '5d']) for a ticker. history(period='max')
        # converts 'max' to explicit period1/period2, so the stale period
        # must not be validated against validRanges afterwards, or the
        # request fails with YFInvalidPeriodError despite good data.
        # Offline: the Yahoo chart response is faked, no network is used.
        import json as _json
        from yfinance.scrapers.history import PriceHistory

        base = int(_dt.datetime(2024, 1, 2, 14, 30, tzinfo=_dt.timezone.utc).timestamp())
        ts = [base + 86400 * i for i in range(5)]
        chart = {"chart": {"result": [{
            "meta": {
                "currency": "USD", "symbol": "TEST", "exchangeName": "NMS",
                "instrumentType": "EQUITY", "firstTradeDate": ts[0],
                "regularMarketTime": ts[-1], "gmtoffset": -18000,
                "timezone": "EST", "exchangeTimezoneName": "America/New_York",
                "regularMarketPrice": 100.0, "chartPreviousClose": 99.0,
                "dataGranularity": "1d", "range": "max",
                "validRanges": ["1d", "5d"],
            },
            "timestamp": ts,
            "indicators": {
                "quote": [{"open": [100.0] * 5, "high": [101.0] * 5,
                           "low": [99.0] * 5, "close": [100.5] * 5,
                           "volume": [1000] * 5}],
                "adjclose": [{"adjclose": [100.5] * 5}],
            },
        }], "error": None}}

        class _FakeResp:
            def __init__(self, payload):
                self.text = _json.dumps(payload)
                self._payload = payload

            def json(self):
                return self._payload

        class _FakeData:
            def get(self, url, params=None, timeout=None):
                return _FakeResp(chart)

            def cache_get(self, url, params=None, timeout=None):
                return _FakeResp(chart)

        ph = PriceHistory(_FakeData(), "TEST", "America/New_York")
        df = ph.history(period="max", interval="1d", raise_errors=True)
        self.assertEqual(len(df), 5)
        self.assertAlmostEqual(df["Close"].iloc[0], 100.5)

    def test_epoch_zero_start(self):
        # Timestamp 0 (1970-01-01 UTC) must not be treated as "not set"
        for ticker, tz, start in (("^GSPC", "America/New_York", 0), ("BTC-USD", "UTC", "1970-01-01")):
            data = mock.MagicMock()
            with mock.patch.dict(yf.config.debug.data, {"hide_exceptions": True}):
                PriceHistory(data, ticker, tz).history(start=start)
            self.assertEqual(data.get.call_args.kwargs["params"]["period1"], 0)

    def test_events_have_same_dates_as_prices(self):
        # Yahoo stamps events at market open, e.g. 09:00 in Paris, but daily
        # prices are indexed at midnight.
        ts = _pd.date_range("2024-01-02 09:00", periods=4, freq="1D", tz="Europe/Paris")
        epochs = [int(t.timestamp()) for t in ts]
        n = len(ts)
        chart = {"chart": {"result": [{
            "meta": {"currency": "EUR", "symbol": "TEST.PA", "instrumentType": "ETF",
                     "exchangeTimezoneName": "Europe/Paris", "validRanges": ["1d", "5d", "max"]},
            "timestamp": epochs,
            "events": {
                "dividends": {"a": {"amount": 1.5, "date": epochs[1]}},
                "splits": {"b": {"date": epochs[2], "numerator": 2, "denominator": 1}},
                "capitalGains": {"c": {"amount": 0.5, "date": epochs[3]}},
            },
            "indicators": {"quote": [{"open": [100.0] * n, "high": [101.0] * n,
                                      "low": [99.0] * n, "close": [100.5] * n,
                                      "volume": [1000] * n}],
                           "adjclose": [{"adjclose": [100.5] * n}]},
        }], "error": None}}
        response = mock.MagicMock(text="")
        response.json.return_value = chart
        data = mock.MagicMock()
        data.get.return_value = response
        data.cache_get.return_value = response

        ph = PriceHistory(data, "TEST.PA", "Europe/Paris")
        prices = ph.history(period="max")
        for name, events, i in (("dividends", ph.get_dividends(), 1),
                                ("splits", ph.get_splits(), 2),
                                ("capital gains", ph.get_capital_gains(), 3)):
            with self.subTest(name):
                self.assertEqual(list(events.index), [prices.index[i]])
                self.assertEqual(events.index.name, "Date")

    def test_cme_future_short_span_retries_and_trims(self):
        # Yahoo omits price bars for CME futures when the requested span is <= ~7.5 days.
        # Widening once and trimming returns data for the requested period/range.
        from yfinance.scrapers.history import PriceHistory

        ts = _pd.date_range("2026-12-20 00:00", periods=10, freq="1D", tz="America/New_York")
        epochs = [int(t.timestamp()) for t in ts]
        empty_chart = {"chart": {"result": [{
            "meta": {"currency": "USD", "symbol": "ES=F", "instrumentType": "FUTURE",
                     "exchangeTimezoneName": "America/New_York", "isCMEFuture": True,
                     "validRanges": ["1d", "5d", "1mo", "max"]},
            "indicators": {"quote": [{}]},
        }], "error": None}}
        full_chart = {"chart": {"result": [{
            "meta": {"currency": "USD", "symbol": "ES=F", "instrumentType": "FUTURE",
                     "exchangeTimezoneName": "America/New_York", "isCMEFuture": True,
                     "validRanges": ["1d", "5d", "1mo", "max"]},
            "timestamp": epochs,
            "indicators": {"quote": [{"open": [6000.0] * 10, "high": [6010.0] * 10,
                                      "low": [5990.0] * 10, "close": [6005.0] * 10,
                                      "volume": [100] * 10}]},
        }], "error": None}}

        calls = []

        def fake_get(url, params=None, timeout=None):
            calls.append(dict(params))
            resp = mock.MagicMock(text="")
            resp.json.return_value = empty_chart if len(calls) == 1 else full_chart
            return resp

        data = mock.MagicMock()
        data.get.side_effect = fake_get
        data.cache_get.side_effect = fake_get

        ph = PriceHistory(data, "ES=F", "America/New_York")
        with mock.patch.dict(yf.config.debug.data, {"hide_exceptions": False}):
            df = ph.history(period="5d", interval="1d")
            self.assertEqual(len(calls), 2)
            self.assertGreater(calls[1]["period2"] - calls[1]["period1"], 8 * 86400)
            self.assertEqual(list(df.index.date), [d.date() for d in ts[-5:]])

            calls.clear()
            df_window = ph.history(start="2026-12-23", end="2026-12-26", interval="1d")
        self.assertEqual(len(calls), 2)
        self.assertEqual([d.strftime("%Y-%m-%d") for d in df_window.index], ["2026-12-23", "2026-12-24", "2026-12-25"])

    def test_cme_future_1m_exact_8_day_range_preserves_start(self):
        from yfinance.scrapers.history import PriceHistory

        start_ts = _pd.Timestamp("2026-12-20 10:00", tz="America/New_York")
        end_ts = start_ts + _pd.Timedelta(days=8)
        bar_times = [start_ts, start_ts + _pd.Timedelta(minutes=1)]
        empty_chart = {"chart": {"result": [{
            "meta": {"currency": "USD", "symbol": "ES=F", "instrumentType": "FUTURE",
                     "exchangeTimezoneName": "America/New_York", "isCMEFuture": True,
                     "validRanges": ["1d", "5d", "1mo", "max"]},
            "indicators": {"quote": [{}]},
        }], "error": None}}
        full_chart = {"chart": {"result": [{
            "meta": {"currency": "USD", "symbol": "ES=F", "instrumentType": "FUTURE",
                     "exchangeTimezoneName": "America/New_York", "isCMEFuture": True,
                     "validRanges": ["1d", "5d", "1mo", "max"]},
            "timestamp": [int(t.timestamp()) for t in bar_times],
            "indicators": {"quote": [{"open": [6000.0, 6001.0], "high": [6002.0, 6003.0],
                                      "low": [5999.0, 6000.0], "close": [6001.0, 6002.0],
                                      "volume": [100, 120]}]},
        }], "error": None}}

        calls = []

        def fake_get(url, params=None, timeout=None):
            calls.append(dict(params))
            resp = mock.MagicMock(text="")
            resp.json.return_value = empty_chart if len(calls) == 1 else full_chart
            return resp

        data = mock.MagicMock()
        data.get.side_effect = fake_get
        data.cache_get.side_effect = fake_get

        ph = PriceHistory(data, "ES=F", "America/New_York")
        with mock.patch.dict(yf.config.debug.data, {"hide_exceptions": False}):
            df = ph.history(start=start_ts, end=end_ts, interval="1m")
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1]["period1"], int(start_ts.timestamp()))
        self.assertEqual(list(df.index), bar_times)

    def test_cme_future_empty_after_retry_drops_delisted_message(self):
        from yfinance.exceptions import YFPricesMissingError
        from yfinance.scrapers.history import PriceHistory

        empty_chart = {"chart": {"result": [{
            "meta": {"currency": "USD", "symbol": "ES=F", "instrumentType": "FUTURE",
                     "exchangeTimezoneName": "America/New_York", "isCMEFuture": True,
                     "validRanges": ["1d", "5d", "1mo", "max"]},
            "indicators": {"quote": [{}]},
        }], "error": None}}
        resp = mock.MagicMock(text="")
        resp.json.return_value = empty_chart
        data = mock.MagicMock()
        data.get.return_value = resp
        data.cache_get.return_value = resp

        ph = PriceHistory(data, "ES=F", "America/New_York")
        with mock.patch.dict(yf.config.debug.data, {"hide_exceptions": False}):
            with self.assertRaises(YFPricesMissingError) as cm:
                ph.history(period="5d", interval="1d")
        self.assertNotIn("possibly delisted", str(cm.exception))
        self.assertIn("CME", str(cm.exception))


if __name__ == '__main__':
    unittest.main()
