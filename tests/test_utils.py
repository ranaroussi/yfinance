"""
Tests for utils

To run all tests in suite from commandline:
   python -m unittest tests.utils

Specific test class:
   python -m unittest tests.utils.TestTicker

"""
from datetime import date, datetime
from types import SimpleNamespace
from unittest import TestSuite
from unittest.mock import patch

import warnings

import numpy as np
import pandas as pd

import unittest

import yfinance as yf
from yfinance.scrapers.history import PriceHistory
from yfinance.utils import (
    is_valid_period_format,
    _dts_in_same_interval,
    _parse_user_dt,
    _interval_to_timedelta,
    fix_Yahoo_returning_live_separate,
    require_repair_dependencies,
)


class TestPandas(unittest.TestCase):
    date_strings = ["2024-08-07 09:05:00+02:00", "2024-08-07 09:05:00-04:00"]

    @unittest.expectedFailure
    def test_mixed_timezones_to_datetime_fails(self):
        series = pd.Series(self.date_strings)
        series = series.map(pd.Timestamp)
        converted = pd.to_datetime(series)
        self.assertIsNotNone(converted[0].tz)

    def test_mixed_timezones_to_datetime(self):
        series = pd.Series(self.date_strings)
        series = series.map(pd.Timestamp)
        converted = pd.to_datetime(series, utc=True)
        self.assertIsNotNone(converted[0].tz)
        i = 0
        for dt in converted:
            dt: datetime
            ts: pd.Timestamp = series[i]
            self.assertEqual(dt.isoformat(), ts.tz_convert(tz="UTC").isoformat())
            i += 1


class TestUtils(unittest.TestCase):
    def test_is_valid_period_format_valid(self):
        self.assertTrue(is_valid_period_format("1d"))
        self.assertTrue(is_valid_period_format("5wk"))
        self.assertTrue(is_valid_period_format("12mo"))
        self.assertTrue(is_valid_period_format("2y"))

    def test_is_valid_period_format_invalid(self):
        self.assertFalse(is_valid_period_format("1m"))    # Incorrect suffix
        self.assertFalse(is_valid_period_format("2wks"))  # Incorrect suffix
        self.assertFalse(is_valid_period_format("10"))    # Missing suffix
        self.assertFalse(is_valid_period_format("abc"))   # Invalid string
        self.assertFalse(is_valid_period_format(""))      # Empty string

    def test_is_valid_period_format_edge_cases(self):
        self.assertFalse(is_valid_period_format(None))    # None input
        self.assertFalse(is_valid_period_format("0d"))    # Zero is invalid
        self.assertTrue(is_valid_period_format("999mo"))  # Large number valid


class TestDateIntervalCheck(unittest.TestCase):
    def test_same_day(self):
        dt1 = pd.Timestamp("2024-10-15 10:00:00")
        dt2 = pd.Timestamp("2024-10-15 14:30:00")
        self.assertTrue(_dts_in_same_interval(dt1, dt2, "1d"))
        
    def test_different_days(self):
        dt1 = pd.Timestamp("2024-10-15 10:00:00")
        dt2 = pd.Timestamp("2024-10-16 09:00:00")
        self.assertFalse(_dts_in_same_interval(dt1, dt2, "1d"))
    
    def test_same_week_mid_week(self):
        # Wednesday and Friday in same week
        dt1 = pd.Timestamp("2024-10-16")  # Wednesday
        dt2 = pd.Timestamp("2024-10-18")  # Friday
        self.assertTrue(_dts_in_same_interval(dt1, dt2, "1wk"))
    
    def test_different_weeks(self):
        dt1 = pd.Timestamp("2024-10-14")  # Monday week 42
        dt2 = pd.Timestamp("2024-10-21")  # Monday week 43
        self.assertFalse(_dts_in_same_interval(dt1, dt2, "1wk"))

    def test_holiday_delayed_week_start_does_not_include_next_monday(self):
        dt1 = pd.Timestamp("2024-01-02")  # Tuesday after New Year's Day
        dt2 = pd.Timestamp("2024-01-08")  # Monday in the next ISO week
        self.assertFalse(_dts_in_same_interval(dt1, dt2, "1wk"))

    def test_week_with_january_first_anchor(self):
        tz = "America/New_York"
        anchor = date(2026, 1, 1)  # Thursday
        start = pd.Timestamp("2026-12-10", tz=tz)
        last = pd.Timestamp("2026-12-16 23:59", tz=tz)
        next_start = pd.Timestamp("2026-12-17", tz=tz)
        self.assertFalse(_dts_in_same_interval(start, last, "1wk"))
        self.assertTrue(_dts_in_same_interval(start, last, "1wk", week_anchor=anchor))
        self.assertFalse(_dts_in_same_interval(last, start, "1wk", week_anchor=anchor))
        self.assertFalse(_dts_in_same_interval(start, next_start, "1wk", week_anchor=anchor))
        # A holiday-delayed first bar must not absorb the following Thursday.
        delayed = pd.Timestamp("2026-12-11", tz=tz)
        self.assertFalse(_dts_in_same_interval(delayed, next_start, "1wk", week_anchor=anchor))

    def test_offset_week_uses_calendar_days_across_dst(self):
        tz = "America/New_York"
        anchor = date(2025, 1, 1)  # Wednesday
        start = pd.Timestamp("2025-10-29", tz=tz)
        last = pd.Timestamp("2025-11-04 23:59", tz=tz)
        self.assertTrue(_dts_in_same_interval(start, last, "1wk", week_anchor=anchor))
    
    def test_week_year_boundary(self):
        # Week 52 of 2024 spans into 2025
        dt1 = pd.Timestamp("2024-12-30")  # Monday in week 1 (ISO calendar)
        dt2 = pd.Timestamp("2025-01-03")  # Friday in week 1 (ISO calendar)
        self.assertTrue(_dts_in_same_interval(dt1, dt2, "1wk"))
    
    def test_same_month(self):
        dt1 = pd.Timestamp("2024-10-01")
        dt2 = pd.Timestamp("2024-10-31")
        self.assertTrue(_dts_in_same_interval(dt1, dt2, "1mo"))
    
    def test_different_months(self):
        dt1 = pd.Timestamp("2024-10-31")
        dt2 = pd.Timestamp("2024-11-01")
        self.assertFalse(_dts_in_same_interval(dt1, dt2, "1mo"))
    
    def test_month_year_boundary(self):
        dt1 = pd.Timestamp("2024-12-15")
        dt2 = pd.Timestamp("2025-01-15")
        self.assertFalse(_dts_in_same_interval(dt1, dt2, "1mo"))

    def test_same_month_different_year(self):
        # Same calendar month but different years must not be treated
        # as the same monthly interval.
        dt1 = pd.Timestamp("2024-12-15")
        dt2 = pd.Timestamp("2025-12-15")
        self.assertFalse(_dts_in_same_interval(dt1, dt2, "1mo"))

        dt3 = pd.Timestamp("2020-06-01")
        dt4 = pd.Timestamp("2025-06-01")
        self.assertFalse(_dts_in_same_interval(dt3, dt4, "1mo"))

    def test_standard_quarters(self):
        q1_start = datetime(2023, 1, 1)
        self.assertTrue(_dts_in_same_interval(q1_start, datetime(2023, 1, 15), '3mo'))
        self.assertTrue(_dts_in_same_interval(q1_start, datetime(2023, 3, 31), '3mo'))
        self.assertFalse(_dts_in_same_interval(q1_start, datetime(2023, 4, 1), '3mo'))
        self.assertFalse(_dts_in_same_interval(q1_start, datetime(2022, 1, 15), '3mo'))  # Previous year
        self.assertFalse(_dts_in_same_interval(q1_start, datetime(2024, 1, 15), '3mo'))  # Next year
        
        q2_start = datetime(2023, 4, 1)
        self.assertTrue(_dts_in_same_interval(q2_start, datetime(2023, 5, 15), '3mo'))
        self.assertTrue(_dts_in_same_interval(q2_start, datetime(2023, 6, 30), '3mo'))
        self.assertFalse(_dts_in_same_interval(q2_start, datetime(2023, 7, 1), '3mo'))
    
    def test_nonstandard_quarters(self):
        q1_start = datetime(2023, 2, 1)
        # Same quarter
        self.assertTrue(_dts_in_same_interval(q1_start, datetime(2023, 3, 1), '3mo'))
        self.assertTrue(_dts_in_same_interval(q1_start, datetime(2023, 4, 25), '3mo'))
        # Different quarters
        self.assertFalse(_dts_in_same_interval(q1_start, datetime(2023, 1, 25), '3mo'))  # Before quarter start
        self.assertFalse(_dts_in_same_interval(q1_start, datetime(2023, 6, 1), '3mo'))  # Start of next quarter
        self.assertFalse(_dts_in_same_interval(q1_start, datetime(2023, 9, 1), '3mo'))  # Start of Q3
        
        q2_start = datetime(2023, 5, 1)
        self.assertTrue(_dts_in_same_interval(q2_start, datetime(2023, 6, 1), '3mo'))
        self.assertTrue(_dts_in_same_interval(q2_start, datetime(2023, 7, 25), '3mo'))
        self.assertFalse(_dts_in_same_interval(q2_start, datetime(2023, 8, 1), '3mo'))
    
    def test_cross_year_quarters(self):
        q4_start = datetime(2023, 11, 1)
        
        # Same quarter, different year
        self.assertTrue(_dts_in_same_interval(q4_start, datetime(2023, 11, 15), '3mo'))
        self.assertTrue(_dts_in_same_interval(q4_start, datetime(2024, 1, 15), '3mo'))
        self.assertTrue(_dts_in_same_interval(q4_start, datetime(2024, 1, 25), '3mo'))
        
        # Different quarters
        self.assertFalse(_dts_in_same_interval(q4_start, datetime(2024, 2, 1), '3mo'))  # Start of next quarter
        self.assertFalse(_dts_in_same_interval(q4_start, datetime(2023, 10, 14), '3mo'))  # Before quarter start
    
    def test_hourly_interval(self):
        dt1 = pd.Timestamp("2024-10-15 14:00:00")
        dt2 = pd.Timestamp("2024-10-15 14:59:59")
        self.assertTrue(_dts_in_same_interval(dt1, dt2, "1h"))
        
        dt3 = pd.Timestamp("2024-10-15 15:00:00")
        self.assertFalse(_dts_in_same_interval(dt1, dt3, "1h"))
    
    def test_custom_intervals(self):
        # Test 4 hour interval
        dt1 = pd.Timestamp("2024-10-15 10:00:00")
        dt2 = pd.Timestamp("2024-10-15 13:59:59")
        self.assertTrue(_dts_in_same_interval(dt1, dt2, "4h"))
        
        dt3 = pd.Timestamp("2024-10-15 14:00:00")
        self.assertFalse(_dts_in_same_interval(dt1, dt3, "4h"))
        
    def test_minute_intervals(self):
        dt1 = pd.Timestamp("2024-10-15 10:30:00")
        dt2 = pd.Timestamp("2024-10-15 10:30:45")
        self.assertTrue(_dts_in_same_interval(dt1, dt2, "1min"))
        
        dt3 = pd.Timestamp("2024-10-15 10:31:00")
        self.assertFalse(_dts_in_same_interval(dt1, dt3, "1min"))

    def test_no_generic_timedelta_deprecation_warning(self):
        # Regression for #2882: sub-day intervals must not trigger numpy's
        # "'generic' unit for NumPy timedelta is deprecated" DeprecationWarning.
        intervals = ["1m", "2m", "5m", "15m", "30m", "60m", "90m", "1h"]
        for interval in intervals:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                _interval_to_timedelta(interval)
            generic = [w for w in caught
                       if issubclass(w.category, DeprecationWarning)
                       and "generic" in str(w.message)]
            self.assertEqual(generic, [], f"generic-unit warning for {interval!r}")

    def test_interval_to_timedelta_values(self):
        # Lock the sub-day interval parsing behaviour.
        self.assertEqual(_interval_to_timedelta("1m"), pd.Timedelta(minutes=1))
        self.assertEqual(_interval_to_timedelta("30m"), pd.Timedelta(minutes=30))
        self.assertEqual(_interval_to_timedelta("90m"), pd.Timedelta(minutes=90))
        self.assertEqual(_interval_to_timedelta("1h"), pd.Timedelta(hours=1))
        self.assertEqual(_interval_to_timedelta("4h"), pd.Timedelta(hours=4))

    def test_parse_user_dt(self):
        exchange_tz = "US/Eastern"
        dtstr = "2024-01-04"
        epoch = 1704344400  # output of `pd.Timestamp("2024-01-04", tz="US/Eastern").timestamp()`
        expected = pd.Timestamp(dtstr, tz=exchange_tz)

        self.assertEqual(_parse_user_dt(epoch, exchange_tz), expected)
        self.assertEqual(_parse_user_dt(dtstr, exchange_tz), expected)
        self.assertEqual(_parse_user_dt(datetime(year=2024, month=1, day=4).date(), exchange_tz), expected)
        self.assertEqual(_parse_user_dt(datetime(year=2024, month=1, day=4), exchange_tz), expected)
        self.assertEqual(_parse_user_dt(np.int64(epoch), exchange_tz), expected)
        self.assertEqual(_parse_user_dt(np.datetime64(dtstr), exchange_tz), expected)
        with self.assertRaises(ValueError):
            self.assertEqual(_parse_user_dt(float(epoch), exchange_tz), expected)

    def test_parse_user_dt_rejects_bool_and_nat(self):
        exchange_tz = "US/Eastern"
        invalid_values = [
            True,
            False,
            np.bool_(True),
            np.bool_(False),
            pd.NaT,
            pd.Timestamp("NaT"),
            np.datetime64("NaT"),
            np.datetime64("NaT", "ns"),
            np.datetime64("NaT", "D"),
            pd.NA,
            None,
            float("nan"),
        ]
        for val in invalid_values:
            with self.subTest(val=val, val_type=type(val).__name__):
                with self.assertRaises(ValueError):
                    _parse_user_dt(val, exchange_tz)

        # Non-scalar values should also raise a clean ValueError (not array truth-value ambiguity).
        with self.assertRaisesRegex(ValueError, "Unable to parse input dt"):
            _parse_user_dt(["2024-01-04", "2024-01-05"], exchange_tz)

        # Ensure integer 0/1 still parse as Unix timestamps (not confused with bools).
        self.assertEqual(_parse_user_dt(0, exchange_tz), pd.Timestamp(0, unit="s", tz=exchange_tz))
        self.assertEqual(_parse_user_dt(1, exchange_tz), pd.Timestamp(1, unit="s", tz=exchange_tz))

    def test_parse_user_dt_midnight_in_dst_gap(self):
        # Brazil's clocks jumped 00:00 -> 01:00 on 2018-11-04, so midnight did not exist.
        self.assertEqual(_parse_user_dt("2018-11-04", "America/Sao_Paulo"),
                         pd.Timestamp("2018-11-04 01:00", tz="America/Sao_Paulo"))


class TestMultiDayInterval(unittest.TestCase):
    def test_multiday_interval_does_not_raise(self):
        # _interval_to_timedelta returns a relativedelta for day intervals,
        # which cannot be compared against the Timedelta (dt2 - dt1), so a
        # multi-day interval used to raise TypeError here.
        dt1 = pd.Timestamp("2024-01-01")
        dt2 = pd.Timestamp("2024-01-08")
        self.assertTrue(_dts_in_same_interval(dt1, dt2, "10d"))
        self.assertFalse(_dts_in_same_interval(dt1, dt2, "5d"))

    def test_multiday_interval_does_not_warn(self):
        # Building the comparison Timedelta must not trigger numpy's
        # "generic unit" DeprecationWarning on pandas 2.x + numpy>=2.5.
        dt1 = pd.Timestamp("2024-01-01")
        dt2 = pd.Timestamp("2024-01-04")
        for interval in ("3d", "5d", "10d"):
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                _dts_in_same_interval(dt1, dt2, interval)
            generic = [w for w in caught
                       if issubclass(w.category, DeprecationWarning)
                       and "generic" in str(w.message)]
            self.assertEqual(generic, [], f"generic-unit warning for {interval!r}")


class TestFixYahooReturningLiveSeparate(unittest.TestCase):
    def test_repair_unit_mixup_uses_currency_divide(self):
        # Yahoo can return the live row in the sub-unit (100x, or 1000x for
        # Kuwaiti fils). The older row must be rescaled by the same factor
        # that detected the mixup, else the merged bar is still off.
        tz = "Asia/Kuwait"
        idx = pd.DatetimeIndex([pd.Timestamp("2024-06-03", tz=tz),
                                pd.Timestamp("2024-06-05 10:15", tz=tz)])
        for currency, m in [("GBp", 100), ("KWF", 1000)]:
            for f in (m, 1.0/m):
                with self.subTest(currency=currency, live_row_factor=f):
                    df = pd.DataFrame({
                        "Open": [1.0, f*1.0], "High": [1.01, f*1.01],
                        "Low": [0.99, f*0.99], "Close": [1.0, f*1.0],
                        "Adj Close": [1.0, f*1.0], "Volume": [100, 50],
                        "Dividends": [0.0, 0.0], "Stock Splits": [0.0, 0.0]}, index=idx)
                    df, _ = fix_Yahoo_returning_live_separate(df, "1wk", tz, prepost=False, repair=True, currency=currency)
                    self.assertEqual(len(df), 1)
                    row = df.iloc[0]
                    self.assertAlmostEqual(row["Open"], f*1.0)
                    self.assertAlmostEqual(row["High"], f*1.01)
                    self.assertAlmostEqual(row["Low"], f*0.99)
                    self.assertAlmostEqual(row["Close"], f*1.0)

    def test_merge_keeps_capital_gains(self):
        tz = "America/New_York"
        idx = pd.DatetimeIndex([pd.Timestamp("2024-06-03", tz=tz),
                                pd.Timestamp("2024-06-05 10:15", tz=tz)])
        df = pd.DataFrame({
            "Open": [1.0, 1.0], "High": [1.0, 1.0], "Low": [1.0, 1.0], "Close": [1.0, 1.0],
            "Volume": [100, 50], "Dividends": [0.0, 0.0], "Stock Splits": [0.0, 0.0],
            "Capital Gains": [0.0, 0.5]}, index=idx)
        df, _ = fix_Yahoo_returning_live_separate(df, "1wk", tz, prepost=False)
        self.assertEqual(df["Capital Gains"].iloc[0], 0.5)


def _find_spec_without(*missing):
    # Stand-in for importlib.util.find_spec that reports only `missing` as
    # not installed, so these tests don't depend on what is installed.
    return lambda name, *args, **kwargs: None if name in missing else SimpleNamespace(name=name)


class TestRepairDependencies(unittest.TestCase):
    def test_no_error_when_installed(self):
        with patch("importlib.util.find_spec", _find_spec_without()):
            require_repair_dependencies()

    def test_error_names_packages_and_install_command(self):
        with patch("importlib.util.find_spec", _find_spec_without("scipy", "sklearn")):
            with self.assertRaises(ImportError) as cm:
                require_repair_dependencies()
        msg = str(cm.exception)
        self.assertIn("scipy and scikit-learn", msg)
        self.assertIn("pip install 'yfinance[repair]'", msg)

    def test_error_names_only_the_missing_package(self):
        with patch("importlib.util.find_spec", _find_spec_without("sklearn")):
            with self.assertRaises(ImportError) as cm:
                require_repair_dependencies()
        msg = str(cm.exception)
        self.assertIn("scikit-learn", msg)
        self.assertNotIn("scipy", msg)

    def test_history_raises_before_fetching(self):
        # data=None: any attempt to fetch would raise AttributeError instead
        hist = PriceHistory(None, "MSFT", "America/New_York", session=object())
        with patch("importlib.util.find_spec", _find_spec_without("scipy", "sklearn")):
            with self.assertRaises(ImportError):
                hist.history(period="5d", repair=True)

    def test_download_raises_instead_of_returning_empty(self):
        with patch("importlib.util.find_spec", _find_spec_without("scipy", "sklearn")), \
                patch("yfinance.multi._download_impl") as mock_impl:
            with self.assertRaises(ImportError):
                yf.download("MSFT", period="5d", repair=True, progress=False)
        mock_impl.assert_not_called()

    def test_no_check_without_repair(self):
        with patch("importlib.util.find_spec", _find_spec_without("scipy", "sklearn")), \
                patch("yfinance.multi._download_impl", return_value="sentinel") as mock_impl:
            self.assertEqual(yf.download("MSFT", period="5d", progress=False), "sentinel")
        mock_impl.assert_called_once()


if __name__ == "__main__":
    unittest.main()


def suite():
    ts: TestSuite = unittest.TestSuite()
    ts.addTest(TestPandas("Test pandas"))
    ts.addTest(TestUtils("Test utils"))
    return ts


if __name__ == '__main__':
    unittest.main()
