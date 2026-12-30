"""Offline checks for calendar requests and their local cache."""

import unittest
from unittest.mock import Mock, patch

import pandas as pd

from yfinance.calendars import Calendars


def _response(symbol, payable_on="2026-09-21"):
    return Mock(json=Mock(return_value={"finance": {"result": [{"documents": [{
        "columns": [{"label": "Symbol", "type": "STRING"},
                    {"label": "Payable On", "type": "DATE"}],
        "rows": [[symbol, payable_on]],
    }]}]}}))


def _earnings_response():
    return Mock(json=Mock(return_value={"finance": {"result": [{"documents": [{
        "columns": [{"label": "Symbol", "type": "STRING"},
                    {"label": "Event Start Date", "type": "DATE"},
                    {"label": "EPS Estimate", "type": "NUMBER"},
                    {"label": "Reported EPS", "type": "NUMBER"},
                    {"label": "Surprise (%)", "type": "NUMBER"}],
        "rows": [["ACME", "2026-09-21T13:00:00Z", 1.0, 1.0, 0.0]],
    }]}]}}))


class TestCalendarCache(unittest.TestCase):
    def setUp(self):
        self.calendars = Calendars(start="2026-09-20", end="2026-09-27")

    def _calendar_frames(self, getter, make_response, **kwargs):
        # Yahoo can return column definitions but no rows for a date range.
        empty_response = make_response()
        empty_response.json()["finance"]["result"][0]["documents"][0]["rows"] = []
        with patch.object(self.calendars._data, "post", side_effect=[make_response(), empty_response]):
            populated = getter(force=True, **kwargs)
            empty = getter(force=True, **kwargs)
        self.assertTrue(empty.empty)
        pd.testing.assert_index_equal(empty.columns, populated.columns)
        # pandas may infer a string index only when symbols are present.
        pd.testing.assert_index_equal(empty.index, populated.index[:0], exact=False)
        return populated, empty

    def test_empty_earnings_calendar_supports_utc_filter(self):
        populated, empty = self._calendar_frames(
            self.calendars.get_earnings_calendar, _earnings_response, filter_most_active=False
        )
        cutoff = pd.Timestamp("2026-09-21", tz="UTC")
        for frame in (populated, empty):
            dates = frame["Event Start Date"]
            self.assertEqual(len(frame[dates >= cutoff]), len(frame))
            self.assertEqual(str(dates.dt.tz), "UTC")
            for column in ("EPS Estimate", "Reported EPS", "Surprise(%)"):
                self.assertEqual(frame[column].dtype, "float64")

    def test_empty_splits_calendar_keeps_date_only_values_naive(self):
        populated, empty = self._calendar_frames(
            self.calendars.get_splits_calendar, lambda: _response("ACME")
        )
        for frame in (populated, empty):
            self.assertIsNone(frame["Payable On"].dt.tz)

    def test_empty_calendar_without_columns(self):
        empty = pd.DataFrame()
        result = self.calendars._cleanup_df("splits", empty)
        pd.testing.assert_frame_equal(result, empty)

    def test_changed_date_retries_after_network_failure(self):
        with patch.object(self.calendars._data, "post", side_effect=[
            _response("OLD"), TimeoutError("offline timeout"), _response("NEW")
        ]) as post:
            old = self.calendars.get_splits_calendar()
            self.assertIs(self.calendars.get_splits_calendar(), old)
            self.assertEqual(post.call_count, 1)

            with self.assertRaisesRegex(TimeoutError, "offline timeout"):
                self.calendars.get_splits_calendar(start="2026-10-01", end="2026-10-07")
            self.assertIs(self.calendars.get_splits_calendar(), old)
            self.assertEqual(post.call_count, 2)

            new = self.calendars.get_splits_calendar(start="2026-10-01", end="2026-10-07")
            self.assertEqual(new.index.tolist(), ["NEW"])
            self.assertEqual(post.call_count, 3)
            self.assertIs(self.calendars.get_splits_calendar(start="2026-10-01", end="2026-10-07"), new)
            self.assertEqual(post.call_count, 3)

    def test_cleanup_failure_preserves_previous_cache(self):
        with patch.object(self.calendars._data, "post", side_effect=[
            _response("OLD"), _response("BROKEN", "not-a-date"), _response("NEW")
        ]) as post:
            old = self.calendars.get_splits_calendar()
            with self.assertRaises(ValueError):
                self.calendars.get_splits_calendar(start="2026-10-01", end="2026-10-07")
            self.assertIs(self.calendars.get_splits_calendar(), old)
            self.assertEqual(post.call_count, 2)
            new = self.calendars.get_splits_calendar(start="2026-10-01", end="2026-10-07")
            self.assertEqual(new.index.tolist(), ["NEW"])
            self.assertEqual(post.call_count, 3)

    def test_force_refresh_and_failed_force_keep_last_good_data(self):
        with patch.object(self.calendars._data, "post", side_effect=[
            _response("OLD"), _response("REFRESHED"), TimeoutError("offline timeout"), _response("NEW")
        ]) as post:
            self.calendars.get_splits_calendar()
            refreshed = self.calendars.get_splits_calendar(force=True)
            self.assertEqual(refreshed.index.tolist(), ["REFRESHED"])
            with self.assertRaisesRegex(TimeoutError, "offline timeout"):
                self.calendars.get_splits_calendar(force=True)
            self.assertIs(self.calendars.get_splits_calendar(), refreshed)
            self.assertEqual(post.call_count, 3)
            self.assertEqual(self.calendars.get_splits_calendar(force=True).index.tolist(), ["NEW"])
            self.assertEqual(post.call_count, 4)

    def test_earnings_market_cap_and_force_refresh_most_active_filter(self):
        quotes = [
            {"quotes": [{"symbol": "SMALL", "marketCap": 20_000_000},
                        {"symbol": "BIG", "marketCap": 200_000_000}]},
            {"quotes": [{"symbol": "SMALL", "marketCap": 20_000_000},
                        {"symbol": "BIG", "marketCap": 200_000_000}]},
            {"quotes": [{"symbol": "NEW", "marketCap": 200_000_000}]},
        ]
        with patch("yfinance.calendars.screen", side_effect=quotes) as screen, \
                patch.object(self.calendars._data, "post", return_value=_earnings_response()) as post:
            self.calendars.get_earnings_calendar(market_cap=100_000_000)
            self.calendars.get_earnings_calendar(market_cap=10_000_000)
            self.calendars.get_earnings_calendar(market_cap=10_000_000, force=True)
            self.calendars.get_earnings_calendar(market_cap=10_000_000)

        ticker_filters = [call.kwargs["body"]["query"]["operands"][-1]["operands"]
                          for call in post.call_args_list]
        self.assertEqual([[operand["operands"][1] for operand in group] for group in ticker_filters],
                         [["BIG"], ["SMALL", "BIG"], ["NEW"]])
        self.assertEqual(screen.call_count, 3)
        self.assertEqual(post.call_count, 3)


if __name__ == "__main__":
    unittest.main()
