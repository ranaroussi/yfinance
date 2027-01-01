"""Offline checks for calendar requests and their local cache."""

import unittest
from unittest.mock import Mock, patch

from requests import exceptions

from yfinance._http import HTTPError
from yfinance.calendars import Calendars


def _response(symbol, payable_on="2026-09-21"):
    return Mock(json=Mock(return_value={"finance": {"result": [{"documents": [{
        "columns": [{"label": "Symbol", "type": "STRING"},
                    {"label": "Payable On", "type": "DATE"}],
        "rows": [[symbol, payable_on]],
    }]}]}}))


def _earnings_response(rows=None):
    return Mock(json=Mock(return_value={"finance": {"result": [{"documents": [{
        "columns": [{"label": "Symbol", "type": "STRING"},
                    {"label": "Event Start Date", "type": "DATE"},
                    {"label": "EPS Estimate", "type": "NUMBER"},
                    {"label": "Reported EPS", "type": "NUMBER"},
                    {"label": "Surprise (%)", "type": "NUMBER"}],
        "rows": rows or [["ACME", "2026-09-21", 1.0, 1.0, 0.0]],
    }]}]}}))


class TestCalendarCache(unittest.TestCase):
    def setUp(self):
        self.calendars = Calendars(start="2026-09-20", end="2026-09-27")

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

    def test_failed_most_active_fetch_omits_filter(self):
        quotes = {"quotes": [{"symbol": "SMALL", "marketCap": 20_000_000},
                             {"symbol": "BIG", "marketCap": 200_000_000}]}
        # screen() raises the HTTPError of the session's backend
        for error in (HTTPError, exceptions.HTTPError):
            with self.subTest(error=error.__module__):
                calendars = Calendars(start="2026-09-20", end="2026-09-27")
                with patch("yfinance.calendars.screen",
                           side_effect=[error("HTTP Error 500"), quotes, error("HTTP Error 500"), quotes]), \
                        patch.object(calendars._data, "post", side_effect=lambda *a, **k: _earnings_response()) as post:
                    for market_cap in (100_000_000, 100_000_000, 10_000_000, 100_000_000, 10_000_000):
                        result = calendars.get_earnings_calendar(market_cap=market_cap)
                        self.assertEqual(result.index.tolist(), ["ACME"])

                tickers = [[operand["operands"][1] for group in call.kwargs["body"]["query"]["operands"]
                            if group["operator"] == "OR" for operand in group["operands"]
                            if operand["operands"][0] == "ticker"]
                           for call in post.call_args_list]
                # The failed fetch does not replace the cached filter for the first market cap
                self.assertEqual(tickers, [[], ["BIG"], [], ["BIG"], ["SMALL", "BIG"]])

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

    def test_earnings_property_keeps_order_of_getter(self):
        # Yahoo sorts by market cap, get_earnings_calendar() by date
        rows = [["BIG", "2026-09-21", 1.0, 1.0, 0.0],
                ["MID", "2026-09-25", 1.0, 1.0, 0.0],
                ["SMALL", "2026-09-23", 1.0, 1.0, 0.0]]
        with patch.object(self.calendars._data, "post", return_value=_earnings_response(rows)) as post:
            result = self.calendars.get_earnings_calendar(filter_most_active=False)
            self.assertEqual(result.index.tolist(), ["MID", "SMALL", "BIG"])
            self.assertEqual(self.calendars.earnings_calendar.index.tolist(), result.index.tolist())
            self.assertEqual(post.call_count, 1)


if __name__ == "__main__":
    unittest.main()
