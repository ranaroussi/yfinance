"""Offline checks for calendar requests and their local cache."""

import logging
import unittest
from unittest.mock import Mock, patch
import warnings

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
        "rows": [["ACME", "2026-09-21", 1.0, 1.0, 0.0]],
    }]}]}}))


def _ipo_response():
    return Mock(json=Mock(return_value={"finance": {"result": [{"documents": [{
        "columns": [{"label": "Symbol", "type": "STRING"},
                    {"label": "Filing Date", "type": "DATE"},
                    {"label": "Date", "type": "DATE"},
                    {"label": "Amended Date", "type": "DATE"},
                    {"label": "Price From", "type": "NUMBER"},
                    {"label": "Price To", "type": "NUMBER"},
                    {"label": "Price", "type": "NUMBER"},
                    {"label": "Shares", "type": "NUMBER"}],
        "rows": [["ACME", "2020-01-01", "2020-01-01", "2020-01-01", 10.0, 12.0, 11.0, 1000.0]],
    }]}]}}))


def _economic_response():
    return Mock(json=Mock(return_value={"finance": {"result": [{"documents": [{
        "columns": [{"label": "Event", "type": "STRING"},
                    {"label": "Event Time", "type": "DATE"},
                    {"label": "Actual", "type": "NUMBER"},
                    {"label": "Market Expectation", "type": "NUMBER"},
                    {"label": "Prior to This", "type": "NUMBER"},
                    {"label": "Revised from", "type": "NUMBER"}],
        "rows": [["CPI", "2020-01-01", 1.0, 1.0, 1.0, 1.0]],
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


class TestCalendarEpochZeroBoundaryChecks(unittest.TestCase):
    def setUp(self):
        self.calendars = Calendars(start="2026-09-20", end="2026-09-27")

    def test_init_boundary_debug_logs_treat_epoch_zero_as_provided(self):
        logger = logging.getLogger("yfinance")
        records = []

        class _CaptureHandler(logging.Handler):
            def emit(self, record):
                records.append(record.getMessage())

        handler = _CaptureHandler()
        old_level = logger.level
        logger.setLevel(logging.DEBUG)
        logger.addHandler(handler)
        try:
            cal = Calendars(start=0, end="2020-01-01")
            self.assertEqual((cal._start, cal._end), ("1970-01-01", "2020-01-01"))
            self.assertEqual([r for r in records if "Incomplete boundary" in r], [])
            records.clear()

            cal = Calendars(start=-86400, end=0)
            self.assertEqual((cal._start, cal._end), ("1969-12-31", "1970-01-01"))
            self.assertEqual([r for r in records if "Incomplete boundary" in r], [])
            records.clear()

            cal = Calendars(start=0)
            self.assertEqual((cal._start, cal._end), ("1970-01-01", "1970-01-08"))
            incomplete = [r for r in records if "Incomplete boundary" in r]
            self.assertEqual(len(incomplete), 1)
            self.assertIn("did not provide `end`", incomplete[0])
            records.clear()

            cal = Calendars(end=0)
            self.assertEqual(cal._end, "1970-01-01")
            incomplete = [r for r in records if "Incomplete boundary" in r]
            self.assertEqual(len(incomplete), 1)
            self.assertIn("did not provide `start`", incomplete[0])
        finally:
            logger.removeHandler(handler)
            logger.setLevel(old_level)

    def test_startdatetime_operators_epoch_zero_warnings(self):
        for start, end, expected_start, expected_end in [
            (0, "2020-01-01", "1970-01-01", "2020-01-01"),
            (-86400, 0, "1969-12-31", "1970-01-01"),
            (0, 0, "1970-01-01", "1970-01-01"),
            (None, None, "2026-09-20", "2026-09-27"),
        ]:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                query = self.calendars._get_startdatetime_operators(start=start, end=end).to_dict()
            self.assertEqual(caught, [], f"Unexpected warning for start={start!r}, end={end!r}")
            self.assertEqual(query["operands"][0]["operands"], ["startdatetime", expected_start])
            self.assertEqual(query["operands"][1]["operands"], ["startdatetime", expected_end])

        for start, end in [(0, None), (None, 0), (0, ""), ("", 0), ("", "2020-01-01")]:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                self.calendars._get_startdatetime_operators(start=start, end=end)
            self.assertEqual(len(caught), 1, f"Expected warning for start={start!r}, end={end!r}")
            self.assertIs(caught[0].category, UserWarning)

    def test_get_earnings_calendar_epoch_zero_warnings(self):
        with patch.object(self.calendars._data, "post", return_value=_earnings_response()) as post:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                self.calendars.get_earnings_calendar(
                    start=0, end="2020-01-01", filter_most_active=False
                )
            self.assertEqual(caught, [])
            operands = post.call_args.kwargs["body"]["query"]["operands"]
            self.assertIn({"operator": "GTE", "operands": ["startdatetime", "1970-01-01"]}, operands)
            self.assertIn({"operator": "LTE", "operands": ["startdatetime", "2020-01-01"]}, operands)

            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                self.calendars.get_earnings_calendar(
                    start=-86400, end=0, filter_most_active=False
                )
            self.assertEqual(caught, [])

            for start, end in [(0, None), (None, 0)]:
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always")
                    self.calendars.get_earnings_calendar(
                        start=start, end=end, filter_most_active=False
                    )
                self.assertEqual(len(caught), 1)
                self.assertIs(caught[0].category, UserWarning)

    def test_get_ipo_info_calendar_epoch_zero_warnings(self):
        with patch.object(self.calendars._data, "post", return_value=_ipo_response()) as post:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                self.calendars.get_ipo_info_calendar(start=0, end="2020-01-01")
            self.assertEqual(caught, [])
            operands = post.call_args.kwargs["body"]["query"]["operands"]
            self.assertEqual(
                operands[0],
                {"operator": "GTELT", "operands": ["startdatetime", "1970-01-01", "2020-01-01"]},
            )

            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                self.calendars.get_ipo_info_calendar(start=-86400, end=0)
            self.assertEqual(caught, [])

            for start, end in [(0, None), (None, 0)]:
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always")
                    self.calendars.get_ipo_info_calendar(start=start, end=end)
                self.assertEqual(len(caught), 1)
                self.assertIs(caught[0].category, UserWarning)

    def test_economic_and_splits_calendars_epoch_zero_no_spurious_warning(self):
        with patch.object(self.calendars._data, "post", return_value=_economic_response()):
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                self.calendars.get_economic_events_calendar(start=0, end="2020-01-01")
            self.assertEqual(caught, [])

        with patch.object(self.calendars._data, "post", return_value=_response("ACME")):
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                self.calendars.get_splits_calendar(start=0, end="2020-01-01")
            self.assertEqual(caught, [])


if __name__ == "__main__":
    unittest.main()
