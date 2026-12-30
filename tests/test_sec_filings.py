"""sec_filings is a list, also for a listing that has no SEC filings."""

import datetime
import unittest
from unittest.mock import MagicMock, patch

from yfinance.scrapers.quote import Quote


def _sec_filings(response):
    with patch.object(Quote, "_fetch", return_value=response):
        return Quote(MagicMock(), "TEST").sec_filings


class TestSecFilings(unittest.TestCase):
    def test_no_filings_is_an_empty_list(self):
        # Yahoo answers 404 for listings without SEC filings, e.g. BHP.AX, and _fetch() returns None
        filings = _sec_filings(None)
        self.assertEqual(filings, [])
        self.assertEqual(filings[:8], [])

    def test_filings_are_a_list(self):
        filing = {"date": "2026-11-09", "type": "8-K", "exhibits": [{"type": "8-K", "url": "https://example.com/8k"}]}
        response = {"quoteSummary": {"result": [{"secFilings": {"filings": [filing]}}]}}
        self.assertEqual(_sec_filings(response), [
            {"date": datetime.date(2026, 11, 9), "type": "8-K", "exhibits": {"8-K": "https://example.com/8k"}}])


if __name__ == "__main__":
    unittest.main()
