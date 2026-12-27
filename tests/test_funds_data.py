"""Offline unit tests for FundsData._fetch_and_parse error handling."""

import logging
import unittest
from unittest.mock import MagicMock

from yfinance import utils
from yfinance.config import YfConfig
from yfinance.exceptions import YFDataException, YFRateLimitError
from yfinance.scrapers.funds import FundsData


class TestFundsDataFetchAndParse(unittest.TestCase):
    def setUp(self):
        self._orig_hide_exceptions = YfConfig.debug.hide_exceptions
        YfConfig.debug.hide_exceptions = True

    def tearDown(self):
        YfConfig.debug.hide_exceptions = self._orig_hide_exceptions

    def _make_funds(self, return_value=None, side_effect=None):
        mock_data = MagicMock()
        if side_effect is not None:
            mock_data.get_raw_json.side_effect = side_effect
        else:
            mock_data.get_raw_json.return_value = return_value
        return FundsData(mock_data, "FAKE")

    def test_null_result_does_not_raise_unbound_local_error(self):
        payload = {"quoteSummary": {"result": None, "error": {"code": "Not Found"}}}
        funds = self._make_funds(return_value=payload)
        logger = utils.get_yf_logger()
        with self.assertLogs(logger, level=logging.DEBUG) as cm:
            funds._fetch_and_parse()
        self.assertIsNone(funds._quote_type)
        self.assertTrue(any("Failed to get fund data for 'FAKE'" in m for m in cm.output))
        self.assertTrue(any(str(payload) in m for m in cm.output))

    def test_empty_result_does_not_raise_unbound_local_error(self):
        payload = {"quoteSummary": {"result": []}}
        funds = self._make_funds(return_value=payload)
        logger = utils.get_yf_logger()
        with self.assertLogs(logger, level=logging.DEBUG) as cm:
            funds._fetch_and_parse()
        self.assertIsNone(funds._quote_type)
        self.assertTrue(any("Failed to get fund data for 'FAKE'" in m for m in cm.output))
        self.assertTrue(any(str(payload) in m for m in cm.output))

    def test_none_payload_does_not_raise_unbound_local_error(self):
        funds = self._make_funds(return_value=None)
        logger = utils.get_yf_logger()
        with self.assertLogs(logger, level=logging.ERROR) as cm:
            funds._fetch_and_parse()
        self.assertIsNone(funds._quote_type)
        self.assertTrue(any("Failed to get fund data for 'FAKE'" in m for m in cm.output))

    def test_null_and_empty_result_reraises_when_hide_exceptions_false(self):
        YfConfig.debug.hide_exceptions = False

        funds_null = self._make_funds(return_value={"quoteSummary": {"result": None}})
        with self.assertRaises(TypeError):
            funds_null._fetch_and_parse()

        funds_empty = self._make_funds(return_value={"quoteSummary": {"result": []}})
        with self.assertRaises(IndexError):
            funds_empty._fetch_and_parse()

    def test_missing_fund_keys_raises_yf_data_exception(self):
        funds = self._make_funds(
            return_value={"quoteSummary": {"result": [{"quoteType": {"quoteType": "EQUITY"}}]}}
        )
        with self.assertRaises(YFDataException):
            funds._fetch_and_parse()

        YfConfig.debug.hide_exceptions = False
        with self.assertRaises(KeyError):
            funds._fetch_and_parse()

    def test_parse_failure_after_data_assigned_logs_data(self):
        item = {
            "quoteType": {"quoteType": "ETF"},
            "summaryProfile": None,
            "topHoldings": {},
            "fundProfile": {},
        }
        funds = self._make_funds(return_value={"quoteSummary": {"result": [item]}})
        logger = utils.get_yf_logger()
        with self.assertLogs(logger, level=logging.DEBUG) as cm:
            funds._fetch_and_parse()
        self.assertTrue(any("Failed to get fund data for 'FAKE'" in m for m in cm.output))
        self.assertTrue(any(str(item) in m for m in cm.output))

    def test_rate_limit_error_propagates_when_hide_exceptions_true(self):
        funds = self._make_funds(side_effect=YFRateLimitError())
        with self.assertRaises(YFRateLimitError):
            funds._fetch_and_parse()


if __name__ == "__main__":
    unittest.main()
