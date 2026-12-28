import unittest
from unittest.mock import MagicMock

import pandas as pd

from yfinance.scrapers.holders import Holders


class TestHoldersParsing(unittest.TestCase):
    """Offline unit tests for Holders JSON parsers."""

    def setUp(self):
        self.mock_data = MagicMock()
        self.holders = Holders(self.mock_data, "TEST")

    def test_institution_ownership_missing_maxage_and_mixed_rows(self):
        payload = {
            "ownershipList": [
                {
                    "organization": "Vanguard Group Inc",
                    "reportDate": {"raw": 1700000000},
                    "position": {"raw": 1000},
                    "value": {"raw": 50000},
                },
                {
                    "maxAge": 1,
                    "organization": "BlackRock Inc",
                    "reportDate": 1700000000,
                    "position": 2000,
                    "value": 100000,
                },
            ]
        }
        self.holders._parse_institution_ownership(payload)
        df = self.holders._institutional
        assert df is not None
        self.assertEqual(len(df), 2)
        self.assertNotIn("maxAge", df.columns)
        self.assertListEqual(list(df["Holder"]), ["Vanguard Group Inc", "BlackRock Inc"])
        self.assertListEqual(list(df["Shares"]), [1000, 2000])
        self.assertListEqual(list(df["Value"]), [50000, 100000])
        self.assertTrue(pd.api.types.is_datetime64_any_dtype(df["Date Reported"]))

    def test_institution_ownership_null_or_missing_list(self):
        for payload in ({"ownershipList": None}, {}):
            self.holders._parse_institution_ownership(payload)
            assert self.holders._institutional is not None
            self.assertTrue(self.holders._institutional.empty)

    def test_fund_ownership_missing_maxage_and_null_list(self):
        payload = {
            "ownershipList": [
                {
                    "organization": "Vanguard Total Stock Market Index",
                    "reportDate": 1700000000,
                    "position": 500,
                    "value": 25000,
                },
                {
                    "maxAge": 1,
                    "organization": "SPDR S&P 500 ETF Trust",
                    "reportDate": {"raw": 1700000000},
                    "position": {"raw": 600},
                    "value": {"raw": 30000},
                },
            ]
        }
        self.holders._parse_fund_ownership(payload)
        df = self.holders._mutualfund
        assert df is not None
        self.assertEqual(len(df), 2)
        self.assertNotIn("maxAge", df.columns)
        self.assertListEqual(
            list(df["Holder"]),
            ["Vanguard Total Stock Market Index", "SPDR S&P 500 ETF Trust"],
        )

        for empty_payload in ({"ownershipList": None}, {}):
            self.holders._parse_fund_ownership(empty_payload)
            assert self.holders._mutualfund is not None
            self.assertTrue(self.holders._mutualfund.empty)

    def test_major_direct_holders_missing_maxage_and_null_list(self):
        payload = {
            "holders": [
                {
                    "organization": "Direct Holder A",
                    "reportDate": 1700000000,
                    "positionDirect": 300,
                    "valueDirect": 15000,
                },
                {
                    "maxAge": 1,
                    "organization": "Direct Holder B",
                    "reportDate": {"raw": 1700000000},
                    "positionDirect": {"raw": 400},
                    "valueDirect": {"raw": 20000},
                },
            ]
        }
        self.holders._parse_major_direct_holders(payload)
        df = self.holders._major_direct_holders
        assert df is not None
        self.assertEqual(len(df), 2)
        self.assertNotIn("maxAge", df.columns)
        self.assertListEqual(list(df["Holder"]), ["Direct Holder A", "Direct Holder B"])
        self.assertListEqual(list(df["Shares"]), [300, 400])
        self.assertListEqual(list(df["Value"]), [15000, 20000])

        for empty_payload in ({"holders": None}, {}):
            self.holders._parse_major_direct_holders(empty_payload)
            assert self.holders._major_direct_holders is not None
            self.assertTrue(self.holders._major_direct_holders.empty)

    def test_insider_transactions_missing_maxage_and_null_list(self):
        payload = {
            "transactions": [
                {
                    "filerName": "Alice Smith",
                    "filerRelation": "CEO",
                    "filerUrl": "",
                    "moneyText": "Sale",
                    "transactionText": "Sale at price 100",
                    "startDate": 1700000000,
                    "shares": 100,
                    "value": 10000,
                    "ownership": "D",
                },
                {
                    "maxAge": 1,
                    "filerName": "Bob Jones",
                    "filerRelation": "CFO",
                    "filerUrl": "",
                    "moneyText": "Purchase",
                    "transactionText": "Purchase at price 90",
                    "startDate": {"raw": 1700000000},
                    "shares": {"raw": 50},
                    "value": {"raw": 4500},
                    "ownership": "D",
                },
            ]
        }
        self.holders._parse_insider_transactions(payload)
        df = self.holders._insider_transactions
        assert df is not None
        self.assertEqual(len(df), 2)
        self.assertNotIn("maxAge", df.columns)
        self.assertListEqual(list(df["Insider"]), ["Alice Smith", "Bob Jones"])
        self.assertTrue(pd.api.types.is_datetime64_any_dtype(df["Start Date"]))

        for empty_payload in ({"transactions": None}, {}):
            self.holders._parse_insider_transactions(empty_payload)
            assert self.holders._insider_transactions is not None
            self.assertTrue(self.holders._insider_transactions.empty)

    def test_insider_holders_missing_maxage_and_null_list(self):
        payload = {
            "holders": [
                {
                    "name": "Alice Smith",
                    "relation": "CEO",
                    "url": "",
                    "transactionDescription": "Sale",
                    "latestTransDate": 1700000000,
                    "positionDirect": 1000,
                    "positionDirectDate": 1700000000,
                },
                {
                    "maxAge": 1,
                    "name": "Bob Jones",
                    "relation": "CFO",
                    "url": "",
                    "transactionDescription": "Purchase",
                    "latestTransDate": {"raw": 1700000000},
                    "positionDirect": {"raw": 500},
                    "positionDirectDate": {"raw": 1700000000},
                },
            ]
        }
        self.holders._parse_insider_holders(payload)
        df = self.holders._insider_roster
        assert df is not None
        self.assertEqual(len(df), 2)
        self.assertNotIn("maxAge", df.columns)
        self.assertListEqual(list(df["Name"]), ["Alice Smith", "Bob Jones"])
        self.assertTrue(pd.api.types.is_datetime64_any_dtype(df["Latest Transaction Date"]))

        for empty_payload in ({"holders": None}, {}):
            self.holders._parse_insider_holders(empty_payload)
            assert self.holders._insider_roster is not None
            self.assertTrue(self.holders._insider_roster.empty)

    def test_net_share_purchase_activity_none_and_missing_period(self):
        for payload, expected_col in (
            ({"period": None, "buyInfoShares": 100, "buyInfoCount": 2}, "Insider Purchases Last "),
            ({"buyInfoShares": 100, "buyInfoCount": 2}, "Insider Purchases Last "),
            ({"period": "6m", "buyInfoShares": 100, "buyInfoCount": 2}, "Insider Purchases Last 6m"),
        ):
            self.holders._parse_net_share_purchase_activity(payload)
            df = self.holders._insider_purchases
            assert df is not None
            self.assertEqual(df.columns[0], expected_col)
            self.assertEqual(df.loc[0, "Shares"], 100)
            self.assertEqual(df.loc[0, "Trans"], 2)

    def test_fetch_and_parse_end_to_end_missing_maxage_and_none_period(self):
        self.mock_data.get_raw_json.return_value = {
            "quoteSummary": {
                "result": [
                    {
                        "institutionOwnership": {
                            "ownershipList": [
                                {
                                    "organization": "Vanguard",
                                    "reportDate": 1700000000,
                                    "position": 100,
                                    "value": 5000,
                                }
                            ]
                        },
                        "fundOwnership": {"ownershipList": None},
                        "majorHoldersBreakdown": {"insidersPercentHeld": 0.1},
                        "insiderTransactions": {
                            "transactions": [
                                {
                                    "filerName": "Jane Doe",
                                    "filerRelation": "Director",
                                    "filerUrl": "",
                                    "moneyText": "Sale",
                                    "transactionText": "",
                                    "startDate": 1700000000,
                                    "shares": 10,
                                    "value": 500,
                                    "ownership": "D",
                                }
                            ]
                        },
                        "insiderHolders": {
                            "holders": [
                                {
                                    "name": "Jane Doe",
                                    "relation": "Director",
                                    "url": "",
                                    "transactionDescription": "Sale",
                                }
                            ]
                        },
                        "netSharePurchaseActivity": {"period": None, "buyInfoShares": 25},
                    }
                ]
            }
        }

        self.assertEqual(len(self.holders.institutional), 1)
        self.assertTrue(self.holders.mutualfund.empty)
        self.assertEqual(len(self.holders.major), 1)
        self.assertEqual(len(self.holders.insider_transactions), 1)
        self.assertEqual(len(self.holders.insider_roster), 1)
        self.assertEqual(self.holders.insider_purchases.columns[0], "Insider Purchases Last ")
        self.assertEqual(self.holders.insider_purchases.loc[0, "Shares"], 25)


if __name__ == "__main__":
    unittest.main()
