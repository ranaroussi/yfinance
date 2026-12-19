from yfinance._http import HTTPError
import pandas as pd

from yfinance import utils
from yfinance.config import YfConfig
from yfinance.data import YfData
from yfinance.exceptions import YFDataException
from yfinance.scrapers._quote_summary import LazyScraper, get_quote_summary, raw_value


class Holders(LazyScraper):
    def __init__(self, data: YfData, symbol: str):
        self._data = data
        self._symbol = symbol

        self._major = None
        self._institutional = None
        self._mutualfund = None

        self._insider_transactions = None
        self._insider_purchases = None
        self._insider_roster = None

    @property
    def major(self) -> pd.DataFrame:
        self._ensure_fetched(self._major)
        return self._major

    @property
    def institutional(self) -> pd.DataFrame:
        self._ensure_fetched(self._institutional)
        return self._institutional

    @property
    def mutualfund(self) -> pd.DataFrame:
        self._ensure_fetched(self._mutualfund)
        return self._mutualfund

    @property
    def insider_transactions(self) -> pd.DataFrame:
        self._ensure_fetched(self._insider_transactions)
        return self._insider_transactions

    @property
    def insider_purchases(self) -> pd.DataFrame:
        self._ensure_fetched(self._insider_purchases)
        return self._insider_purchases

    @property
    def insider_roster(self) -> pd.DataFrame:
        self._ensure_fetched(self._insider_roster)
        return self._insider_roster

    def _fetch_and_parse(self):
        modules = ("institutionOwnership,fundOwnership,majorHoldersBreakdown,"
                   "insiderTransactions,insiderHolders,netSharePurchaseActivity")
        try:
            result = get_quote_summary(self._data, self._symbol, modules, include_symbol=False)
        except HTTPError as e:
            if not YfConfig.debug.hide_exceptions:
                raise
            utils.get_yf_logger().error(str(e) + e.response.text)

            self._major = pd.DataFrame()
            self._institutional = pd.DataFrame()
            self._mutualfund = pd.DataFrame()
            self._insider_transactions = pd.DataFrame()
            self._insider_purchases = pd.DataFrame()
            self._insider_roster = pd.DataFrame()

            return

        try:
            data = result["quoteSummary"]["result"][0]
            self._institutional = self._parse_ownership(data.get("institutionOwnership", {}))
            self._mutualfund = self._parse_ownership(data.get("fundOwnership", {}))
            self._parse_major_holders_breakdown(data.get("majorHoldersBreakdown", {}))
            self._parse_insider_transactions(data.get("insiderTransactions", {}))
            self._parse_insider_holders(data.get("insiderHolders", {}))
            self._parse_net_share_purchase_activity(data.get("netSharePurchaseActivity", {}))
        except (KeyError, IndexError):
            if not YfConfig.debug.hide_exceptions:
                raise
            raise YFDataException("Failed to parse holders json data.")

    @staticmethod
    def _holder_frame(holders):
        for owner in holders:
            for k, v in owner.items():
                owner[k] = raw_value(v, default=v)
            del owner["maxAge"]
        return pd.DataFrame(holders)

    def _parse_ownership(self, data):
        df = self._holder_frame(data.get("ownershipList", {}))
        if not df.empty:
            df["reportDate"] = pd.to_datetime(df["reportDate"], unit="s")
            df = df.rename(columns={"reportDate": "Date Reported", "organization": "Holder",
                                    "position": "Shares", "value": "Value"})
        return df

    def _parse_major_holders_breakdown(self, data):
        if "maxAge" in data:
            del data["maxAge"]
        df = pd.DataFrame.from_dict(data, orient="index")
        if not df.empty:
            df.columns.name = "Breakdown"
            df = df.rename(columns={df.columns[0]: 'Value'})
        self._major = df

    def _parse_insider_transactions(self, data):
        df = self._holder_frame(data.get("transactions", {}))
        if not df.empty:
            df["startDate"] = pd.to_datetime(df["startDate"], unit="s")
            df = df.rename(columns={
                "startDate": "Start Date",
                "filerName": "Insider",
                "filerRelation": "Position",
                "filerUrl": "URL",
                "moneyText": "Transaction",
                "transactionText": "Text",
                "shares": "Shares",
                "value": "Value",
                "ownership": "Ownership"  # ownership flag, direct or institutional
            })
        self._insider_transactions = df

    def _parse_insider_holders(self, data):
        df = self._holder_frame(data.get("holders", {}))
        if not df.empty:
            for col in ["positionDirectDate", "positionIndirectDate", "latestTransDate"]:
                if col in df:
                    df[col] = pd.to_datetime(df[col], unit="s")

            df = df.rename(columns={
                "name": "Name",
                "relation": "Position",
                "url": "URL",
                "transactionDescription": "Most Recent Transaction",
                "latestTransDate": "Latest Transaction Date",
                "positionDirectDate": "Position Direct Date",
                "positionDirect": "Shares Owned Directly",
                "positionIndirectDate": "Position Indirect Date",
                "positionIndirect": "Shares Owned Indirectly"
            })

            for col in ["Name", "Position", "URL", "Most Recent Transaction"]:
                df[col] = df[col].astype(str)

        self._insider_roster = df

    def _parse_net_share_purchase_activity(self, data):
        df = pd.DataFrame(
            {
                "Insider Purchases Last " + data.get("period", ""): [
                    "Purchases",
                    "Sales",
                    "Net Shares Purchased (Sold)",
                    "Total Insider Shares Held",
                    "% Net Shares Purchased (Sold)",
                    "% Buy Shares",
                    "% Sell Shares"
                ],
                "Shares": [
                    data.get('buyInfoShares'),
                    data.get('sellInfoShares'),
                    data.get('netInfoShares'),
                    data.get('totalInsiderShares'),
                    data.get('netPercentInsiderShares'),
                    data.get('buyPercentInsiderShares'),
                    data.get('sellPercentInsiderShares')
                ],
                "Trans": [
                    data.get('buyInfoCount'),
                    data.get('sellInfoCount'),
                    data.get('netInfoCount'),
                    pd.NA,
                    pd.NA,
                    pd.NA,
                    pd.NA
                ]
            }
        ).convert_dtypes()
        self._insider_purchases = df
