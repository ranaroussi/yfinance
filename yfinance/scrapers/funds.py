import pandas as pd
from typing import Dict, Optional

from yfinance import utils
from yfinance.config import YfConfig
from yfinance.data import YfData
from yfinance.exceptions import YFDataException
from yfinance.scrapers._quote_summary import LazyScraper, get_quote_summary, raw_value


class FundsData(LazyScraper):
    """
    ETF and Mutual Funds Data
    Queried Modules: quoteType, summaryProfile, fundProfile, topHoldings

    Notes: 
    - fundPerformance module is not implemented as better data is queryable using history
    """
    def __init__(self, data: YfData, symbol: str):
        """
        Args:
            data (YfData): The YfData object for fetching data.
            symbol (str): The symbol of the fund.
        """
        self._data = data
        self._symbol = symbol
        
        # quoteType
        self._quote_type = None

        # summaryProfile
        self._description = None

        # fundProfile
        self._fund_overview = None
        self._fund_operations = None

        # topHoldings
        self._asset_classes = None
        self._top_holdings = None
        self._equity_holdings = None
        self._bond_holdings = None
        self._bond_ratings = None
        self._sector_weightings = None

    def quote_type(self) -> Optional[str]:
        """
        Returns the quote type of the fund.

        Returns:
            Optional[str]: The quote type, or None if unavailable.
        """
        self._ensure_fetched(self._quote_type)
        return self._quote_type
    
    @property
    def description(self) -> str:
        """
        Returns the description of the fund.

        Returns:
            str: The description.
        """
        self._ensure_fetched(self._description)
        return self._description
    
    @property
    def fund_overview(self) -> Dict[str, Optional[str]]:
        """
        Returns the fund overview.

        Returns:
            Dict[str, Optional[str]]: The fund overview.
        """
        self._ensure_fetched(self._fund_overview)
        return self._fund_overview

    @property
    def fund_operations(self) -> pd.DataFrame:
        """
        Returns the fund operations.

        Returns:
            pd.DataFrame: The fund operations.
        """
        self._ensure_fetched(self._fund_operations)
        return self._fund_operations

    @property
    def asset_classes(self) -> Dict[str, float]:
        """
        Returns the asset classes of the fund.

        Returns:
            Dict[str, float]: The asset classes.
        """
        self._ensure_fetched(self._asset_classes)
        return self._asset_classes

    @property
    def top_holdings(self) -> pd.DataFrame:
        """
        Returns the top holdings of the fund.

        Returns:
            pd.DataFrame: The top holdings.
        """
        self._ensure_fetched(self._top_holdings)
        return self._top_holdings

    @property
    def equity_holdings(self) -> pd.DataFrame:
        """
        Returns the equity holdings of the fund.

        Returns:
            pd.DataFrame: The equity holdings.
        """
        self._ensure_fetched(self._equity_holdings)
        return self._equity_holdings

    @property
    def bond_holdings(self) -> pd.DataFrame:
        """
        Returns the bond holdings of the fund.

        Returns:
            pd.DataFrame: The bond holdings.
        """
        self._ensure_fetched(self._bond_holdings)
        return self._bond_holdings

    @property
    def bond_ratings(self) -> Dict[str, float]:
        """
        Returns the bond ratings of the fund.

        Returns:
            Dict[str, float]: The bond ratings.
        """
        self._ensure_fetched(self._bond_ratings)
        return self._bond_ratings

    @property
    def sector_weightings(self) -> Dict[str,float]:
        """
        Returns the sector weightings of the fund.

        Returns:
            Dict[str, float]: The sector weightings.
        """
        self._ensure_fetched(self._sector_weightings)
        return self._sector_weightings

    def _fetch_and_parse(self) -> None:
        modules = "quoteType,summaryProfile,topHoldings,fundProfile"
        result = get_quote_summary(self._data, self._symbol, modules)
        try:
            data = result["quoteSummary"]["result"][0]
            self._quote_type = data["quoteType"]["quoteType"]
            self._description = data["summaryProfile"].get("longBusinessSummary", "")
            self._parse_top_holdings(data["topHoldings"])
            self._parse_fund_profile(data["fundProfile"])
        except KeyError:
            if not YfConfig.debug.hide_exceptions:
                raise
            raise YFDataException(f"{self._symbol}: No Fund data found.")
        except Exception as e:
            if not YfConfig.debug.hide_exceptions:
                raise
            logger = utils.get_yf_logger()
            logger.error(f"Failed to get fund data for '{self._symbol}' reason: {e}")
            logger.debug("Got response: ")
            logger.debug("-------------")
            logger.debug(f" {data}")
            logger.debug("-------------")

    def _comparison_table(self, fields, values, category, *, index="Average", suffix="Cat"):
        """Pair each fund metric with its category average, in display order."""
        return pd.DataFrame({
            index: list(fields.values()),
            self._symbol: [raw_value(values.get(key, pd.NA)) for key in fields],
            "Category Average": [raw_value(category.get(key + suffix, pd.NA)) for key in fields],
        }).set_index(index)

    def _parse_top_holdings(self, data) -> None:
        """
        Parses the top holdings from the data.

        Args:
            data: The data to parse.
        """
        self._asset_classes = {
            key: raw_value(data.get(key))
            for key in ("cashPosition", "stockPosition", "bondPosition", "preferredPosition",
                        "convertiblePosition", "otherPosition")
        }

        # Construct from columns so pandas infers the same dtypes for empty holdings.
        symbols, names, percentages = [], [], []
        for item in data.get("holdings", []):
            symbols.append(item["symbol"])
            names.append(item["holdingName"])
            percentages.append(item["holdingPercent"])
        self._top_holdings = pd.DataFrame({
            "Symbol": symbols,
            "Name": names,
            "Holding Percent": percentages,
        }).set_index("Symbol")

        equity = data.get("equityHoldings", {})
        self._equity_holdings = self._comparison_table({
            "priceToEarnings": "Price/Earnings",
            "priceToBook": "Price/Book",
            "priceToSales": "Price/Sales",
            "priceToCashflow": "Price/Cashflow",
            "medianMarketCap": "Median Market Cap",
            "threeYearEarningsGrowth": "3 Year Earnings Growth",
        }, equity, equity)

        bonds = data.get("bondHoldings", {})
        self._bond_holdings = self._comparison_table({
            "duration": "Duration",
            "maturity": "Maturity",
            "creditQuality": "Credit Quality",
        }, bonds, bonds)

        self._bond_ratings = {k: v for d in data.get("bondRatings", []) for k, v in d.items()}
        self._sector_weightings = {k: v for d in data.get("sectorWeightings", []) for k, v in d.items()}
        
    def _parse_fund_profile(self, data):
        """
        Parses the fund profile from the data.

        Args:
            data: The data to parse.
        """
        self._fund_overview = {key: data.get(key) for key in ("categoryName", "family", "legalType")}
        self._fund_operations = self._comparison_table({
            "annualReportExpenseRatio": "Annual Report Expense Ratio",
            "annualHoldingsTurnover": "Annual Holdings Turnover",
            "totalNetAssets": "Total Net Assets",
        }, data.get("feesExpensesInvestment", {}), data.get("feesExpensesInvestmentCat", {}),
            index="Attributes", suffix="")
