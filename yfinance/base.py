#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# yfinance - market data downloader
# https://github.com/ranaroussi/yfinance
#
# Copyright 2017-2019 Ran Aroussi
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

from __future__ import print_function

import json as _json
from typing import Optional, Union
from urllib.parse import quote as urlencode

import numpy as np
import pandas as pd
from ._http import requests, new_session


from . import utils, cache
from ._backend import DataFrameLike, SeriesLike, df_to_backend, series_to_backend
from .const import _MIC_TO_YAHOO_SUFFIX, _SENTINEL_
from .data import YfData
from .config import YfConfig
from .exceptions import YFDataException, YFEarningsDateMissing, YFRateLimitError
from .live import WebSocket
from .scrapers.analysis import Analysis
from .scrapers.fundamentals import Fundamentals
from .scrapers.holders import Holders
from .scrapers.quote import Quote, FastInfo
from .scrapers.history import PriceHistory
from .scrapers.funds import FundsData

from .const import _BASE_URL_, _QUERY1_URL_

from io import StringIO
from bs4 import BeautifulSoup


_NEWS_GRAPHQL_URL_ = 'https://nexus-finance-prod.media.yahoo.com/'

# GraphQL query behind the news list on finance.yahoo.com/quote/<symbol>/news/.
# Assets only resolve when a field takes $clientContext (previewUrl, clickthroughUrl),
# otherwise Yahoo returns an "AssetError" for every item.
_NEWS_GRAPHQL_QUERY_ = '''
query FinanceTickerListNews($listInput: LightyearListInput!, $clientContext: ClientContext!, $mlRecsInput: MLRecsInput!, $gqlContext: [GqlContext] = [], $imageResize: [ImageResizeInput!]! = [], $mlRecsFirst: Int, $after: String) {
  lightyearList: financeTickerList(list_input: $listInput, cc: $clientContext) {
    main: mlRecsStream(mlRecsInput: $mlRecsInput, first: $mlRecsFirst, after: $after) {
      edges { node { asset(gqlContext: $gqlContext) {
        __typename
        ... on Story { id: uuid title previewUrl(cc: $clientContext) isPremiumNews contentAttributes { ...Attrs } finance { ...Tickers } }
        ... on Video { id: uuid title previewUrl(cc: $clientContext) contentAttributes { ...Attrs } finance { ...Tickers } }
        ... on Outlink { id: uuid title: headline description displayTime url provider { displayName url } contentAttributes { thumbnail { ...Image } } }
      } } }
      pageInfo { hasNextPage endCursor }
    }
  }
}
fragment Image on Image { url height width resized(resizeInput: $imageResize) { url height width transformLabel } }
fragment Attrs on ContentAttributes {
  description summary publishTime displayTime isHosted canonicalUrl clickthroughUrl(cc: $clientContext)
  provider { displayName url } thumbnail { ...Image }
}
fragment Tickers on Finance { stockTickers { symbol } }
'''

_tz_info_fetch_ctr = 0

class TickerBase:
    def __init__(self, ticker, session=None):
        """
        Initialize a Yahoo Finance Ticker object.

        Args:
            ticker (str | tuple[str, str]):
                Yahoo Finance symbol (e.g. "AAPL")
                or a tuple of (symbol, MIC) e.g. ('OR','XPAR')
                (MIC = market identifier code)

            session (requests.Session, optional):
                Custom requests session.
        """        
        if isinstance(ticker, tuple):
            if len(ticker) != 2:
                raise ValueError("Ticker tuple must be (symbol, mic_code)")
            base_symbol, mic_code = ticker
            # ticker = yahoo_ticker(base_symbol, mic_code)
            if mic_code.startswith('.'):
                mic_code = mic_code[1:]
            if mic_code.upper() not in _MIC_TO_YAHOO_SUFFIX:
                raise ValueError(f"Unknown MIC code: '{mic_code}'")
            sfx = _MIC_TO_YAHOO_SUFFIX[mic_code.upper()]
            if sfx != '':
                ticker = f'{base_symbol}.{sfx}'
            else:
                ticker = base_symbol

        self.ticker = ticker.upper()
        self.session = session or new_session()
        self._tz = None

        self._isin = None
        self._news = {}
        self._shares = None

        self._earnings_dates = {}

        self._earnings = None
        self._financials = None

        # raise an error if user tries to give empty ticker
        if self.ticker == "":
            raise ValueError("Empty ticker name")

        self._data: YfData = YfData(session=session)

        # accept isin as ticker
        if utils.is_isin(self.ticker):
            isin = self.ticker
            c = cache.get_isin_cache()
            self.ticker = c.lookup(isin)
            if not self.ticker:
                self.ticker = utils.get_ticker_by_isin(isin)
            if self.ticker == "":
                raise ValueError(f"Invalid ISIN number: {isin}")
            if self.ticker:
                c.store(isin, self.ticker)

        # self._price_history = PriceHistory(self._data, self.ticker)
        self._price_history = None  # lazy-load
        self._analysis = Analysis(self._data, self.ticker)
        self._holders = Holders(self._data, self.ticker)
        self._quote = Quote(self._data, self.ticker)
        self._fundamentals = Fundamentals(self._data, self.ticker)
        self._funds_data = None

        self._fast_info = None

        self._message_handler = None
        self.ws = None

    @utils.log_indent_decorator
    def history(self, *args, **kwargs) -> DataFrameLike:
        return df_to_backend(self._lazy_load_price_history().history(*args, **kwargs))

    def _history_pd(self, *args, **kwargs) -> pd.DataFrame:
        # Internal consumers (download, fast_info) need pandas whatever the backend.
        return self._lazy_load_price_history().history(*args, **kwargs)

    # ------------------------

    def _lazy_load_price_history(self):
        if self._price_history is None:
            self._price_history = PriceHistory(self._data, self.ticker, self._get_ticker_tz)
        return self._price_history

    def _get_ticker_tz(self, timeout):
        if self._tz is not None:
            return self._tz
        c = cache.get_tz_cache()
        tz = c.lookup(self.ticker)

        if tz and not utils.is_valid_timezone(tz):
            # Clear from cache and force re-fetch
            c.store(self.ticker, None)
            tz = None

        if tz is None:
            tz = self._fetch_ticker_tz(timeout)
            if tz is None:
                # _fetch_ticker_tz works in 99.999% of cases.
                # For rare fail get from info.
                global _tz_info_fetch_ctr
                if _tz_info_fetch_ctr < 2:
                    # ... but limit. If _fetch_ticker_tz() always
                    # failing then bigger problem.
                    _tz_info_fetch_ctr += 1
                    # v7 quote only, not the full info: one request, with the caller's timeout
                    quote = self._quote._fetch_additional_info(timeout) or {}
                    results = quote.get('quoteResponse', {}).get('result') or [{}]
                    tz = results[0].get('exchangeTimezoneName')
            if utils.is_valid_timezone(tz):
                c.store(self.ticker, tz)
            else:
                tz = None

        self._tz = tz
        return tz

    @utils.log_indent_decorator
    def _fetch_ticker_tz(self, timeout):
        # Query Yahoo for fast price data just to get returned timezone
        logger = utils.get_yf_logger()

        params = {"range": "1d", "interval": "1d"}

        # Getting data from json
        url = f"{_BASE_URL_}/v8/finance/chart/{self.ticker}"

        try:
            data = self._data.cache_get(url=url, params=params, timeout=timeout)
            data = data.json()
        except YFRateLimitError:
            # Must propagate this
            raise
        except Exception as e:
            if not YfConfig.debug.hide_exceptions:
                raise
            logger.error(f"Failed to get ticker '{self.ticker}' reason: {e}")
            return None
        else:
            error = data.get('chart', {}).get('error', None)
            if error:
                # explicit error from yahoo API
                logger.debug(f"Got error from yahoo api for ticker {self.ticker}, Error: {error}")
            else:
                try:
                    return data["chart"]["result"][0]["meta"]["exchangeTimezoneName"]
                except Exception as err:
                    if not YfConfig.debug.hide_exceptions:
                        raise
                    logger.error(f"Could not get exchangeTimezoneName for ticker '{self.ticker}' reason: {err}")
                    logger.debug("Got response: ")
                    logger.debug("-------------")
                    logger.debug(f" {data}")
                    logger.debug("-------------")
        return None

    def get_recommendations(self, as_dict=False):
        """
        Returns a DataFrame with the recommendations
        Columns: period  strongBuy  buy  hold  sell  strongSell
        """
        data = self._quote.recommendations
        if as_dict:
            return data.to_dict()
        return df_to_backend(data)

    def get_recommendations_summary(self, as_dict=False):
        return self.get_recommendations(as_dict=as_dict)

    def get_upgrades_downgrades(self, as_dict=False):
        """
        Returns a DataFrame with the recommendations changes (upgrades/downgrades)
        Index: date of grade
        Columns: firm toGrade fromGrade action
        """
        data = self._quote.upgrades_downgrades
        if as_dict:
            return data.to_dict()
        return df_to_backend(data, index_as_column='GradeDate')

    def get_top_analysts(self, as_dict=False):
        """
        Returns a DataFrame with the latest rating of each analyst firm, as in
        the "Top Analysts" table on Yahoo, best overall score first.
        Scores (0-100) are Yahoo's accuracy ratings of the firm on this ticker.
        Index: Firm
        Columns: Overall Score  Direction Score  Price Score  Rating  Price Target  Date
        """
        data = self._quote.top_analysts
        if as_dict:
            return data.to_dict()
        return df_to_backend(data, index_as_column='Firm')

    def get_calendar(self) -> dict:
        return self._quote.calendar

    def get_corporate_actions(self, as_dict=False):
        """
        Returns a DataFrame with the corporate actions Yahoo shows as announced,
        e.g. an upcoming dividend or split
        Index: Date (ex-date for dividends)
        Columns: Type  Amount  Ratio  Description
        """
        data = self._quote.corporate_actions
        if as_dict:
            return data.to_dict()
        return df_to_backend(data, index_as_column='Date')

    def get_sec_filings(self) -> dict:
        return self._quote.sec_filings

    def get_major_holders(self, as_dict=False):
        data = self._holders.major
        if as_dict:
            return data.to_dict()
        return df_to_backend(data, index_as_column='Breakdown')

    def get_institutional_holders(self, as_dict=False):
        data = self._holders.institutional
        if data is not None:
            if as_dict:
                return data.to_dict()
            return df_to_backend(data)

    def get_mutualfund_holders(self, as_dict=False):
        data = self._holders.mutualfund
        if data is not None:
            if as_dict:
                return data.to_dict()
            return df_to_backend(data)

    def get_insider_purchases(self, as_dict=False):
        data = self._holders.insider_purchases
        if data is not None:
            if as_dict:
                return data.to_dict()
            return df_to_backend(data)

    def get_insider_transactions(self, as_dict=False):
        data = self._holders.insider_transactions
        if data is not None:
            if as_dict:
                return data.to_dict()
            return df_to_backend(data)

    def get_insider_roster_holders(self, as_dict=False):
        data = self._holders.insider_roster
        if data is not None:
            if as_dict:
                return data.to_dict()
            return df_to_backend(data)

    def get_info(self) -> dict:
        data = self._quote.info
        return data

    def get_fast_info(self):
        if self._fast_info is None:
            self._fast_info = FastInfo(self)
        return self._fast_info

    def get_valuation_measures(self, freq="quarterly", periods=5) -> DataFrameLike:
        """Valuation measures (market cap, P/E, P/S, P/B, EV/EBITDA, ...).

        Returns a DataFrame with the 9 valuation measures as rows and a
        ``Current`` column plus period-end date columns (newest first). Values
        are raw numeric measures (floats, with ``NaN`` for missing cells); the
        date column labels remain ``"M/D/YYYY"`` strings.

        Args:
            freq: period columns to return — "quarterly" (default), "monthly",
                "yearly" or "trailing". The "Current" column always reflects the
                latest trailing value.
            periods: cap on the number of period (date) columns returned, newest
                first. An int >= 0 or None. The default of 5 matches the column
                count the old key-statistics page showed; ``periods=0`` returns
                only the "Current" column; ``None`` returns all available history.
                The ``valuation`` property uses this default — call the method
                form to control ``periods``.
        """
        return df_to_backend(self._quote.get_valuation_measures(freq, periods), index_as_column='metric')

    def get_sustainability(self, as_dict=False):
        data = self._quote.sustainability
        if as_dict:
            return data.to_dict()
        return df_to_backend(data)

    def get_analyst_price_targets(self) -> dict:
        """
        Keys:   current  low  high  mean  median
        """
        data = self._analysis.analyst_price_targets
        return data

    def get_earnings_estimate(self, as_dict=False, methodology=None):
        """
        Index:      0q  +1q  0y  +1y
        Columns:    numberOfAnalysts  avg  low  high  yearAgoEps  growth  currency  methodology

        :Parameters:
            methodology : str
                EPS methodology: 'gaap' or 'normalized' (non-GAAP).
                Default None = Yahoo's default for the ticker,
                reported in column 'methodology'.
        """
        data = self._analysis.get_earnings_estimate(methodology)
        return data.to_dict() if as_dict else df_to_backend(data)

    def get_revenue_estimate(self, as_dict=False):
        """
        Index:      0q  +1q  0y  +1y
        Columns:    numberOfAnalysts  avg  low  high  yearAgoRevenue  growth
        """
        data = self._analysis.revenue_estimate
        return data.to_dict() if as_dict else df_to_backend(data)

    def get_earnings_history(self, as_dict=False, methodology=None):
        """
        Index:      pd.DatetimeIndex
        Columns:    epsEstimate  epsActual  epsDifference  surprisePercent  methodology

        :Parameters:
            methodology : str
                EPS methodology: 'gaap' or 'normalized' (non-GAAP).
                Default None = Yahoo's default for the ticker,
                reported in column 'methodology'.
        """
        data = self._analysis.get_earnings_history(methodology)
        return data.to_dict() if as_dict else df_to_backend(data)

    def get_eps_trend(self, as_dict=False, methodology=None):
        """
        Index:      0q  +1q  0y  +1y
        Columns:    current  7daysAgo  30daysAgo  60daysAgo  90daysAgo  currency  methodology

        :Parameters:
            methodology : str
                EPS methodology: 'gaap' or 'normalized' (non-GAAP).
                Default None = Yahoo's default for the ticker,
                reported in column 'methodology'.
        """

        data = self._analysis.get_eps_trend(methodology)
        return data.to_dict() if as_dict else df_to_backend(data)

    def get_eps_revisions(self, as_dict=False, methodology=None):
        """
        Index:      0q  +1q  0y  +1y
        Columns:    upLast7days  upLast30days  downLast7days  downLast30days  currency  methodology

        :Parameters:
            methodology : str
                EPS methodology: 'gaap' or 'normalized' (non-GAAP).
                Default None = Yahoo's default for the ticker,
                reported in column 'methodology'.
        """

        data = self._analysis.get_eps_revisions(methodology)
        return data.to_dict() if as_dict else df_to_backend(data)

    def get_growth_estimates(self, as_dict=False):
        """
        Index:      0q  +1q  0y  +1y +5y -5y
        Columns:    stock  industry  sector  index
        """

        data = self._analysis.growth_estimates
        return data.to_dict() if as_dict else df_to_backend(data)

    def get_earnings(self, as_dict=False, freq="yearly"):
        """
        :Parameters:
            as_dict: bool
                Return table as Python dict
                Default is False
            freq: str
                "yearly" or "quarterly"
                Default is "yearly"
        """

        earnings = self._fundamentals.earnings
        data = earnings[freq]
        if as_dict:
            dict_data = data.to_dict()
            dict_data['financialCurrency'] = earnings['financialCurrency']
            return dict_data
        return df_to_backend(data)

    def get_income_stmt(self, as_dict=False, pretty=False, freq="yearly"):
        """
        :Parameters:
            as_dict: bool
                Return table as Python dict
                Default is False
            pretty: bool
                Format row names nicely for readability
                Default is False
            freq: str
                "yearly" or "quarterly" or "trailing"
                Default is "yearly"
        """

        data = self._fundamentals.financials.get_income_time_series(freq=freq)

        if pretty:
            data = data.copy()
            data.index = utils.camel2title(data.index, sep=' ', acronyms=["EBIT", "EBITDA", "EPS", "NI"])
        if as_dict:
            return data.to_dict()
        return df_to_backend(data, index_as_column='metric')

    def get_incomestmt(self, as_dict=False, pretty=False, freq="yearly"):
        return self.get_income_stmt(as_dict, pretty, freq)

    def get_financials(self, as_dict=False, pretty=False, freq="yearly"):
        return self.get_income_stmt(as_dict, pretty, freq)

    def get_balance_sheet(self, as_dict=False, pretty=False, freq="yearly"):
        """
        :Parameters:
            as_dict: bool
                Return table as Python dict
                Default is False
            pretty: bool
                Format row names nicely for readability
                Default is False
            freq: str
                "yearly" or "quarterly"
                Default is "yearly"
        """


        data = self._fundamentals.financials.get_balance_sheet_time_series(freq=freq)

        if pretty:
            data = data.copy()
            data.index = utils.camel2title(data.index, sep=' ', acronyms=["PPE"])
        if as_dict:
            return data.to_dict()
        return df_to_backend(data, index_as_column='metric')

    def get_balancesheet(self, as_dict=False, pretty=False, freq="yearly"):
        return self.get_balance_sheet(as_dict, pretty, freq)

    def get_cash_flow(self, as_dict=False, pretty=False, freq="yearly") -> Union[DataFrameLike, dict]:
        """
        :Parameters:
            as_dict: bool
                Return table as Python dict
                Default is False
            pretty: bool
                Format row names nicely for readability
                Default is False
            freq: str
                "yearly" or "quarterly"
                Default is "yearly"
        """


        data = self._fundamentals.financials.get_cash_flow_time_series(freq=freq)

        if pretty:
            data = data.copy()
            data.index = utils.camel2title(data.index, sep=' ', acronyms=["PPE"])
        if as_dict:
            return data.to_dict()
        return df_to_backend(data, index_as_column='metric')

    def get_cashflow(self, as_dict=False, pretty=False, freq="yearly"):
        return self.get_cash_flow(as_dict, pretty, freq)

    def get_dividends(self, period="max") -> SeriesLike:
        # Multi-currency dividends come back as a DataFrame with a 'currency' column
        return series_to_backend(self._lazy_load_price_history().get_dividends(period=period), index_as_column='Date', value_name='Dividends')

    def get_capital_gains(self, period="max") -> SeriesLike:
        return series_to_backend(self._lazy_load_price_history().get_capital_gains(period=period), index_as_column='Date', value_name='Capital Gains')

    def get_splits(self, period="max") -> SeriesLike:
        return series_to_backend(self._lazy_load_price_history().get_splits(period=period), index_as_column='Date', value_name='Stock Splits')

    def get_actions(self, period="max") -> DataFrameLike:
        return series_to_backend(self._lazy_load_price_history().get_actions(period=period), index_as_column='Date')

    def get_shares(self, as_dict=False) -> Union[DataFrameLike, dict]:
        data = self._fundamentals.shares
        if as_dict:
            return data.to_dict()
        return df_to_backend(data)

    def get_shares_full(self, start=None, end=None) -> Optional[SeriesLike]:
        shares = self._get_shares_full(start, end)
        return series_to_backend(shares, index_as_column='Date', value_name='Shares')

    @utils.log_indent_decorator
    def _get_shares_full(self, start=None, end=None) -> Optional[pd.Series]:
        logger = utils.get_yf_logger()


        # Process dates
        tz = self._get_ticker_tz(timeout=10)
        dt_now = pd.Timestamp.now('UTC').tz_convert(tz)
        if start is not None:
            start = utils._parse_user_dt(start, tz)
        if end is not None:
            end = utils._parse_user_dt(end, tz)
        if end is None:
            end = dt_now
        if start is None:
            start = end - pd.Timedelta(days=548)  # 18 months
        if start >= end:
            logger.error("Start date must be before end")
            return None
        start = start.floor("D")
        end = end.ceil("D")

        # Fetch
        ts_url_base = f"https://query2.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/{self.ticker}?symbol={self.ticker}"
        shares_url = f"{ts_url_base}&period1={int(start.timestamp())}&period2={int(end.timestamp())}"
        try:
            json_data = self._data.cache_get(url=shares_url)
            json_data = json_data.json()
        except (_json.JSONDecodeError, requests.exceptions.RequestException):
            if not YfConfig.debug.hide_exceptions:
                raise
            logger.error(f"{self.ticker}: Yahoo web request for share count failed")
            return None
        try:
            fail = json_data["finance"]["error"]["code"] == "Bad Request"
        except KeyError:
            fail = False
        if fail:
            if not YfConfig.debug.hide_exceptions:
                raise requests.exceptions.HTTPError("Yahoo web request for share count returned 'Bad Request'")
            logger.error(f"{self.ticker}: Yahoo web request for share count failed")
            return None

        shares_data = json_data["timeseries"]["result"]
        if "shares_out" not in shares_data[0]:
            return None
        try:
            df = pd.Series(shares_data[0]["shares_out"], index=pd.to_datetime(shares_data[0]["timestamp"], unit="s"))
        except Exception as e:
            if not YfConfig.debug.hide_exceptions:
                raise
            logger.error(f"{self.ticker}: Failed to parse shares count data: {e}")
            return None

        df.index = df.index.tz_localize(tz)
        df = df.sort_index()
        return df

    def get_isin(self) -> Optional[str]:
        # *** experimental ***
        if self._isin is not None:
            return self._isin

        ticker = self.ticker.upper()

        if "-" in ticker or "^" in ticker:
            self._isin = '-'
            return self._isin

        q = ticker

        if self._quote.info is None:
            # Don't print error message cause self._quote.info will print one
            return None
        if "shortName" in self._quote.info:
            q = self._quote.info['shortName']

        url = f'https://markets.businessinsider.com/ajax/SearchController_Suggest?max_results=25&query={urlencode(q)}'
        data = self._data.cache_get(url=url).text

        search_str = f'"{ticker}|'
        if search_str not in data:
            if q.lower() in data.lower():
                search_str = '"|'
                if search_str not in data:
                    self._isin = '-'
                    return self._isin
            else:
                self._isin = '-'
                return self._isin

        self._isin = data.split(search_str)[1].split('"')[0].split('|')[0]
        return self._isin

    def get_news(self, count=10, tab="news") -> list:
        """
        Get the latest news for the ticker, newest first.

        News follows ``yf.config.locale``. Yahoo only has news for some locales;
        for others an empty list is returned.

        Args:
            count (int): Maximum number of articles to return
            tab (str): "news", "all" or "press releases"

        Returns:
            list of articles, each ``{"id": ..., "content": {...}}``
        """
        logger = utils.get_yf_logger()

        tab_lists = {
            "all": "all",
            "news": "news",
            "press releases": "pressrelease",
        }

        list_name = tab_lists.get(tab.lower())
        if not list_name:
            raise ValueError(f"Invalid tab name '{tab}'. Choose from: {', '.join(tab_lists.keys())}")

        lang, region = YfConfig.locale.lang, YfConfig.locale.region

        # Cache per request: a different count, tab or locale is a different result
        cache_key = (count, list_name, lang, region)
        if cache_key in self._news:
            return self._news[cache_key]

        # Same GraphQL request the quote news page makes since Yahoo retired /xhr/ncp
        slug = f"list=finance-{region}-{lang}-ticker-{list_name}"
        variables = {
            "clientContext": {"device": "desktop", "lang": lang, "region": region, "site": "finance"},
            "gqlContext": [{"listAlias": slug}],
            "imageResize": [{"operations": ["resizefill_w170_h128"], "transformLabel": "170x128"}],
            "listInput": {
                "disableDedupe": False,
                "enableBlockedContent": False,
                "enableQueryTimeLicenseCheck": True,
                "filterClientContext": False,
                "getFullList": True,
                "queryVariables": {"tickerSymbol": [self.ticker]},
                "slug": slug,
            },
            "mlRecsInput": {
                "count": 200,
                "instance": "FINANCE",
                # aboutnessWeight 0 ranks purely by recency, so items come back newest first
                # (the news page uses 0.05, which mixes in relevance)
                "rankInput": {"financeQuoteNewsV2": {
                    "aboutnessWeight": 0,
                    "boostDurationHours": 16,
                    "halfLifeHours": 24,
                    "recencyWeight": 1,
                    "tickerSymbol": [self.ticker],
                }},
            },
        }
        headers = {"x-yahoo-cg-client-name": "finance"}

        news = []
        after = None
        while len(news) < count:
            body = {
                "operationName": "FinanceTickerListNews",
                "query": _NEWS_GRAPHQL_QUERY_,
                "variables": {**variables, "mlRecsFirst": count - len(news), "after": after},
            }
            data = self._data.post(_NEWS_GRAPHQL_URL_, body=body, headers=headers)
            if data is None or "Will be right back" in data.text:
                raise YFDataException("*** YAHOO! FINANCE IS CURRENTLY DOWN! ***")
            try:
                data = data.json()
            except _json.JSONDecodeError:
                if not YfConfig.debug.hide_exceptions:
                    raise
                logger.error(f"{self.ticker}: Failed to retrieve the news and received faulty response instead.")
                data = {}

            stream = ((data.get("data") or {}).get("lightyearList") or {}).get("main") or {}
            edges = stream.get("edges") or []
            for edge in edges:
                article = self._parse_news_asset((edge.get("node") or {}).get("asset"))
                if article is not None:
                    news.append(article)

            page_info = stream.get("pageInfo") or {}
            prev_after, after = after, page_info.get("endCursor")
            # A repeated cursor would request the same page forever
            if not edges or not page_info.get("hasNextPage") or not after or after == prev_after:
                break

        self._news[cache_key] = news[:count]
        return self._news[cache_key]

    @staticmethod
    def _parse_news_asset(asset) -> Optional[dict]:
        """Convert a GraphQL news asset into the article dict get_news() has always returned."""
        content_types = {"Story": "STORY", "Video": "VIDEO", "Outlink": "OUTLINK"}
        if not asset or asset.get("__typename") not in content_types:
            # e.g. "AssetError" for items Yahoo cannot serve
            return None

        attrs = asset.get("contentAttributes") or {}
        thumbnail = attrs.get("thumbnail")
        if thumbnail and thumbnail.get("url"):
            resolutions = [{"url": thumbnail["url"], "width": thumbnail.get("width"),
                            "height": thumbnail.get("height"), "tag": "original"}]
            resolutions += [{"url": r.get("url"), "width": r.get("width"), "height": r.get("height"),
                             "tag": r.get("transformLabel")} for r in thumbnail.get("resized") or []]
            thumbnail = {
                "originalUrl": thumbnail["url"],
                "originalWidth": thumbnail.get("width"),
                "originalHeight": thumbnail.get("height"),
                "resolutions": resolutions,
            }
        else:
            thumbnail = None

        def _url(url):
            return {"url": url} if url else None

        if asset["__typename"] == "Outlink":
            canonical_url = click_through_url = asset.get("url")
            provider = asset.get("provider")
        else:
            canonical_url = attrs.get("canonicalUrl")
            click_through_url = attrs.get("clickthroughUrl")
            provider = attrs.get("provider")

        content = {
            "id": asset.get("id"),
            "contentType": content_types[asset["__typename"]],
            "title": asset.get("title"),
            "description": asset.get("description") or attrs.get("description"),
            "summary": attrs.get("summary"),
            "pubDate": attrs.get("publishTime") or asset.get("displayTime"),
            "displayTime": attrs.get("displayTime") or asset.get("displayTime"),
            "isHosted": attrs.get("isHosted"),
            "previewUrl": asset.get("previewUrl"),
            "thumbnail": thumbnail,
            "provider": provider,
            "canonicalUrl": _url(canonical_url),
            "clickThroughUrl": _url(click_through_url),
            "finance": {
                "premiumFinance": {"isPremiumNews": bool(asset.get("isPremiumNews"))},
                "stockTickers": (asset.get("finance") or {}).get("stockTickers") or [],
            },
        }
        return {"id": content["id"], "content": content}

    def get_earnings_dates(self, limit = 12, offset = 0) -> Optional[DataFrameLike]:
        if limit > 100:
            raise ValueError("Yahoo caps limit at 100")

        if (limit, offset) not in self._earnings_dates:
            self._earnings_dates[(limit, offset)] = self._get_earnings_dates_using_scrape(limit, offset)
        df = self._earnings_dates[(limit, offset)]
        return df_to_backend(df, index_as_column='Earnings Date')

    @utils.log_indent_decorator
    def _get_earnings_dates_using_scrape(self, limit = 12, offset = 0) -> Optional[pd.DataFrame]:
        """
        Uses YfData.cache_get() to scrape earnings data from YahooFinance.
        (https://finance.yahoo.com/calendar/earnings?symbol=INTC)
    
        Args:
            limit (int): Number of rows to extract (max=100)
            offset (int): if 0, search from future EPS estimates. 
                          if 1, search from the most recent EPS. 
                          if x, search from x'th recent EPS. 
    
        Returns:
            pd.DataFrame in the following format.
    
                       EPS Estimate Reported EPS Surprise(%)
            Date
            2025-10-30         2.97            -           -
            2025-07-22         1.73         1.54      -10.88
            2025-05-06         2.63          2.7        2.57
            2025-02-06         2.09         2.42       16.06
            2024-10-31         1.92         1.55      -19.36
            ...                 ...          ...         ...
            2014-07-31         0.61         0.65        7.38
            2014-05-01         0.55         0.68       22.92
            2014-02-13         0.55         0.58        6.36
            2013-10-31         0.51         0.54        6.86
            2013-08-01         0.46          0.5        7.86
        """
        #####################################################
        # Define Constants
        #####################################################
        if limit > 0 and limit <= 100:
            size = limit
        else:
            raise ValueError("Please use limit <= 100")
    
        # Define the URL
        url = "https://finance.yahoo.com/calendar/earnings?symbol={}&offset={}&size={}".format(
            self.ticker, offset, size
        )
        #####################################################
        # Get data
        #####################################################
        response = self._data.cache_get(url)
    
        #####################################################
        # Response -> pd.DataFrame
        #####################################################
        # Parse the HTML content using BeautifulSoup
        soup = BeautifulSoup(response.text, "html.parser")
        # This page should have only one <table>
        table = soup.find("table")
        # If the table is found
        if table:
            # Get the HTML string of the table
            table_html = str(table)
    
            # Wrap the HTML string in a StringIO object
            html_stringio = StringIO(table_html)
    
            # Pass the StringIO object to pd.read_html()
            df = pd.read_html(html_stringio, na_values=['-'])[0]
    
            # Drop redundant columns
            df = df.drop(["Symbol", "Company"], axis=1)

            # Backwards compatibility
            df = df.rename(columns={'Surprise (%)': 'Surprise(%)'})

            df = df.dropna(subset="Earnings Date")

            # Parse earnings date
            # - Pandas doesn't like EDT, EST
            df['Earnings Date'] = df['Earnings Date'].str.replace('EDT', 'America/New_York')
            df['Earnings Date'] = df['Earnings Date'].str.replace('EST', 'America/New_York')
            # - separate timezone string (last word)
            dt_parts = df['Earnings Date'].str.rsplit(' ', n=1, expand=True)
            dts = dt_parts[0]
            tzs = dt_parts[1]
            df['Earnings Date'] = pd.to_datetime(dts, format='%B %d, %Y at %I %p')
            df['Earnings Date'] = pd.Series([dt.tz_localize(tz) for dt, tz in zip(df['Earnings Date'], tzs)], index=df.index)
            df = df.set_index("Earnings Date")

        else:
            err_msg = "No earnings dates found, symbol may be delisted"
            logger = utils.get_yf_logger()
            logger.error(f'{self.ticker}: {err_msg}')
            return None
        return df

    @utils.log_indent_decorator
    def _get_earnings_dates_using_screener(self, limit=12) -> Optional[pd.DataFrame]:
        """
        Get earning dates (future and historic)

        In Summer 2025, Yahoo stopped updating the data at this endpoint.
        So reverting to scraping HTML.
        
        Args:
            limit (int): max amount of upcoming and recent earnings dates to return.
                Default value 12 should return next 4 quarters and last 8 quarters.
                Increase if more history is needed.
        Returns:
            pd.DataFrame
        """
        logger = utils.get_yf_logger()

        # Fetch data
        url = f"{_QUERY1_URL_}/v1/finance/visualization"
        params = {"lang": YfConfig.locale.lang, "region": YfConfig.locale.region}
        body = {
            "size": limit,
            "query": { "operator": "eq", "operands": ["ticker", self.ticker] },
            "sortField": "startdatetime",
            "sortType": "DESC",
            "entityIdType": "earnings",
            "includeFields": ["startdatetime", "timeZoneShortName", "epsestimate", "epsactual", "epssurprisepct", "eventtype"]
        }
        response = self._data.post(url, params=params, body=body)
        json_data = response.json()

        # Extract data
        columns = [row['label'] for row in json_data['finance']['result'][0]['documents'][0]['columns']]
        rows = json_data['finance']['result'][0]['documents'][0]['rows']
        df = pd.DataFrame(rows, columns=columns)

        if df.empty:
            _exception = YFEarningsDateMissing(self.ticker)
            err_msg = str(_exception)
            logger.error(f'{self.ticker}: {err_msg}')
            return None

        # Convert eventtype
        # - 1 = earnings call (manually confirmed)
        # - 2 = earnings report
        # - 11 = stockholders meeting (manually confirmed)
        df['Event Type'] = df['Event Type'].replace('^1$', 'Call', regex=True)
        df['Event Type'] = df['Event Type'].replace('^2$', 'Earnings', regex=True)
        df['Event Type'] = df['Event Type'].replace('^11$', 'Meeting', regex=True)

        # Calculate earnings date
        df['Earnings Date'] = pd.to_datetime(df['Event Start Date'])
        tz = self._get_ticker_tz(timeout=30)
        if df['Earnings Date'].dt.tz is None:
            df['Earnings Date'] = df['Earnings Date'].dt.tz_localize(tz)
        else:
            df['Earnings Date'] = df['Earnings Date'].dt.tz_convert(tz)

        # Convert types
        columns_to_update = ['Surprise (%)', 'EPS Estimate', 'Reported EPS']
        df[columns_to_update] = df[columns_to_update].astype('float64').replace(0.0, np.nan)

        # Format the dataframe
        df = df.drop(['Event Start Date', 'Timezone short name'], axis=1)
        df = df.set_index('Earnings Date')
        df = df.rename(columns={'Surprise (%)': 'Surprise(%)'})  # Compatibility

        self._earnings_dates[limit] = df
        return df

    def get_history_metadata(self, repair=_SENTINEL_) -> dict:
        """
        repair default value depends on whether user requested price repair
        with previous history() call. If user did not set repair here, then
        it is set to match previous history() call.
        """
        return self._lazy_load_price_history().get_history_metadata(repair=repair)

    def get_funds_data(self) -> Optional[FundsData]:
        if not self._funds_data:
            self._funds_data = FundsData(self._data, self.ticker)
        
        return self._funds_data

    def live(self, message_handler=None, verbose=True):
        self._message_handler = message_handler

        self.ws = WebSocket(verbose=verbose)
        self.ws.subscribe(self.ticker)
        self.ws.listen(self._message_handler)
