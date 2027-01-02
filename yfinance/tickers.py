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

import pandas as _pd

from . import Ticker, multi, utils
from ._http import HTTPError
from .config import YfConfig
from .live import WebSocket
from .data import YfData
from .const import _QUERY1_URL_, period_default

# Yahoo accepts more, but this keeps the URL under the common 8 KB limit
_QUOTES_PER_REQUEST = 500


class Tickers:

    def __repr__(self):
        return f"yfinance.Tickers object <{','.join(self.symbols)}>"

    def __init__(self, tickers, session=None):
        tickers = list(tickers) if isinstance(
            tickers, (list, set, tuple)) else tickers.replace(',', ' ').split()
        self.symbols = [ticker.upper() for ticker in tickers]
        self.tickers = {ticker: Ticker(ticker, session=session) for ticker in self.symbols}

        self._data = YfData(session=session)

        self._message_handler = None
        self.ws = None

        # self.tickers = _namedtuple(
        #     "Tickers", ticker_objects.keys(), rename=True
        # )(*ticker_objects.values())

    def history(self, period=period_default, interval="1d",
                start=None, end=None, prepost=False,
                actions=True, auto_adjust=True, repair=False,
                threads=True, group_by='column', progress=True,
                timeout=10, **kwargs):

        return self.download(
            period, interval,
            start, end, prepost,
            actions, auto_adjust, repair, 
            threads, group_by, progress,
            timeout, **kwargs)

    def download(self, period='1mo if start & end None', interval="1d",
                 start=None, end=None, prepost=False,
                 actions=True, auto_adjust=True, repair=False, 
                 threads=True, group_by='column', progress=True,
                 timeout=10, **kwargs):

        data = multi.download(self.symbols,
                              start=start, end=end,
                              actions=actions,
                              auto_adjust=auto_adjust,
                              repair=repair,
                              period=period,
                              interval=interval,
                              prepost=prepost,
                              group_by='ticker',
                              threads=threads,
                              progress=progress,
                              timeout=timeout,
                              **kwargs)

        # A single ticker with multi_level_index=False already has flat columns.
        if not isinstance(data.columns, _pd.MultiIndex):
            return data

        for symbol in self.symbols:
            self.tickers.get(symbol, {})._history = data[symbol]

        if group_by == 'column':
            data.columns = data.columns.swaplevel(0, 1)
            data = data.sort_index(level=0, axis=1)

        return data

    @property
    def info(self) -> dict:
        return self.get_info()

    def get_info(self, threads=True, progress=False) -> dict:
        """
        Returns a dictionary symbol -> info dictionary.
        A ticker that failed to fetch maps to an empty dictionary.

        :Parameters:
            threads: bool / int
                How many tickers to fetch in parallel. Default is True (up to 4).
                Requests stop once Yahoo rate-limits; calling again later
                only fetches the tickers still missing.
            progress: bool
                Show progress bar. Default is False
        """
        return self._get_attr('info', threads, progress)

    @property
    def calendar(self) -> _pd.DataFrame:
        """
        Returns a DataFrame of events, earnings, and dividends, one row per ticker
        """
        return self.get_calendar()

    def get_calendar(self, threads=True, progress=False) -> _pd.DataFrame:
        """
        Returns a DataFrame indexed by ticker. A ticker without calendar
        or that failed to fetch is a row of NaN.
        Parameters are the same as get_info().
        """
        return self._get_attr('calendar', threads, progress)

    @property
    def quotes(self) -> _pd.DataFrame:
        """
        Returns a DataFrame of latest quotes (price, market cap, P/E, ...), one row per ticker
        """
        return self.get_quotes()

    def get_quotes(self) -> _pd.DataFrame:
        """
        Returns a DataFrame indexed by ticker, with the quote fields of Ticker.info as columns.
        A ticker unknown to Yahoo is a row of NaN. An ISIN shows as the ticker it resolved to.

        One request covers up to 500 tickers, so this is much faster than get_info()
        and less likely to be rate-limited. Not cached: each call fetches new quotes.
        """
        symbols = [t.ticker for t in self.tickers.values()]
        quotes = {}
        for i in range(0, len(symbols), _QUOTES_PER_REQUEST):
            params = {"symbols": ",".join(symbols[i:i + _QUOTES_PER_REQUEST]), "formatted": "false",
                      "lang": YfConfig.locale.lang, "region": YfConfig.locale.region}
            try:
                data = self._data.get_raw_json(f"{_QUERY1_URL_}/v7/finance/quote", params=params)
            except HTTPError as e:
                if not YfConfig.debug.hide_exceptions:
                    raise
                utils.get_yf_logger().error(f"Failed to fetch quotes: {e}")
                continue
            for q in data["quoteResponse"]["result"]:
                quotes[q["symbol"]] = q

        return _pd.DataFrame.from_dict(quotes, orient="index").reindex(symbols)

    def _get_attr(self, attr_name, threads, progress):
        results = multi._attr_impl(multi._AttrCtx(), self.tickers, attr_name,
                                   threads=threads, progress=progress)
        return multi._merge_attr(attr_name, results)

    def news(self):
        return {ticker: [item for item in Ticker(ticker).news] for ticker in self.symbols}

    def live(self, message_handler=None, verbose=True):
        self._message_handler = message_handler

        self.ws = WebSocket(verbose=verbose)
        self.ws.subscribe(self.symbols)
        self.ws.listen(self._message_handler)
