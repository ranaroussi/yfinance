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

import logging
import os
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as _pd
import numpy as _np
from ._http import new_session

from . import Ticker, utils
from ._backend import DataFrameLike, current_backend, df_to_backend
from .data import YfData
from .config import YfConfig
from .const import period_default
from .exceptions import YFRateLimitError

# Attributes like info cost several requests per ticker, so _attr_impl()
# defaults to fewer threads than download() to stay under Yahoo's rate limit.
_ATTR_MAX_THREADS = 4


class _DownloadCtx:
    """Per-call scratch state for download(). Concurrent calls each get
    their own instance, so no shared mutation between threads."""
    __slots__ = ('dfs', 'errors', 'tracebacks', 'isins', 'progress_bar', 'lock')

    def __init__(self):
        self.dfs = {}
        self.errors = {}
        self.tracebacks = {}
        self.isins = {}
        self.progress_bar = None
        self.lock = threading.Lock()


class _AttrCtx:
    """Per-call scratch state for _attr_impl(). Same role as _DownloadCtx."""
    __slots__ = ('results', 'errors', 'tracebacks', 'rate_limited', 'progress_bar', 'lock')

    def __init__(self):
        self.results = {}
        self.errors = {}
        self.tracebacks = {}
        self.rate_limited = False
        self.progress_bar = None
        self.lock = threading.Lock()

@utils.log_indent_decorator
def download(tickers, start=None, end=None, actions=False, threads=True,
             ignore_tz=None, group_by='column', auto_adjust=True, back_adjust=False,
             repair=False, keepna=False, progress=True, period=period_default, interval="1d",
             prepost=False, rounding=False, timeout=10, session=None,
             multi_level_index=True) -> DataFrameLike:
    """
    Download yahoo tickers
    :Parameters:
        tickers : str, list
            List of tickers to download
        period : str
            Valid periods: 1d,5d,1mo,3mo,6mo,1y,2y,5y,10y,ytd,max
            Default: '1mo' if start & end None
            Either Use period parameter or use start and end
        interval : str
            Valid intervals: 1m,2m,5m,15m,30m,60m,90m,1h,1d,5d,1wk,1mo,3mo
            Intraday data cannot extend last 60 days
            Note: 30m data is fetched from Yahoo as 15m then resampled, to work around a Yahoo API bug
        start: str
            Download start date string (YYYY-MM-DD) or _datetime, inclusive.
            Default is 99 years ago
            E.g. for start="2020-01-01", the first data point will be on "2020-01-01"
        end: str
            Download end date string (YYYY-MM-DD) or _datetime, exclusive.
            Default is now
            E.g. for end="2023-01-01", the last data point will be on "2022-12-31"
        group_by : str
            Group by 'ticker' or 'column' (default)
        prepost : bool
            Include Pre and Post market data in results?
            Default is False
        auto_adjust: bool
            Adjust all OHLC automatically? Default is True
        repair: bool
            Detect currency unit 100x mixups and attempt repair
            Default is False
        keepna: bool
            Keep NaN rows returned by Yahoo?
            Default is False
        actions: bool
            Download dividend + stock splits data. Default is False
        threads: bool / int
            How many threads to use for mass downloading. Default is True
        ignore_tz: bool
            When combining from different timezones, ignore that part of datetime.
            Default depends on interval. Intraday = False. Day+ = True.
            Also controls the returned index's timezone: if True, the index is
            tz-naive. If False (the intraday default), the index is converted
            to the most common exchange timezone among the requested tickers
            (before 1.4.0, this case always returned UTC instead; see CHANGELOG).
        rounding: bool
            Optional. Round prices to the precision suggested by Yahoo?
            Dividends, stock splits and capital gains are not rounded.
        timeout: None or float
            If not None stops waiting for a response after given number of
            seconds. (Can also be a fraction of a second e.g. 0.01)
        session: None or Session
            Optional. Pass your own session object to be used for all requests
        multi_level_index: bool
            Optional. Always return a MultiIndex DataFrame? Default is True
    """
    backend = current_backend()
    data = _download_impl(
        _DownloadCtx(),
        tickers, backend=backend, start=start, end=end, actions=actions, threads=threads,
        ignore_tz=ignore_tz, group_by=group_by, auto_adjust=auto_adjust,
        back_adjust=back_adjust, repair=repair, keepna=keepna, progress=progress,
        period=period, interval=interval, prepost=prepost, rounding=rounding,
        timeout=timeout, session=session, multi_level_index=multi_level_index,
    )
    return df_to_backend(data, backend=backend)


def _download_impl(ctx, tickers, backend, start=None, end=None, actions=False, threads=True,
                   ignore_tz=None, group_by='column', auto_adjust=True, back_adjust=False,
                   repair=False, keepna=False, progress=True, period=period_default, interval="1d",
                   prepost=False, rounding=False, timeout=10, session=None,
                   multi_level_index=True):
    if repair:
        # Raise once here, else every ticker fails in its thread and
        # download() returns an empty table.
        utils.require_repair_dependencies()

    logger = utils.get_yf_logger()
    session = session or new_session()

    YfData(session=session)

    if logger.isEnabledFor(logging.DEBUG):
        if threads:
            # multi-threaded log messages would interleave; serialize.
            logger.debug('Disabling multithreading because DEBUG logging enabled')
            threads = False
        if progress:
            progress = False

    if ignore_tz is None:
        ignore_tz = interval[-1] not in ('m', 'h')

    tickers = tickers if isinstance(
        tickers, (list, set, tuple)) else tickers.replace(',', ' ').split()

    _tickers_ = []
    for ticker in tickers:
        if utils.is_isin(ticker):
            isin = ticker
            ticker = utils.get_ticker_by_isin(ticker)
            ctx.isins[ticker] = isin
        _tickers_.append(ticker.upper())

    polars = backend == 'polars'
    tickers = list(dict.fromkeys(_tickers_) if polars else set(_tickers_))

    if progress:
        ctx.progress_bar = utils.ProgressBar(len(tickers), 'completed')

    if threads:
        if threads is True:
            # One thread per CPU core. os.cpu_count() returns None when it
            # cannot tell, so fall back to one thread.
            threads = min([len(tickers), os.cpu_count() or 1])
        # A pool per call, so this call's threads are capped and not shared
        # with concurrent calls.
        with ThreadPoolExecutor(max_workers=threads) as executor:
            futures = [
                executor.submit(_download_one_threaded, ctx, ticker, period=period, interval=interval,
                                start=start, end=end, prepost=prepost,
                                actions=actions, auto_adjust=auto_adjust,
                                back_adjust=back_adjust, repair=repair, keepna=keepna,
                                progress=(progress and i > 0),
                                rounding=rounding, timeout=timeout)
                for i, ticker in enumerate(tickers)
            ]
            for future in futures:
                future.result()
    else:
        for i, ticker in enumerate(tickers):
            _download_one(ctx, ticker, period=period, interval=interval,
                          start=start, end=end, prepost=prepost,
                          actions=actions, auto_adjust=auto_adjust,
                          back_adjust=back_adjust, repair=repair, keepna=keepna,
                          rounding=rounding, timeout=timeout)
            if progress:
                ctx.progress_bar.animate()

    if progress:
        ctx.progress_bar.completed()

    _log_errors(logger, ctx, 'download', 'downloads')

    if ignore_tz:
        for tkr, df in ctx.dfs.items():
            if df is not None and df.shape[0] > 0:
                df.index = df.index.tz_localize(None)
    ctx.dfs = reindex_dfs(ctx.dfs, ignore_tz)
    # Long-form output follows the request, not thread completion or column sort order.
    keys = tickers if polars else ctx.dfs.keys()
    data = _pd.concat(ctx.dfs, axis=1, sort=True, keys=keys, names=['Ticker', 'Price'])
    data = data.rename(columns=ctx.isins)

    if polars:
        if data.empty:
            data.index.name = 'Datetime' if interval[-1] in ('m', 'h') else 'Date'
        return data

    if group_by == 'column' and isinstance(data.columns, _pd.MultiIndex):
        data.columns = data.columns.swaplevel(0, 1)
        data = data.sort_index(level=0, axis=1)

    if not multi_level_index and len(tickers) == 1:
        data = data.droplevel('Ticker', axis=1).rename_axis(None, axis=1)

    return data


def _attr_impl(ctx, tickers, attr_name, threads=True, progress=False):
    """Fetch one Ticker attribute (e.g. 'info', 'calendar') for many tickers.

    `tickers` maps symbol -> Ticker, so each fetched value stays cached on its
    Ticker object. Returns a dict symbol -> value, with None for failures.
    Merging the values into one object is left to the caller, because only
    that part depends on the attribute.
    """
    logger = utils.get_yf_logger()

    if not isinstance(getattr(Ticker, attr_name, None), property):
        raise ValueError(f"'{attr_name}' is not a Ticker attribute")

    if logger.isEnabledFor(logging.DEBUG):
        if threads:
            # multi-threaded log messages would interleave; serialize.
            logger.debug('Disabling multithreading because DEBUG logging enabled')
            threads = False
        if progress:
            progress = False

    if progress:
        ctx.progress_bar = utils.ProgressBar(len(tickers), 'completed')

    if threads is True:
        threads = min([len(tickers), _ATTR_MAX_THREADS])
    if threads and threads > 1:
        # A pool per call, so this call's threads are capped and not shared
        # with concurrent calls.
        with ThreadPoolExecutor(max_workers=threads) as executor:
            futures = [executor.submit(_attr_one, ctx, sym, tkr, attr_name)
                       for sym, tkr in tickers.items()]
            for _ in as_completed(futures):
                if progress:
                    ctx.progress_bar.animate()
    else:
        for sym, tkr in tickers.items():
            _attr_one(ctx, sym, tkr, attr_name)
            if progress:
                ctx.progress_bar.animate()

    if progress:
        ctx.progress_bar.completed()

    _log_errors(logger, ctx, f'{attr_name} fetch', f'{attr_name} fetches')

    return {sym: ctx.results[sym] for sym in tickers}


def _merge_info(results):
    # Keep the type of Ticker.info: a failed fetch becomes {} not None
    return {sym: info or {} for sym, info in results.items()}


def _merge_calendars(results):
    # One row per ticker, so e.g. earnings dates can be compared across tickers.
    # A failed or empty calendar becomes a row of NaN.
    rows = [cal or {} for cal in results.values()]
    return _pd.DataFrame(rows, index=_pd.Index(list(results), name='Ticker'))


# Only the merge differs between attributes. Any attribute not listed here
# is returned as a dict symbol -> value.
_ATTR_MERGERS = {
    'info': _merge_info,
    'calendar': _merge_calendars,
}


def _merge_attr(attr_name, results):
    merge = _ATTR_MERGERS.get(attr_name)
    return results if merge is None else merge(results)


def _log_errors(logger, ctx, singular, plural):
    if not ctx.errors:
        return

    logger.error('\n%.f Failed %s:' % (
        len(ctx.errors), plural if len(ctx.errors) > 1 else singular))

    errors = {}
    for ticker, err in ctx.errors.items():
        err = err.replace(f'${ticker}: ', '')
        errors.setdefault(err, []).append(ticker)
    for err, syms in errors.items():
        logger.error(f'{syms}: ' + err)

    tbs = {}
    for ticker, tb in ctx.tracebacks.items():
        tb = tb.replace(f'${ticker}: ', '')
        tbs.setdefault(tb, []).append(ticker)
    for tb, syms in tbs.items():
        logger.debug(f'{syms}: ' + tb)

def reindex_dfs(dfs, ignore_tz):
    if ignore_tz:
        for tkr in dfs.keys():
            if (dfs[tkr] is not None) and (not dfs[tkr].empty):
                dfs[tkr].index = dfs[tkr].index.tz_localize(None)
    else:
        # Align each df to most common timezone.
        # Compare strings since np.unique can't handle tz objects
        tzs = [str(df.index.tz) for df in dfs.values() if df is not None and not df.empty]
        if tzs:
            # Find most common timezone
            unique_tzs, counts = _np.unique(tzs, return_counts=True)
            tz_mode = unique_tzs[counts.argmax()]
            for tkr in dfs.keys():
                if (dfs[tkr] is not None) and (not dfs[tkr].empty):
                    dfs[tkr].index = dfs[tkr].index.tz_convert(tz_mode)

    idx = None
    for df in dfs.values():
        if df is not None and not df.empty:
            idx = df.index if idx is None else idx.union(df.index)
    if idx is None:
        idx = _pd.DatetimeIndex([])
    for key, df in dfs.items():
        dfs[key] = df.reindex(idx)

    return dfs

def _download_one_threaded(ctx, ticker, start=None, end=None,
                           auto_adjust=False, back_adjust=False, repair=False,
                           actions=False, progress=True, period=None,
                           interval="1d", prepost=False,
                           keepna=False, rounding=False, timeout=10):
    _download_one(ctx, ticker, start, end, auto_adjust, back_adjust, repair,
                  actions, period, interval, prepost, rounding,
                  keepna, timeout)
    if progress:
        ctx.progress_bar.animate()


def _download_one(ctx, ticker, start=None, end=None,
                  auto_adjust=False, back_adjust=False, repair=False,
                  actions=False, period=None, interval="1d",
                  prepost=False, rounding=False,
                  keepna=False, timeout=10):
    data = None
    sym = ticker.upper()

    backup = YfConfig.network.hide_exceptions
    YfConfig.network.hide_exceptions = False
    try:
        tkr = Ticker(ticker)
        data = tkr._history_pd(
            period=period, interval=interval,
            start=start, end=end, prepost=prepost,
            actions=actions, auto_adjust=auto_adjust,
            back_adjust=back_adjust, repair=repair,
            rounding=rounding, keepna=keepna, timeout=timeout
        )
        with ctx.lock:
            ctx.dfs[sym] = data
            # PriceHistory records soft errors (e.g. delisted, missing tz)
            # without raising; surface them so download() can log them.
            ph = tkr._price_history
            if ph is not None and ph._last_error is not None:
                ctx.errors[sym] = ph._last_error
    except Exception as e:
        with ctx.lock:
            ctx.dfs[sym] = utils.empty_df()
            ctx.errors[sym] = repr(e)
            ctx.tracebacks[sym] = traceback.format_exc()

    YfConfig.network.hide_exceptions = backup

    return data


def _attr_one(ctx, sym, tkr, attr_name):
    if ctx.rate_limited:
        # Once Yahoo rate-limits, more requests only extend the block.
        # Values already fetched stay cached on each Ticker, so a later
        # call only fetches the skipped ones.
        with ctx.lock:
            ctx.results[sym] = None
            ctx.errors[sym] = 'Skipped because Yahoo rate-limited an earlier request'
        return None

    try:
        value = getattr(tkr, attr_name)
        with ctx.lock:
            ctx.results[sym] = value
    except Exception as e:
        with ctx.lock:
            if isinstance(e, YFRateLimitError):
                ctx.rate_limited = True
            ctx.results[sym] = None
            ctx.errors[sym] = repr(e)
            ctx.tracebacks[sym] = traceback.format_exc()

    return ctx.results[sym]
