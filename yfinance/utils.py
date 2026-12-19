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

import datetime as _datetime
import importlib.util
import logging
import re as _re
import sys as _sys
import threading
from functools import wraps
from typing import List, Optional
import warnings

import numpy as _np
import pandas as _pd
from pandas.api.types import is_float_dtype
import pytz as _tz
from dateutil.relativedelta import relativedelta
from pytz import UnknownTimeZoneError

from yfinance import const
from yfinance.exceptions import YFException
from yfinance.config import YfConfig

# Use the third-party ``frozendict`` package if installed; otherwise fall
# back to a small pure-Python equivalent (PEP 814).
try:
    from frozendict import frozendict  # type: ignore[import-not-found]
except ImportError:
    class frozendict(dict):  # type: ignore[no-redef]
        """Hashable, read-only ``dict`` used as an ``lru_cache`` key."""
        __slots__ = ()

        def __hash__(self):  # type: ignore[override]
            return hash(frozenset(self.items()))

        def __setitem__(self, *args, **kwargs):
            raise TypeError(f"'{type(self).__name__}' object doesn't support item assignment")

        def __delitem__(self, *args, **kwargs):
            raise TypeError(f"'{type(self).__name__}' object doesn't support item deletion")

        def _readonly(self, *_args, **_kwargs):
            raise AttributeError(f"'{type(self).__name__}' object is read-only")

        pop = _readonly  # type: ignore[assignment]
        popitem = _readonly  # type: ignore[assignment]
        clear = _readonly  # type: ignore[assignment]
        update = _readonly  # type: ignore[assignment]
        setdefault = _readonly  # type: ignore[assignment]


# Logging
# Note: most of this logic is adding indentation with function depth,
#       so that DEBUG log is readable.
class IndentLoggerAdapter(logging.LoggerAdapter):
    def process(self, msg, kwargs):
        if get_yf_logger().isEnabledFor(logging.DEBUG):
            i = ' ' * self.extra['indent']
            if not isinstance(msg, str):
                msg = str(msg)
            msg = '\n'.join([i + m for m in msg.split('\n')])
        return msg, kwargs


_indentation_level = threading.local()


class IndentationContext:
    def __init__(self, increment=1):
        self.increment = increment

    def __enter__(self):
        _indentation_level.indent = getattr(_indentation_level, 'indent', 0) + self.increment

    def __exit__(self, exc_type, exc_val, exc_tb):
        _indentation_level.indent -= self.increment


def get_indented_logger(name=None):
    # Never cache the returned value! Will break indentation.
    return IndentLoggerAdapter(logging.getLogger(name), {'indent': getattr(_indentation_level, 'indent', 0)})


def log_indent_decorator(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        logger = get_indented_logger('yfinance')
        logger.debug(f'Entering {func.__name__}()')

        with IndentationContext():
            result = func(*args, **kwargs)

        logger.debug(f'Exiting {func.__name__}()')
        return result

    return wrapper


class MultiLineFormatter(logging.Formatter):
    # The 'fmt' formatting further down is only applied to first line
    # of log message, specifically the padding after %level%.
    # For multi-line messages, need to manually copy over padding.
    def __init__(self, fmt):
        super().__init__(fmt)
        # Extract amount of padding
        match = _re.search(r'%\(levelname\)-(\d+)s', fmt)
        self.level_length = int(match.group(1)) if match else 0

    def format(self, record):
        original = super().format(record)
        lines = original.split('\n')
        levelname = lines[0].split(' ')[0]
        if len(lines) <= 1:
            return original
        else:
            # Apply padding to all lines below first
            formatted = [lines[0]]
            if self.level_length == 0:
                padding = ' ' * len(levelname)
            else:
                padding = ' ' * self.level_length
            padding += ' '  # +1 for space between level and message
            formatted.extend(padding + line for line in lines[1:])
            return '\n'.join(formatted)


yf_logger = None
yf_log_indented = False


class YFLogFormatter(logging.Filter):
    # Help be consistent with structuring YF log messages
    def filter(self, record):
        msg = record.msg
        if hasattr(record, 'yf_cat'):
            msg = f"{record.yf_cat}: {msg}"
        if hasattr(record, 'yf_interval'):
            msg = f"{record.yf_interval}: {msg}"
        if hasattr(record, 'yf_symbol'):
            msg = f"{record.yf_symbol}: {msg}"
        record.msg = msg
        return True


def get_yf_logger():
    global yf_logger
    global yf_log_indented

    if yf_log_indented and not YfConfig.debug.logging:
        _disable_debug_mode()
    elif YfConfig.debug.logging and not yf_log_indented:
        _enable_debug_mode()

    if yf_log_indented:
        yf_logger = get_indented_logger('yfinance')
    elif yf_logger is None:
        yf_logger = logging.getLogger('yfinance')
        yf_logger.addFilter(YFLogFormatter())
    return yf_logger


def enable_debug_mode():
    warnings.warn("enable_debug_mode() is replaced by: yf.config.debug.logging = True (or False to disable)", DeprecationWarning, stacklevel=2)
    _enable_debug_mode()

def _enable_debug_mode():
    global yf_logger
    global yf_log_indented
    if not yf_log_indented:
        yf_logger = logging.getLogger('yfinance')
        yf_logger.setLevel(logging.DEBUG)
        if yf_logger.handlers is None or len(yf_logger.handlers) == 0:
            h = logging.StreamHandler()
            # Ensure different level strings don't interfere with indentation
            formatter = MultiLineFormatter(fmt='%(levelname)-8s %(message)s')
            h.setFormatter(formatter)
            yf_logger.addHandler(h)
        yf_log_indented = True


def _disable_debug_mode():
    global yf_logger
    global yf_log_indented
    if yf_log_indented:
        logging.getLogger('yfinance').setLevel(logging.NOTSET)
        yf_logger = None
        yf_log_indented = False


def is_isin(string):
    return bool(_re.match("^([A-Z]{2})([A-Z0-9]{9})([0-9])$", string))


def get_all_by_isin(isin):
    if not is_isin(isin):
        raise ValueError("Invalid ISIN number")

    # Deferred this to prevent circular imports
    from .search import Search

    search = Search(query=isin, max_results=1)

    # Extract the first quote and news
    ticker = search.quotes[0] if search.quotes else {}
    news = search.news

    return {
        'ticker': {
            'symbol': ticker.get('symbol', ''),
            'shortname': ticker.get('shortname', ''),
            'longname': ticker.get('longname', ''),
            'type': ticker.get('quoteType', ''),
            'exchange': ticker.get('exchDisp', ''),
        },
        'news': news
    }


def get_ticker_by_isin(isin):
    data = get_all_by_isin(isin)
    return data.get('ticker', {}).get('symbol', '')


def get_info_by_isin(isin):
    data = get_all_by_isin(isin)
    return data.get('ticker', {})


def get_news_by_isin(isin):
    data = get_all_by_isin(isin)
    return data.get('news', {})


def empty_df(index=None):
    if index is None:
        index = []
    empty = _pd.DataFrame(index=index, data={
        'Open': _np.nan, 'High': _np.nan, 'Low': _np.nan,
        'Close': _np.nan, 'Adj Close': _np.nan, 'Volume': _np.nan})
    empty.index.name = 'Date'
    return empty


def camel2title(strings: List[str], sep: str = ' ', acronyms: Optional[List[str]] = None) -> List[str]:
    if isinstance(strings, str) or not hasattr(strings, '__iter__'):
        raise TypeError("camel2title() 'strings' argument must be iterable of strings")
    if len(strings) == 0:
        return strings
    if not isinstance(strings[0], str):
        raise TypeError("camel2title() 'strings' argument must be iterable of strings")
    if not isinstance(sep, str) or len(sep) != 1:
        raise ValueError(f"camel2title() 'sep' argument = '{sep}' must be single character")
    if _re.match("[a-zA-Z0-9]", sep):
        raise ValueError(f"camel2title() 'sep' argument = '{sep}' cannot be alpha-numeric")
    if _re.escape(sep) != sep and sep not in {' ', '-'}:
        # Permit some exceptions, I don't understand why they get escaped
        raise ValueError(f"camel2title() 'sep' argument = '{sep}' cannot be special character")

    pat = "([a-z])([A-Z])"
    rep = rf"\g<1>{sep}\g<2>"
    if acronyms is None:
        return [_re.sub(pat, rep, s).title() for s in strings]

    # Handling acronyms requires more care. Assumes Yahoo returns acronym strings upper-case
    if isinstance(acronyms, str) or not hasattr(acronyms, '__iter__') or not isinstance(acronyms[0], str):
        raise TypeError("camel2title() 'acronyms' argument must be iterable of strings")
    for a in acronyms:
        if not _re.match("^[A-Z]+$", a):
            raise ValueError(f"camel2title() 'acronyms' argument must only contain upper-case, but '{a}' detected")

    # Insert 'sep' between lower-then-upper-case
    strings = [_re.sub(pat, rep, s) for s in strings]

    # Insert 'sep' after acronyms
    for a in acronyms:
        pat = f"({a})([A-Z][a-z])"
        strings = [_re.sub(pat, rep, s) for s in strings]

    # Apply str.title() to non-acronym words
    return [sep.join(word if word in acronyms else word.title() for word in s.split(sep))
            for s in strings]


def snake_case_2_camelCase(s):
    first, *rest = s.split('_')
    return first + ''.join(x.title() for x in rest)


def _parse_user_dt(dt, exchange_tz=_tz.utc):
    if isinstance(dt, (int, _np.integer)):
        dt = _pd.Timestamp(int(dt), unit="s", tz=exchange_tz)
    else:
        # Convert str/date -> datetime, set tzinfo=exchange, get timestamp:
        if isinstance(dt, _np.datetime64):
            # Read like a naive datetime below, i.e. in the exchange's timezone
            dt = _pd.Timestamp(dt)
        if isinstance(dt, str):
            dt = _datetime.datetime.strptime(str(dt), '%Y-%m-%d')
        if isinstance(dt, _datetime.date) and not isinstance(dt, _datetime.datetime):
            dt = _datetime.datetime.combine(dt, _datetime.time(0))
        if isinstance(dt, _datetime.datetime):
            if dt.tzinfo is None:
                # Assume user is referring to exchange's timezone
                dt = _pd.Timestamp(dt).tz_localize(exchange_tz, nonexistent='shift_forward')
            else:
                dt = _pd.Timestamp(dt).tz_convert(exchange_tz)
        else: # if we reached here, then it hasn't been any known type
            raise ValueError(f"Unable to parse input dt {dt} of type {type(dt)}")
    return dt


def _interval_to_timedelta(interval):
    if interval[-1] == "d":
        return relativedelta(days=int(interval[:-1]))
    elif interval[-2:] == "wk":
        return relativedelta(weeks=int(interval[:-2]))
    elif interval[-2:] == "mo":
        return relativedelta(months=int(interval[:-2]))
    elif interval[-1] == "y":
        return relativedelta(years=int(interval[:-1]))
    elif interval[-1] in ("m", "h"):
        # Minute intervals e.g. "1m", "30m", "90m". Pass the value and an
        # explicit unit rather than a keyword like minutes=, because on
        # pandas 2.x + numpy>=2.5 even the keyword form emits the
        # "'generic' unit for NumPy timedelta is deprecated" warning; only
        # the (value, unit=...) form is silent.
        return _pd.Timedelta(int(interval[:-1]), unit=interval[-1])
    else:
        return _pd.Timedelta(interval)


def is_valid_period_format(period):
    """Check if the provided period has a valid format."""
    if period is None:
        return False

    # Regex pattern to match valid period formats like '1d', '2wk', '3mo', '1y'
    valid_pattern = r"^[1-9]\d*(d|wk|mo|y)$"
    return bool(_re.match(valid_pattern, period))


def _adjust_prices(data, *, adjust_close):
    ratio = data["Adj Close"] / data["Close"]
    if adjust_close:
        ratio = ratio.to_numpy()

    # Recompute the adjusted OHLC columns, even when supplied by the caller.
    df = data.drop(columns=["Adj Close", "Adj Open", "Adj High", "Adj Low"], errors="ignore")
    for col in ("Open", "High", "Low"):
        df[col] = data[col] * ratio
    if adjust_close:
        df["Close"] = data["Adj Close"]
    return df


def auto_adjust(data):
    return _adjust_prices(data, adjust_close=True)


def back_adjust(data):
    """ back-adjusted data to mimic true historical prices """
    return _adjust_prices(data, adjust_close=False)


def parse_quotes(data):
    timestamps = data["timestamp"]
    ohlc = data["indicators"]["quote"][0]
    volumes = ohlc["volume"]
    opens = ohlc["open"]
    closes = ohlc["close"]
    lows = ohlc["low"]
    highs = ohlc["high"]

    adjclose = closes
    if "adjclose" in data["indicators"]:
        adjclose = data["indicators"]["adjclose"][0]["adjclose"]

    quotes = _pd.DataFrame({"Open": opens,
                            "High": highs,
                            "Low": lows,
                            "Close": closes,
                            "Adj Close": adjclose,
                            "Volume": volumes})
    quotes.index = _pd.to_datetime(timestamps, unit="s")
    quotes = quotes.sort_index()
    for c in const._PRICE_COLNAMES_:
        if not is_float_dtype(quotes[c].dtype):
            # Only seen when Adj Close contains Infinity.
            quotes[c] = quotes[c].astype('float')
    return quotes


def _parse_action(events, key: str, column: str) -> _pd.DataFrame:
    if key not in events or not len(events[key]):
        return _pd.DataFrame(columns=_pd.Index([column]), index=_pd.DatetimeIndex([]))

    df = _pd.DataFrame(list(events[key].values())).set_index("date")
    df.index = _pd.to_datetime(df.index, unit="s")
    df = df.sort_index()
    if key == "splits":
        df[column] = df["numerator"] / df["denominator"]
        return df.loc[:, [column]]
    if key == "capitalGains":
        df.columns = [column]
        return df

    if 'currency' in df.columns and (df['currency'] == '').all():
        df = df.drop(columns='currency')
    return df.rename(columns={'amount': column})


def parse_actions(data):
    events = data.get("events", {})
    dividends = _parse_action(events, "dividends", "Dividends")
    capital_gains = _parse_action(events, "capitalGains", "Capital Gains")
    splits = _parse_action(events, "splits", "Stock Splits")
    return dividends, splits, capital_gains


def set_df_tz(df, interval, tz):
    if df.index.tz is None:
        df.index = df.index.tz_localize("UTC")
    df.index = df.index.tz_convert(tz)
    return df


def require_repair_dependencies():
    # Price repair needs packages that only install with the 'repair' extra.
    # Check up front, so the user is told what to install instead of
    # hitting a bare ModuleNotFoundError part-way through a repair.
    missing = [pkg for module, pkg in (("scipy", "scipy"), ("sklearn", "scikit-learn"))
               if importlib.util.find_spec(module) is None]
    if missing:
        raise ImportError(
            f"Price repair (repair=True) requires {' and '.join(missing)}. "
            "Install with: pip install 'yfinance[repair]'")


def fix_Yahoo_returning_prepost_unrequested(quotes, interval, tradingPeriods):
    # Sometimes Yahoo returns post-market data despite not requesting it.
    # Normally happens on half-day early closes.
    #
    # And sometimes returns pre-market data despite not requesting it.
    # E.g. some London tickers.
    tps_df = tradingPeriods.copy()
    tps_df["_date"] = tps_df.index.date
    quotes["_date"] = quotes.index.date
    idx = quotes.index.copy()
    quotes = quotes.merge(tps_df, how="left")
    quotes.index = idx
    # "end" = end of regular trading hours (including any auction)
    f_drop = quotes.index >= quotes["end"]
    td = _interval_to_timedelta(interval)
    f_drop = f_drop | (quotes.index + td <= quotes["start"])
    if f_drop.any():
        quotes = quotes[~f_drop]
    quotes = quotes.drop(["_date", "start", "end"], axis=1)
    return quotes


def _dts_in_same_interval(dt1, dt2, interval, *, week_anchor: Optional[_datetime.date] = None):
    # Check if second date dt2 in interval starting at dt1

    if interval == '1d':
        last_rows_same_interval = dt1.date() == dt2.date()
    elif interval == "1wk":
        if week_anchor is not None:
            # The anchor is a week start in the timestamps' local calendar.
            # Count calendar days so DST doesn't shift a weekly boundary.
            week1 = (dt1.date() - week_anchor).days // 7
            week2 = (dt2.date() - week_anchor).days // 7
            return dt1 <= dt2 and week1 == week2

        # A holiday can move the first bar to Tuesday or later. A rolling
        # seven-day window would then include Monday from the next week.
        last_rows_same_interval = dt1 <= dt2 and dt1.isocalendar()[:2] == dt2.isocalendar()[:2]
    elif interval == "1mo":
        last_rows_same_interval = dt1.month == dt2.month and dt1.year == dt2.year
    elif interval == "3mo":
        shift = (dt1.month % 3) - 1
        q1 = (dt1.month - shift - 1) // 3 + 1
        q2 = (dt2.month - shift - 1) // 3 + 1
        year_diff = dt2.year - dt1.year
        quarter_diff = q2 - q1 + 4*year_diff
        last_rows_same_interval = quarter_diff == 0
    elif interval[-1] == "d":
        # Multi-day intervals e.g. "5d". _interval_to_timedelta() returns a
        # relativedelta for day intervals, which cannot be compared with the
        # Timedelta (dt2 - dt1) and raises TypeError, so build a Timedelta
        # directly. unit="D" rather than days=... keeps the numpy>=2.5
        # "generic unit" deprecation warning silent.
        last_rows_same_interval = (dt2 - dt1) < _pd.Timedelta(int(interval[:-1]), unit="D")
    else:
        last_rows_same_interval = (dt2 - dt1) < _interval_to_timedelta(interval)
    return last_rows_same_interval


def _currency_divisor(currency):
    # Kuwaiti dinars are divided into 1000 fils, unlike e.g. 100 pence per pound.
    return 1000 if currency == 'KWF' else 100


def fix_Yahoo_returning_live_separate(quotes, interval, tz_exchange, prepost, repair=False, currency=None):
    # Yahoo bug fix. If market is open today then Yahoo normally returns
    # todays data as a separate row from rest-of week/month interval in above row.
    # Seems to depend on what exchange e.g. crypto OK.
    # Fix = merge them together

    if interval[-1] not in ['m', 'h']:
        prepost = False

    dropped_row = None
    if len(quotes) > 1:
        dt1 = quotes.index[-1]
        dt2 = quotes.index[-2]
        if quotes.index.tz is None:
            dt1 = dt1.tz_localize("UTC")
            dt2 = dt2.tz_localize("UTC")
        dt1 = dt1.tz_convert(tz_exchange)
        dt2 = dt2.tz_convert(tz_exchange)
        if interval == "1d":
            # Similar bug in daily data except most data is simply duplicated
            # - exception is volume, *slightly* greater on final row (and matches website)
            if dt1.date() == dt2.date():
                # Last two rows are on same day. Drop second-to-last row
                dropped_row = quotes.iloc[-2]
                quotes = _pd.concat([quotes.iloc[:-2], quotes.iloc[-1:]])
        else:
            if _dts_in_same_interval(dt2, dt1, interval):
                # Last two rows are within same interval
                idx1 = quotes.index[-1]
                idx2 = quotes.index[-2]
                if idx1 == idx2:
                    # Yahoo returning last interval duplicated, which means
                    # Yahoo is not returning live data (phew!)
                    return quotes, None

                if prepost:
                    # Possibly dt1 is just start of post-market
                    if dt1.second == 0:
                        # assume post-market interval
                        return quotes, None

                ss = quotes['Stock Splits'].iloc[-2:].replace(0,1).prod()
                if repair:
                    # First, check if one row is ~100x the other. A £/pence mixup on LSE.
                    # Avoid if a stock split near 100
                    currency_divide = _currency_divisor(currency)
                    if abs(ss/currency_divide-1) > 0.25:
                        ratio = quotes.loc[idx1, const._PRICE_COLNAMES_] / quotes.loc[idx2, const._PRICE_COLNAMES_]
                        if ((ratio/currency_divide-1).abs() < 0.05).all():
                            # newer prices are 100x (1000x for KWF)
                            for c in const._PRICE_COLNAMES_:
                                quotes.loc[idx2, c] *= currency_divide
                        elif((ratio*currency_divide-1).abs() < 0.05).all():
                            # newer prices are 0.01x (0.001x for KWF)
                            for c in const._PRICE_COLNAMES_:
                                quotes.loc[idx2, c] /= currency_divide

                if _np.isnan(quotes.loc[idx2, "Open"]):
                    quotes.loc[idx2, "Open"] = quotes["Open"].iloc[-1]
                # Note: nanmax() & nanmin() ignores NaNs, but still need to check not all are NaN to avoid warnings
                for col, combine in (("High", _np.nanmax), ("Low", _np.nanmin)):
                    if _np.isnan(quotes[col].iloc[-1]):
                        continue
                    quotes.loc[idx2, col] = combine([quotes[col].iloc[-1], quotes[col].iloc[-2]])
                    adj = f"Adj {col}"
                    if adj in quotes.columns:
                        quotes.loc[idx2, adj] = combine([quotes[adj].iloc[-1], quotes[adj].iloc[-2]])

                quotes.loc[idx2, "Close"] = quotes["Close"].iloc[-1]
                if "Adj Close" in quotes.columns:
                    quotes.loc[idx2, "Adj Close"] = quotes["Adj Close"].iloc[-1]
                quotes.loc[idx2, "Volume"] += quotes["Volume"].iloc[-1]
                quotes.loc[idx2, "Dividends"] += quotes["Dividends"].iloc[-1]
                if "Capital Gains" in quotes.columns:
                    quotes.loc[idx2, "Capital Gains"] += quotes["Capital Gains"].iloc[-1]
                if ss != 1.0:
                    quotes.loc[idx2, "Stock Splits"] = ss
                dropped_row = quotes.iloc[-1]
                quotes = quotes.drop(quotes.index[-1])

    return quotes, dropped_row


def _event_indices(prices, events, td):
    # Each event belongs to the interval starting at the preceding price.
    # searchsorted already maps events before the first price to -1.
    indices = _np.searchsorted(prices, events, side='right') - 1
    indices[events >= prices[-1] + td] = -1
    return indices


def safe_merge_dfs(df_main, df_sub, interval):
    if df_main.empty:
        return df_main

    data_cols = [c for c in df_sub.columns if c not in df_main]
    data_col = data_cols[0]

    df_main = df_main.sort_index()
    intraday = interval.endswith(('m', 'h', 's'))

    if intraday:
        # An event before market open belongs to the first bar of that date.
        price_dates = df_main.index.date
        event_dates = df_sub.index.date
        in_range = (event_dates >= price_dates[0]) & (event_dates <= price_dates[-1])
        if not in_range.all():
            df_sub = df_sub[in_range]
            if df_sub.empty:
                df_main[data_col] = 0.0
                return df_main
            event_dates = event_dates[in_range]
        indices = _np.searchsorted(price_dates, event_dates, side='left')
    else:
        td = _interval_to_timedelta(interval)
        indices = _event_indices(df_main.index, df_sub.index, td)
        out_of_range = indices == -1
        if out_of_range.any():
            # Daily: include all missing dates. Longer intervals: only add
            # events in the interval immediately following the last price.
            dates = df_sub.index[out_of_range]
            if interval != '1d':
                start = df_main.index[-1] + td
                dates = dates[(start <= dates) & (dates < start + td)]
            if len(dates):
                for dt in dates:
                    get_yf_logger().debug(f"Adding out-of-range {data_col} @ {dt.date()} in new prices row of NaNs")
                rows = _pd.DataFrame({**dict.fromkeys(const._PRICE_COLNAMES_, _np.nan), 'Volume': 0},
                                     index=dates.rename(None))
                df_main = _pd.concat([df_main, rows], sort=True).sort_index()
                indices = _event_indices(df_main.index, df_sub.index, td)
                out_of_range = indices == -1

            if out_of_range.any():
                if interval in ['1d', '1wk']:
                    raise YFException(f"The following '{data_col}' events are out-of-range, did not expect with interval {interval}: {df_sub.index[out_of_range]}")
                get_yf_logger().debug(f'Discarding these {data_col} events:' + '\n' + str(df_sub[out_of_range]))
                df_sub = df_sub[~out_of_range].copy()
                indices = indices[~out_of_range]

    def _reindex_events(df, new_index, data_col_name):
        if new_index.is_unique:
            # No duplicates, easy
            df.index = new_index
            return df

        # Duplicates within periods: add distributions, multiply splits.
        if data_col_name in ["Dividends", "Capital Gains"]:
            df = df.groupby(new_index).sum()
        elif data_col_name == "Stock Splits":
            df = df.groupby(new_index).prod()
        else:
            raise YFException(f"New index contains duplicates but unsure how to aggregate for '{data_col_name}'")
        df.index.name = None
        return df

    new_index = df_main.index[indices]
    df_sub = _reindex_events(df_sub, new_index, data_col)

    df = df_main.join(df_sub)
    f_na = df[data_col].isna()
    data_lost = sum(~f_na) < df_sub.shape[0]
    if data_lost:
        raise YFException('Data was lost in merge, investigate')

    return df


def fix_Yahoo_dst_issue(df, interval):
    if interval in ["1d", "1w", "1wk"]:
        # These intervals should start at time 00:00. But for some combinations of date and timezone,
        # Yahoo has time off by few hours (e.g. Brazil 23:00 around Jan-2022). Suspect DST problem.
        # The clue is (a) minutes=0 and (b) hour near 0.
        # Obviously Yahoo meant 00:00, so ensure this doesn't affect date conversion:
        f_pre_midnight = (df.index.minute == 0) & (df.index.hour.isin([22, 23]))
        dst_error_hours = _np.array([0] * df.shape[0])
        dst_error_hours[f_pre_midnight] = 24 - df.index[f_pre_midnight].hour
        df.index += _pd.to_timedelta(dst_error_hours, 'h')
    return df


def is_valid_timezone(tz: str) -> bool:
    try:
        _tz.timezone(tz)
    except UnknownTimeZoneError:
        return False
    return True


def _trading_periods(periods):
    df = _pd.DataFrame.from_records(_np.hstack(periods))
    return df.drop(["timezone", "gmtoffset"], axis=1)


def format_history_metadata(md):
    if not isinstance(md, dict) or 'exchangeTimezoneName' not in md:
        return md

    tz = md["exchangeTimezoneName"]

    for k in ["firstTradeDate", "regularMarketTime"]:
        if isinstance(md.get(k), int):
            md[k] = _pd.to_datetime(md[k], unit='s', utc=True).tz_convert(tz)

    if "currentTradingPeriod" in md:
        for m in ["regular", "pre", "post"]:
            if m in md["currentTradingPeriod"] and isinstance(md["currentTradingPeriod"][m]["start"], int):
                for t in ["start", "end"]:
                    md["currentTradingPeriod"][m][t] = \
                            _pd.to_datetime(md["currentTradingPeriod"][m][t], unit='s', utc=True).tz_convert(tz)
                del md["currentTradingPeriod"][m]["gmtoffset"]
                del md["currentTradingPeriod"][m]["timezone"]

    if "tradingPeriods" in md:
        tps = md["tradingPeriods"]
        if isinstance(tps, (list, dict)) and tps != {"pre": [], "post": []}:
            if isinstance(tps, list):
                # Only regular times
                df = _trading_periods(tps)
                cols = ["start", "end"]
            else:
                # Includes pre- and post-market
                pre_df = _trading_periods(tps["pre"]).rename(columns={"start": "pre_start", "end": "pre_end"})
                post_df = _trading_periods(tps["post"]).rename(columns={"start": "post_start", "end": "post_end"})
                cols = ["pre_start", "pre_end", "start", "end", "post_start", "post_end"]
                df = _trading_periods(tps["regular"]).join(pre_df).join(post_df)[cols]

            for c in cols:
                timestamps = _pd.to_datetime(df[c], unit='s', utc=True)
                df[c] = _pd.DatetimeIndex(timestamps).tz_convert(tz)

            df.index = _pd.to_datetime(df["start"].dt.date)
            df.index = df.index.tz_localize(tz)
            df.index.name = "Date"

            md["tradingPeriods"] = df

    return md


class ProgressBar:
    def __init__(self, iterations, text='completed'):
        self.text = text
        self.iterations = iterations
        self.fill_char = '*'
        self.width = 50
        self.__update_amount(0)
        self.elapsed = 1

    def completed(self):
        if self.elapsed > self.iterations:
            self.elapsed = self.iterations
        self.update_iteration(1)
        print('\r' + str(self), end='', file=_sys.stderr)
        _sys.stderr.flush()
        print("", file=_sys.stderr)

    def animate(self, iteration=None):
        self.elapsed += 1 if iteration is None else iteration

        print('\r' + str(self), end='', file=_sys.stderr)
        _sys.stderr.flush()
        self.update_iteration()

    def update_iteration(self, val=None):
        val = val if val is not None else self.elapsed / float(self.iterations)
        self.__update_amount(val * 100.0)
        self.prog_bar += f"  {self.elapsed} of {self.iterations} {self.text}"

    def __update_amount(self, new_amount):
        percent_done = int(round((new_amount / 100.0) * 100.0))
        all_full = self.width - 2
        num_hashes = int(round((percent_done / 100.0) * all_full))
        self.prog_bar = '[' + self.fill_char * num_hashes + ' ' * (all_full - num_hashes) + ']'
        pct_place = (len(self.prog_bar) // 2) - len(str(percent_done))
        pct_string = f'{percent_done}%'
        self.prog_bar = self.prog_bar[0:pct_place] + (pct_string + self.prog_bar[pct_place + len(pct_string):])

    def __str__(self):
        return str(self.prog_bar)

def dynamic_docstring(placeholders: dict):
    """
    A decorator to dynamically update the docstring of a function or method.
    
    Args:
        placeholders (dict): A dictionary where keys are placeholder names and values are the strings to insert.
    """
    def decorator(func):
        if func.__doc__:
            docstring = func.__doc__
            # Replace each placeholder with its corresponding value
            for key, value in placeholders.items():
                docstring = docstring.replace(f"{{{key}}}", value)
            func.__doc__ = docstring
        return func
    return decorator

def _generate_table_configurations(title = None) -> str:
    import textwrap
    if title is None:
        title = "Permitted Keys/Values"
    table = textwrap.dedent(f"""
    .. list-table:: {title}
       :widths: 25 75
       :header-rows: 1

       * - Key
         - Values
    """)

    return table

def _format_table_values(values, bullets):
    if bullets and max(len(str(v)) for v in values) > 5:
        return '     -\n' + ''.join(f"       - {value}\n" for value in sorted(values))
    return "     - " + ', '.join(sorted(values)) + '\n'


def generate_list_table_from_dict(data: dict, bullets: bool=True, title: str=None) -> str:
    """
    Generate a list-table for the docstring showing permitted keys/values.
    """
    table = _generate_table_configurations(title)
    for k in sorted(data):
        table += f"   * - {k}\n" + _format_table_values(data[k], bullets)
    return table


def generate_list_table_from_dict_universal(data: dict, bullets: bool=True, title: str=None, concat_keys=[]) -> str:
    """
    Generate a list-table for the docstring showing permitted keys/values.
    """
    table = _generate_table_configurations(title)
    for k in data.keys():
        values = data[k]

        table += ' '*3 + f"* - {k}\n"
        if isinstance(values, dict):
            table_add = ''

            concat_short_lines = k in concat_keys

            if bullets:
                current_line = ''
                block_format = 'query' in values
                for i, k2 in enumerate(sorted(values)):
                    k2_values = values[k2]
                    k2_values_str = None
                    if isinstance(k2_values, set):
                        k2_values = list(k2_values)
                    elif isinstance(k2_values, dict) and len(k2_values) == 0:
                        k2_values = []
                    if isinstance(k2_values, list):
                        k2_values = sorted(k2_values)
                        all_scalar = all(isinstance(k2v, (int, float, str)) for k2v in k2_values)
                        if all_scalar:
                            k2_values_str = _re.sub(r"[{}\[\]']", "", str(k2_values))

                    if k2_values_str is None:
                        k2_values_str = str(k2_values)

                    if len(current_line) > 0 and (len(current_line) + len(k2_values_str) > 40):
                        # new line
                        table_add += current_line + '\n'
                        current_line = ''

                    if concat_short_lines:
                        if current_line == '':
                            current_line += ' '*5
                            if i == 0:
                                # Only add dash to first
                                current_line += "- "
                            else:
                                current_line += "  "
                            # Don't draw bullet points:
                            current_line += '| '
                        else:
                            current_line += '.  '
                        current_line += f"{k2}: " + k2_values_str
                    else:
                        table_add += ' '*5
                        if i == 0:
                            # Only add dash to first
                            table_add += "- "
                        else:
                            table_add += "  "

                        if '\n' in k2_values_str:
                            # Block format multiple lines
                            table_add += '| ' + f"{k2}: " + "\n"
                            k2_values_str_lines = k2_values_str.split('\n')
                            for j in range(len(k2_values_str_lines)):
                                line = k2_values_str_lines[j]
                                table_add += ' '*7 + '|' + ' '*5 + line
                                if j < len(k2_values_str_lines)-1:
                                    table_add += "\n"
                        else:
                            if block_format:
                                table_add += '| '
                            else:
                                table_add += '* '
                            table_add += f"{k2}: " + k2_values_str

                        table_add += "\n"
                if current_line != '':
                    table_add += current_line + '\n'
            else:
                table_add += ' '*5 + f"- {values}\n"

            table += table_add

        else:
            table += _format_table_values(values, bullets)

    return table
