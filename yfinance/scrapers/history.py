from yfinance._http import new_session
from math import isclose
import bisect
from collections import namedtuple
from collections.abc import Mapping
import datetime as _datetime
import dateutil as _dateutil
import logging
import numpy as np
from numpy.lib.stride_tricks import sliding_window_view
import pandas as pd
from pytz import AmbiguousTimeError, NonExistentTimeError
import time as _time
from typing import Callable, Optional, Union
import warnings

from yfinance import utils
from yfinance.config import YfConfig
from yfinance.const import _BASE_URL_, _PRICE_COLNAMES_, period_default, _SENTINEL_
from yfinance.exceptions import YFDataException, YFInvalidPeriodError, YFPricesMissingError, YFRateLimitError, YFTzMissingError

_CURRENCY_CONVERSIONS = {'GBp': 0.01, 'ZAc': 0.01, 'ILA': 0.01}  # GBp = pence, ZAc = South African cents, ILA = Israeli agorot

_INTERVAL_FREQ = {
    "1m": pd.offsets.Minute(1),
    "2m": pd.offsets.Minute(2),
    "5m": pd.offsets.Minute(5),
    "15m": pd.offsets.Minute(15),
    "30m": pd.offsets.Minute(30),
    "60m": pd.offsets.Minute(60),
    "90m": pd.offsets.Minute(90),
    "1h": pd.offsets.Hour(1),
    "1d": pd.offsets.BDay(),
    "1wk": pd.offsets.Week(weekday=0),
    "1mo": pd.offsets.MonthBegin(),
    "3mo": pd.offsets.QuarterBegin(),
}


_OHLC = _PRICE_COLNAMES_[:-1]
_INTERDAY_INTERVALS = ('1d', '1wk', '1mo', '3mo')
_MAJOR_CURRENCIES = {'GBp': 'GBP', 'ZAc': 'ZAR', 'ILA': 'ILS'}
_FINER_INTERVAL = {'1wk': '1d', '1d': '1h', '1h': '30m', '60m': '30m',
                   '30m': '15m', '15m': '5m', '5m': '2m', '2m': '1m'}


def _log_ohlc_range(logger, ticker, stage, df):
    if not logger.isEnabledFor(logging.DEBUG):
        return
    if df.empty:
        span = 'EMPTY'
    elif len(df) == 1:
        span = f'{df.index[0]} only'
    else:
        span = f'{df.index[0]} -> {df.index[-1]}'
    logger.debug(f'{ticker}: {stage}: {span}')


def _merge_action(df, events, column, interval):
    if not events.empty:
        df = utils.safe_merge_dfs(df, events, interval)
    if column in df.columns:
        df.loc[df[column].isna(), column] = 0
    else:
        df[column] = 0.0
    return df


def _ensure_repair_column(df):
    if 'Repaired?' not in df.columns:
        df['Repaired?'] = False
    return df


def _set_repair_timezone(df, tz_exchange):
    # Unlike raw Yahoo quotes, naive repair data is already in exchange time.
    if df.index.tz is None:
        df.index = df.index.tz_localize(tz_exchange)
    elif df.index.tz != tz_exchange:
        df.index = df.index.tz_convert(tz_exchange)


def _restore_unrepaired(df, original, columns, tagged):
    for j, column in enumerate(columns):
        mask = tagged[:, j]
        if mask.any():
            df.loc[mask, column] = original.loc[mask, column]


def _estimate_change_variation(changes):
    # Exclude outliers when estimating normal price or volume variation.
    q1, q3 = np.percentile(changes, [25, 75])
    iqr = q3 - q1
    typical = changes[(changes >= q1 - 1.5 * iqr) & (changes <= q3 + 1.5 * iqr)]
    avg = np.mean(typical)
    sd = np.std(typical)
    return avg, sd, sd / avg


def _largest_normal_change(sd_pct, interval):
    change = 5 * sd_pct
    if interval in _INTERDAY_INTERVALS and interval != '1d':
        change *= 3
        if interval in ('1mo', '3mo'):
            change *= 2
    return change


def _can_conform_to_freq(index: pd.DatetimeIndex, interval: str, freq: pd.offsets.BaseOffset) -> bool:
    """Fast O(1) endpoint check to reject indexes with gaps before pandas's full-range validation."""
    n = len(index)
    if n == 0:
        return False
    start = index[0]
    if pd.isna(start):
        return False
    if n == 1:
        return True
    end = index[-1]
    if pd.isna(end) or end <= start:
        return False

    if interval == "1d":
        d0, d1 = start.date(), end.date()
        return d0.weekday() < 5 and d1.weekday() < 5 and int(np.busday_count(d0, d1)) + 1 == n
    if interval == "1wk":
        d0, d1 = start.date(), end.date()
        return d0.weekday() == 0 and d1.weekday() == 0 and (d1 - d0).days == (n - 1) * 7
    if interval in ('1mo', '3mo'):
        d0, d1 = start.date(), end.date()
        months = (d1.year - d0.year) * 12 + (d1.month - d0.month)
        return d0.day == 1 and d1.day == 1 and months == (n - 1) * (3 if interval == '3mo' else 1)
    if isinstance(freq, pd.offsets.Tick):
        try:
            return (end - start) == (n - 1) * pd.Timedelta(freq)
        except (ValueError, OverflowError):
            return False
    return True


def _set_index_freq(df: pd.DataFrame, interval_user: str) -> pd.DataFrame:
    if interval_user not in _INTERVAL_FREQ or df.empty or not isinstance(df.index, pd.DatetimeIndex):
        return df
    freq = _INTERVAL_FREQ[interval_user]
    if interval_user == "3mo":
        # Yahoo anchors quarters on the first row's month
        start = df.index[0]
        if pd.isna(start):
            return df
        freq = pd.offsets.QuarterBegin(startingMonth=start.month)
    if not _can_conform_to_freq(df.index, interval_user, freq):
        return df
    try:
        df.index.freq = freq
    except ValueError:
        # Index contains gaps (e.g. long trading halts, delisting,
        # holiday-shortened weeks) so a regular frequency cannot be set.
        pass
    return df


_PriceShiftDetection = namedtuple(
    '_PriceShiftDetection', ['up', 'down', 'workings'])


class HistoryMetadata(Mapping):
    """
    Dict-like lazy wrapper for PriceHistory metadata.

    Yahoo only returns ``tradingPeriods`` for intraday chart requests.  Most
    metadata is available from the normal/base history fetch, so defer the
    intraday metadata fetch until callers actually request ``tradingPeriods``.
    """
    _LAZY_KEYS = ("tradingPeriods",)
    _LAZY_VALUE = "<lazy-loaded>"

    def __init__(self, price_history):
        self._price_history = price_history

    def _metadata(self):
        return self._price_history._history_metadata or {}

    def _keys(self):
        keys = list(self._metadata().keys())
        for k in self._LAZY_KEYS:
            if k not in keys:
                keys.append(k)
        return keys

    def _display_dict(self):
        d = dict(self._metadata())
        for k in self._LAZY_KEYS:
            if k not in d:
                d[k] = self._LAZY_VALUE
        return d

    def __getitem__(self, key):
        if key in self._LAZY_KEYS and key not in self._metadata():
            self._price_history._load_history_metadata_trading_periods()
        return self._metadata()[key]

    def __iter__(self):
        return iter(self._keys())

    def __len__(self):
        return len(self._keys())

    def __contains__(self, key):
        return key in self._keys()

    def keys(self):
        return self._keys()

    def items(self):
        return [(k, self[k]) for k in self._keys()]

    def values(self):
        return [self[k] for k in self._keys()]

    def __repr__(self):
        from pprint import pformat
        return pformat(self._display_dict())

    def __str__(self):
        return self.__repr__()


class PriceHistory:
    def __init__(self, data, ticker, tz, session=None):
        self._data = data
        self.ticker = ticker.upper()
        # Exchange timezone, or a function(timeout) that fetches it: then the
        # first history() call fetches it with the caller's timeout.
        self.tz: Union[str, _datetime.tzinfo, Callable[[Optional[float]], Optional[str]], None] = tz
        self.session = session or new_session()

        self._history_cache = {}
        self._history_metadata = None
        self._history_metadata_formatted = False
        self._history_metadata_lazy = None

        self._dividends = None
        self._splits = None
        self._capital_gains = None

        # Limit recursion depth when repairing prices
        self._reconstruct_start_interval = None

        self._last_error = None

    def _report_history_error(self, error, raise_errors):
        err_msg = str(error)
        self._last_error = err_msg.split(': ', 1)[1]
        if raise_errors or not YfConfig.debug.hide_exceptions:
            raise error
        utils.get_yf_logger().error(err_msg)

    def _repair_log_extras(self, category, interval):
        return {'yf_cat': category, 'yf_interval': interval, 'yf_symbol': self.ticker}

    def _fetch_repair_history(self, **kwargs):
        # Suppress errors from nested fetches. The indented logger has no level.
        logger = utils.get_yf_logger()
        level = getattr(logger, 'level', None)
        if level is not None:
            logger.setLevel(logging.CRITICAL)
        try:
            return self.history(auto_adjust=False, **kwargs)
        finally:
            if level is not None:
                logger.setLevel(level)

    @utils.log_indent_decorator
    def history(self, period=period_default, interval="1d",
                start=None, end=None, prepost=False, actions=True,
                auto_adjust=True, back_adjust=False, repair=False, keepna=False,
                rounding=False, timeout=10,
                raise_errors=False) -> pd.DataFrame:
        """
        :Parameters:
            period : str
              | Valid periods: 1d,5d,1mo,3mo,6mo,1y,2y,5y,10y,ytd,max
              | Default: '1mo' if start & end None
              | Can combine with start/end e.g. end = start + period
            interval : str
              | Valid intervals: 1m,2m,5m,15m,30m,60m,90m,1h,1d,5d,1wk,1mo,3mo
              | Intraday data cannot extend last 60 days
              | Note: 30m data is fetched from Yahoo as 15m then resampled, to work around a Yahoo API bug
            start : str
              | Download start date string (YYYY-MM-DD) or _datetime, inclusive.
              | Default: 99 years ago
              | E.g. for start="2020-01-01", first data point = "2020-01-01"
            end : str
              | Download end date string (YYYY-MM-DD) or _datetime, exclusive.
              | Default: now
              | E.g. for end="2023-01-01", last data point = "2022-12-31"
            prepost : bool
              | Include Pre and Post market data in results?
              | Default: False
            auto_adjust : bool
              | Adjust all OHLC automatically?
              | Default: True
            back_adjust : bool
              | Back-adjusted data to mimic true historical prices
            repair : bool
              | Fixes price errors in Yahoo data: 100x, missing, bad dividend adjust.
              | Default: False
              | Full details at: :doc:`../advanced/price_repair`.
            keepna : bool
              | Keep NaN rows returned by Yahoo?
              | Default: False
            rounding : bool
              | Optional: Round prices to the precision suggested by Yahoo?
              | Dividends, stock splits and capital gains are not rounded.
              | Default: False
            timeout : None or float
              | Optional: timeout fetches after N seconds
              | Default: 10 seconds
            raise_errors : bool
                If True, then raise errors as Exceptions instead of logging.
        """
        logger = utils.get_yf_logger()

        tz = self.tz
        if callable(tz):
            tz = tz(timeout)
            self.tz = tz

        if raise_errors:
            warnings.warn("'raise_errors' deprecated, do: yf.config.debug.hide_exceptions = False", DeprecationWarning, stacklevel=5)

        interval_user = interval
        if period == period_default:
            period_user = None
            if start or end:
                period = None
            else:
                period = '1mo'
        else:
            period_user = period

        if repair:
            utils.require_repair_dependencies()

        if repair and interval in ["5d", "1wk", "1mo", "3mo"]:
            # Yahoo's way of adjusting mutiday intervals is fundamentally broken.
            # Have to fetch 1d, adjust, then resample.
            if interval == '5d':
                raise ValueError("Yahoo's interval '5d' is nonsense, not supported with repair")
            if start is None and end is None and period is not None and period.lower() != 'max':
                # Convert period to start -> end. 'max' is not a duration,
                # it is handled below like for any other interval.
                if tz is None:
                    # Every valid ticker has a timezone. A missing timezone is a problem.
                    self._report_history_error(YFTzMissingError(self.ticker), raise_errors)
                    return utils.empty_df()
                if period == 'ytd':
                    start = _datetime.date(pd.Timestamp.now('UTC').tz_convert(tz).year, 1, 1)
                else:
                    start = pd.Timestamp.now('UTC').tz_convert(tz).date()
                    start -= utils._interval_to_timedelta(period)
                    start -= _datetime.timedelta(days=4)
                period_user = period
                period = None
            interval = '1d'

        start_user = start
        end_user = end
        if start or end or (period and period.lower() == "max"):
            # Check can get TZ. Fail => probably delisted
            if tz is None:
                # Every valid ticker has a timezone. A missing timezone is a problem.
                self._report_history_error(YFTzMissingError(self.ticker), raise_errors)
                return utils.empty_df()

        if start:
            start_dt = utils._parse_user_dt(start, tz)
            start = int(start_dt.timestamp())
        if end:
            end_dt = utils._parse_user_dt(end, tz)
            end = int(end_dt.timestamp())

        if period is None:
            if not (start or end):
                period = '1mo'  # default
            elif not start:
                start_dt = end_dt - utils._interval_to_timedelta('1mo')
                start = int(start_dt.timestamp())
            elif not end:
                end_dt = pd.Timestamp.now('UTC').tz_convert(tz)
                end = int(end_dt.timestamp())
        else:
            if period.lower() == "max":
                if end is None:
                    end = int(_time.time())
                if start is None:
                    if interval == "1m":
                        start = end - 691200  # 8 days
                    elif interval in ("2m", "5m", "15m", "30m", "90m"):
                        start = end - 5184000  # 60 days
                    elif interval in ("1h", "60m"):
                        start = end - 63072000  # 730 days
                    else:
                        start = end - 3122064000  # 99 years
                    start += 5 # allow for processing time
                    # 'max' is now explicit start/end: clear it so the
                    # validRanges check below does not reject the request
                    # when Yahoo returns a truncated validRanges (e.g.
                    # ['1d', '5d']) that omits 'max' (#2014).
                    period = None
            elif start and end:
                raise ValueError("Setting period, start and end is nonsense. Set maximum 2 of them.")
            elif start or end:
                period_td = utils._interval_to_timedelta(period)
                if end is None:
                    end_dt = start_dt + period_td
                    end = int(end_dt.timestamp())
                if start is None:
                    start_dt = end_dt - period_td
                    start = int(start_dt.timestamp())
                period = None

        if start or end:
            params = {"period1": start, "period2": end}
        else:
            period = period.lower()
            params = {"range": period}

        params["interval"] = interval.lower()
        params["includePrePost"] = prepost

        # 1) fix weird bug with Yahoo! - returning 60m for 30m bars
        if params["interval"] == "30m":
            params["interval"] = "15m"

        # if the ticker is MUTUALFUND or ETF, then get capitalGains events
        params["events"] = "div,splits,capitalGains"

        if logger.isEnabledFor(logging.DEBUG):
            params_pretty = dict(params)
            for k in ["period1", "period2"]:
                if k in params_pretty:
                    params_pretty[k] = str(pd.Timestamp(params[k], unit='s').tz_localize("UTC").tz_convert(tz))
            logger.debug(f'{self.ticker}: Yahoo GET parameters: {str(params_pretty)}')

        # Getting data from json
        url = f"{_BASE_URL_}/v8/finance/chart/{self.ticker}"
        data = None
        get_fn = self._data.get
        dt_now = pd.Timestamp.now('UTC')
        if end is not None:
            end_dt = pd.Timestamp(end, unit='s').tz_localize("UTC")
            data_delay = _datetime.timedelta(minutes=30)
            if end_dt + data_delay <= dt_now:
                # Date range in past so safe to fetch through cache:
                get_fn = self._data.cache_get
        try:
            data = get_fn(
                url=url,
                params=params,
                timeout=timeout
            )
            if "Will be right back" in data.text or data is None:
                raise YFDataException("*** YAHOO! FINANCE IS CURRENTLY DOWN! ***")

            data = data.json()
        # Special case for rate limits
        except YFRateLimitError:
            raise
        except Exception:
            if raise_errors or (not YfConfig.debug.hide_exceptions):
                raise

        # Store the meta data that gets retrieved simultaneously
        try:
            safe_chart  = (data or {}).get('chart') or {}
            result_list = safe_chart.get('result')
            if isinstance(result_list, list) and len(result_list) > 0:
                first_item = result_list[0] or {}
                meta = first_item.get('meta') or {}
            else:
                meta = {}
        except Exception:
            meta = {}

        self._history_metadata = meta
        self._history_metadata_formatted = False
        self._history_metadata_lazy = None
        self._history_metadata['YF repair?'] = repair

        intraday = params["interval"][-1] in ("m", 'h')
        if start or period is None or period.lower() == "max":
            def format_date(user_date, timestamp):
                if user_date is not None:
                    return user_date
                dt = pd.Timestamp(timestamp, unit='s').tz_localize('UTC').tz_convert(tz)
                return dt if intraday else dt.date()

            _price_data_debug = f' ({interval_user} {format_date(start_user, start)} -> {format_date(end_user, end)})'
        else:
            _price_data_debug = f' (period={period})'

        _exception = None
        if not isinstance(data, dict):
            _exception = YFPricesMissingError(self.ticker, _price_data_debug)
        elif 'status_code' in data:
            _price_data_debug += f"(Yahoo status_code = {data['status_code']})"
            _exception = YFPricesMissingError(self.ticker, _price_data_debug)
        elif "chart" in data and data["chart"] and data["chart"]["error"]:
            # Yahoo explained why there's no data, so surface its reason directly
            # instead of the generic "no price data found" plus request context.
            yahoo_reason = data["chart"]["error"]["description"]
            if params["interval"] != interval_user.lower():
                # Yahoo's error names the fetched interval, which can differ from
                # the user's request (e.g. 30m is fetched as 15m).
                yahoo_reason += f' ({interval_user} resampled from {params["interval"]})'
            _exception = YFPricesMissingError(self.ticker, _price_data_debug, yahoo_reason=yahoo_reason)
        elif "chart" not in data or not data["chart"] or not data["chart"]["result"] or not data["chart"]["result"][0]["indicators"]["quote"][0]:
            _exception = YFPricesMissingError(self.ticker, _price_data_debug)
        elif period and period not in self._history_metadata['validRanges'] and not utils.is_valid_period_format(period):
            # User provided a bad period
            _exception = YFInvalidPeriodError(self.ticker, period, ", ".join(self._history_metadata['validRanges']))

        if _exception is not None:
            self._report_history_error(_exception, raise_errors)
            if self._reconstruct_start_interval == interval:
                self._reconstruct_start_interval = None
            # Ensure actions default to empty Series instead of staying None,
            # so callers of .dividends/.splits/.capital_gains always get a
            # pd.Series (per type hint) even when the price fetch itself failed
            # (e.g. delisted/invalid ticker).
            if self._dividends is None:
                self._dividends = pd.Series()
            if self._splits is None:
                self._splits = pd.Series()
            if self._capital_gains is None:
                self._capital_gains = pd.Series()
            return utils.empty_df()

        # Select useful info from metadata
        quote_type = self._history_metadata["instrumentType"]
        expect_capital_gains = quote_type in ('MUTUALFUND', 'ETF')
        tz_exchange = self._history_metadata["exchangeTimezoneName"]
        currency = self._history_metadata["currency"]

        # Process custom periods
        if period and period not in self._history_metadata.get("validRanges", []):
            end = int(_time.time())
            end_dt = pd.Timestamp(end, unit='s').tz_localize("UTC")
            start = _datetime.date.fromtimestamp(end)
            start -= utils._interval_to_timedelta(period)
            start -= _datetime.timedelta(days=4)

        # parse quotes
        quotes = utils.parse_quotes(data["chart"]["result"][0])
        # Yahoo bug fix - it often appends latest price even if after end date
        if end and not quotes.empty:
            if quotes.index[-1] >= end_dt.tz_convert('UTC').tz_localize(None):
                quotes = quotes.drop(quotes.index[-1])
        _log_ohlc_range(logger, self.ticker, 'yfinance received OHLC data', quotes)

        # 2) fix weird bug with Yahoo! - returning 60m for 30m bars
        if interval.lower() == "30m":
            logger.debug(f'{self.ticker}: resampling 30m OHLC from 15m')
            # Align bins with each day's session open, e.g. 09:15 in India
            tps = self._history_metadata.get('tradingPeriods', [])
            if isinstance(tps, dict):
                # With prepost=True Yahoo can split periods into pre, regular and post
                tps = tps.get('regular', [])
            day_starts = {pd.Timestamp(day[0]['start'], unit='s', tz='UTC').tz_convert(tz_exchange).date(): day[0]['start'] for day in tps if day and 'start' in day[0]}
            default_start = self._history_metadata.get('currentTradingPeriod', {}).get('regular', {}).get('start', 0)
            dates = quotes.index.tz_localize('UTC').tz_convert(tz_exchange).date
            offsets = pd.to_timedelta([day_starts.get(d, default_start) % 1800 for d in dates], unit='s')
            quotes2 = quotes.groupby((quotes.index - offsets).floor('30min') + offsets)
            quotes = pd.DataFrame(index=quotes2.last().index, data={
                'Open': quotes2['Open'].first(),
                'High': quotes2['High'].max(),
                'Low': quotes2['Low'].min(),
                'Close': quotes2['Close'].last(),
                'Adj Close': quotes2['Adj Close'].last(),
                'Volume': quotes2['Volume'].sum()
            })

        self._history_metadata = utils.format_history_metadata(self._history_metadata)
        self._history_metadata_formatted = True

        # Note: ordering is important. If you change order, run the tests!
        quotes = utils.set_df_tz(quotes, interval, tz_exchange)
        quotes = utils.fix_Yahoo_dst_issue(quotes, interval)
        if not prepost and intraday and 'tradingPeriods' in self._history_metadata:
            tps = self._history_metadata['tradingPeriods']
            quotes = utils.fix_Yahoo_returning_prepost_unrequested(quotes, interval, tps)
        _log_ohlc_range(logger, self.ticker, 'OHLC after cleaning', quotes)

        # actions
        dividends, splits, capital_gains = utils.parse_actions(data["chart"]["result"][0])
        splits = utils.set_df_tz(splits, interval, tz_exchange)
        self._splits = splits['Stock Splits'].rename_axis('Date')
        dividends = utils.set_df_tz(dividends, interval, tz_exchange)
        if 'currency' in dividends.columns:
            # Keep the original currency for get_actions(), even when converting prices.
            self._dividends = dividends.rename_axis('Date')
            price_currency = currency or ''
            if repair and price_currency and (dividends['currency'] != price_currency).any():
                dividends = self._dividends_convert_fx(dividends, price_currency, repair)
            dividends = dividends.drop('currency', axis=1)
        else:
            self._dividends = dividends['Dividends'].rename_axis('Date')

        if expect_capital_gains:
            capital_gains = utils.set_df_tz(capital_gains, interval, tz_exchange)
            self._capital_gains = capital_gains['Capital Gains'].rename_axis('Date')
        else:
            self._capital_gains = pd.Series()

        # Cache the full actions above, then trim the events merged into quotes.
        start_d = quotes.index[0].floor('D') if start is not None and not quotes.empty else None
        end_inclusive = end_dt - pd.Timedelta(1) if end is not None else None

        def trim_events(events) -> pd.DataFrame:
            if start_d is not None:
                events = events.loc[start_d:]
            if end_inclusive is not None:
                events = events[:end_inclusive]
            return events

        dividends = trim_events(dividends)
        splits = trim_events(splits)
        if not intraday:
            # Midnight can occur twice or be skipped during a DST transition.
            for frame in (quotes, dividends, splits):
                if frame is quotes or not frame.empty:
                    frame.index = pd.to_datetime(frame.index.date).tz_localize(
                        tz_exchange, ambiguous=True, nonexistent='shift_forward')

        df = quotes.sort_index()
        df = _merge_action(df, dividends, 'Dividends', interval)
        df = _merge_action(df, splits, 'Stock Splits', interval)
        if expect_capital_gains:
            df = _merge_action(df, trim_events(capital_gains), 'Capital Gains', interval)
        _log_ohlc_range(logger, self.ticker, 'OHLC after combining events', df)

        df, last_trade = utils.fix_Yahoo_returning_live_separate(df, params["interval"], tz_exchange, prepost, repair=repair, currency=currency)
        if last_trade is not None:
            self._history_metadata['lastTrade'] = {'Price':last_trade['Close'], "Time":last_trade.name}

        df = df[~df.index.duplicated(keep='first')]  # must do before repair

        if repair:
            # Do this before auto/back adjust
            logger.debug(f'{self.ticker}: checking OHLC for repairs ...')

            df = df.sort_index()

            original_currency = currency  # keeps track of original currency before any repairs that may change it

            # Must fix bad 'Adj Close' & dividends before 100x/split errors.
            # First make currency consistent. On some exchanges, dividends often in different currency
            # to prices, e.g. £ vs pence.
            df, currency, prices_scaled = self._standardise_currency(df, currency)
            self._history_metadata['currency'] = currency

            f_na = df['Volume'].isna()
            if f_na.any():
                # Because converting to Int, need to handle NaNs
                df.loc[f_na, 'Volume'] = 0

            if '=' not in self.ticker:
                df = self._fix_unexplained_level_shifts(df, interval, tz_exchange)
            df = self._fix_bad_div_adjust(df, interval, prepost)

            # Need the latest/last row to be repaired before 100x/split repair:
            if not df.empty:
                df_last = self._fix_zeroes(df.iloc[-1:], interval, tz_exchange, prepost)
                _ensure_repair_column(df)
                _ensure_repair_column(df_last)
                df = pd.concat([df.drop(df.index[-1]), df_last])

            if '=' not in self.ticker:
                # Don't apply these to FX, because need volume
                df = self._fix_unit_mixups(df, interval, tz_exchange, prepost)
                df = self._fix_bad_stock_splits(df, interval, tz_exchange)
            # Must repair 100x and split errors before price reconstruction
            df = self._fix_zeroes(df, interval, tz_exchange, prepost)

            df = self._repair_capital_gains(df)

            # Revert currency conversion done by _standardise_currency(),
            # so the returned data matches the ticker's actual quotation currency.
            if prices_scaled:
                m = _CURRENCY_CONVERSIONS[original_currency]
                for c in _PRICE_COLNAMES_:
                    df[c] /= m
                # After running _fix_bad_div_adjust(), the dividends should always be in
                # same unit as prices
                df['Dividends'] /= m
                self._history_metadata['currency'] = original_currency
                if 'currencyRepaired' in self._history_metadata:
                    del self._history_metadata['currencyRepaired']

            df = df.sort_index()

        # Auto/back adjust
        try:
            if auto_adjust:
                df = utils.auto_adjust(df)
            elif back_adjust:
                df = utils.back_adjust(df)
        except Exception as e:
            if raise_errors or (not YfConfig.debug.hide_exceptions):
                raise
            if auto_adjust:
                err_msg = "auto_adjust failed with %s" % e
            else:
                err_msg = "back_adjust failed with %s" % e
            self._last_error = err_msg
            logger.error('%s: %s' % (self.ticker, err_msg))

        if rounding:
            # Round prices only: split ratios, dividends and capital gains need full precision
            price_cols = [c for c in _PRICE_COLNAMES_ if c in df.columns]
            df[price_cols] = np.round(df[price_cols], data["chart"]["result"][0]["meta"]["priceHint"])
        df['Volume'] = df['Volume'].fillna(0).astype(np.int64)

        if intraday:
            df.index.name = "Datetime"
        else:
            df.index.name = "Date"

        # missing rows cleanup
        if not actions:
            df = df.drop(columns=["Dividends", "Stock Splits", "Capital Gains"], errors='ignore')
        if not keepna:
            data_colnames = _PRICE_COLNAMES_ + ['Volume'] + ['Dividends', 'Stock Splits', 'Capital Gains']
            data_colnames = [c for c in data_colnames if c in df.columns]
            mask_nan_or_zero = (df[data_colnames].isna() | (df[data_colnames] == 0)).all(axis=1)
            df = df.drop(mask_nan_or_zero.index[mask_nan_or_zero])

        if interval != interval_user:
            df = self._resample(df, interval, interval_user, period_user)

        _log_ohlc_range(logger, self.ticker, 'yfinance returning OHLC', df)

        # Set freq on regular-interval data so downstream libraries (e.g.
        # sktime) can rely on a meaningful frequency instead of None.
        df = _set_index_freq(df, interval_user)

        # Don't care that Pandas hid this. If they do it to improve performance, we do it.
        df = df._consolidate()

        if self._reconstruct_start_interval == interval:
            self._reconstruct_start_interval = None
        return df

    def _get_history_cache(self, period="max", interval="1d", repair=False) -> pd.DataFrame:
        cache_key = (interval, period, repair)
        if cache_key not in self._history_cache.keys():
            df = self.history(period=period, interval=interval, repair=repair, prepost=True)
            self._history_cache[cache_key] = {'prices': df, 'dividends': self._dividends, 
                                                'splits': self._splits, 
                                                'capital gains': self._capital_gains}
        return self._history_cache[cache_key]

    def _resolve_metadata_repair(self, repair):
        if repair == _SENTINEL_:
            if self._history_metadata is not None:
                repair = self._history_metadata.get('YF repair?', False)
            else:
                # default
                repair = False
        return repair

    def _load_history_metadata_trading_periods(self):
        if self._history_metadata is not None and 'tradingPeriods' in self._history_metadata:
            return
        if self._history_metadata is None:
            self.get_history_metadata()
        if not self._history_metadata:
            return

        url = f"{_BASE_URL_}/v8/finance/chart/{self.ticker}"
        params = {
            "range": "5d", "interval": "1h", "includePrePost": True,
        }
        try:
            data = self._data.get(url=url, params=params).json()
            meta = data["chart"]["result"][0]["meta"]
            trading_periods = meta["tradingPeriods"]
        except Exception:
            return

        tz = self._history_metadata.get("exchangeTimezoneName")
        if tz is None:
            tz = meta.get("exchangeTimezoneName")
        if tz is None:
            return
        md = {"exchangeTimezoneName": tz,
              "tradingPeriods": trading_periods}
        md = utils.format_history_metadata(md)
        self._history_metadata["tradingPeriods"] = md["tradingPeriods"]

    def get_history_metadata(self, repair=_SENTINEL_) -> dict:
        """
        repair default value depends on whether user requested price repair
        with previous history() call. If user did not set repair here, then
        it is set to match previous history() call.
        """
        repair = self._resolve_metadata_repair(repair)

        if self._history_metadata is None:
            # Fetch base metadata only. Do not request intraday data here,
            # because intraday is only needed for the lazy 'tradingPeriods' key.
            try:
                self._get_history_cache(period="5d", interval="1d", repair=repair)
            except Exception:
                pass

        if self._history_metadata_formatted is False:
            self._history_metadata = utils.format_history_metadata(self._history_metadata)
            self._history_metadata_formatted = True

        if self._history_metadata_lazy is None:
            self._history_metadata_lazy = HistoryMetadata(self)

        return self._history_metadata_lazy

    def get_dividends(self, period="max", repair=False) -> pd.Series:
        return self._get_history_cache(interval='1d', period=period, repair=repair)['dividends']

    def get_capital_gains(self, period="max", repair=False) -> pd.Series:
        return self._get_history_cache(interval='1d', period=period, repair=repair)['capital gains']

    def get_splits(self, period="max", repair=False) -> pd.Series:
        return self._get_history_cache(interval='1d', period=period, repair=repair)['splits']

    def get_actions(self, period="max") -> pd.Series:
        data = self._get_history_cache(period=period)

        df = data['prices']
        divs = data['dividends']

        if isinstance(divs, pd.DataFrame) and 'currency' in divs.columns:
            # Add dividends currency column
            df = utils.safe_merge_dfs(df.drop('Dividends', axis=1), divs, '1d')
            df['currency'] = df['currency'].fillna('')
            df['Dividends'] = df['Dividends'].fillna(0.0)
            df = df.rename(columns={'currency': 'Dividends FX'})

        cols = ['Dividends', 'Dividends FX', 'Stock Splits', 'Capital Gains']
        actions = df[[c for c in cols if c in df.columns]]

        cols_numeric = ['Dividends', 'Stock Splits', 'Capital Gains']
        cols_numeric = [c for c in cols_numeric if c in actions.columns]
        actions = actions[(actions[cols_numeric]!=0).any(axis=1)]
        for c in cols_numeric:
            if (actions[c] == 0.0).all():
                actions = actions.drop(c, axis=1)
        return actions

    def _resample(self, df, df_interval, target_interval, period=None) -> pd.DataFrame:
        # resample
        if df_interval == target_interval:
            return df
        origin = 'start_day'  # pandas default
        ytd_week_tz = None

        if target_interval == '1wk':
            if period == 'ytd':
                resample_period = '7D'
                ytd_week_tz = df.index.tz
                origin = pd.Timestamp(year=pd.Timestamp.now(tz=ytd_week_tz).year, month=1, day=1)
            else:
                resample_period = 'W-MON'
        elif target_interval == '5d':
            resample_period = '5D'
            if period == 'ytd':
                year_start = pd.Timestamp(f"{_datetime.datetime.now().year}-01-01")
                origin = year_start.tz_localize(df.index.tz)
        elif target_interval == '1mo':
            resample_period = 'MS'
        elif target_interval == '3mo':
            if period == 'ytd':
                align_month = 'JAN'
            elif period == 'max' and not df.empty:
                # Yahoo anchors 'max' quarters on the first month of data
                align_month = df.index[0].strftime('%b').upper()
            else:
                align_month = _datetime.datetime.now().strftime('%b').upper()
            resample_period = f"QS-{align_month}"
        elif target_interval == '1d':
            resample_period = '1D'
        else:
            raise ValueError(f"Not implemented resampling to interval '{target_interval}'")
        
        resample_map = {
            'Open': 'first', 'Low': 'min', 'High': 'max', 'Close': 'last',
            'Volume': 'sum', 'Dividends': 'sum', 'Stock Splits': 'prod',
            'Repaired?': 'any', 'Adj Close': 'last', 'Capital Gains': 'sum'
        }
        # Event columns are absent if history() called with actions=False
        resample_map = {k: v for k, v in resample_map.items() if k in df.columns}
        if 'Stock Splits' in df.columns:
            df.loc[df['Stock Splits']==0.0, 'Stock Splits'] = 1.0
        if ytd_week_tz is not None:
            # pandas 3.1 ignores Day origins on tz-aware indexes. Bin by
            # local calendar dates, then restore the exchange timezone.
            df = df.copy(deep=False)
            df.index = df.index.tz_localize(None)
        df2 = df.resample(resample_period, label='left', closed='left', origin=origin).agg(resample_map)
        if ytd_week_tz is not None:
            df2.index = df2.index.tz_localize(ytd_week_tz, ambiguous=True, nonexistent='shift_forward')
            try:
                df2.index.freq = resample_period
            except (ValueError, AmbiguousTimeError, NonExistentTimeError):
                # Not all exchanges have an unambiguous midnight at each boundary.
                pass
        if 'Stock Splits' in df2.columns:
            df2.loc[df2['Stock Splits']==1.0, 'Stock Splits'] = 0.0

        # Handle NaNs from very long holidays.
        prev_close = df2['Close'].shift(1).ffill()
        for c in _OHLC:
            df2[c] = df2[c].fillna(prev_close)
        return df2

    @utils.log_indent_decorator
    def _reconstruct_intervals_batch(self, df, interval, prepost, tag=-1):
        # Reconstruct values in df using finer-grained price data. Delimiter marks what to reconstruct
        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('price-reconstruct', interval)

        if not isinstance(df, pd.DataFrame):
            raise ValueError("'df' must be a Pandas DataFrame not", type(df))
        if interval == "1m":
            # Can't go smaller than 1m so can't reconstruct
            return df

        # Need sklean DBSCAN to help calibrate the new block
        from sklearn.cluster import DBSCAN

        if interval[1:] in ['d', 'wk', 'mo']:
            # Interday data always includes pre & post
            prepost = True
            intraday = False
        else:
            intraday = True

        price_cols = [c for c in _PRICE_COLNAMES_ if c in df]
        data_cols = price_cols + ["Volume"]

        if interval in _FINER_INTERVAL:
            sub_interval = _FINER_INTERVAL[interval]
            td_range = utils._interval_to_timedelta(interval)
        else:
            logger.warning(f"Have not implemented price reconstruct for '{interval}' interval. Contact developers")
            return _ensure_repair_column(df)

        # Limit max reconstruction depth to 2:
        if self._reconstruct_start_interval is None:
            self._reconstruct_start_interval = interval
        if interval != self._reconstruct_start_interval and interval != _FINER_INTERVAL[self._reconstruct_start_interval]:
            msg = "Hit max depth of 2 ('{}'->'{}'->'{}')".format(self._reconstruct_start_interval, _FINER_INTERVAL[self._reconstruct_start_interval], interval)
            logger.info(msg, extra=log_extras)
            return df

        df = df.sort_index()

        f_repair = df[data_cols].to_numpy() == tag
        f_repair_rows = f_repair.any(axis=1)

        # Ignore old intervals for which Yahoo won't return finer data:
        if sub_interval == '1d':
            min_dt = None
        else:
            lookback = 730 if sub_interval == '1h' else 30 if sub_interval == '1m' else 60
            # Allow space for 1-day padding.
            min_dt = pd.Timestamp.now('UTC') - _datetime.timedelta(days=lookback - 1)
            min_dt = min_dt.tz_convert(df.index.tz).ceil("D")
        logger.debug(f"min_dt={min_dt} interval={interval} sub_interval={sub_interval}", extra=log_extras)
        if min_dt is not None:
            f_recent = df.index >= min_dt
            f_repair_rows = f_repair_rows & f_recent
            if not f_repair_rows.any():
                msg = f"Too old ({np.sum(f_repair.any(axis=1))} rows tagged)"
                logger.info(msg, extra=log_extras)
                return _ensure_repair_column(df)

        dts_to_repair = df.index[f_repair_rows]

        if len(dts_to_repair) == 0:
            logger.debug("Nothing needs repairing (dts_to_repair[] empty)", extra=log_extras)
            return _ensure_repair_column(df)

        df_v2 = df.copy()
        _ensure_repair_column(df_v2)
        f_good = ~(df[price_cols].isna().any(axis=1))
        f_good = f_good & (df[price_cols].to_numpy() != tag).all(axis=1)
        df_good = df[f_good]

        # Group nearby NaN-intervals together to reduce number of Yahoo fetches
        dts_groups = [[dts_to_repair[0]]]
        # Note on setting max size: have to allow space for adding good data
        if sub_interval == "1d":
            grp_max_size = _dateutil.relativedelta.relativedelta(years=2)
        elif sub_interval == "1h":
            grp_max_size = _dateutil.relativedelta.relativedelta(years=1)
        elif sub_interval == "1m":
            grp_max_size = _datetime.timedelta(days=5)  # allow 2 days for buffer below
        else:
            grp_max_size = _datetime.timedelta(days=30)
        logger.debug(f"grp_max_size = {grp_max_size}", extra=log_extras)
        for i in range(1, len(dts_to_repair)):
            dt = dts_to_repair[i]
            if dt.date() < dts_groups[-1][0].date() + grp_max_size:
                dts_groups[-1].append(dt)
            else:
                dts_groups.append([dt])

        logger.debug("Repair groups:", extra=log_extras)
        for g in dts_groups:
            logger.debug(f"- {g[0]} -> {g[-1]}")

        # Add some good data to each group, so can calibrate prices later:
        first_allowed = bisect.bisect_left(df_good.index, min_dt) if min_dt is not None else 0
        for i in range(len(dts_groups)):
            g = dts_groups[i]
            g0 = g[0]
            i0 = df_good.index.get_indexer([g0], method="nearest")[0]
            if i0 > first_allowed and (not intraday or df_good.index[i0 - 1].date() == g0.date()):
                i0 -= 1
            gl = g[-1]
            il = df_good.index.get_indexer([gl], method="nearest")[0]
            if il < len(df_good) - 1:
                if (not intraday) or df_good.index[il + 1].date() == gl.date():
                    il += 1
            good_dts = df_good.index[i0:il + 1]
            dts_groups[i] += good_dts.to_list()
            dts_groups[i].sort()

        for g in reversed(dts_groups):
            df_block = df[df.index.isin(g)]
            logger.debug("df_block:\n" + str(df_block))

            start_dt = g[0]
            start_d = start_dt.date()
            reject = False
            if sub_interval == "1h" and (_datetime.date.today() - start_d) > _datetime.timedelta(days=729):
                reject = True
            elif sub_interval in ["30m", "15m"] and (_datetime.date.today() - start_d) > _datetime.timedelta(days=59):
                reject = True
            if reject:
                # Don't bother requesting more price data, Yahoo will reject
                msg = f"Cannot reconstruct block starting {start_dt if intraday else start_d}, too old, Yahoo will reject request for finer-grain data"
                logger.info(msg, extra=log_extras)
                continue

            td_1d = _datetime.timedelta(days=1)
            if interval == "1wk":
                fetch_start = start_d - td_range  # need previous week too
                fetch_end = g[-1].date() + td_range
            elif interval == "1d":
                fetch_start = start_d
                fetch_end = g[-1].date() + td_range
            else:
                fetch_start = g[0]
                fetch_end = g[-1] + td_range

            # The first and last day returned by Yahoo can be slightly wrong, so add buffer:
            fetch_start -= td_1d
            fetch_end += td_1d
            if intraday:
                fetch_start = fetch_start.date()
                fetch_end = fetch_end.date() + td_1d
            if min_dt is not None:
                fetch_start = max(min_dt.date(), fetch_start)
            logger.debug(f"Fetching {sub_interval} prepost={prepost} {fetch_start}->{fetch_end}", extra=log_extras)
            df_fine = self._fetch_repair_history(start=fetch_start, end=fetch_end, interval=sub_interval,
                                                actions=True, prepost=prepost, repair=True)
            if df_fine is None or df_fine.empty:
                msg = f"Cannot reconstruct block starting {start_dt if intraday else start_d}, too old, Yahoo will reject request for finer-grain data"
                logger.info(msg, extra=log_extras)
                continue
            # Discard the buffer
            df_fine = df_fine.loc[g[0]: g[-1] + td_range - _datetime.timedelta(milliseconds=1)].copy()
            if df_fine.empty:
                msg = f"Cannot reconstruct {interval} block range {start_dt if intraday else start_d}, Yahoo not returning finer-grain data within range"
                logger.info(msg, extra=log_extras)
                continue

            if interval == "1wk":
                weekdays = ["MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"]
                week_end_day = weekdays[(df_block.index[0].weekday() + 7 - 1) % 7]
                df_fine["Week Start"] = df_fine.index.tz_localize(None).to_period("W-" + week_end_day).start_time
                grp_col = "Week Start"
            elif interval == "1d":
                df_fine["Day Start"] = pd.to_datetime(df_fine.index.date)
                grp_col = "Day Start"
            else:
                df_fine["intervalID"] = df_fine.index.isin(df_block.index).cumsum()
                grp_col = "intervalID"
            df_fine = df_fine[~df_fine[price_cols + ['Dividends']].isna().all(axis=1)]

            df_fine_grp = df_fine.groupby(grp_col)
            df_new = df_fine_grp.agg(
                Open=("Open", "first"),
                Close=("Close", "last"),
                AdjClose=("Adj Close", "last"),
                Low=("Low", "min"),
                High=("High", "max"),
                Dividends=("Dividends", "sum"),
                Volume=("Volume", "sum")).rename(columns={"AdjClose": "Adj Close"})
            if grp_col in ["Week Start", "Day Start"]:
                df_new.index = df_new.index.tz_localize(df_fine.index.tz)
            else:
                new_index = np.append([df_fine.index[0]], df_fine.index[df_fine["intervalID"].diff() > 0])
                df_new.index = new_index
            logger.debug('df_new:' + '\n' + str(df_new))

            # Calibrate!
            common_index = np.intersect1d(df_block.index, df_new.index)
            if len(common_index) == 0:
                # Can't calibrate so don't attempt repair
                msg = f"Can't calibrate {interval} block starting {start_d} so aborting repair"
                logger.info(msg, extra=log_extras)
                continue

            # Check whether 'df_fine' has different split-adjustment.
            # If different, then adjust to match 'df'
            calib_cols = ['Open', 'Close']
            df_new_calib = df_new[df_new.index.isin(common_index)][calib_cols].to_numpy()
            df_block_calib = df_block[df_block.index.isin(common_index)][calib_cols].to_numpy()
            calib_filter = (df_block_calib != tag)
            calib_filter = calib_filter & (~np.isnan(df_new_calib))
            if not calib_filter.any():
                # Can't calibrate so don't attempt repair
                logger.info(f"Can't calibrate block starting {start_d} so aborting repair", extra=log_extras)
                continue
            ratios = df_block_calib[calib_filter] / df_new_calib[calib_filter]
            weights = df_fine_grp.size()
            weights.index = df_new.index
            weights = weights[weights.index.isin(common_index)].to_numpy().astype(float)
            weights = np.broadcast_to(weights[:, None], calib_filter.shape)[calib_filter]

            if len(ratios) > 1:
                # Use sklearn to cluster the ratios, and keep biggest cluster.
                # This protects against df_new containing sudden-jumps from unfixed
                # unit-switch or stock-split-error.
                relative_tolerance=0.10
                min_samples=3
                logx = np.log(ratios).reshape(-1, 1)
                # Symmetric relative tolerance in log space
                eps = max(np.log1p(relative_tolerance), -np.log1p(-relative_tolerance))
                labels = DBSCAN(eps=eps, min_samples=min_samples).fit_predict(logx)
                cluster_labels = [label for label in np.unique(labels) if label != -1]
                # If DBSCAN found no clusters, leave the data unchanged
                if cluster_labels:
                    # Largest cluster; noise is never selected as the main cluster
                    largest = max(cluster_labels, key=lambda label: np.count_nonzero(labels == label))
                    replacement = np.median(ratios[labels == largest])
                    ratios[labels != largest] = replacement

            ratio = np.average(ratios, weights=weights)
            if abs(ratio -1) < 0.1:
                ratio = 1
            else:
                # A 100x mismatch is most likely currency unit mismatch.
                r = 100
                r_rcp = 1/r
                if abs(ratio/r -1) < 0.1:
                    for c in _PRICE_COLNAMES_:
                        df_new[c] *= r
                    ratio = 1
                elif abs(ratio/r_rcp -1) < 0.1:
                    for c in _PRICE_COLNAMES_:
                        df_new[c] *= r_rcp
                    ratio = 1

            logger.debug(f"Price calibration ratio (raw) = {ratio:6f}", extra=log_extras)
            ratio_rcp = round(1.0 / ratio, 1)
            ratio = round(ratio, 1)
            # Adjust fine-grained data to match the block's split adjustment.
            if ratio > 1:
                df_new[price_cols] *= ratio
                df_new["Volume"] /= ratio
            elif ratio_rcp > 1:
                df_new[price_cols] *= 1.0 / ratio_rcp
                df_new["Volume"] *= ratio_rcp

            # Adjust Adj Close
            post_idx = df_v2.index.get_loc(df_block.index[-1]) +1
            if post_idx >= len(df_v2):
                adj = df_block['Adj Close'] / df_block['Close']
                f_tag = (df_block[price_cols].to_numpy() == tag).any(axis=1)
                if f_tag.any():
                    adj[f_tag] = np.nan; adj = adj.ffill().bfill()
                post_adj = adj.iloc[-1]
                if np.isnan(post_adj):
                    # Then there were no non-nan rows in df_block
                    post_adj = 1.0
            else:
                post_adj = df_v2['Adj Close'].iloc[post_idx] / df_v2['Close'].iloc[post_idx]
            df_new_adjLast = df_new['Adj Close'].iloc[-1] / df_new['Close'].iloc[-1]
            if np.isnan(df_new_adjLast):
                # Possible if last row is NaNs except for Dividends
                if not np.isnan(df_new['Dividends'].iloc[-1]):
                    df_new_adjLast = df_new['Adj Close'].iloc[-2] / df_new['Close'].iloc[-2]
            if post_idx < len(df_v2) and df_v2['Dividends'].iloc[post_idx] != 0:
                div = df_v2['Dividends'].iloc[post_idx]
                close_before = df_new['Close'].iloc[-1]
                adj = 1 - div / close_before
                post_adj *= adj
            adj_correction = post_adj / df_new_adjLast
            if adj_correction != 1:
                df_new['Adj Close'] *= adj_correction

            # Repair!
            tagged = (df_block[data_cols] == tag).to_numpy().any(axis=1)
            bad_dts = df_block.index.take(np.flatnonzero(tagged))

            # Missing finer-grain data probably means no trading happened.
            available = bad_dts.isin(df_new.index)
            if not available.all():
                missing = bad_dts.take(np.flatnonzero(~available)).tolist()
                logger.debug("Yahoo didn't return finer-grain data for these intervals: " + str(missing), extra=log_extras)
            for dt in bad_dts.take(np.flatnonzero(available)):
                df_new_row = df_new.loc[dt]

                if interval == "1wk":
                    df_last_week = df_new.iloc[df_new.index.get_loc(dt) - 1]
                    df_fine = df_fine.loc[dt:]

                df_bad_row = df.loc[dt]
                bad_fields = df_bad_row.index[df_bad_row == tag].to_numpy()
                if "High" in bad_fields:
                    df_v2.loc[dt, "High"] = df_new_row["High"]
                if "Low" in bad_fields:
                    df_v2.loc[dt, "Low"] = df_new_row["Low"]
                if "Open" in bad_fields:
                    if interval == "1wk" and dt != df_fine.index[0]:
                        # Exchange closed Monday. In this case, Yahoo sets Open to last week close
                        df_v2.loc[dt, "Open"] = df_last_week["Close"]
                        df_v2.loc[dt, "Low"] = min(df_v2.loc[dt, "Open"], df_v2.loc[dt, "Low"])
                    else:
                        df_v2.loc[dt, "Open"] = df_new_row["Open"]
                if "Close" in bad_fields:
                    df_v2.loc[dt, "Close"] = df_new_row["Close"]
                    # Assume 'Adj Close' also corrupted, easier than detecting whether true
                    df_v2.loc[dt, "Adj Close"] = df_new_row["Adj Close"]
                elif "Adj Close" in bad_fields:
                    df_v2.loc[dt, "Adj Close"] = df_new_row["Adj Close"]
                if "Volume" in bad_fields:
                    df_v2.loc[dt, "Volume"] = df_new_row["Volume"].round().astype('int')
                df_v2.loc[dt, "Repaired?"] = True

            # Not logging these reconstructions - that's job of calling function as it has context.

        return df_v2

    def _standardise_currency(self, df, currency):
        prices_scaled = False
        if currency not in _CURRENCY_CONVERSIONS:
            return df, currency, prices_scaled
        m = _CURRENCY_CONVERSIONS[currency]
        currency2 = _MAJOR_CURRENCIES[currency]
        
        # Use latest row with actual volume, because volume=0 rows can be 0.01x the other rows.
        # _fix_unit_switch() will ensure all rows are on same scale.
        f_volume = df['Volume']>0
        if not f_volume.any():
            return df, currency, prices_scaled
        last_row = df.iloc[np.where(f_volume)[0][-1]]
        prices_in_subunits = True  # usually is true
        if last_row.name > (pd.Timestamp.now('UTC') - _datetime.timedelta(days=30)):
            try:
                ratio = self._history_metadata['regularMarketPrice'] / last_row['Close']
                if abs((ratio*m)-1) < 0.1:
                    # within 10% of 100x
                    prices_in_subunits = False
            except Exception:
                # Should never happen but just-in-case
                if not YfConfig.debug.hide_exceptions:
                    raise
        if prices_in_subunits:
            for c in _PRICE_COLNAMES_:
                df[c] *= m
            prices_scaled = True
        self._history_metadata["currency"] = currency2
        self._history_metadata["currencyRepaired"] = True

        f_div = df['Dividends']!=0.0
        if f_div.any():
            # But sometimes the dividend was in pence.
            # Heuristic is: if dividend yield is ridiculous high vs converted prices, then
            # assume dividend was also in pence and convert to GBP.
            # Threshold for "ridiculous" based on largest yield I've seen anywhere - 63.4%
            # If this simple heuristic generates a false positive, then _fix_bad_div_adjust()
            # will detect and repair.
            divs = df[['Close','Dividends']].copy()
            divs['Close'] = divs['Close'].ffill().shift(1, fill_value=divs['Close'].iloc[0])
            divs = divs[f_div]
            div_pcts = (divs['Dividends'] / divs['Close']).to_numpy()
            if np.average(div_pcts) > 1:
                df['Dividends'] *= m

        return df, currency2, prices_scaled

    def _dividends_convert_fx(self, dividends, fx, repair=False):
        bad_div_currencies = [c for c in dividends['currency'].unique() if c != fx]
        major_currencies = ['USD', 'JPY', 'EUR', 'CNY', 'GBP', 'CAD']
        for c in bad_div_currencies:
            fx2_tkr = None
            if c == 'USD':
                # Simple convert from USD to target FX
                fx_tkr = f'{fx}=X'
                reverse = False
            elif fx == 'USD':
                # Use same USD FX but reversed
                fx_tkr = f'{c}=X'
                reverse = True
            elif c in major_currencies and fx in major_currencies:
                # Simple convert
                fx_tkr = f'{c}{fx}=X'
                reverse = False
            else:
                # No guarantee that Yahoo has direct FX conversion, so
                # convert via USD
                # - step 1: -> USD
                fx_tkr = f'{c}=X'
                reverse = True
                # - step 2: USD -> FX
                fx2_tkr = f'{fx}=X'

            # The FX ticker takes this ticker's timezone. Only the last close of a
            # 1-month fetch is used, so a day-boundary difference does not change the rate.
            fx_dat = PriceHistory(self._data, fx_tkr, self.tz, self.session)
            fx_rate = fx_dat.history(period='1mo', repair=repair)['Close'].iloc[-1]
            if reverse:
                fx_rate = 1/fx_rate
            dividends.loc[dividends['currency']==c, 'Dividends'] *= fx_rate
            if fx2_tkr is not None:
                fx2_dat = PriceHistory(self._data, fx2_tkr, self.tz, self.session)
                fx2_rate = fx2_dat.history(period='1mo', repair=repair)['Close'].iloc[-1]
                dividends.loc[dividends['currency']==c, 'Dividends'] *= fx2_rate

        dividends['currency'] = fx
        return dividends

    @utils.log_indent_decorator
    def _fix_unit_mixups(self, df, interval, tz_exchange, prepost):
        if df.empty:
            return df
        df2 = self._fix_unit_switch(df, interval, tz_exchange)
        df3 = self._fix_unit_random_mixups(df2, interval, tz_exchange, prepost)
        return df3

    @utils.log_indent_decorator
    def _fix_unit_random_mixups(self, df, interval, tz_exchange, prepost):
        # Sometimes Yahoo returns few prices in cents/pence instead of $/£
        # I.e. 100x bigger
        # 2 ways this manifests:
        # - random 100x errors spread throughout table
        # - a sudden switch between $<->cents at some date
        # This function fixes the first.

        if df.empty:
            return df

        # Easy to detect and fix, just look for outliers = ~100x local median
        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('price-repair-100x', interval)
        if df.shape[0] == 1:
            # Need multiple rows to confidently identify outliers
            logger.debug("Cannot check single-row table for 100x price errors", extra=log_extras)
            return _ensure_repair_column(df)

        df2 = df.copy()

        _set_repair_timezone(df2, tz_exchange)

        # Only import scipy if users actually want function. To avoid
        # adding it to dependencies.
        from scipy import ndimage as _ndimage

        data_cols = ["High", "Open", "Low", "Close", "Adj Close"]  # Order important, separate High from Low
        data_cols = [c for c in data_cols if c in df2.columns]
        f_zeroes = (df2[data_cols] == 0).any(axis=1).to_numpy()
        if f_zeroes.any():
            df2_zeroes = df2[f_zeroes]
            df2 = df2[~f_zeroes]
            df_orig = df[~f_zeroes]  # all row slicing must be applied to both df and df2
        else:
            df2_zeroes = None
            df_orig = df
        if df2.shape[0] <= 1:
            logger.info("Insufficient good data for detecting 100x price errors", extra=log_extras)
            return _ensure_repair_column(df)
        df2_data = df2[data_cols].to_numpy()
        median = _ndimage.median_filter(df2_data, size=(3, 3), mode="wrap")
        ratio = df2_data / median
        ratio_rounded = (ratio / 20).round() * 20  # round ratio to nearest 20
        f = ratio_rounded == 100
        ratio_rcp = 1.0/ratio
        ratio_rcp_rounded = (ratio_rcp / 20).round() * 20  # round ratio to nearest 20
        f_either = f | (ratio_rcp_rounded == 100)
        if not f_either.any():
            logger.debug("No sporadic 100x errors", extra=log_extras)
            return _ensure_repair_column(df)

        # Mark values to send for repair
        tag = -1.0
        for i in range(len(data_cols)):
            fi = f_either[:, i]
            c = data_cols[i]
            df2.loc[fi, c] = tag

        n_before = (df2_data == tag).sum()
        df2 = self._reconstruct_intervals_batch(df2, interval, prepost, tag)
        df2_tagged = df2[data_cols].to_numpy() == tag
        n_after = df2_tagged.sum()

        if n_after > 0:
            # First scale down oversized prices, then recheck the remaining
            # tags before scaling up. Rebuild High/Low after each pass.
            for candidates, factor in ((f, 0.01), (f_either, 100.0)):
                remaining = df2_tagged & candidates
                for i in np.flatnonzero(remaining.any(axis=1)):
                    idx = df2.index[i]
                    for c in ['Open', 'Close']:
                        if remaining[i, data_cols.index(c)]:
                            df2.loc[idx, c] = df.loc[idx, c] * factor
                    if remaining[i, data_cols.index('High')]:
                        df2.loc[idx, 'High'] = df2.loc[idx, ['Open', 'Close']].max()
                    if remaining[i, data_cols.index('Low')]:
                        df2.loc[idx, 'Low'] = df2.loc[idx, ['Open', 'Close']].min()
                df2_tagged = df2[data_cols].to_numpy() == tag
        n_after_crude = df2_tagged.sum()

        n_fixed = n_before - n_after_crude
        n_fixed_crudely = n_after - n_after_crude
        if n_fixed > 0:
            report_msg = f"fixed {n_fixed}/{n_before} currency unit mixups "
            if n_fixed_crudely > 0:
                report_msg += f"({n_fixed_crudely} crudely)"
            logger.info(report_msg, extra=log_extras)

        _restore_unrepaired(df2, df_orig, data_cols, df2_tagged)
        if df2_zeroes is not None:
            _ensure_repair_column(df2_zeroes)
            df2 = pd.concat([df2, df2_zeroes]).sort_index()
            df2.index = pd.to_datetime(df2.index)

        return df2

    @utils.log_indent_decorator
    def _fix_unit_switch(self, df, interval, tz_exchange):
        # Sometimes Yahoo returns few prices in cents/pence instead of $/£
        # I.e. 100x bigger
        # 2 ways this manifests:
        # - random 100x errors spread throughout table
        # - a sudden switch between $<->cents at some date
        # This function fixes the second.
        # Eventually Yahoo fixes but could take them 2 weeks.

        currency = self._history_metadata['currency']
        n = utils._currency_divisor(currency)
        _ensure_repair_column(df)
        f_repair_before = df['Repaired?'].to_numpy()
        df = self._fix_prices_sudden_change(df, interval, tz_exchange, n, unit_switch=True, correct_dividend=True)
        f_repair_after = df['Repaired?'].to_numpy()
        f_repair_unit = f_repair_after & (~f_repair_before)
        if f_repair_unit.any():
            self._history_metadata['currency'] = _MAJOR_CURRENCIES.get(currency, currency)
        return df

    @utils.log_indent_decorator
    def _fix_zeroes(self, df, interval, tz_exchange, prepost):
        # Sometimes Yahoo returns prices=0 or NaN when trades occurred.
        # But most times when prices=0 or NaN returned is because no trades.
        # Impossible to distinguish, so only attempt repair if few or rare.

        if df.empty:
            return df

        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('price-repair-zeroes', interval)

        intraday = interval[-1] in ("m", 'h')

        df = df.sort_index()  # important!
        df2 = df.copy()

        _set_repair_timezone(df2, tz_exchange)

        price_cols = [c for c in _PRICE_COLNAMES_ if c in df2.columns]
        f_prices_bad = (df2[price_cols] == 0.0) | df2[price_cols].isna()

        # Also try correcting bad OHLC e.g. Close < Low
        for c in ('Close', 'Open'):
            f_prices_bad.loc[df2[c] < df2['Low'], [c, 'Low']] = True
            f_prices_bad.loc[df2[c] > df2['High'], [c, 'High']] = True

        df2_reserve = None
        if intraday:
            # Ignore days with >50% intervals containing NaNs
            grp = pd.Series(f_prices_bad.any(axis=1), name="nan").groupby(f_prices_bad.index.date)
            nan_pct = grp.sum() / grp.count()
            dts = nan_pct.index[nan_pct > 0.5]
            f_zero_or_nan_ignore = np.isin(f_prices_bad.index.date, dts)
            df2_reserve = df2[f_zero_or_nan_ignore]
            df2 = df2[~f_zero_or_nan_ignore]
            if df2.empty:
                # No good data
                return _ensure_repair_column(df)
            df2 = df2.copy()
            f_prices_bad = (df2[price_cols] == 0.0) | df2[price_cols].isna()

        f_change = df2["High"].to_numpy() != df2["Low"].to_numpy()
        if self.ticker.endswith("=X"):
            # FX, volume always 0
            f_vol_bad = None
        else:
            f_high_low_good = (~df2["High"].isna().to_numpy()) & (~df2["Low"].isna().to_numpy())
            f_vol_zero = (df2["Volume"] == 0).to_numpy()
            f_vol_bad = f_vol_zero & f_high_low_good & f_change
            # ^ intra-interval price changed without volume, bad

            if not intraday:
                # Interday data: if close changes between intervals with volume=0 then volume is wrong.
                # Possible can repair with intraday, but usually Yahoo does not have the volume.
                close_diff = df2['Close'].diff()
                close_diff.iloc[0] = 0
                close_chg_pct_abs = np.abs(close_diff / df2['Close'])
                f_bad_price_chg = (close_chg_pct_abs > 0.05).to_numpy() & f_vol_zero
                f_vol_bad = f_vol_bad | f_bad_price_chg

        # If stock split occurred, then trading must have happened.
        # I should probably rename the function, because prices aren't zero ...
        if 'Stock Splits' in df2.columns:
            f_split = (df2['Stock Splits'] != 0.0).to_numpy()
            if f_split.any():
                f_change_expected_but_missing = f_split & ~f_change
                if f_change_expected_but_missing.any():
                    f_prices_bad[f_change_expected_but_missing] = True

        # Check whether worth attempting repair
        f_prices_bad = f_prices_bad.to_numpy()
        f_bad_rows = f_prices_bad.any(axis=1)
        if f_vol_bad is not None:
            f_bad_rows = f_bad_rows | f_vol_bad
        if not f_bad_rows.any():
            logger.debug("No price=0 errors to repair", extra=log_extras)
            return _ensure_repair_column(df)
        if f_prices_bad.sum() == len(price_cols) * len(df2):
            # Need some good data to calibrate
            logger.debug("No good data for calibration so cannot fix price=0 bad data", extra=log_extras)
            return _ensure_repair_column(df)

        data_cols = price_cols + ["Volume"]

        # Mark values to send for repair
        tag = -1.0
        for i in range(len(price_cols)):
            c = price_cols[i]
            df2.loc[f_prices_bad[:, i], c] = tag
        if f_vol_bad is not None:
            df2.loc[f_vol_bad, "Volume"] = tag
        # If volume=0 or NaN for bad prices, then tag volume for repair
        f_vol_zero_or_nan = (df2["Volume"].to_numpy() == 0) | (df2["Volume"].isna().to_numpy())
        df2.loc[f_prices_bad.any(axis=1) & f_vol_zero_or_nan, "Volume"] = tag
        # If volume=0 or NaN but price moved in interval, then tag volume for repair
        df2.loc[f_change & f_vol_zero_or_nan, "Volume"] = tag

        df2_tagged = df2[data_cols].to_numpy() == tag
        n_before = df2_tagged.sum()
        dts_tagged = df2.index[df2_tagged.any(axis=1)]
        df2 = self._reconstruct_intervals_batch(df2, interval, prepost, tag)
        df2_tagged = df2[data_cols].to_numpy() == tag
        n_after = df2_tagged.sum()
        dts_not_repaired = df2.index[df2_tagged.any(axis=1)]
        n_fixed = n_before - n_after
        if n_fixed > 0:
            msg = f"{self.ticker}: fixed {n_fixed}/{n_before} value=0 errors in {interval} price data"
            if n_fixed < 4:
                dts_repaired = sorted(list(set(dts_tagged).difference(dts_not_repaired)))
                msg += f": {dts_repaired}"
            logger.debug(msg, extra=log_extras)

        if df2_reserve is not None:
            _ensure_repair_column(df2_reserve)
            _ensure_repair_column(df2)
            df2 = pd.concat([df2, df2_reserve]).sort_index()

            df2_tagged = df2[data_cols].to_numpy() == tag

        _restore_unrepaired(df2, df, data_cols, df2_tagged)
        return df2

    @utils.log_indent_decorator
    def _repair_capital_gains(self, df):
        # Yahoo has started double-counting capital gains in Adj Close,
        # by pre-adding it to dividends column.

        if 'Capital Gains' not in df.columns:
            return df
        if (df['Capital Gains'] == 0).all():
            return df

        logger = utils.get_yf_logger()
        log_extras = {'yf_cat': 'repair-capital-gains', 'yf_symbol': self.ticker}

        df = df.copy()
        df = df.sort_index()

        # Consider price drop to decide if Yahoo double-counted - 
        #   drop should = true dividend + capital gains
        # But need to account for normal price volatility:
        price_changes = df['Close'].pct_change(fill_method=None).abs()
        no_distributions = (df['Dividends'] == 0) & (df['Capital Gains'] == 0)
        price_drop_pct_mean = price_changes[no_distributions].mean()

        # Add columns if not present
        _ensure_repair_column(df)
        df['Adj'] = df['Adj Close'] / df['Close']

        dts = df[df['Capital Gains'] > 0].index
        c = df['Close'].to_numpy()
        ac = df['Adj Close'].to_numpy()
        dcs = {}
        for dt in dts:
            idx = df.index.get_loc(dt)

            if idx > 0:
                # Need a row before for price drop

                dividend = df['Dividends'].iloc[idx]
                capital_gains = df['Capital Gains'].iloc[idx]
                if dividend < capital_gains:
                    # Not possible for 'dividend' to be including capital gains
                    continue

                div_pct = dividend / c[idx-1]
                cg_pct = capital_gains / c[idx-1]

                # Check whether adjusted price drop is closer to dividend vs dividend+capital_gains
                price_drop_pct = (c[idx-1] - c[idx]) / c[idx-1]
                price_drop_pct_excl_vol = price_drop_pct - price_drop_pct_mean
                diff_div = abs(price_drop_pct_excl_vol - div_pct)
                diff_total = abs(price_drop_pct_excl_vol - (div_pct + cg_pct))
                cg_is_double_counted = diff_div < diff_total

                dcs[idx] = cg_is_double_counted

        pct_double_counted = sum(dcs.values()) / len(dcs)
        if pct_double_counted >= 0.666:
            for idx in dcs.keys():
                dt = df.index[idx]

                dividend = df['Dividends'].iloc[idx]
                capital_gains = df['Capital Gains'].iloc[idx]

                # Instead of calculating new adjustment from scratch, 
                # reverse the double-count from existing adjustment.
                # In case don't have all events after last date.
                dividend_true = dividend - capital_gains

                df.loc[dt, 'Dividends'] = dividend_true

                # Correct adjustment for dates before and including this distribution date
                adj_before = (ac[idx-1]/c[idx-1]) / (ac[idx]/c[idx])
                adj_correct = 1.0 - (dividend_true + capital_gains) / c[idx-1]
                correction = adj_correct / adj_before
                df.loc[:dt-_datetime.timedelta(1), 'Adj'] *= correction
                df.loc[:dt, 'Repaired?'] = True
                msg = f"Repaired capital-gains double-count at {dt.date()}. Adj correction = {correction:.4f}"
                logger.info(msg, extra=log_extras)

        df['Adj Close'] = df['Close'] * df['Adj']
        df = df.drop('Adj', axis=1)

        return df

    @staticmethod
    def _apply_intraday_dividends(daily, intraday, lookback_days):
        # Use the original adjustment ratios for every correction, even as
        # earlier prices are updated by successive dividend adjustments.
        daily['Adj'] = daily['Adj Close'] / daily['Close']
        intraday['Adj'] = intraday['Adj Close'] / intraday['Close']
        lookback = pd.Timedelta(days=lookback_days)
        for idx in np.flatnonzero(intraday['Dividends'] != 0)[::-1]:
            dt = intraday.index[idx]
            day = dt.date()
            if lookback_days > 1 and day == intraday.index[0].date():
                # First day of prices. Just copy over dividend.
                intraday.loc[dt, 'Dividends'] = daily['Dividends'].iloc[0]
                continue

            prices = daily.loc[str(day-lookback):str(day)]
            if lookback_days > 1 and len(prices) == 1:
                print("# df2:") ; print(daily)
                print(f"# div_idx = {idx}")
                print(f"# div dt = {dt}")
                print("# df2_div_d:") ; print(prices)
                print(f"# df2 date range: {daily.index[0]} -> {daily.index[-1]}")
                raise Exception('Only 1d of prices - how to apply div-adjust?')
            # With a one-day lookback require both days, as before.
            pos = 1 if lookback_days == 1 else -1
            dividend = prices['Dividends'].iloc[pos]
            intraday.loc[dt, 'Dividends'] = dividend
            if dividend == 0.0:
                # Yahoo doesn't div-adjust intraday, so nothing more needed.
                continue
            correct = prices['Adj'].iloc[pos-1] / prices['Adj'].iloc[pos]
            current = intraday['Adj'].iloc[idx-1] / intraday['Adj'].iloc[idx]
            intraday.loc[:dt-pd.Timedelta(1), 'Adj Close'] *= correct / current
        return intraday.drop('Adj', axis=1)

    @staticmethod
    def _set_dividend_status(status, dt, values):
        for key, value in values.items():
            if key not in status:
                if isinstance(value, (bool, np.bool_)):
                    status[key] = False
                elif isinstance(value, int):
                    status[key] = 0
                elif isinstance(value, float):
                    status[key] = 0.0
                elif key == 'div_true_date':
                    status[key] = pd.Series(dtype='datetime64[ns, UTC]')
                else:
                    raise ValueError(key, value, type(value))
            status.loc[dt, key] = value

    @utils.log_indent_decorator
    def _fix_bad_div_adjust(self, df, interval, prepost):
        # Look for dividend issues:
        # - dividend ~100x the Close change (a currency unit mixup)
        # - dividend missing from Adj Close
        # - dividend is in Adj Close but adjustment is too much, or too small

        # Experimental: also detect dividend in wrong currency e.g. $ not Israel Shekels.
        # But only for big FX rates, otherwise false positives from price volatility.

        if df is None or df.empty:
            return df
        if interval in ['1wk', '1mo', '3mo', '1y']:
            return df
        intraday = interval[-1] in ['h', 'm']

        if 'Capital Gains' in df.columns and (df['Capital Gains']>0).any():
            # So there are capital gains. This function only considers dividends. 
            # I don't want to deal with capital gains being wrong as well!
            # But if you find capital gains that need repair e.g. 100x error, then report to our Github.
            return df

        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('div-adjust-repair-bad', interval)

        f_div = (df["Dividends"] != 0.0).to_numpy()
        if not f_div.any():
            logger.debug('No dividends to check', extra=log_extras)
            return df

        currency_divide = utils._currency_divisor(self._history_metadata['currency'])
        div_status_df = None
        too_big_check_threshold = 0.035

        df = df.sort_index()
        df2 = df.copy()
        _ensure_repair_column(df2)
        df_modified = False

        # Split df2 into: nan data, and non-nan data
        f_nan = df2['Close'].isna().to_numpy()
        df2_nan = df2[f_nan].copy()
        df2 = df2[~f_nan].copy()
        # Possible to have dividends with no prices
        f_nan_prices = df2[_PRICE_COLNAMES_].isna().any(axis=1)
        if f_nan_prices.any():
            # Forward-fill NaN prices. Will restore original values at end.
            df2_nan_prices = df2.loc[f_nan_prices, _PRICE_COLNAMES_].copy()
            df2.loc[:, _PRICE_COLNAMES_] = df2.loc[:, _PRICE_COLNAMES_].ffill()
        else:
            df2_nan_prices = None

        if intraday:
            # Repair logic assume daily intervals.
            # Will carefully merge repairs into intraday at end.
            df2_intraday = df2.copy()
            df2 = self._resample(df2, interval, '1d')

        f_div = (df2["Dividends"] != 0.0).to_numpy()
        if not f_div.any():
            logger.debug('No dividends to check', extra=log_extras)
            return df
        div_indices = np.where(f_div)[0]

        f_inf = df2['Adj Close'].isin([np.inf, -np.inf])
        if f_inf.any():
            # In extreme rare case (SSNLF), Yahoo adj close
            # is so bad that it overflows floating-point type into Infinity.
            # So reduce those massive values.
            f_ninf = ~f_inf
            adjClose = df2['Adj Close'].to_numpy()
            if not adjClose.flags.writeable:
                # to_numpy() can return a read-only view (Pandas copy-on-write)
                adjClose = adjClose.copy()
            close = df2['Close'].to_numpy()
            close10x = close*10
            f_huge = f_ninf & (adjClose > close10x)
            while f_huge.any():
                adjClose[f_huge] = adjClose[f_huge]*0.001
                f_huge = f_ninf & (adjClose > close10x)
            df2['Adj Close'] = adjClose
        df2['Adj Close'] = df2['Adj Close'].replace([np.inf, -np.inf], np.nan)
        df2['Adj'] = df2['Adj Close'] / df2['Close']
        df2['Adj'] = df2['Adj'].bfill()
        f_adjClose_na = df2['Adj Close'].isna() & (~df2['Close'].isna())
        df2.loc[f_adjClose_na, 'Adj Close'] = df2['Adj'][f_adjClose_na] * df2['Close'][f_adjClose_na]
        df2 = df2.drop('Adj', axis=1)

        # Very rarely, the Close (not Adj Close) is already adjusted!
        # Clue is it's often lower than Low. 
        # E.g. ticker MPCC.OL - Oslo exchange data contradicts Yahoo.
        # But sometimes the original data is bad, e.g. LSE sometimes close < low
        # Can attempt to fix:
        fixed_dates = []
        for i in range(len(div_indices)-1, -1, -1):
            div_idx = div_indices[i]
            if div_idx == 0:
                continue
            prices_before = df2.iloc[div_idx-1]
            diff = prices_before['Low'] - prices_before['Close']
            div = df2['Dividends'].iloc[div_idx]
            if diff > 0 and (diff/div-1)<0.01:
                # Close<Low and the difference not bigger than the dividend, 
                # because if diff > dividend then something else caused problem.
                dt_before = df2.index[div_idx-1]
                new_close = prices_before['Close'] + div
                if new_close >= prices_before['Low'] and new_close <= prices_before['High']:
                    df2.loc[dt_before, 'Close'] = new_close
                    adj_after = df2['Adj Close'].iloc[div_idx] / df2['Close'].iloc[div_idx]
                    adj = adj_after * (1.0 - div/df2['Close'].iloc[div_idx-1])
                    df2.loc[dt_before, 'Adj Close'] = df2['Close'].iloc[div_idx-1] * adj
                    df2.loc[dt_before, 'Repaired?'] = True
                    df_modified = True
                    fixed_dates.append(df2.index[div_idx].date())
        if len(fixed_dates) > 0:
            msg = f"Repaired double-adjustment on div days {[str(d) for d in fixed_dates]}"
            logger.info(msg, extra=log_extras)

        def check_currency_error(possibilities, div, post_split, drop, too_big):
            # Split-related corrections must halve the discrepancy. Without
            # a split, any improvement suffices for an undersized dividend.
            state = 'div-too-big' if too_big else 'div-too-small'
            scaled = div / currency_divide if too_big else div * currency_divide
            diff = abs(scaled - drop)
            if post_split is not None:
                scaled_split = post_split / currency_divide if too_big else post_split * currency_divide
                split_diff = abs(scaled_split - drop)
                if not diff < split_diff:
                    state += '-and-pre-split'
                    diff = split_diff
            threshold = 2 if too_big or post_split is not None else 1
            if diff * threshold <= abs(div - drop):
                possibilities.append({'state': state, 'diff': diff})

        # Check dividends if too big/small for the price action
        for i in range(len(div_indices)-1, -1, -1):
            div_idx = div_indices[i]
            dt = df2.index[div_idx]
            div = df2['Dividends'].iloc[div_idx]

            if div_idx == 0:
                continue

            # Correct 100x jumps or drops on the ex-dividend day immediately.
            prev_close = df2['Close'].iloc[div_idx-1]
            low = df2['Low'].iloc[div_idx]
            scaled_close = prev_close
            for scale in (100, 0.01):
                if isclose(low, prev_close * scale, rel_tol=0.025):
                    scaled_close = prev_close * scale
                    # The adjustment uses 100 in both directions.
                    true_adjust = 1.0 - div / (prev_close * 100)
                    present_adj = df2['Adj Close'].iloc[div_idx-1] / prev_close
                    if not isclose(present_adj, true_adjust, rel_tol=0.025):
                        enddt = dt - _datetime.timedelta(seconds=1)
                        df2.loc[:enddt, 'Adj Close'] = true_adjust * df2['Close'].loc[:enddt]
                        df2.loc[:enddt, 'Repaired?'] = True
                    break
            drop = scaled_close - low
            div_pct = div / scaled_close
            if div_idx < len(df2)-1:
                # In low-volume scenarios the price drop can happen a day later.
                drops = np.array([drop, df2['Close'].iloc[div_idx] - df2['Low'].iloc[div_idx+1]])
                drop_2Dmax = np.max(drops)
            else:
                drops = np.array([drop])
                drop_2Dmax = drop

            if (len(df2)-div_idx) < 4:
                end = min(len(df2), div_idx+4)
                start = max(0, end-8)
            else:
                start = max(0, div_idx-4)
                end = min(len(df2), start+8)
            if end-start < 4:
                # Not enough data to estimate volatility
                typical_volatility = np.nan
            else:
                diffs = df2['Close'].iloc[start:end-1].to_numpy() - df2['Low'].iloc[start+1:end].to_numpy()
                typical_volatility = np.mean(np.abs(diffs))

            possibilities = []
            if (drops==0.0).all() and df2['Volume'].iloc[div_idx]==0:
                # Can't analyse price action so use crude heuristics
                pct_zero_vol = np.sum(df2['Volume']==0.0)/len(df2)
                if div_pct*100 < 0.1:
                    # Could be a 0.01x error
                    possibilities.append({'state':'div-too-small', 'diff':0.0})
                # Update: lower threshold for illiquid stocks, because why paying mega dividends?
                elif (pct_zero_vol > 0.75 and div_pct > 0.25) or (div_pct > 1.0):
                    # Could be a 100x error
                    possibilities.append({'state':'div-too-big', 'diff':0.0})
            else:
                split = df2['Stock Splits'].loc[dt]
                if split == 0.0:
                    div_postSplit = None
                else:
                    # Maybe Yahoo has not applied coincident split to dividend
                    div_postSplit = div / split

                    if div_postSplit > div:
                        # Use volatility-adjusted drop
                        _drop = drop - typical_volatility
                    else:
                        _drop = drop_2Dmax
                    if _drop > 0:
                        diff = abs(div-_drop)
                        diff_postSplit = abs(div_postSplit-_drop)
                        if (diff_postSplit * 2) <= diff:
                            possibilities.append({'state':'div-pre-split', 'diff':diff_postSplit})

                # Check for div-too-big
                if div_pct > too_big_check_threshold:
                    if drop_2Dmax <= 0.0:
                        possibilities.append({'state':'div-too-big', 'diff':0.0})
                    else:
                        check_currency_error(possibilities, div, div_postSplit, drop_2Dmax, too_big=True)

                # Check for div-too-small - can be tricked by normal price volatility
                if not np.isnan(typical_volatility):
                    # Update: only use same-day change for too-small, to reduce false-positives
                    drop_wo_vol = drop - typical_volatility
                    if drop_wo_vol > 0 and intraday and prepost:
                        # First, check if pre/post silly games
                        if (df2['Open'].iloc[div_idx]-df2['Close'].iloc[div_idx]) < 0.2*drop_wo_vol:
                            # Price recovered by end of trading session, 
                            # so class this as false positive
                            drop_wo_vol = 0
                    if drop_wo_vol > 0:
                        check_currency_error(possibilities, div, div_postSplit, drop_wo_vol, too_big=False)

            div_status = {'date': dt, 'idx':div_idx, 'div': div, '%': div_pct}
            div_status['drop'] = drop
            div_status['drop_2Dmax'] = drop_2Dmax
            div_status['vol'] = typical_volatility

            div_status['div_too_big'] = False
            div_status['div_too_small'] = False
            div_status['div_pre_split'] = False
            div_status['div_too_big_and_pre_split'] = False
            div_status['div_too_small_and_pre_split'] = False
            if len(possibilities) > 0:
                # Something is wrong with dividend - pick the best correction
                p = min(possibilities, key=lambda k: k['diff'])
                div_status[p['state'].replace('-', '_')] = True

            row = pd.DataFrame([div_status]).set_index('date')
            if div_status_df is None:
                div_status_df = row
            else:
                div_status_df = pd.concat([div_status_df, row])

        if div_status_df is None:
            return df
        checks = [c for c in div_status_df.columns if c.startswith('div_')]
        div_status_df = div_status_df.sort_index()

        def cluster_dividends(sorted_dividends, threshold=7):
            labels = np.zeros(len(sorted_dividends), dtype=int)
            current = [sorted_dividends.iloc[0]]
            for i in range(1, len(sorted_dividends)):
                div = sorted_dividends.iloc[i]
                if div / np.mean(current) < threshold:
                    current.append(div)
                    labels[i] = labels[i-1]
                else:
                    current = [div]
                    labels[i] = labels[i-1] + 1
            return labels

        # Check if the present div-adjustment is too big/small, or missing
        # - too-big determined from Adj Close movement vs Close
        # - too-small compares Adj Close vs dividends
        for i in range(len(div_status_df)):
            div_idx = div_status_df['idx'].iloc[i]
            dt = div_status_df.index[i]
            div = div_status_df['div'].iloc[i]

            div_pct = div / df2['Close'].iloc[div_idx-1]

            # First, check if Yahoo failed to apply dividend to Adj Close
            pre_adj = df2['Adj Close'].iloc[div_idx-1] / df2['Close'].iloc[div_idx-1]
            post_adj = df2['Adj Close'].iloc[div_idx] / df2['Close'].iloc[div_idx]
            div_missing_from_adjclose = post_adj == pre_adj

            # Check if adjustment too small
            present_adj = pre_adj / post_adj
            implied_div_yield = 1.0 - present_adj
            div_adj_is_too_small = implied_div_yield < (0.1*div_pct)

            # ... and use same method for adjustment too big:
            div_adj_exceeds_div = implied_div_yield > (10*div_pct)

            # Can prune the space:
            if div_missing_from_adjclose:
                div_adj_is_too_small = False  # redundant information

            div_status = {'present adj': present_adj}
            div_status['adj_missing'] = div_missing_from_adjclose
            div_status['adj_exceeds_div'] = div_adj_exceeds_div
            div_status['div_exceeds_adj'] = div_adj_is_too_small

            self._set_dividend_status(div_status_df, dt, div_status)
        checks += ['adj_missing', 'adj_exceeds_div', 'div_exceeds_adj']

        def mark_phantom(status, dt):
            status.loc[dt, 'phantom'] = True
            for c in checks:
                status.loc[dt, c] = False

        div_status_df['phantom'] = False
        phantom_proximity_threshold = _datetime.timedelta(days=17)
        f = div_status_df[['div_too_big', 'div_exceeds_adj']].any(axis=1)
        if f.any() and len(div_status_df) > 1:
            # One/some of these may be phantom dividends. Clue is if another correct dividend is very close
            indices = np.where(f)[0]
            dts_to_check = div_status_df.index[f]
            for i in indices:
                div = div_status_df.iloc[i]
                div_dt = div.name
                phantom_dt = None
                if i > 0:
                    other_div = div_status_df.iloc[i-1]
                else:
                    other_div = div_status_df.iloc[i+1]
                ratio1 = (div['div']/currency_divide) / other_div['div']
                ratio2 = div['div'] / other_div['div']
                divergence = min(abs(ratio1-1.0), abs(ratio2-1.0))
                if abs(div_dt-other_div.name) <= phantom_proximity_threshold and not other_div['phantom'] and divergence < 0.01:
                    if other_div.name in dts_to_check:
                        # Both this and previous are anomalous, so mark smallest drop as phantom
                        drop = div['drop']
                        drop_next = other_div['drop']
                        if drop > 1.5*drop_next:
                            phantom_dt = other_div.name
                        else:
                            phantom_dt = div_dt
                    else:
                        phantom_dt = div_dt

                if phantom_dt:
                    mark_phantom(div_status_df, phantom_dt)

        # There might be other phantom dividends - in close proximity and almost-equal to another div.
        # But harder to decide which is the phantom and which is real.
        # Assume phantom has much smaller price drop, otherwise assume is newer.
        ratio_threshold =  0.08  # increased for KAP.IL 2022-July
        for i in range(1, len(div_status_df)):
            div = div_status_df.iloc[i]
            div_dt = div.name
            last_div = div_status_df.iloc[i-1]
            ratio = div['div'] / last_div['div']
            if abs(div_dt-last_div.name) <= phantom_proximity_threshold and not last_div['phantom'] and not div['phantom'] and abs(ratio-1.0) < ratio_threshold:
                mark_phantom(div_status_df, last_div.name if div['drop'] > 1.5*last_div['drop'] else div_dt)

        # Remove phantoms early. Marking one clears all its other checks.
        f_phantom = div_status_df.pop('phantom')
        if f_phantom.any():
            div_dts = div_status_df.index[f_phantom]
            msg = f'Removing phantom div(s): {[str(dt.date()) for dt in div_dts]}'
            logger.info(msg, extra=log_extras)
            for dt in div_dts:
                enddt = dt - _datetime.timedelta(seconds=1)
                for frame in (df2, df2_nan):
                    frame.loc[:enddt, 'Adj Close'] /= div_status_df['present adj'].loc[dt]
                    frame.loc[:enddt, 'Repaired?'] = True
                df2.loc[dt, 'Dividends'] = 0
                df_modified = True
            div_status_df = div_status_df.loc[~f_phantom]

        if not div_status_df[checks].any().any():
            # Maybe failed to detect a too-small div. If div is ~0.01x of previous and next, then
            # treat as a 0.01x error
            if len(div_status_df) > 1:
                for i in range(0, len(div_status_df)):
                    r_pre, r_post = None, None
                    if i > 0:
                        r_pre = div_status_df['%'].iloc[i-1] / div_status_df['%'].iloc[i]
                    if i < (len(div_status_df)-1):
                        r_post = div_status_df['%'].iloc[i+1] / div_status_df['%'].iloc[i]
                    r_pre = r_pre or r_post
                    r_post = r_post or r_pre
                    if abs(r_pre-currency_divide)<20 and abs(r_post-currency_divide)<20:
                        div_dt = div_status_df.index[i]
                        div_status_df.loc[div_dt, 'div_too_small'] = True

        if not div_status_df[checks].any().any():
            if not df_modified:
                return df
            if df2_nan_prices is not None:
                df2.loc[df2_nan_prices.index, _PRICE_COLNAMES_] = df2_nan_prices
            if intraday:
                df2 = self._apply_intraday_dividends(df2, df2_intraday, lookback_days=1)
            if not df2_nan.empty:
                df2 = pd.concat([df2, df2_nan]).sort_index()
            return df2

        # Check if the present div-adjustment contradicts price action
        for i in range(len(div_status_df)):
            div_idx = div_status_df['idx'].iloc[i]
            dt = div_status_df.index[i]
            div = div_status_df['div'].iloc[i]
            div_pct = div / df2['Close'].iloc[div_idx-1]

            # Adj Close should drop by LESS than Close on ex-div, at least for big dividends.
            # Update: Yahoo might be reporting dividend slightly early, meaning
            # Mr Market's price drop happens tomorrow e.g. UNTC in december 2023.
            # Or worse, Yahoo is 1 month early e.g. GWI.L ex-div was mid-April not mid-March
            lookahead_date = dt+_datetime.timedelta(days=35)
            lookahead_idx = bisect.bisect_left(df2.index, lookahead_date)
            lookahead_idx = min(lookahead_idx, len(df2)-1)
            # In rare cases, the price dropped 1 day before dividend (DVD.OL @ 2024-05-15)
            lookback_idx = max(0, div_idx-14)
            # Check for bad stock splits in the lookahead period - 
            # if present, reduce lookahead to before.
            future_changes = df2['Close'].iloc[div_idx:lookahead_idx+1].pct_change()
            f_big_change = (future_changes > 2).to_numpy() | (future_changes < -0.9).to_numpy()
            if f_big_change.any():
                lookahead_idx = div_idx + np.where(f_big_change)[0][0]-1
            
            div_adj_exceeds_prices = False
            div_date_wrong = False
            div_true_date = pd.NaT
            if lookahead_idx > lookback_idx:
                x = df2.iloc[lookback_idx:lookahead_idx+1].copy()
                x['Adj'] = x['Adj Close'] / x['Close']
                x['Adj Low'] = x['Adj'] * x['Low']
                deltas = x['Low'].iloc[1:].to_numpy() - x['Close'].iloc[:-1].to_numpy()
                deltas = np.append([0.0], deltas)
                x['delta'] = deltas
                adjDeltas = x['Adj Low'].iloc[1:].to_numpy() - x['Adj Close'].iloc[:-1].to_numpy()
                adjDeltas = np.append([0.0], adjDeltas)
                x['adjDelta'] = adjDeltas
                deltas = x[['delta', 'adjDelta']]
                if div_pct > 0.05 and div_pct < 1.0:
                    adjDiv = div * x['Adj'].iloc[0]
                    f = deltas['adjDelta'] > (adjDiv*0.6)
                    if f.any():
                        indices = np.where(f)[0]
                        for idx in indices:
                            adjDelta_drop = deltas['adjDelta'].iloc[idx]
                            if adjDelta_drop > 1.001*deltas['delta'].iloc[idx]:
                                # Adjusted price has risen by more than unadjusted, should not happen.
                                # See if Adjusted price later falls by a similar amount. This would mean
                                # dividend has been applied too early.
                                ratios = (-1*deltas['adjDelta'])/adjDelta_drop
                                f_near1_or_above = ratios>=0.8
                                # Update: only check for wrong date if no coincident split.
                                # Because if a split, more likely the div is missing split
                                split = df2['Stock Splits'].loc[dt]
                                pre_split = div_status_df['div_pre_split'].loc[dt]
                                if (split==0.0 or (not pre_split)) and f_near1_or_above.any():
                                    near_indices = np.where(f_near1_or_above)[0]
                                    if len(near_indices) > 1:
                                        penalties = np.zeros(len(near_indices))
                                        for i in range(len(near_indices)):
                                            idx = near_indices[i]
                                            dti = ratios.index[idx]
                                            if dti < dt:
                                                penalties[i] += (dt-dti).days
                                            else:
                                                penalties[i] += 0.1*(dti-dt).days
                                        i = np.argmin(penalties)
                                        reversal_idx = near_indices[i]
                                    else:
                                        reversal_idx = near_indices[0]
                                    div_date_wrong = True
                                    div_true_date = ratios.index[reversal_idx]
                                    break
                                elif adjDelta_drop > 0.39*adjDiv:
                                    # Still true that applied adjustment exceeds price action, 
                                    # just not clear what solution is (if any).
                                    if (x['Adj']<1.0).any():
                                        div_adj_exceeds_prices = True
                                    break

            # Can prune the space:
            div_adj_is_too_small = div_status_df.loc[dt, 'div_exceeds_adj']
            if div_adj_exceeds_prices and div_adj_is_too_small:
                # Contradiction. Assume former tricked by low-liquidity price action
                div_adj_exceeds_prices = False

            div_status = {}
            div_status['adj_exceeds_prices'] = div_adj_exceeds_prices
            div_status['div_date_wrong'] = div_date_wrong
            div_status['div_true_date'] = div_true_date

            if div_adj_exceeds_prices:
                split = df2['Stock Splits'].loc[dt]
                if split != 0.0:
                    # Check again if div missing split. Use looser tolerance
                    # as we know the adjustment seems wrong.
                    div_postSplit = div / split
                    if div_postSplit > div:
                        # Use volatility-adjusted drop
                        typical_volatility = div_status_df['vol'].loc[dt]
                        drop = div_status_df['drop'].loc[dt]
                        _drop = drop - typical_volatility
                    else:
                        drop_2Dmax = div_status_df['drop_2Dmax'].loc[dt]
                        _drop = drop_2Dmax
                    if _drop > 0:
                        diff = abs(div-_drop)
                        diff_postSplit = abs(div_postSplit-_drop)
                        if diff_postSplit <= (diff*1.1):
                            div_status_df.loc[dt, 'div_pre_split'] = True

            self._set_dividend_status(div_status_df, dt, div_status)
            # Where div_date_wrong = True, discard div_too_big to reduce false positives.
            div_status_df.loc[div_status_df['div_date_wrong'].to_numpy(), 'div_too_big'] = False

        checks += ['adj_exceeds_prices', 'div_date_wrong']

        for c in checks:
            if not div_status_df[c].any():
                div_status_df = div_status_df.drop(c, axis=1)
        c = 'div_true_date'
        if c in div_status_df.columns and div_status_df[c].isna().all():
            div_status_df = div_status_df.drop(c, axis=1)
        checks = [c for c in checks if c in div_status_df.columns]

        # With small dividends e.g. < 10%, my error detecting logic can be tricked by price volatility.
        # But by looking at all the dividends, can find errors that previous logic missed.

        div_status_df = div_status_df.sort_values('%')
        div_status_df['cluster'] = cluster_dividends(div_status_df['%'])

        # Check for inconsistencies
        cluster_ids = div_status_df['cluster'].unique()
        for cid in cluster_ids:
            fc = div_status_df['cluster'] == cid
            cluster = div_status_df[fc].sort_index()
            n = len(cluster)
            for c in checks:
                if not cluster[c].to_numpy().any():
                    cluster = cluster.drop(c, axis=1)
            cluster_checks = [c for c in checks if c in cluster.columns]

            for c in cluster_checks:
                f_fail = cluster[c].to_numpy()
                n_fail = np.sum(f_fail)
                if n_fail in [0, n]:
                    continue
                pct_fail = n_fail / n
                if c == 'div_too_big':
                    true_threshold = 1.0
                    fals_threshold = 0.5

                    if 'div_date_wrong' in cluster.columns and (cluster[c] == cluster['div_date_wrong']).all():
                        continue

                    if 'adj_exceeds_prices' in cluster.columns and (cluster[c] == (cluster[c] & cluster['adj_exceeds_prices'])).all():
                        # Treat div_too_big=False as false positives IFF adj_exceeds_prices=true AND 
                        # true ratio above (lowered) threshold.
                        true_threshold = 0.5
                        f_adj_exceeds_prices = cluster['adj_exceeds_prices'].to_numpy()
                        n = len(cluster)
                        n_fail = np.sum(f_adj_exceeds_prices)
                        pct_fail = n_fail / n
                        if pct_fail > true_threshold:
                            f = fc & div_status_df['adj_exceeds_prices'].to_numpy()
                            div_status_df.loc[f, c] = True
                        continue

                    if 'div_exceeds_adj' in cluster.columns and cluster['div_exceeds_adj'].all():
                        # Dividend too big for prices AND the present adjustment,
                        # more likely the dividends are too big.
                        if (cluster['vol'][fc][f_fail]==0).all():
                            # No trading volume to cross-check, so higher thresholds
                            fals_threshold = 2/3
                        else:
                            # Relax thresholds
                            true_threshold = 0.25

                    elif 'adj_exceeds_prices' in cluster.columns and (cluster[c]==cluster['adj_exceeds_prices']).all():
                        # Both dividend and present adjust too big for prices,
                        # more likely the dividends are too big.
                        true_threshold = 1/2

                    else:
                        if self.ticker.endswith('.TA'):
                            # Currency mixups are common
                            true_threshold = 0.74
                        fals_threshold = 1/2

                    if pct_fail >= true_threshold:
                        div_status_df.loc[fc, c] = True
                        if 'div_date_wrong' in div_status_df.columns:
                            # reset this as well
                            div_status_df.loc[fc, 'div_date_wrong'] = False
                            div_status_df.loc[fc, 'div_true_date'] = pd.NaT
                            cluster = div_status_df[fc].sort_index()
                        continue
                    elif pct_fail <= fals_threshold:
                        div_status_df.loc[fc, c] = False
                        continue

                if c == 'div_too_small':
                    true_threshold = 1.0
                    fals_threshold = 0.11
                    if 'adj_exceeds_div' not in cluster.columns:
                        # Adjustment confirms dividends => more likely that 'div_too_small' are false positives: NOT too small
                        true_threshold = 6/11
                        fals_threshold = 1/2
                    if pct_fail >= true_threshold:
                        div_status_df.loc[fc, c] = True
                        continue
                    elif pct_fail <= fals_threshold:
                        div_status_df.loc[fc, c] = False
                        continue

        if 'div_too_big' in checks and 'div_exceeds_adj' in checks:
            c = "adj_too_small"
            div_status_df[c] = False
            for i in range(len(div_status_df)):
                dt = div_status_df.index[i]
                row = div_status_df.iloc[i]
                if row['div_too_big'] and row['div_exceeds_adj']:
                    # Check if div_too_big AND adj-too-small-for-prices
                    div_yield = row['div']
                    pct = row['%']
                    close = div_yield/pct
                    adj_present = row['present adj']
                    implied_div_yield = (1-adj_present)*close
                    ratio = div_yield/implied_div_yield
                    also_correct_adj = abs(ratio-(currency_divide*currency_divide)) < currency_divide
                    if also_correct_adj:
                        div_status_df.loc[dt, c] = True
            if not div_status_df[c].any():
                div_status_df = div_status_df.drop(c, axis=1)
            else:
                checks.append(c)

        if 'div_too_big_and_pre_split' in div_status_df.columns:
            for c in ['div_too_big', 'div_pre_split']:
                if c in div_status_df:
                    div_status_df[c] = div_status_df[c] | div_status_df['div_too_big_and_pre_split']
                else:
                    div_status_df[c] = div_status_df['div_too_big_and_pre_split']
                    checks.append(c)
            div_status_df = div_status_df.drop('div_too_big_and_pre_split', axis=1)
            checks.remove('div_too_big_and_pre_split')

        div_status_df = div_status_df.sort_index()

        # Discard dividends with no problems
        div_status_df = div_status_df[div_status_df[checks].any(axis=1)]
        div_repairs = {}
        for cid in div_status_df['cluster'].unique():
            cluster = div_status_df[div_status_df['cluster'] == cid].sort_index(ascending=False)
            # Apply corrections oldest first within each cluster.
            for i in range(len(cluster)-1, -1, -1):
                row = cluster.iloc[i]
                dt = row.name
                enddt = dt - _datetime.timedelta(seconds=1)

                adj_missing = row.get('adj_missing', False)
                div_exceeds_adj = row.get('div_exceeds_adj', False)
                adj_exceeds_div = row.get('adj_exceeds_div', False)
                adj_exceeds_prices = row.get('adj_exceeds_prices', False)
                div_too_small = row.get('div_too_small', False)
                div_too_big = row.get('div_too_big', False)
                div_pre_split = row.get('div_pre_split', False)
                div_date_wrong = row.get('div_date_wrong', False)
                adj_too_small = row.get('adj_too_small', False)
                n_failed_checks = sum(row[c] for c in checks)

                if div_too_big and adj_exceeds_prices and n_failed_checks == 2:
                    # Fixing the oversized dividend also fixes the adjustment.
                    adj_exceeds_prices = False
                    n_failed_checks -= 1
                if div_date_wrong:
                    if div_too_big:
                        div_too_big = False
                        n_failed_checks -= 1
                    if div_exceeds_adj:
                        div_exceeds_adj = False
                        n_failed_checks -= 1
                if div_pre_split and adj_exceeds_prices:
                    adj_exceeds_prices = False
                    n_failed_checks -= 1

                # Determine the correction before applying it to both the
                # priced rows and the rows set aside because of missing prices.
                repair = None
                correction = None
                adj_correction = None
                if n_failed_checks == 1:
                    if div_exceeds_adj or adj_exceeds_div:
                        repair = 'too-small div-adjust' if div_exceeds_adj else 'too-big div-adjust'
                        adj_correction = (1.0 - row['%']) / row['present adj']
                    elif div_too_small:
                        repair = 'too-small div & div-adjust'
                        df2.loc[dt, 'Dividends'] = row['div'] * currency_divide
                        # Rescale the existing adjustment to match the corrected dividend.
                        target_adj = 1.0 - ((1.0 - row['present adj']) * currency_divide)
                        adj_correction = target_adj / row['present adj']
                    elif div_too_big:
                        repair = 'too-big div & div-adjust'
                        correction = 1.0 / currency_divide
                    elif adj_missing:
                        repair = 'missing div-adjust'
                        adj_correction = 1.0 - row['%']
                    elif div_date_wrong:
                        repair = 'wrong ex-div date'
                        div_true_date = row['div_true_date']
                        close_before = df2['Close'].iloc[row['idx']]
                        true_adj = 1.0 - row['div'] / close_before
                        enddt2 = div_true_date - _datetime.timedelta(seconds=1)
                        # Undo the old adjustment before applying it from the correct date.
                        for frame in (df2, df2_nan):
                            frame.loc[:enddt, 'Adj Close'] *= 1.0 / row['present adj']
                            frame.loc[:enddt2, 'Adj Close'] *= true_adj
                            frame.loc[:enddt, 'Repaired?'] = True
                        df2.loc[div_true_date, 'Dividends'] += row['div']
                        df2.loc[dt, 'Dividends'] = 0
                    elif adj_exceeds_prices:
                        # Nothing else wrong: only correct substantial discrepancies.
                        ratio = (1.0 - row['%']) / row['present adj']
                        if abs(ratio - 1) > 0.05:
                            adj_correction = ratio
                    elif div_pre_split:
                        repair = 'pre-split div & div-adjust'
                        correction = 1.0 / df2['Stock Splits'].loc[dt]

                elif n_failed_checks == 2:
                    if div_too_big and adj_missing:
                        repair = 'too-big div and missing div-adjust'
                        adj_correction = 1.0 - row['%'] / currency_divide
                        df2.loc[dt, 'Dividends'] /= currency_divide
                    elif div_too_small and adj_missing:
                        repair = 'too-small div and missing div-adjust'
                        adj_correction = 1.0 - row['%'] * currency_divide
                        df2.loc[dt, 'Dividends'] *= currency_divide
                    elif div_too_big and div_exceeds_adj:
                        # Adj Close is correct, just fix the dividend.
                        repair = 'div-too-big'
                        df2.loc[dt, 'Dividends'] /= currency_divide
                    elif div_too_small and adj_exceeds_div:
                        repair = 'too-small div'
                        df2.loc[dt, 'Dividends'] *= currency_divide
                    elif div_pre_split and div_exceeds_adj:
                        repair = 'pre-split & too-small div-adjust'
                        correction = 1.0 / df2['Stock Splits'].loc[dt]

                elif n_failed_checks == 3:
                    if div_too_big and div_exceeds_adj and div_pre_split:
                        repair = 'too-big div & pre-split & div-adjust'
                        correction = (1.0 / currency_divide) * (1.0 / df2['Stock Splits'].loc[dt])
                    elif div_too_big and div_exceeds_adj and adj_too_small:
                        repair = 'div-too-big and adj-too-small'
                        close = row['div'] / row['%']
                        div_true = row['div'] / currency_divide
                        df2.loc[dt, 'Dividends'] = div_true
                        adj_correction = (1.0 - div_true / close) / row['present adj']

                if correction is not None:
                    df2.loc[dt, 'Dividends'] = row['div'] * correction
                    adj_correction = (1.0 - row['%'] * correction) / row['present adj']
                if adj_correction is not None:
                    for frame in (df2, df2_nan):
                        frame.loc[:enddt, 'Adj Close'] *= adj_correction
                        frame.loc[:enddt, 'Repaired?'] = True
                if repair is not None:
                    div_repairs.setdefault(repair, []).append(dt)

        for k, dates in div_repairs.items():
            msg = f"Repaired {k}: {[str(dt.date()) for dt in sorted(dates)]}"
            logger.info(msg, extra=log_extras)

        if intraday:
            # With actual repairs, allow a week to find the previous trading day.
            lookback_days = 1 if div_status_df.empty else 7
            df2 = self._apply_intraday_dividends(df2, df2_intraday, lookback_days)
        if df2_nan_prices is not None:
            df2.loc[df2_nan_prices.index, _PRICE_COLNAMES_] = df2_nan_prices
        if not df2_nan.empty:
            df2 = pd.concat([df2, df2_nan]).sort_index()
        return df2

    @utils.log_indent_decorator
    def _fix_unexplained_level_shifts(self, df, interval, tz_exchange):
        # Sometimes Yahoo applies a split-like adjustment to all daily data
        # before a date, but no split exists near that date: prices are Nx too
        # big and Volume Nx too small. N need not match any split ratio,
        # e.g. SOXS before 2026-05-26 is 15x, but its splits are 1:20 and 1:10.
        # So split-repair can't fix this, and N can't be accurately estimated
        # from 1d data because the real price change is unknown: for SOXS the
        # 1d gap was ~17x, because SOXS also fell 18.6% across it.
        # But Yahoo's intraday data is not affected, so use it to measure N,
        # then repair with _fix_prices_sudden_change().
        # A genuine crash appears in intraday data too, so is not repaired.
        if df.empty or interval != '1d':
            return df

        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('price-repair-level-shift', interval)

        min_change = 2.0  # ignore smaller price changes
        n_side = 5  # rows each side of the shift to analyse
        min_side = 3  # shift must persist for this many rows

        df = df.sort_index()
        f_active = (df[_OHLC] > 0).all(axis=1).to_numpy() & (df['Volume'] > 0).to_numpy()
        df2 = df[f_active]
        if len(df2) < 2 * min_side:
            return df
        prices = df2[_OHLC].to_numpy(copy=True)
        detection = self._detect_price_shifts(df2, interval, min_change=min_change)
        if detection is None:
            return df
        idx_shifts = np.flatnonzero(detection.up | detection.down)
        # Split rows can be inactive (e.g. NaN prices), so locate by date
        idx_splits = df2.index.searchsorted(df.index[df['Stock Splits'].to_numpy() != 0])
        # Yahoo only returns 1h data for last 730 days
        now = pd.Timestamp.now('UTC')
        min_dt = now - _datetime.timedelta(days=729)

        candidates = []
        for idx in idx_shifts[::-1]:
            if idx < min_side or len(df2) - idx < min_side:
                continue
            if (np.abs(idx_splits - idx) <= n_side).any():
                # Near a split, so leave to _fix_bad_stock_splits()
                continue

            i0 = max(0, idx - n_side)
            if df2.index[i0] < min_dt:
                logger.debug(f"Possible level shift on {df2.index[idx].date()} but too old to check with 1h data", extra=log_extras)
                continue

            i1 = min(len(df2), idx + n_side)
            candidates.append((idx, i0, i1))

        def is_shift(idx, i0, i1):
            price_shift = np.median(prices[idx:i1, 3]) / np.median(prices[i0:idx, 3])
            return not (1.0 / min_change < price_shift < min_change)

        if not any(is_shift(*candidate) for candidate in candidates):
            return df

        # Fetch the usable two-year 1h window once for every candidate.
        # Restore state after, because history() overwrites it.
        state = (self._history_metadata, self._history_metadata_formatted, self._history_metadata_lazy,
                 self._dividends, self._splits, self._capital_gains)
        fetch_start = min_dt.tz_convert(tz_exchange).date()
        fetch_end = now.tz_convert(tz_exchange).date() + _datetime.timedelta(days=1)
        try:
            df_fine = self._fetch_repair_history(start=fetch_start, end=fetch_end, interval='1h',
                                                prepost=False, actions=False, repair=False)
        except YFRateLimitError:
            raise
        except Exception:
            df_fine = None
        finally:
            (self._history_metadata, self._history_metadata_formatted, self._history_metadata_lazy,
             self._dividends, self._splits, self._capital_gains) = state
        if df_fine is None or df_fine.empty:
            logger.debug("Possible level shifts but no 1h data to check", extra=log_extras)
            return df
        df_fine = df_fine[(df_fine[_OHLC] > 0).all(axis=1)]
        if df_fine.empty:
            return df
        df_fine_1d = df_fine.groupby(df_fine.index.tz_convert(tz_exchange).date).agg(
            Open=('Open', 'first'), High=('High', 'max'), Low=('Low', 'min'), Close=('Close', 'last'))

        for idx, i0, i1 in candidates:
            dt_shift = df2.index[idx]
            # Re-evaluate persistence after previous repairs update prices.
            if not is_shift(idx, i0, i1):
                continue
            ratios = np.full(i1 - i0, np.nan)
            for i in range(i0, i1):
                d = df2.index[i].date()
                if d in df_fine_1d.index:
                    ratios[i - i0] = np.median(prices[i] / df_fine_1d.loc[d, _OHLC].to_numpy())
            ratios_before = ratios[:idx - i0][~np.isnan(ratios[:idx - i0])]
            ratios_after = ratios[idx - i0:][~np.isnan(ratios[idx - i0:])]
            if len(ratios_before) < 2 or len(ratios_after) < 2:
                logger.debug(f"Possible level shift on {dt_shift.date()} but not enough 1h data to check", extra=log_extras)
                continue
            r_before = np.median(ratios_before)
            r_after = np.median(ratios_after)
            tol = np.log(1.05)
            if (np.abs(np.log(ratios_before / r_before)) > tol).any() or (np.abs(np.log(ratios_after / r_after)) > tol).any():
                logger.debug(f"Possible level shift on {dt_shift.date()} but 1d/1h ratios inconsistent: {ratios.round(3)}", extra=log_extras)
                continue
            m = r_before / r_after
            if 0.8 < m < 1.25:
                logger.debug(f"Price change on {dt_shift.date()} also in 1h data, so is genuine", extra=log_extras)
                continue
            # Expect a clean split-like ratio
            m_int = round(m) if m > 1 else 1.0 / round(1.0 / m)
            if abs(m / m_int - 1) > 0.03:
                logger.debug(f"Possible level shift on {dt_shift.date()} but ratio {m:.3f} not clean", extra=log_extras)
                continue

            # Repair with the same logic as a bad split, which also confirms
            # the change with Volume. Dividends are not touched: Yahoo's were
            # correct for SOXS, and _fix_bad_div_adjust() then corrects the
            # div-adjustment.
            f_before = df.index < dt_shift
            n_repaired = df['Repaired?'][f_before].sum() if 'Repaired?' in df.columns else 0
            df_repaired = self._fix_prices_sudden_change(df, interval, tz_exchange, m_int, unit_switch=False, correct_volume=True)
            if 'Repaired?' not in df_repaired or df_repaired['Repaired?'][df_repaired.index < dt_shift].sum() <= n_repaired:
                logger.debug(f"Possible level shift on {dt_shift.date()} but repair did not confirm it", extra=log_extras)
                continue
            df = df_repaired
            prices = df.loc[df2.index, _OHLC].to_numpy(copy=True)
            msg = f"{round(m_int)}x too high" if m_int > 1 else f"{round(1.0 / m_int)}x too low"
            logger.info(f"Corrected unexplained level shift on {dt_shift.date()}: prices before were {msg}", extra=log_extras)

        return df

    @utils.log_indent_decorator
    def _fix_bad_stock_splits(self, df, interval, tz_exchange):
        # Original logic only considered latest split adjustment could be missing, but 
        # actually **any** split adjustment can be missing. So check all splits in df.
        #
        # Improved logic looks for BIG daily price changes that closely match the
        # **nearest future** stock split ratio. This indicates Yahoo failed to apply a new
        # stock split to old price data.
        #
        # There is a slight complication, because Yahoo does another stupid thing.
        # Sometimes the old data is adjusted twice. So cannot simply assume
        # which direction to reverse adjustment - have to analyse prices and detect.
        # Not difficult.

        if df.empty:
            return df

        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('split-repair', interval)

        interday = interval in _INTERDAY_INTERVALS
        if not interday:
            return df

        df = df.sort_index()   # scan splits oldest -> newest
        split_f = df['Stock Splits'].to_numpy() != 0
        if not split_f.any():
            logger.debug('price-repair-split: No splits in data')
            return df

        logger.debug(f'Splits: {str(df["Stock Splits"][split_f].to_dict())}', extra=log_extras)

        _ensure_repair_column(df)
        for split_idx in np.where(split_f)[0]:
            split_dt = df.index[split_idx]
            split = df.loc[split_dt, 'Stock Splits']
            if split_dt == df.index[0]:
                continue

            # Add on a week:
            if interval in ['1wk', '1mo', '3mo']:
                split_idx += 1
            else:
                split_idx += 5
            cutoff_idx = min(df.shape[0], split_idx)  # add one row after to detect big change
            df_pre_split = df.iloc[0:cutoff_idx+1]
            logger.debug(f'split_idx={split_idx} split_dt={split_dt.date()} split={split:.4f}', extra=log_extras)
            logger.debug(f'df dt range: {df_pre_split.index[0].date()} -> {df_pre_split.index[-1].date()}', extra=log_extras)
            df_pre_split_repaired = self._fix_prices_sudden_change(df_pre_split, interval, tz_exchange, split, unit_switch=False, correct_volume=True, correct_dividend=True)
            # Merge back in:
            if cutoff_idx == df.shape[0]-1:
                df = df_pre_split_repaired
            else:
                df_post_cutoff = df.iloc[cutoff_idx+1:]
                if df_post_cutoff.empty:
                    df = df_pre_split_repaired.sort_index()
                else:
                    df = pd.concat([df_pre_split_repaired.sort_index(), df_post_cutoff])
        return df

    @staticmethod
    def _denoise_volume(vol):
        """Fill zero volumes and apply a centred, at-most-nine-row median."""
        W = min(9, len(vol))
        if (W & 1) == 0:
            # even
            W -= 1
        pad = W // 2
        vol_denoised = np.array(vol)
        # For purpose of checking for big volume changes, backward-fill zeroes
        # Volumes are in reverse chronological order.
        mask = vol_denoised != 0
        idx = np.where(mask, np.arange(len(vol_denoised)), len(vol_denoised) - 1)
        idx = np.minimum.accumulate(idx[::-1])[::-1]
        vol_denoised = vol_denoised[idx]
        # Finish with forward-fill
        mask = vol_denoised != 0
        idx = np.where(mask, np.arange(len(vol_denoised)), 0)
        idx = np.maximum.accumulate(idx)
        vol_denoised = vol_denoised[idx]
        if len(vol_denoised) == 0:
            return np.array([])

        # Integer volumes need a floating array to accommodate NaN padding.
        vol_denoised = np.asarray(vol_denoised, dtype=float)
        vol_denoised_padded = np.pad(vol_denoised, (pad, pad), mode="constant", constant_values=np.nan)
        vol_denoised = np.nanmedian(
          sliding_window_view(vol_denoised_padded, W),
          axis=1
        )
        return vol_denoised

    def _detect_price_shifts(self, df, interval, change=None,
                             correct_columns_individually=False, *,
                             min_change=2.0):
        """Return price-only candidate masks and diagnostics, or None.

        Input OHLC values must be non-missing, Adj Close present, and rows
        ordered by date. Candidate detection uses dividend-adjusted prices.
        Masks retain that order: row i compares its prices with row i-1,
        so the first row is never a signal. No Volume column is required.

        With ``change``, preserve the repair detector's ratio-dependent
        thresholds and global price-volatility checks. Without it, use the
        explicit ``min_change`` threshold to find unknown multiples.
        Individual-column FX repair retains raw per-column ratios after
        estimating global volatility from dividend-adjusted prices.

        These are candidates, not repair authorisation. The repair caller
        screens volume and then applies local price-volatility filtering.
        """
        if df.empty:
            return None
        if change is None and min_change <= 1:
            raise ValueError('min_change must exceed 1')

        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('price-shift', interval)
        fix_type = 'price shift'
        split = change
        split_rcp = 1.0 if split is None else 1.0 / split
        split_max = min_change if split is None else max(split, split_rcp)
        interday = interval in _INTERDAY_INTERVALS
        df2 = df[_PRICE_COLNAMES_]
        n = len(df2)
        debug_cols = ['Close']
        df_workings = df2[debug_cols].copy()

        # Calculate daily price % change. To reduce effect of price volatility,
        # calculate change for each _OHLC column.
        if interday and interval != '1d' and split not in [100, 0.001]:
            # Avoid using 'Low' and 'High'. For multiday intervals, these can be
            # very volatile which reduces ability to detect genuine stock split errors
            price_data_cols = ['Open','Close']
        else:
            price_data_cols = _OHLC
        _1d_change_x = np.full((n, len(price_data_cols)), 1.0)
        price_data = df2[price_data_cols].to_numpy(copy=True)
        f_zero = price_data == 0.0
        if f_zero.any():
            price_data[f_zero] = 1.0

        # Update: if a VERY large dividend is paid out, then can be mistaken for a 1:2 stock split.
        # Fix = use adjusted prices
        f_zero = df2['Close'] == 0
        if f_zero.any():
            adj = np.ones(len(df2))
            adj[~f_zero] = df2['Adj Close'].to_numpy()[~f_zero] / df2['Close'].to_numpy()[~f_zero]
        else:
            adj = df2['Adj Close'].to_numpy() / df2['Close'].to_numpy()
        df_dtype = price_data.dtype
        if df_dtype == np.int64:
            price_data = price_data.astype('float')
        for j in range(price_data.shape[1]):
            price_data[:,j] *= adj
            if _OHLC[j] in df_workings.columns:
                df_workings[price_data_cols[j]] *= adj
        if df_dtype == np.int64:
            price_data = price_data.astype('int')

        _1d_change_x[1:] = price_data[1:, ] / price_data[:-1, ]

        f_zero_num_denom = f_zero | np.roll(f_zero, 1, axis=0)
        if f_zero_num_denom.any():
            _1d_change_x[f_zero_num_denom] = 1.0
        if interday and interval != '1d':
            # average change
            _1d_change_denoised = np.average(_1d_change_x, axis=1)
        else:
            # The median is less sensitive to extreme lows.
            _1d_change_denoised = np.median(_1d_change_x, axis=1)
        f_na = np.isnan(_1d_change_denoised)
        if f_na.any():
            # Possible if data was too old for reconstruction.
            _1d_change_denoised[f_na] = 1.0

        if change is None:
            threshold = min_change
        else:
            # If all 1D changes are closer to 1.0 than split, exit
            if np.max(_1d_change_denoised) < (split_max - 1) * 0.5 + 1 and np.min(_1d_change_denoised) > 1.0 / ((split_max - 1) * 0.5 + 1):
                logger.debug(f'No {fix_type}s detected', extra=log_extras)
                return None

            avg, sd, sd_pct = _estimate_change_variation(_1d_change_denoised)
            logger.debug(f"Estimation of true 1D change stats: mean = {avg:.2f}, StdDev = {sd:.4f} ({sd_pct*100.0:.1f}% of mean)", extra=log_extras)

            # Only proceed if split adjustment far exceeds normal 1D changes
            largest_change_pct = _largest_normal_change(sd_pct, interval)
            if split_max < 1.0 + largest_change_pct:
                logger.debug("Split ratio too close to normal price volatility. Won't repair", extra=log_extras)
                logger.debug(f"sd_pct = {sd_pct:.4f}  largest_change_pct = {largest_change_pct:.4f}", extra=log_extras)
                return None

            # Now can detect bad split adjustments
            # Set threshold to halfway between split ratio and largest expected normal price change
            logger.debug(f"split_max={split_max:.3f} largest_change_pct={largest_change_pct:.4f}", extra=log_extras)
            threshold = 1+ (split_max-1 + largest_change_pct) * 0.6
            logger.debug(f"threshold={threshold:.3f}, threshold_rcp={1.0/threshold:.3f}", extra=log_extras)

        if correct_columns_individually:
            _1d_change_x = np.full((n, 4), 1.0)
            price_data = df2[_OHLC].replace(0.0, 1.0).to_numpy()
            price_data_cols = _OHLC
            _1d_change_x[1:] = price_data[1:, ] / price_data[:-1, ]
        else:
            _1d_change_x = _1d_change_denoised

        r = _1d_change_x / split_rcp
        f_down = _1d_change_x < (1.0 / threshold)
        f_up = _1d_change_x > threshold
        f = f_down | f_up
        if not f.any():
            return None

        if correct_columns_individually:
            for j in range(len(price_data_cols)):
                c = price_data_cols[j]
                df_workings[c+' 1D %'] = _1d_change_x[:, j]
                df_workings[c+' 1D %'] = df_workings[c+' 1D %'].round(3)
                df_workings[c+'_r'] = r[:, j]
                df_workings[c+'_r'] = df_workings[c+'_r'].round(2).astype('str')
                df_workings[c+'_down'] = f_down[:, j]
                df_workings[c+'_up'] = f_up[:, j]
                df_workings[c+'_f'] = f[:, j]
        else:
            df_workings['1D %'] = _1d_change_denoised
            df_workings['1D %'] = df_workings['1D %'].round(3)
            df_workings['r'] = r
            df_workings['down'] = f_down
            df_workings['up'] = f_up
            df_workings['r'] = df_workings['r'].round(2).astype('str')
            df_workings['f'] = f

        return _PriceShiftDetection(f_up, f_down, df_workings)

    def _estimate_volume_shift_threshold(self, df, interval, change, detection):
        """Estimate the threshold for later sustained-volume verification.

        Use the original reverse-date-ordered price candidates to delimit
        denoising blocks, before any screening changes those boundaries.
        Return (threshold, denoised volume ratios); neither input is mutated.
        Per-column repair does not use range-volume verification.
        """
        if detection.up.ndim == 2:
            return None, None
        indices = np.flatnonzero(detection.up | detection.down)
        vol = df['Volume'].to_numpy()
        if len(indices) == 0 or (vol == 0).all():
            return None, None

        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('price-shift-volume', interval)
        split_max = max(change, 1.0 / change)
        n = len(df)

        # Denoise in chunks, marked by price spikes/drops
        vol_denoised = np.full(n, 0)
        start = 0
        for end in indices:
            vol_denoised[start:end] = self._denoise_volume(vol[start:end])
            start = end
        vol_denoised[start:] = self._denoise_volume(vol[start:])
        _1d_volChg = np.full(n, 1.0)
        f_zero = vol_denoised[:-1] == 0
        if not f_zero.any():
            _1d_volChg[1:] = vol_denoised[1:] / vol_denoised[:-1]
        else:
            _1d_volChg[1:][~f_zero] = vol_denoised[1:][~f_zero] / vol_denoised[:-1][~f_zero]

        # Carefully calculate largest normal volume change %.
        avg, sd, sd_pct = _estimate_change_variation(_1d_volChg)
        logger.debug(f"Estimation of true 1D volChg stats: mean = {avg:.2f}, StdDev = {sd:.4f} ({sd_pct*100.0:.1f}% of mean)", extra=log_extras)
        # Account for normal variation when estimating a sustained volume shift.
        largest_volChg_pct = _largest_normal_change(sd_pct, interval)
        # volChg_pct is a windowed median, so threshold can (and needs to be) more relaxed
        threshold_volUnitChg = 1+ (split_max-1 + largest_volChg_pct) * 0.2
        logger.debug(f"largest_volChg_pct = {largest_volChg_pct:.4f}, threshold_volUnitChg = {threshold_volUnitChg:.2f}", extra=log_extras)

        return threshold_volUnitChg, _1d_volChg

    def _filter_price_shifts_on_volume_spikes(self, df, interval, detection):
        """Screen reverse-date-ordered candidates for volume spikes.

        Return fresh masks/diagnostics, or None if volume is unavailable or
        no candidates survive. Local price filters run afterwards because
        they depend on which signals were screened.
        """
        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('price-shift-volume', interval)

        f_up = detection.up.copy()
        f_down = detection.down.copy()
        correct_columns_individually = f_up.ndim == 2
        df_workings = detection.workings.copy()

        vol = df['Volume'].to_numpy()
        if (vol==0.0).all():
            # Preserve the existing requirement for volume data before repair.
            logger.debug("No Volume data", extra=log_extras)
            return None
        df_workings.insert(1, 'Vol', df['Volume'])
        fna = df_workings['Vol'].isna()
        if fna.any():
            df_workings['VolStr'] = ''
            df_workings.loc[fna, 'VolStr'] = 'NaN'
            df_workings.loc[~fna, 'VolStr'] = (df_workings['Vol'][~fna]/1e6).astype('int').astype('str') + 'm'
            df_workings['Vol'] = df_workings['VolStr']
        else:
            df_workings['Vol'] = (df_workings['Vol']/1e6).astype('int').astype('str') + 'm'

        f_up_ndims = len(f_up.shape)
        f_up_shifts = f_up if f_up_ndims==1 else f_up.any(axis=1)
        # In rare cases e.g. real disasters, the price actually drops massively on huge volume
        if f_up_shifts.any():
            nf_up_shifts = ~f_up_shifts
            flat_indices = np.where(nf_up_shifts)[0]
            f_down_ndims = len(f_down.shape)
            down_dts = df.index[f_down if f_down_ndims==1 else f_down.any(axis=1)]
            for idx in np.where(f_up_shifts)[0]:
                i = idx-1  # this is when price actually dropped
                dt = df.index[i]
                v = df['Volume'].iloc[i]

                # Select 20 rows after i (earlier in time)
                # are not triggers (big price moves).
                i_pos_in_flat_indices = nf_up_shifts[:i].sum()
                start = max(0, i_pos_in_flat_indices - 15)
                end = min(len(flat_indices), start+30+1)
                block = df.iloc[flat_indices[start:end]]
                block = block.sort_index()
                down_dts_from = down_dts[down_dts>=dt]
                if len(down_dts_from) > 0:
                    next_down_dt = min(down_dts_from)
                    if next_down_dt == dt:
                        # Only this row has price drop, so will look like a volume spike but
                        # is definitely a data error to repair.
                        block_after = None
                    else:
                        block_after = block.loc[dt+_datetime.timedelta(1):next_down_dt-_datetime.timedelta(1)]
                else:
                    block_after = block.loc[dt+_datetime.timedelta(1):]
                if block_after is not None and len(block_after) > 1:
                    values = block_after['Volume'].to_numpy()
                    std = np.std(values, ddof=1)
                    if std == 0.0:
                        continue
                    mean = np.mean(values)
                    z_score_after = (v - mean) / std
                    z_score_after_d1 = (values[0] - mean) / std
                    if max(z_score_after, z_score_after_d1) > 2:
                        # There was a volume spike around this date, so
                        # the price drop may reflect a genuine market event.
                        logger.debug(f"Detected potential genuine price move on {dt.date()}, ignoring price drop")
                        f_up[idx] = False
        if not (f_up | f_down).any():
            return None
        if correct_columns_individually:
            for j, c in enumerate(_OHLC):
                df_workings[c+'_down'] = f_down[:, j]
                df_workings[c+'_up'] = f_up[:, j]
                df_workings[c+'_f'] = f_down[:, j] | f_up[:, j]
        else:
            df_workings['down'] = f_down
            df_workings['up'] = f_up
            df_workings['f'] = f_down | f_up
        return _PriceShiftDetection(f_up, f_down, df_workings)

    def _filter_price_shifts_that_match_local_stdev(self, df, interval, change, detection):
        """Apply local price-volatility checks after volume-spike screening."""
        logger = utils.get_yf_logger()
        log_extras = self._repair_log_extras('price-shift', interval)

        f_up = detection.up.copy()
        f_down = detection.down.copy()
        df_workings = detection.workings.copy()
        if f_up.ndim == 2:
            # Local volatility screening only applies to whole-row shifts.
            close = _OHLC.index('Close')
            f_down[:, close] &= df_workings['Close_f'].to_numpy()
            f_up[:, close] &= df_workings['Close_f'].to_numpy()
        else:
            split_max = max(change, 1.0 / change)
            if interval.endswith('d'):
                lookback = 10
            elif interval.endswith('m'):
                lookback = 100
            else:
                lookback = 3
            # Recalculate on each signal: earlier rejections change the sample.
            for idx in np.flatnonzero(f_up | f_down):
                idx_end = min(len(df)-1, idx+2)
                idx_start = max(0, idx-lookback)
                changes_local = df_workings.iloc[idx_start:idx_end]
                clean_changes = changes_local['1D %'][~changes_local['f']].to_numpy()
                sd_pct = np.std(clean_changes) / np.mean(clean_changes)
                largest_change_pct = _largest_normal_change(sd_pct, interval)
                threshold = 1+(split_max-1 + largest_change_pct) * 0.5
                big_change = df_workings['1D %'].iloc[idx]
                if big_change < threshold and big_change > 1.0/threshold:
                    dt = df.index[idx]
                    logger.debug(f"Unusual price action @ {dt.date()} is actually similar to local price volatility, so ignoring (StdDev % mean = {sd_pct*100:.1f}%)")
                    df_workings.loc[dt, 'f'] = False
            f_down &= df_workings['f'].to_numpy()
            f_up &= df_workings['f'].to_numpy()

        if not (f_down | f_up).any():
            logger.debug('No price shifts detected', extra=log_extras)
            return None

        return detection._replace(up=f_up, down=f_down, workings=df_workings)

    def _reconcile_price_shifts_with_volume(self, vol, ranges, f_up, f_down,
                                    volume_threshold, unit_switch=False):
        """Return volume-confirmed ranges without mutating the input list.

        ``vol`` and masks are reverse-date-ordered. Ranges use half-open row
        indices. Preserve reverse traversal and pooled-volume sampling so a
        rejected range cannot participate in subsequent comparisons. Splits
        may also pass the >15-standard-deviation fallback; unit switches must
        satisfy the original no-inverse-volume-shift criterion.
        """
        ranges = list(ranges)
        for i in range(len(ranges)-1, -1, -1):
            r = ranges[i]
            # For very short ranges, add on adjacent ranges so that
            # the 2x volume arrays have good lengths.
            vol_during = vol[r[0]:r[1]]
            vol_outside = np.array([])
            if i==0 and r[0] > 0:
                vol_outside = vol[max(0,r[0]-10) : r[0]]
            elif i==len(ranges)-1 and r[1] < len(vol):
                vol_outside = vol[r[1] : min(r[1]+10, len(vol))]
            for step in range(1, len(ranges)):
                if np.sum(vol_outside>0) > 10 and np.sum(vol_during>0) > 10:
                    # Have enough to compare
                    break
                i2 = i-step
                i2n = i2+1
                i3 = i+step
                i3b = i3-1
                if i2 >= 0:
                    r2 = ranges[i2]
                    if np.sum(vol_during>0) < 10:
                        vol_during = np.append(vol[r2[0]:r2[1]], vol_during)
                    if np.sum(vol_outside>0) < 10:
                        if i2n < len(ranges):
                            r2n = ranges[i2n]
                            vol_outside = np.append(vol[r2[1]:r2n[0]], vol_outside)
                if i3 < len(ranges):
                    r3 = ranges[i3]
                    if np.sum(vol_during>0) < 10:
                        vol_during = np.append(vol[r3[0]:r3[1]], vol_during)
                    if np.sum(vol_outside>0) < 10:
                        if i3b >= 0:
                            r3b = ranges[i3b]
                            vol_outside = np.append(vol[r3b[1]:r3[0]], vol_outside)
            vol_outside = vol_outside[vol_outside>0]
            vol_during = vol_during[vol_during>0]
            volOutside_denoised = self._denoise_volume(vol_outside)
            volDuring_denoised = self._denoise_volume(vol_during)
            if len(volDuring_denoised) == 0 or len(volOutside_denoised) == 0:
                # No volume to check, so retain the candidate.
                continue
            volDuringMean = np.mean(volDuring_denoised)
            volOutsideMean = np.mean(volOutside_denoised)
            boundary_vol_change = volDuringMean / volOutsideMean
            inverse_change = ((boundary_vol_change < 1.0 / volume_threshold and f_up[r[0]]) or
                              (boundary_vol_change > volume_threshold and f_down[r[0]]))
            if unit_switch:
                # Unlike bad splits, unit switches should not affect volume.
                if inverse_change:
                    del ranges[i]
            elif not inverse_change:
                # A split can change volume by a different multiple. Accept a
                # large separation in standard deviations as a fallback.
                if len(volDuring_denoised) >= 4 and len(volOutside_denoised) >= 4:
                    volDiff = abs(volDuringMean - volOutsideMean)
                    multiple = max(volDiff / np.std(volDuring_denoised), volDiff / np.std(volOutside_denoised))
                    if multiple > 15:
                        continue
                del ranges[i]

        return ranges

    @utils.log_indent_decorator
    def _fix_prices_sudden_change(self, df, interval, tz_exchange, change, unit_switch=False, correct_volume=False, correct_dividend=False):
        if df.empty:
            return df

        logger = utils.get_yf_logger()
        category = 'price-repair-100x' if unit_switch else 'price-repair-split'
        log_extras = self._repair_log_extras(category, interval)

        split = change
        split_rcp = 1.0 / split
        split_max = max(split, split_rcp)
        interday = interval in _INTERDAY_INTERVALS

        if unit_switch:
            fix_type = '100x error'
            start_min = None
        else:
            fix_type = 'bad split'
            # start_min = 1 year before oldest split. The frame can have no
            # split when called by _fix_unexplained_level_shifts().
            f = df['Stock Splits'].to_numpy() != 0.0
            if f.any():
                start_min = (df.index[f].min() - _dateutil.relativedelta.relativedelta(years=1)).date()
            else:
                start_min = None
        logger.debug(f'start_min={start_min} change={change:.4f} (rcp={1.0/change:.4f})', extra=log_extras)


        # Stock splits affect whole rows. Only unit switches can require
        # individual corrections when prices within a row disagree wildly.
        correct_columns_individually = False
        if unit_switch:
            prices = df[_OHLC]
            correct_columns_individually = bool((((prices.max(axis=1) / prices.min(axis=1)) - 1).abs() > 0.5 * split_max).any())
        logger.debug(f'correct_columns_individually={correct_columns_individually}', extra=log_extras)

        # Do not attempt repair of the split is small,
        # could be mistaken for normal price variance
        if 0.8 < split < 1.25:
            logger.debug("Split ratio too close to 1. Won't repair", extra=log_extras)
            return df

        df2 = df.copy().sort_index(ascending=False)
        _set_repair_timezone(df2, tz_exchange)

        # Take-out nan rows. Will add back at end.
        f_nan = df2[_OHLC].isna().any(axis=1)
        df2_nan = df2[f_nan].copy()
        df2 = df2[~f_nan].copy()

        n = df2.shape[0]

        # If stock is currently suspended and not in USA, then usually Yahoo introduces
        # 100x errors into suspended intervals. Clue is no price change and 0 volume.
        # Better to use last active trading interval as baseline.
        # Update: intra-interval 100x/0.01x errors can trick Low==High
        f_no_activity = df2['Volume']==0
        appears_suspended = f_no_activity.any() and np.where(f_no_activity)[0][0]==0
        f_active = ~f_no_activity
        idx_latest_active = np.where(f_active & np.roll(f_active, 1))[0]
        if len(idx_latest_active) == 0:
            # In rare cases, not enough trading activity for 2+ consecutive days e.g. CLC.L
            idx_latest_active = np.where(f_active)[0]
        if len(idx_latest_active) == 0:
            idx_latest_active = None
        else:
            idx_latest_active = int(idx_latest_active[0])
        log_msg = f'appears_suspended={appears_suspended}, idx_latest_active={idx_latest_active}'
        if idx_latest_active is not None:
            log_msg += f' ({df2.index[idx_latest_active].date()})'
        logger.debug(log_msg, extra=log_extras)

        detection = self._detect_price_shifts(
            df2, interval, change,
            correct_columns_individually=correct_columns_individually)
        if detection is None:
            return df
        threshold_volUnitChg, volume_ratios = self._estimate_volume_shift_threshold(
            df2, interval, change, detection)
        detection = self._filter_price_shifts_on_volume_spikes(df2, interval, detection)
        if detection is None:
            return df
        detection = self._filter_price_shifts_that_match_local_stdev(df2, interval, change, detection)
        if detection is None:
            return df
        f_up = detection.up
        f_down = detection.down
        f = f_down | f_up
        df_workings = detection.workings
        if volume_ratios is not None:
            df_workings['vol 1D %'] = volume_ratios.round(3)
        debug_cols = ['Close']
        sudden_change_repaired = np.full(len(df2), False)

        # Update: if any 100x changes are soon after a stock split, so could be confused with split error, then abort
        threshold_days = 30
        f_splits = df2['Stock Splits'].to_numpy() != 0.0
        if change in [100.0, 0.01] and f_splits.any():
            indices_A = np.where(f_splits)[0]
            indices_B = np.where(f)[0]
            gaps = indices_B[:, None] - indices_A
            # Because data is sorted in DEscending order, need to flip gaps
            gaps *= -1
            f_pos = gaps > 0
            if f_pos.any():
                gap_min = gaps[f_pos].min()
                gap_td = utils._interval_to_timedelta(interval) * gap_min
                if isinstance(gap_td, _dateutil.relativedelta.relativedelta):
                    idx = np.where(gaps==gap_min)[0][0]
                    dt = df2.index[idx]
                    within_threshold = (dt + gap_td) < (dt + _dateutil.relativedelta.relativedelta(days=threshold_days))
                else:
                    within_threshold = gap_td < _datetime.timedelta(days=threshold_days)
                if within_threshold:
                    logger.info('100x changes are too soon after stock split events, aborting', extra=log_extras)
                    return df

        if logger.isEnabledFor(logging.DEBUG):
            df_workings['i'] = list(range(0, df_workings.shape[0]))
            df_workings['i_rev'] = df_workings.shape[0]-1 - df_workings['i']
            if correct_columns_individually:
                f_change = df_workings[[c+'_down' for c in debug_cols]].any(axis=1) | df_workings[[c+'_up' for c in debug_cols]].any(axis=1)
            else:
                f_change = df_workings['down'] | df_workings['up']
            f_change = f_change | np.roll(f_change, -1) | np.roll(f_change, 1) | np.roll(f_change, -2) | np.roll(f_change, 2)
            with pd.option_context('display.max_rows', None, 'display.max_columns', 12, 'display.width', 1200):
                logger.debug("price-repair-split: my workings:" + '\n' + str(df_workings[f_change]))

        any_m_lt_1 = False
        anchor = 0
        if idx_latest_active is not None:
            idx_rev_latest_active = n - 1 - idx_latest_active
            logger.debug(f'idx_latest_active={idx_latest_active}, idx_rev_latest_active={idx_rev_latest_active}', extra=log_extras)
            if appears_suspended and idx_latest_active >= np.where(f)[0][0]:
                anchor = idx_latest_active

        def repair_ranges(signals, up, down):
            # Pair transitions starting at the latest active row. A suspended
            # tail needs a second pass in the opposite direction, with the
            # resulting half-open ranges mapped back to global row numbers.
            ranges = []

            def add_ranges(mask, falling, offset, reverse=False):
                # A signal at the baseline itself is meaningless.
                indices = np.flatnonzero(mask[offset+1:]) + offset + 1
                for i in range(0, len(indices), 2):
                    start = indices[i]
                    end = indices[i+1] if i+1 < len(indices) else n
                    adj = 'split' if falling[start] == (split > 1.0) else '1.0/split'
                    if reverse:
                        start, end = n-end, n-start
                    ranges.append((start, end, adj))

            add_ranges(signals, down, anchor)
            if anchor:
                add_ranges(np.flip(np.roll(signals, -1)), np.flip(np.roll(up, -1)), n-1-anchor, reverse=True)
            return ranges

        if correct_columns_individually:
            if correct_volume:
                # If Open or Close is repaired but not both,
                # then this means the interval has a mix of correct
                # and errors. A problem for correcting Volume,
                # so use a heuristic:
                # - if both Open & Close were Nx bad => Volume is Nx bad
                # - if only one of Open & Close are Nx bad => Volume is 0.5*Nx bad
                f_open_fixed = np.full(n, False)
                f_close_fixed = np.full(n, False)

            column_ranges = {}
            for j, c in enumerate(_OHLC):
                ranges = repair_ranges(f[:, j], f_up[:, j], f_down[:, j])
                logger.debug(f"column '{c}' ranges: {ranges}", extra=log_extras)
                if ranges:
                    column_ranges[c] = ranges

            if len(column_ranges) == 1:
                col = next(iter(column_ranges))
                logger.debug(f'Potential {fix_type} detected only in column {col}, so treating as false positive (ignore)', extra=log_extras)
            elif column_ranges:
                # Only correct if at least 2 columns require correction.
                counts = []
                for c, ranges in column_ranges.items():
                    n_corrected = 0
                    for r in ranges:
                        m, m_rcp = (split, split_rcp) if r[2] == 'split' else (split_rcp, split)
                        any_m_lt_1 = any_m_lt_1 or m < 0.99
                        start, end = df2.index[r[1]-1], df2.index[r[0]]
                        if interday:
                            start, end = start.date(), end.date()
                        logger.debug(f"Corrected {fix_type} on col={c} range=[{start}:{end}] m={m:.4f}", extra=log_extras)
                        n_corrected += r[1]-r[0]
                        df2.iloc[r[0]:r[1], df2.columns.get_loc(c)] *= m
                        if c == 'Close':
                            df2.iloc[r[0]:r[1], df2.columns.get_loc('Adj Close')] *= m
                        if correct_volume:
                            if c == 'Open':
                                f_open_fixed[r[0]:r[1]] = True
                            elif c == 'Close':
                                f_close_fixed[r[0]:r[1]] = True
                        sudden_change_repaired[r[0]:r[1]] = True
                    counts.append(f'{c}={n_corrected}x')
                logger.info('Corrected: ' + ', '.join(counts), extra=log_extras)

                # Recalculate extrema only after Open and Close have been repaired.
                for ranges in column_ranges.values():
                    for start, end, adj in ranges:
                        m = split if adj == 'split' else split_rcp
                        prices = df2[['Open', 'Close']].iloc[start:end]
                        if m > 1:
                            df2.iloc[start:end, df2.columns.get_loc('Low')] = prices.min(axis=1)
                        else:
                            df2.iloc[start:end, df2.columns.get_loc('High')] = prices.max(axis=1)

            if correct_volume:
                f_open_and_closed_fixed = f_open_fixed & f_close_fixed
                f_open_xor_closed_fixed = np.logical_xor(f_open_fixed, f_close_fixed)
                if f_open_and_closed_fixed.any():
                    df2.loc[f_open_and_closed_fixed, "Volume"] = (df2.loc[f_open_and_closed_fixed, "Volume"] * m_rcp).round().astype('int')
                if f_open_xor_closed_fixed.any():
                    df2.loc[f_open_xor_closed_fixed, "Volume"] = (df2.loc[f_open_xor_closed_fixed, "Volume"] * 0.5 * m_rcp).round().astype('int')

        else:
            n_corrected = 0
            ranges = repair_ranges(f, f_up, f_down)
            if start_min is not None:
                # Prune ranges that are older than start_min
                for i in range(len(ranges)-1, -1, -1):
                    r = ranges[i]
                    if df2.index[r[0]].date() < start_min:
                        logger.debug(f'Pruning range {df2.index[r[0]]}->{df2.index[r[1]-1]} because too old.', extra=log_extras)
                        del ranges[i]

            ranges = self._reconcile_price_shifts_with_volume(
                df2['Volume'].to_numpy(), ranges, f_up, f_down,
                threshold_volUnitChg, unit_switch=unit_switch)

            for r in ranges:
                m, m_rcp = (split, split_rcp) if r[2] == 'split' else (split_rcp, split)
                any_m_lt_1 = any_m_lt_1 or m < 0.99
                logger.debug(f"range={r} m={m}", extra=log_extras)
                for c in _PRICE_COLNAMES_:
                    df2.iloc[r[0]:r[1], df2.columns.get_loc(c)] *= m
                if correct_dividend:
                    df2.iloc[r[0]:r[1], df2.columns.get_loc('Dividends')] *= m
                if correct_volume:
                    col_loc = df2.columns.get_loc("Volume")
                    df2.iloc[r[0]:r[1], col_loc] = (df2.iloc[r[0]:r[1], col_loc] * m_rcp).round().astype('int')
                sudden_change_repaired[r[0]:r[1]] = True
                if r[0] == r[1] - 1:
                    if interday:
                        msg = f"Corrected {fix_type} on interval {df2.index[r[0]].date()}"
                    else:
                        msg = f"Corrected {fix_type} on interval {df2.index[r[0]]}"
                else:
                    # Note: df2 sorted with index descending
                    start = df2.index[r[1] - 1]
                    end = df2.index[r[0]]
                    if interday:
                        msg = f"Corrected {fix_type} across intervals {start.date()} -> {end.date()} (inclusive)"
                    else:
                        msg = f"Corrected {fix_type} across intervals {start} -> {end} (inclusive)"
                logger.debug(msg, extra=log_extras)
                n_corrected += r[1] - r[0]

            if len(ranges) <= 2:
                msg = "Corrected:"
                for r in ranges:
                    msg += f" {df2.index[r[1]-1].date()} -> {df2.index[r[0]].date()}"
            else:
                msg = f"Corrected: {n_corrected}x"
            logger.info(msg, extra=log_extras)

        if unit_switch and any_m_lt_1:
            # m < 1 means thats the switch was repaired in favour of the major currency
            # e.g. USD beat cents
            # But check if _standardise_currency() already did that.
            if 'currencyRepaired' in self._history_metadata and self._history_metadata['currencyRepaired']:
                # Yes it did, which means this repair did it again.
                # Revert the second.
                m = change
                m_rcp = 1.0/change
                for c in _PRICE_COLNAMES_:
                    df2[c] *= m
                if correct_dividend:
                    df2['Dividends'] *= m
                if correct_volume:
                    df2['Volume'] = (df2['Volume'] * m_rcp).round().astype('int')
                sudden_change_repaired = ~sudden_change_repaired

        _ensure_repair_column(df2)
        df2['Repaired?'] = df2['Repaired?'].to_numpy() | sudden_change_repaired

        if correct_volume:
            f_na = df2['Volume'].isna()
            if f_na.any():
                df2.loc[~f_na,'Volume'] = df2['Volume'][~f_na].round(0).astype('int')
            else:
                df2['Volume'] = df2['Volume'].round(0).astype('int')

        if len(df2_nan) > 0:
            df2 = pd.concat([df2, df2_nan])
        return df2.sort_index()
