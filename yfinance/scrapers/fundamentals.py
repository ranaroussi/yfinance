import datetime
import json

import pandas as pd

from yfinance import utils, const
from yfinance._http import HTTPError
from yfinance.config import YfConfig
from yfinance.data import YfData
from yfinance.exceptions import YFException, YFNotImplementedError
from yfinance.scrapers.quote import _QUOTE_SUMMARY_URL_

class Fundamentals:

    def __init__(self, data: YfData, symbol: str):
        self._data = data
        self._symbol = symbol

        self._earnings = None
        self._financials = None
        self._shares = None

        self._financials_data = None
        self._fin_data_quote = None
        self._basics_already_scraped = False
        self._financials = Financials(data, symbol)

    @property
    def financials(self) -> "Financials":
        return self._financials

    @property
    def earnings(self) -> dict:
        if self._earnings is None:
            self._earnings = self._fetch_earnings()
        return self._earnings

    def _fetch_earnings(self) -> dict:
        params = {"modules": "earnings", "corsDomain": "finance.yahoo.com", "formatted": "false", "symbol": self._symbol}
        try:
            data = self._data.get_raw_json(f"{_QUOTE_SUMMARY_URL_}/{self._symbol}", params=params)
            module = data['quoteSummary']['result'][0]['earnings']
        except (HTTPError, TypeError, KeyError, IndexError) as e:
            if not YfConfig.debug.hide_exceptions:
                raise
            utils.get_yf_logger().error(f"{self._symbol}: failed to fetch earnings: {e}")
            module = {}

        chart = module.get('financialsChart', {})
        earnings = {'financialCurrency': module.get('financialCurrency', 'USD')}
        for freq, index_name in (('yearly', 'Year'), ('quarterly', 'Quarter')):
            df = pd.DataFrame(chart.get(freq, []))
            if not df.empty:
                df = df.set_index('date')
                df.columns = utils.camel2title(df.columns)
                df.index.name = index_name
            earnings[freq] = df
        return earnings

    @property
    def shares(self) -> pd.DataFrame:
        if self._shares is None:
            raise YFNotImplementedError('shares')
        return self._shares


class Financials:
    def __init__(self, data: YfData, symbol: str):
        self._data = data
        self._symbol = symbol
        self._income_time_series = {}
        self._balance_sheet_time_series = {}
        self._cash_flow_time_series = {}

    def get_income_time_series(self, freq="yearly") -> pd.DataFrame:
        res = self._income_time_series
        if freq not in res:
            res[freq] = self._fetch_time_series("income", freq)
        return res[freq]

    def get_balance_sheet_time_series(self, freq="yearly") -> pd.DataFrame:
        res = self._balance_sheet_time_series
        if freq not in res:
            res[freq] = self._fetch_time_series("balance-sheet", freq)
        return res[freq]

    def get_cash_flow_time_series(self, freq="yearly") -> pd.DataFrame:
        res = self._cash_flow_time_series
        if freq not in res:
            res[freq] = self._fetch_time_series("cash-flow", freq)
        return res[freq]

    @utils.log_indent_decorator
    def _fetch_time_series(self, name, timescale):
        # Fetching time series preferred over scraping 'QuoteSummaryStore',
        # because it matches what Yahoo shows. But for some tickers returns nothing,
        # despite 'QuoteSummaryStore' containing valid data.

        allowed_names = ["income", "balance-sheet", "cash-flow"]
        allowed_timescales = ["yearly", "quarterly", "trailing"]

        if name not in allowed_names:
            raise ValueError(f"Illegal argument: name must be one of: {allowed_names}")
        if timescale not in allowed_timescales:
            raise ValueError(f"Illegal argument: timescale must be one of: {allowed_timescales}")
        if timescale == "trailing" and name not in ('income', 'cash-flow'):
            raise ValueError("Illegal argument: frequency 'trailing'" +
                             " only available for cash-flow or income data.")

        try:
            statement = self._create_financials_table(name, timescale)

            if statement is not None:
                return statement
        except YFException as e:
            if not YfConfig.debug.hide_exceptions:
                raise
            utils.get_yf_logger().error(f"{self._symbol}: Failed to create {name} financials table for reason: {e}")
        return pd.DataFrame()

    def _create_financials_table(self, name, timescale):
        if name == "income":
            # Yahoo stores the 'income' table internally under 'financials' key
            name = "financials"

        keys = const.fundamentals_keys[name]
        v2_keys = const.fundamentals_v2_fallback_keys.get(name, {})

        try:
            return self._get_financials_time_series(timescale, keys, v2_keys)
        except Exception:
            if not YfConfig.debug.hide_exceptions:
                raise
            pass

    # Tuned so the resulting URL stays under ~2KB even for the longest "annual"
    # prefix, which keeps it below the practical limits of typical NAT / proxy
    # paths (notably WSL2, which silently drops the long single-shot URL).
    _CHUNK_KEYS = 60

    def _get_financials_time_series(self, timescale, keys: list, v2_keys: dict | None = None) -> pd.DataFrame:
        timescale_translation = {"yearly": "annual", "quarterly": "quarterly", "trailing": "trailing"}
        timescale = timescale_translation[timescale]

        # Yahoo returns maximum 4 years or 5 quarters, regardless of start_dt:
        start_dt = datetime.datetime(2016, 12, 31)
        end = pd.Timestamp.now('UTC').ceil("D")
        period_qs = f"&period1={int(start_dt.timestamp())}&period2={int(end.timestamp())}"

        ts_url_base = f"https://query2.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/{self._symbol}?symbol={self._symbol}"
        full_url = ts_url_base + "&type=" + ",".join([timescale + k for k in keys]) + period_qs

        # Fast path: single long URL. Falls back to chunked requests if it
        # fails (silent drop on WSL2 NAT / restrictive proxies). Sticky so a
        # loop over tickers doesn't eat one timeout per ticker. If the chunked
        # fallback also fails, URL length isn't the problem — revert the flag
        # and re-raise so the next call retries the fast path.
        if self._data.fundamentals_use_chunked:
            data_raw = self._fetch_fundamentals_chunked(ts_url_base, timescale, keys, period_qs)
        else:
            try:
                data_raw = self._fetch_fundamentals_payload(full_url)
            except Exception as e:
                utils.get_yf_logger().debug(
                    f"{self._symbol}: single-URL fundamentals fetch failed ({type(e).__name__}); "
                    f"falling back to chunked requests for this and subsequent fetches"
                )
                self._data.fundamentals_use_chunked = True
                try:
                    data_raw = self._fetch_fundamentals_chunked(ts_url_base, timescale, keys, period_qs)
                except Exception:
                    self._data.fundamentals_use_chunked = False
                    raise

        for d in data_raw:
            d.pop("meta", None)

        # Now reshape data into a table:
        # Step 1: get columns and index:
        timestamps = set()
        data_unpacked = {}
        for x in data_raw:
            for k in x.keys():
                if k == "timestamp":
                    timestamps.update(x[k])
                else:
                    data_unpacked[k] = x[k]
        timestamps = sorted(list(timestamps))
        dates = pd.to_datetime(timestamps, unit="s")
        df = pd.DataFrame(columns=dates, index=list(data_unpacked.keys()))
        for k, v in data_unpacked.items():
            if df is None:
                df = pd.DataFrame(columns=dates, index=[k])
            df.loc[k] = {pd.Timestamp(x["asOfDate"]): x["reportedValue"]["raw"] for x in v}

        df.index = df.index.str.replace("^" + timescale, "", regex=True)

        # Fill rows Yahoo left empty under their legacy name from dataIdV2 codes
        if v2_keys:
            missing = {k: code for k, code in v2_keys.items() if k not in df.index}
            if missing:
                df_v2 = self._fetch_v2_fallback_rows(ts_url_base, timescale, missing, period_qs)
                if not df_v2.empty:
                    df = pd.concat([df, df_v2], sort=False)  # columns sorted below

        # Ensure float type, not object
        for d in df.columns:
            df[d] = df[d].astype('float')

        # Reorder table to match order on Yahoo website
        df = df.reindex([k for k in keys if k in df.index])
        df = df[sorted(df.columns, reverse=True)]

        # Trailing 12 months return only the first column.
        if (timescale == "trailing"):
            df = df.iloc[:, [0]]

        return df

    def _fetch_v2_fallback_rows(self, ts_url_base: str, timescale: str, missing: dict, period_qs: str) -> pd.DataFrame:
        """Fetch rows by their dataIdV2 code. `missing` maps legacy key -> code.
        Returns a DataFrame indexed by the legacy key, empty if nothing found.
        Never raises: the legacy table is still valid without these rows."""
        suffix = const.fundamentals_v2_period_suffix.get(timescale)
        if suffix is None:
            return pd.DataFrame()
        code_to_key = {f"{code}_{suffix}": k for k, code in missing.items()}
        url = ts_url_base + "&type=" + ",".join(code_to_key) + period_qs
        try:
            result = self._fetch_fundamentals_payload(url)
        except Exception as e:
            utils.get_yf_logger().debug(f"{self._symbol}: dataIdV2 fallback fetch failed: {e}")
            return pd.DataFrame()

        rows = {}
        for x in result:
            for type_name, key in code_to_key.items():
                points = {}
                for p in x.get(type_name) or []:
                    if not p:
                        continue
                    # Same field the legacy rows use; some codes only have 'restatedValue'
                    value = p.get("reportedValue") or p.get("restatedValue")
                    if value and "raw" in value:
                        points[pd.Timestamp(p["asOfDate"])] = value["raw"]
                if points:
                    rows[key] = points
        if not rows:
            return pd.DataFrame()
        return pd.DataFrame.from_dict(rows, orient="index")

    def _fetch_fundamentals_chunked(self, ts_url_base: str, timescale: str, keys: list, period_qs: str) -> list:
        data_raw: list = []
        for i in range(0, len(keys), self._CHUNK_KEYS):
            chunk = keys[i:i + self._CHUNK_KEYS]
            chunk_url = ts_url_base + "&type=" + ",".join([timescale + k for k in chunk]) + period_qs
            data_raw.extend(self._fetch_fundamentals_payload(chunk_url))
        return data_raw

    def _fetch_fundamentals_payload(self, url: str) -> list:
        """Fetch a fundamentals-timeseries URL and return the parsed `result`
        list. Raises if Yahoo returns an empty / error payload (callers can
        catch and fall back to chunked requests)."""
        json_str = self._data.cache_get(url=url).text
        json_data = json.loads(json_str)
        result = (json_data.get("timeseries") or {}).get("result")
        if not result:
            raise YFException("Empty fundamentals-timeseries result")
        return result
