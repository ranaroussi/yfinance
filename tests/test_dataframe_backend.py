"""Tests for the dataframe backend dispatch.

Covers ``YfConfig.dataframe.backend`` validation and parity of every
wrapped boundary in the codebase — using mocked-data unit tests so the
suite stays network-independent.
"""
from __future__ import annotations

import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from yfinance._backend import df_to_backend, series_to_backend
from yfinance.config import YfConfig
from yfinance.lookup import Lookup

try:
    import polars  # noqa: F401
    _HAS_POLARS = True
except ImportError:
    _HAS_POLARS = False

needs_polars = unittest.skipUnless(_HAS_POLARS, "optional dependency: pip install yfinance[polars]")


_LOOKUP_RESPONSE = {
    "finance": {
        "result": [
            {
                "documents": [
                    {"symbol": "AAPL", "longName": "Apple Inc.", "quoteType": "EQUITY"},
                    {"symbol": "MSFT", "longName": "Microsoft", "quoteType": "EQUITY"},
                ]
            }
        ]
    }
}


def _polars_df_type():
    import polars as pl
    return pl.DataFrame


# ---------------------------------------------------------------------------
# YfConfig.dataframe.backend validation
# ---------------------------------------------------------------------------
class TestDataframeBackendConfig(unittest.TestCase):

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def test_default_backend_is_pandas(self):
        self.assertEqual(YfConfig.dataframe.backend, "pandas")

    def test_polars_backend_accepted(self):
        YfConfig.dataframe.backend = "polars"
        self.assertEqual(YfConfig.dataframe.backend, "polars")

    def test_pandas_backend_accepted(self):
        YfConfig.dataframe.backend = "polars"
        YfConfig.dataframe.backend = "pandas"
        self.assertEqual(YfConfig.dataframe.backend, "pandas")

    def test_unknown_backend_raises(self):
        with self.assertRaises(ValueError):
            YfConfig.dataframe.backend = "modin"

    def test_unknown_backend_does_not_corrupt_state(self):
        try:
            YfConfig.dataframe.backend = "modin"
        except ValueError:
            pass
        self.assertEqual(YfConfig.dataframe.backend, "pandas")


# ---------------------------------------------------------------------------
# Helpers in _backend.py
# ---------------------------------------------------------------------------
class TestDfToBackend(unittest.TestCase):

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def test_pandas_is_passthrough(self):
        df = pd.DataFrame({"x": [1, 2]})
        out = df_to_backend(df)
        self.assertIs(out, df)

    @needs_polars
    def test_polars_returns_polars_frame(self):
        YfConfig.dataframe.backend = "polars"
        df = pd.DataFrame({"x": [1, 2]})
        out = df_to_backend(df)
        self.assertIsInstance(out, _polars_df_type())

    @needs_polars
    def test_polars_promotes_named_index_to_column(self):
        YfConfig.dataframe.backend = "polars"
        df = pd.DataFrame({"v": [1, 2]}, index=pd.Index(["a", "b"], name="key"))
        out = df_to_backend(df)
        self.assertIn("key", out.columns)
        self.assertEqual(out["key"].to_list(), ["a", "b"])

    @needs_polars
    def test_polars_override_index_name(self):
        YfConfig.dataframe.backend = "polars"
        df = pd.DataFrame({"v": [1, 2]}, index=pd.Index(["a", "b"]))
        out = df_to_backend(df, index_as_column="Date")
        self.assertIn("Date", out.columns)

    @needs_polars
    def test_polars_rangeindex_unnamed_is_dropped(self):
        YfConfig.dataframe.backend = "polars"
        df = pd.DataFrame({"v": [1, 2]})  # default RangeIndex, no name
        out = df_to_backend(df)
        self.assertNotIn("index", out.columns)
        self.assertEqual(out["v"].to_list(), [1, 2])

    @needs_polars
    def test_polars_empty_frame(self):
        YfConfig.dataframe.backend = "polars"
        out = df_to_backend(pd.DataFrame())
        self.assertIsInstance(out, _polars_df_type())
        self.assertEqual(out.shape, (0, 0))


class TestSeriesToBackend(unittest.TestCase):

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def test_pandas_is_passthrough(self):
        s = pd.Series([1, 2], name="x")
        out = series_to_backend(s)
        self.assertIs(out, s)

    @needs_polars
    def test_polars_no_index_two_columns(self):
        YfConfig.dataframe.backend = "polars"
        s = pd.Series([1.0, 2.0], index=pd.Index(["a", "b"], name="Date"), name="Dividends")
        out = series_to_backend(s, index_as_column="Date", value_name="Dividends")
        self.assertIsInstance(out, _polars_df_type())
        self.assertEqual(out.columns, ["Date", "Dividends"])
        self.assertEqual(out["Dividends"].to_list(), [1.0, 2.0])


# ---------------------------------------------------------------------------
# lookup.py
# ---------------------------------------------------------------------------
class TestLookupBackendParity(unittest.TestCase):

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def test_pandas_output_uses_symbol_index(self):
        YfConfig.dataframe.backend = "pandas"
        df = Lookup._parse_response(_LOOKUP_RESPONSE)
        self.assertIsInstance(df, pd.DataFrame)
        self.assertEqual(df.index.name, "symbol")
        self.assertEqual(list(df.index), ["AAPL", "MSFT"])

    @needs_polars
    def test_polars_output_keeps_symbol_column(self):
        YfConfig.dataframe.backend = "polars"
        df = Lookup._parse_response(_LOOKUP_RESPONSE)
        self.assertIsInstance(df, _polars_df_type())
        self.assertIn("symbol", df.columns)
        self.assertEqual(df["symbol"].to_list(), ["AAPL", "MSFT"])

    @needs_polars
    def test_empty_result_returns_empty_frame(self):
        for backend in ("pandas", "polars"):
            YfConfig.dataframe.backend = backend
            df = Lookup._parse_response({"finance": {"result": []}})
            self.assertEqual(len(df), 0, f"{backend}: expected empty frame")


# ---------------------------------------------------------------------------
# base.py wrappers — exercise the get_* methods directly with fake scrapers.
# ---------------------------------------------------------------------------
def _fake_ticker(scraper_attrs: dict) -> MagicMock:
    """Build a TickerBase-like mock pre-populated with scraper attributes
    so we can call get_* methods without network."""
    from yfinance.base import TickerBase
    t = TickerBase.__new__(TickerBase)
    for k, v in scraper_attrs.items():
        setattr(t, k, v)
    return t


@needs_polars
class TestBaseGetterWrappers(unittest.TestCase):

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def _ticker_with_quote(self, **kwargs):
        quote = MagicMock()
        for k, v in kwargs.items():
            setattr(quote, k, v)
        return _fake_ticker({"_quote": quote})

    def _ticker_with_holders(self, **kwargs):
        holders = MagicMock()
        for k, v in kwargs.items():
            setattr(holders, k, v)
        return _fake_ticker({"_holders": holders})

    def _ticker_with_analysis(self, **kwargs):
        analysis = MagicMock()
        for k, v in kwargs.items():
            setattr(analysis, k, v)
        return _fake_ticker({"_analysis": analysis})

    def _df(self):
        return pd.DataFrame({"a": [1, 2], "b": [3, 4]})

    def test_get_recommendations(self):
        t = self._ticker_with_quote(recommendations=self._df())
        YfConfig.dataframe.backend = "pandas"
        self.assertIsInstance(t.get_recommendations(), pd.DataFrame)
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_recommendations(), _polars_df_type())

    def test_get_upgrades_downgrades(self):
        t = self._ticker_with_quote(upgrades_downgrades=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_upgrades_downgrades(), _polars_df_type())

    def test_get_sustainability(self):
        t = self._ticker_with_quote(sustainability=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_sustainability(), _polars_df_type())

    def test_get_valuation_measures(self):
        t = self._ticker_with_quote(get_valuation_measures=MagicMock(return_value=self._df()))
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_valuation_measures(), _polars_df_type())

    def test_get_major_holders(self):
        t = self._ticker_with_holders(major=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_major_holders(), _polars_df_type())

    def test_get_institutional_holders(self):
        t = self._ticker_with_holders(institutional=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_institutional_holders(), _polars_df_type())

    def test_get_mutualfund_holders(self):
        t = self._ticker_with_holders(mutualfund=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_mutualfund_holders(), _polars_df_type())

    def test_get_insider_purchases(self):
        t = self._ticker_with_holders(insider_purchases=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_insider_purchases(), _polars_df_type())

    def test_get_insider_transactions(self):
        t = self._ticker_with_holders(insider_transactions=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_insider_transactions(), _polars_df_type())

    def test_get_insider_roster_holders(self):
        t = self._ticker_with_holders(insider_roster=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_insider_roster_holders(), _polars_df_type())

    def test_get_earnings_estimate(self):
        t = self._ticker_with_analysis(get_earnings_estimate=MagicMock(return_value=self._df()))
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_earnings_estimate(), _polars_df_type())

    def test_get_revenue_estimate(self):
        t = self._ticker_with_analysis(revenue_estimate=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_revenue_estimate(), _polars_df_type())

    def test_get_earnings_history(self):
        t = self._ticker_with_analysis(get_earnings_history=MagicMock(return_value=self._df()))
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_earnings_history(), _polars_df_type())

    def test_get_eps_trend(self):
        t = self._ticker_with_analysis(get_eps_trend=MagicMock(return_value=self._df()))
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_eps_trend(), _polars_df_type())

    def test_get_eps_revisions(self):
        t = self._ticker_with_analysis(get_eps_revisions=MagicMock(return_value=self._df()))
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_eps_revisions(), _polars_df_type())

    def test_get_growth_estimates(self):
        t = self._ticker_with_analysis(growth_estimates=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_growth_estimates(), _polars_df_type())

    def test_as_dict_short_circuit_returns_dict(self):
        """`as_dict=True` must always return a plain dict regardless of backend."""
        t = self._ticker_with_quote(recommendations=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_recommendations(as_dict=True), dict)


# ---------------------------------------------------------------------------
# Cache invariant: changing backend mid-session must propagate to next access.
# ---------------------------------------------------------------------------
@needs_polars
class TestBackendSwitchInvariant(unittest.TestCase):

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def test_lookup_repeated_parse_honors_current_backend(self):
        YfConfig.dataframe.backend = "pandas"
        pd_df = Lookup._parse_response(_LOOKUP_RESPONSE)
        self.assertIsInstance(pd_df, pd.DataFrame)
        YfConfig.dataframe.backend = "polars"
        pl_df = Lookup._parse_response(_LOOKUP_RESPONSE)
        self.assertIsInstance(pl_df, _polars_df_type())
        YfConfig.dataframe.backend = "pandas"
        pd_df_again = Lookup._parse_response(_LOOKUP_RESPONSE)
        self.assertIsInstance(pd_df_again, pd.DataFrame)


# ---------------------------------------------------------------------------
# calendars.py — _cleanup_df + _to_backend
# ---------------------------------------------------------------------------
class TestCalendarsBackendParity(unittest.TestCase):

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def _make_calendars(self, calendar_type="sp_earnings"):
        from yfinance.calendars import Calendars
        # Synthetic raw frame matching what _create_df builds.
        if calendar_type == "sp_earnings":
            df = pd.DataFrame({
                "Symbol": ["AAPL", "MSFT"],
                "Company Name": ["Apple", "Microsoft"],
                "Market Cap (Intraday)": [1.0, 2.0],
                "Event Name": ["Q1", "Q2"],
                "Event Start Date": ["2025-01-01", "2025-02-01"],
                "Timing": ["BMO", "AMC"],
                "EPS Estimate": [1.0, 2.0],
                "Reported EPS": [1.1, 2.1],
                "Surprise (%)": [0.1, 0.05],
            })
        c = Calendars()
        c.calendars[calendar_type] = c._cleanup_df(calendar_type, df)
        return c

    def test_to_backend_pandas(self):
        c = self._make_calendars()
        df = c._to_backend("sp_earnings", c.calendars["sp_earnings"])
        self.assertIsInstance(df, pd.DataFrame)
        self.assertEqual(df.index.name, "Symbol")

    @needs_polars
    def test_to_backend_polars_keeps_index_as_column(self):
        YfConfig.dataframe.backend = "polars"
        c = self._make_calendars()
        df = c._to_backend("sp_earnings", c.calendars["sp_earnings"])
        self.assertIsInstance(df, _polars_df_type())
        self.assertIn("Symbol", df.columns)


# ---------------------------------------------------------------------------
# domain/sector.py
# ---------------------------------------------------------------------------
@needs_polars
class TestSectorBackendParity(unittest.TestCase):

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def test_industries_property_switches_with_backend(self):
        from yfinance.domain.sector import Sector
        s = Sector.__new__(Sector)
        s._industries = pd.DataFrame(
            {"name": ["A", "B"], "symbol": ["X", "Y"], "market weight": [0.5, 0.5]},
            index=pd.Index(["a", "b"], name="key"),
        )
        s._ensure_fetched = lambda *_a, **_kw: None  # type: ignore[assignment]

        YfConfig.dataframe.backend = "pandas"
        self.assertIsInstance(s.industries, pd.DataFrame)
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(s.industries, _polars_df_type())
        self.assertIn("key", s.industries.columns)


# ---------------------------------------------------------------------------
# Edge cases of the adapter, and internal consumers that must keep pandas.
# ---------------------------------------------------------------------------
def _ohlc(tz="America/New_York"):
    index = pd.date_range("2025-01-02 09:30", periods=3, freq="h", tz=tz, name="Datetime")
    return pd.DataFrame({"Open": 1.0, "High": 2.0, "Low": 0.5, "Close": [1.0, 1.5, 1.2],
                         "Volume": 100, "Dividends": 0.0, "Stock Splits": 0.0}, index=index)


@needs_polars
class TestPolarsEdgeCases(unittest.TestCase):

    def setUp(self):
        YfConfig.dataframe.backend = "polars"

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def test_tz_aware_index_keeps_timezone(self):
        out = df_to_backend(_ohlc())
        self.assertEqual(out.columns[0], "Datetime")
        self.assertEqual(out["Datetime"].dtype.time_zone, "America/New_York")

    def test_multiindex_columns_flattened(self):
        df = pd.concat({"AAA": _ohlc(), "BBB": _ohlc()}, axis=1, names=["Ticker", "Price"])
        df.columns = df.columns.swaplevel(0, 1)
        out = df_to_backend(df)
        self.assertEqual(out.columns[0], "Datetime")
        self.assertIn("Close_AAA", out.columns)
        self.assertIn("Close_BBB", out.columns)

    def test_empty_calendar_key_already_a_column(self):
        # _cleanup_df leaves an empty frame untouched: 'Symbol' is a column, index is a RangeIndex
        df = pd.DataFrame(columns=["Symbol", "Company Name"])
        out = df_to_backend(df, index_as_column="Symbol")
        self.assertEqual(out.columns, ["Symbol", "Company Name"])

    def test_multi_currency_dividends_keep_currency(self):
        index = pd.DatetimeIndex(["2025-01-02", "2025-04-02"], name="Date")
        dividends = pd.DataFrame({"Dividends": [0.5, 0.6], "currency": ["USD", "EUR"]}, index=index)
        out = series_to_backend(dividends, index_as_column="Date", value_name="Dividends")
        self.assertEqual(out.columns, ["Date", "Dividends", "currency"])

    def test_cached_missing_earnings_dates_stay_none(self):
        t = _fake_ticker({"_earnings_dates": {}})
        with patch.object(t, "_get_earnings_dates_using_scrape", return_value=None) as scrape:
            self.assertIsNone(t.get_earnings_dates())
            self.assertIsNone(t.get_earnings_dates())
        scrape.assert_called_once()

    def test_earnings_calendar_sorted_then_converted(self):
        from yfinance.calendars import Calendars
        c = Calendars()
        df = pd.DataFrame({"Event Start Date": pd.to_datetime(["2025-01-01", "2025-03-01", "2025-02-01"])},
                          index=pd.Index(["A", "B", "C"], name="Symbol"))
        with patch.object(c, "_get_data", return_value=df):
            out = c.get_earnings_calendar(filter_most_active=False)
        self.assertEqual(out["Symbol"].to_list(), ["B", "C", "A"])

    def test_download_and_tickers_download(self):
        import yfinance as yf
        from yfinance.base import TickerBase
        with patch.object(TickerBase, "_history_pd", side_effect=lambda *a, **kw: _ohlc()):
            data = yf.download(["AAA", "BBB"], interval="1h", threads=False, progress=False)
            tickers_data = yf.Tickers("AAA BBB").download(interval="1h", threads=False, progress=False)
        for out in (data, tickers_data):
            self.assertIsInstance(out, _polars_df_type())
            self.assertEqual(out.columns[0], "Datetime")
            self.assertEqual(out.height, 3)
            self.assertIn("Close_AAA", out.columns)

    def test_fast_info_shares(self):
        import yfinance as yf
        from yfinance.base import TickerBase
        shares = pd.Series([5, 7], index=pd.DatetimeIndex(["2025-01-02", "2025-02-03"], tz="UTC"))
        with patch.object(TickerBase, "_get_shares_full", return_value=shares):
            self.assertEqual(yf.Ticker("AAA").fast_info["shares"], 7)


if __name__ == "__main__":
    unittest.main()
