"""Tests for the dataframe backend dispatch.

Covers ``YfConfig.dataframe.backend`` validation and parity of every
wrapped boundary in the codebase — using mocked-data unit tests so the
suite stays network-independent.
"""
from __future__ import annotations

import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

import yfinance as yf
from yfinance._backend import df_to_backend, series_to_backend
from yfinance.config import YfConfig
from yfinance.lookup import Lookup

try:
    import polars as pl
    import pyarrow  # noqa: F401
    from polars.testing import assert_frame_equal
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
    def test_polars_preserves_none(self):
        YfConfig.dataframe.backend = "polars"
        self.assertIsNone(df_to_backend(None))

    @needs_polars
    def test_polars_returns_polars_frame(self):
        YfConfig.dataframe.backend = "polars"
        df = pd.DataFrame({"x": [1, 2]})
        out = df_to_backend(df)
        self.assertIsInstance(out, pl.DataFrame)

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
    def test_polars_keeps_index_only_rows(self):
        YfConfig.dataframe.backend = "polars"
        df = pd.DataFrame(index=pd.Index(["AAA", "BBB"], name="Ticker"))
        out = df_to_backend(df)
        self.assertEqual(out.columns, ["Ticker"])
        self.assertEqual(out["Ticker"].to_list(), ["AAA", "BBB"])

    @needs_polars
    def test_polars_empty_actions_keep_date(self):
        YfConfig.dataframe.backend = "polars"
        df = pd.DataFrame(index=pd.DatetimeIndex([], name="Date", tz="UTC"))
        out = df_to_backend(df)
        self.assertEqual(out.columns, ["Date"])
        self.assertEqual(out["Date"].dtype.time_zone, "UTC")

    @needs_polars
    def test_polars_all_null_object_column(self):
        YfConfig.dataframe.backend = "polars"
        out = df_to_backend(pd.DataFrame({"Shares": [None, None]}))
        self.assertEqual(out["Shares"].dtype, pl.Null)
        self.assertEqual(out.filter(pl.col("Shares") > 0).height, 0)
        combined = pl.concat([out, pl.DataFrame({"Shares": [42]})], how="vertical_relaxed")
        self.assertEqual(combined["Shares"].to_list(), [None, None, 42])

    @needs_polars
    def test_polars_empty_frame(self):
        YfConfig.dataframe.backend = "polars"
        out = df_to_backend(pd.DataFrame())
        self.assertIsInstance(out, pl.DataFrame)
        self.assertEqual(out.shape, (0, 0))


class TestSeriesToBackend(unittest.TestCase):

    def tearDown(self):
        YfConfig.dataframe.backend = "pandas"

    def test_pandas_is_passthrough(self):
        s = pd.Series([1, 2], name="x")
        out = series_to_backend(s)
        self.assertIs(out, s)

    @needs_polars
    def test_polars_preserves_none(self):
        YfConfig.dataframe.backend = "polars"
        self.assertIsNone(series_to_backend(None))

    @needs_polars
    def test_polars_empty_events_keep_numeric_schema(self):
        YfConfig.dataframe.backend = "polars"
        for tz in (None, "America/New_York"):
            empty = pd.Series(dtype=object, index=pd.DatetimeIndex([], tz=tz) if tz else None)
            one = pd.Series([0.75], index=pd.DatetimeIndex(["2025-01-02"], tz=tz))
            frames = [series_to_backend(s, index_as_column="Date", value_name="Dividends") for s in (empty, one)]
            self.assertEqual(frames[0].schema, frames[1].schema)
            self.assertEqual(pl.concat(frames)["Dividends"].sum(), 0.75)

    @needs_polars
    def test_polars_no_index_two_columns(self):
        YfConfig.dataframe.backend = "polars"
        s = pd.Series([1.0, 2.0], index=pd.Index(["a", "b"], name="Date"), name="Dividends")
        out = series_to_backend(s, index_as_column="Date", value_name="Dividends")
        self.assertIsInstance(out, pl.DataFrame)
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
        assert isinstance(df, pd.DataFrame)
        self.assertEqual(df.index.name, "symbol")
        self.assertEqual(list(df.index), ["AAPL", "MSFT"])

    @needs_polars
    def test_polars_output_keeps_symbol_column(self):
        YfConfig.dataframe.backend = "polars"
        df = Lookup._parse_response(_LOOKUP_RESPONSE)
        assert isinstance(df, pl.DataFrame)
        self.assertIn("symbol", df.columns)
        self.assertEqual(df["symbol"].to_list(), ["AAPL", "MSFT"])

    @needs_polars
    def test_lookup_missing_long_name_is_null(self):
        YfConfig.dataframe.backend = "polars"
        documents = [{"symbol": "AAPL", "longName": "Apple Inc."}, {"symbol": "AAPX"}]
        with patch("yfinance.data.YfData.get") as get:
            get.return_value.text = ""
            get.return_value.json.return_value = {"finance": {"result": [{"documents": documents}]}}
            out = Lookup("apple").get_stock()
        assert isinstance(out, pl.DataFrame)
        self.assertEqual(out["longName"].to_list(), ["Apple Inc.", None])

    @needs_polars
    def test_empty_result_returns_empty_frame(self):
        for backend in ("pandas", "polars"):
            YfConfig.dataframe.backend = backend
            df = Lookup._parse_response({"finance": {"result": []}})
            self.assertEqual(len(df), 0, f"{backend}: expected empty frame")


# ---------------------------------------------------------------------------
# base.py wrappers — exercise the get_* methods directly with fake scrapers.
# ---------------------------------------------------------------------------
def _fake_ticker(scraper_attrs: dict):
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

    def test_recommendations_are_isolated_from_cached_pandas_frame(self):
        t = self._ticker_with_quote(recommendations=pd.DataFrame({"buy": [8, 3]}))
        YfConfig.dataframe.backend = "polars"
        out = t.get_recommendations()
        YfConfig.dataframe.backend = "pandas"
        cached = t.get_recommendations()
        assert isinstance(cached, pd.DataFrame)
        cached.loc[0, "buy"] = 77
        self.assertEqual(out["buy"].to_list(), [8, 3])

    def test_get_upgrades_downgrades(self):
        t = self._ticker_with_quote(upgrades_downgrades=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_upgrades_downgrades(), pl.DataFrame)

    def test_get_top_analysts(self):
        t = self._ticker_with_quote(top_analysts=self._df().rename_axis("Firm"))
        YfConfig.dataframe.backend = "polars"
        analysts = t.get_top_analysts()
        assert isinstance(analysts, pl.DataFrame)
        self.assertEqual(analysts.columns[0], "Firm")

    def test_get_corporate_actions(self):
        t = self._ticker_with_quote(corporate_actions=self._df().rename_axis("Date"))
        YfConfig.dataframe.backend = "polars"
        actions = t.get_corporate_actions()
        assert isinstance(actions, pl.DataFrame)
        self.assertEqual(actions.columns[0], "Date")

    def test_get_sustainability(self):
        t = self._ticker_with_quote(sustainability=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_sustainability(), pl.DataFrame)

    def test_get_valuation_measures(self):
        valuation = pd.DataFrame({"Current": [37.21]}, index=pd.Index(["Trailing P/E"]))
        t = self._ticker_with_quote(get_valuation_measures=MagicMock(return_value=valuation))
        YfConfig.dataframe.backend = "polars"
        self.assertEqual(t.get_valuation_measures()["metric"].to_list(), ["Trailing P/E"])

    def test_get_major_holders(self):
        major = pd.DataFrame({"Value": [0.6]}, index=pd.Index(["institutionsPercentHeld"]))
        t = self._ticker_with_holders(major=major)
        YfConfig.dataframe.backend = "polars"
        self.assertEqual(t.get_major_holders()["Breakdown"].to_list(), ["institutionsPercentHeld"])

    def test_get_institutional_holders(self):
        t = self._ticker_with_holders(institutional=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_institutional_holders(), pl.DataFrame)

    def test_get_mutualfund_holders(self):
        t = self._ticker_with_holders(mutualfund=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_mutualfund_holders(), pl.DataFrame)

    def test_get_insider_purchases(self):
        t = self._ticker_with_holders(insider_purchases=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_insider_purchases(), pl.DataFrame)

    def test_get_insider_transactions(self):
        t = self._ticker_with_holders(insider_transactions=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_insider_transactions(), pl.DataFrame)

    def test_get_insider_roster_holders(self):
        t = self._ticker_with_holders(insider_roster=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_insider_roster_holders(), pl.DataFrame)

    def test_get_earnings_estimate(self):
        t = self._ticker_with_analysis(get_earnings_estimate=MagicMock(return_value=self._df()))
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_earnings_estimate(), pl.DataFrame)

    def test_get_revenue_estimate(self):
        t = self._ticker_with_analysis(revenue_estimate=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_revenue_estimate(), pl.DataFrame)

    def test_get_earnings_history(self):
        t = self._ticker_with_analysis(get_earnings_history=MagicMock(return_value=self._df()))
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_earnings_history(), pl.DataFrame)

    def test_get_eps_trend(self):
        t = self._ticker_with_analysis(get_eps_trend=MagicMock(return_value=self._df()))
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_eps_trend(), pl.DataFrame)

    def test_get_eps_revisions(self):
        t = self._ticker_with_analysis(get_eps_revisions=MagicMock(return_value=self._df()))
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_eps_revisions(), pl.DataFrame)

    def test_get_growth_estimates(self):
        t = self._ticker_with_analysis(growth_estimates=self._df())
        YfConfig.dataframe.backend = "polars"
        self.assertIsInstance(t.get_growth_estimates(), pl.DataFrame)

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
        self.assertIsInstance(pl_df, pl.DataFrame)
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
        self.assertIsInstance(df, pl.DataFrame)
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
        self.assertIsInstance(s.industries, pl.DataFrame)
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

    def _assert_parity(self, getter, index=None, value=None):
        YfConfig.dataframe.backend = "pandas"
        data = getter()
        if index:
            data = data.rename_axis(index)
        if value:
            data = data.rename(value)
        expected = data.reset_index()
        expected.columns = expected.columns.map(str)
        YfConfig.dataframe.backend = "polars"
        assert_frame_equal(getter(), pl.from_pandas(expected), check_exact=True)

    def test_history_actions_and_shares(self):
        bars = _ohlc()
        bars.index = pd.date_range("2025-03-07", periods=3, freq="B", tz="America/New_York", name="Date")
        bars["Close"] = [1.5, float("nan"), 3.5]
        bars["Volume"] = [2**33, 2**34, 2**35]
        bars["Dividends"] = [0.1, 0.0, 0.3]
        history = MagicMock()
        history.history.return_value = bars
        history.get_actions.return_value = bars[["Dividends", "Stock Splits"]].iloc[::2]
        history.get_dividends.return_value = bars["Dividends"].iloc[::2]
        t = _fake_ticker({"_price_history": history})
        self._assert_parity(t.history)
        self._assert_parity(t.get_actions)
        self._assert_parity(t.get_dividends)
        history.get_dividends.return_value = bars[["Dividends"]].iloc[::2].assign(currency=["USD", "EUR"])
        self._assert_parity(t.get_dividends)
        shares = bars["Volume"].rename(None).rename_axis(None)
        with patch.object(t, "_get_shares_full", return_value=shares):
            self._assert_parity(t.get_shares_full, index="Date", value="Shares")

    def test_financial_statements(self):
        statement = pd.DataFrame([[2.0, float("nan")], [3.0, 5.0]], index=pd.Index(["TotalRevenue", "NetIncome"]),
                                 columns=pd.to_datetime(["2024-12-31", "2023-12-31"]))
        fundamentals = MagicMock()
        financials = fundamentals.financials
        financials.get_income_time_series.return_value = statement
        financials.get_balance_sheet_time_series.return_value = statement
        financials.get_cash_flow_time_series.return_value = statement
        t = _fake_ticker({"_fundamentals": fundamentals})
        for getter in (t.get_income_stmt, t.get_balance_sheet, t.get_cash_flow):
            self._assert_parity(getter, index="metric")

    def test_multiindex_columns_long_form(self):
        bars = _ohlc()
        df = pd.concat({"BBB": bars, "AAA": bars.iloc[1:].assign(Close=5.0)},
                       axis=1, names=["Ticker", "Price"])
        out = df_to_backend(df)
        self.assertEqual(out.columns, ["Datetime", "Ticker", *bars.columns])
        self.assertEqual(out.height, 5)
        self.assertEqual(out["Datetime"].to_list(), bars.index.repeat([1, 2, 2]).to_list())
        self.assertEqual(out["Ticker"].to_list(), ["BBB", "BBB", "AAA", "BBB", "AAA"])
        self.assertEqual(out["Close"].to_list(), [1.0, 1.5, 5.0, 1.2, 5.0])
        self.assertTrue(out.equals(df_to_backend(df.swaplevel(axis=1))))

    def test_empty_calendar_key_already_a_column(self):
        for index in (pd.RangeIndex(0), pd.Index([], dtype=object)):
            df = pd.DataFrame(columns=pd.Index(["Symbol", "Company Name"]), index=index)
            out = df_to_backend(df, index_as_column="Symbol")
            self.assertEqual(out.columns, ["Symbol", "Company Name"])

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
        bars = _ohlc()[["Open", "Close"]]
        frames = {"BBB": bars, "AAA": bars.iloc[1:].assign(Close=5.0)}
        tickers = yf.Tickers("BBB AAA")

        def history(t, **kwargs):
            YfConfig.dataframe.backend = "pandas"
            return frames[t.ticker].copy()

        with patch.object(yf.Ticker, "_history_pd", history):
            YfConfig.dataframe.backend = "pandas"
            wide = yf.download("BBB AAA", interval="1h", group_by="ticker", threads=False, progress=False)
            assert isinstance(wide, pd.DataFrame)
            expected = pl.from_pandas(pd.DataFrame([
                {"Datetime": date, "Ticker": symbol, **{c: wide.at[date, (symbol, c)] for c in bars}}
                for date in wide.index for symbol in tickers.symbols if date in frames[symbol].index
            ]))
            for group_by in ("column", "ticker"):
                YfConfig.dataframe.backend = "polars"
                data = yf.download("BBB AAA", interval="1h", group_by=group_by, threads=False, progress=False)
                assert isinstance(data, pl.DataFrame)
                assert_frame_equal(data, expected, check_exact=True)
                YfConfig.dataframe.backend = "polars"
                out = tickers.download(interval="1h", group_by=group_by, threads=False, progress=False)
                assert_frame_equal(out, expected, check_exact=True)

    def test_single_symbol_download_keeps_ticker(self):
        with patch.object(yf.Ticker, "_history_pd", return_value=_ohlc()):
            out = yf.download("AAA", interval="1h", multi_level_index=False, threads=False, progress=False)
            assert isinstance(out, pl.DataFrame)
            self.assertEqual(out["Ticker"].to_list(), ["AAA"] * 3)
            history = yf.Tickers("AAA").history(interval="1h", multi_level_index=False, threads=False, progress=False)
            assert_frame_equal(history, out, check_exact=True)

    def test_empty_download_index_name(self):
        with patch.object(yf.Ticker, "_history_pd", return_value=_ohlc().iloc[:0]):
            for interval, name in (("1d", "Date"), ("1h", "Datetime")):
                out = yf.download("AAA BBB", interval=interval, threads=False, progress=False)
                assert isinstance(out, pl.DataFrame)
                self.assertEqual(out.columns[:2], [name, "Ticker"])
                self.assertEqual(out.height, 0)

    def test_option_chain(self):
        t = yf.Ticker("AAA")
        options = {
            "calls": [{"contractSymbol": "C", "lastTradeDate": 1735769845, "inTheMoney": True, "bid": 1.5},
                      {"contractSymbol": "C2", "lastTradeDate": 1735769900, "inTheMoney": False, "bid": None}],
            "puts": [{"contractSymbol": "P", "lastTradeDate": 1735769901, "inTheMoney": False, "bid": 2.5}],
            "underlying": {"regularMarketPrice": 220.0},
        }

        def download():
            YfConfig.dataframe.backend = "pandas"
            return options

        with patch.object(t, "_download_options", side_effect=download):
            YfConfig.dataframe.backend = "pandas"
            expected = t.option_chain()
            YfConfig.dataframe.backend = "polars"
            actual = t.option_chain()
        assert_frame_equal(actual.calls, pl.from_pandas(expected.calls), check_exact=True)
        assert_frame_equal(actual.puts, pl.from_pandas(expected.puts), check_exact=True)
        self.assertEqual(actual.underlying, expected.underlying)

    def test_fast_info_shares(self):
        from yfinance.base import TickerBase
        shares = pd.Series([5, 7], index=pd.DatetimeIndex(["2025-01-02", "2025-02-03"], tz="UTC"))
        with patch.object(TickerBase, "_get_shares_full", return_value=shares):
            self.assertEqual(yf.Ticker("AAA").fast_info["shares"], 7)


if __name__ == "__main__":
    unittest.main()
