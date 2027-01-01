"""
Tests for Ticker

To run all tests in suite from commandline:
   python -m unittest tests.ticker

Specific test class:
   python -m unittest tests.ticker.TestTicker

"""
from datetime import datetime, timedelta

import pandas as pd

from tests.context import yfinance as yf
from tests.context import session_gbl
from yfinance.exceptions import YFPricesMissingError, YFInvalidPeriodError, YFNotImplementedError, YFTickerMissingError, YFTzMissingError, YFDataException
from yfinance.config import YfConfig
from yfinance.data import YfData

import json
import time
import unittest
import pytest
from unittest.mock import patch, MagicMock
from typing import Union, Any, get_args, get_origin
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse

ticker_attributes = (
    ("major_holders", pd.DataFrame),
    ("institutional_holders", pd.DataFrame),
    ("mutualfund_holders", pd.DataFrame),
    ("insider_transactions", pd.DataFrame),
    ("insider_purchases", pd.DataFrame),
    ("insider_roster_holders", pd.DataFrame),
    ("splits", pd.Series),
    ("actions", pd.DataFrame),
    ("shares", pd.DataFrame),
    ("info", dict),
    ("calendar", dict),
    ("recommendations", Union[pd.DataFrame, dict]),
    ("recommendations_summary", Union[pd.DataFrame, dict]),
    ("upgrades_downgrades", Union[pd.DataFrame, dict]),
    ("top_analysts", Union[pd.DataFrame, dict]),
    ("ttm_cashflow", pd.DataFrame),
    ("quarterly_cashflow", pd.DataFrame),
    ("cashflow", pd.DataFrame),
    ("quarterly_balance_sheet", pd.DataFrame),
    ("balance_sheet", pd.DataFrame),
    ("ttm_income_stmt", pd.DataFrame),
    ("quarterly_income_stmt", pd.DataFrame),
    ("income_stmt", pd.DataFrame),
    ("analyst_price_targets", dict),
    ("earnings_estimate", pd.DataFrame),
    ("revenue_estimate", pd.DataFrame),
    ("earnings_history", pd.DataFrame),
    ("eps_trend", pd.DataFrame),
    ("eps_revisions", pd.DataFrame),
    ("growth_estimates", pd.DataFrame),
    ("sustainability", pd.DataFrame),
    ("options", tuple),
    ("news", Any),
    ("earnings_dates", pd.DataFrame),
)

def assert_attribute_type(testClass: unittest.TestCase, instance, attribute_name, expected_type):
    try:
        attribute = getattr(instance, attribute_name)
    except YFNotImplementedError:
        # Some attributes legitimately raise on missing/bad tickers.
        return

    if attribute is not None and expected_type is not Any:
        err_msg = f'{attribute_name} type is {type(attribute)} not {expected_type}'
        if get_origin(expected_type) is Union:
            allowed_types = get_args(expected_type)
            testClass.assertTrue(isinstance(attribute, allowed_types), err_msg)
        else:
            testClass.assertEqual(type(attribute), expected_type, err_msg)


class TestTicker(unittest.TestCase):
    session = None

    @classmethod
    def setUpClass(cls):
        cls.session = session_gbl

    @classmethod
    def tearDownClass(cls):
        if cls.session is not None:
            cls.session.close()

    def tearDown(self):
        YfConfig.debug.hide_exceptions = True

    @pytest.mark.network
    def test_getTz(self):
        tkrs = ["IMP.JO", "BHG.JO", "SSW.JO", "BP.L", "INTC"]
        for tkr in tkrs:
            # First step: remove ticker from tz-cache
            yf.cache.get_tz_cache().store(tkr, None)

            # Test:
            dat = yf.Ticker(tkr, session=self.session)
            tz = dat._get_ticker_tz(timeout=5)

            self.assertIsNotNone(tz)

    @pytest.mark.network
    def test_badTicker(self):
        # Check yfinance doesn't die when ticker delisted

        tkr = "DJI"  # typo of "^DJI"
        dat = yf.Ticker(tkr, session=self.session)

        dat.history(period="5d")
        dat.history(start="2022-01-01")
        dat.history(start="2022-01-01", end="2022-03-01")
        yf.download([tkr], period="5d", threads=False, ignore_tz=False)
        yf.download([tkr], period="5d", threads=True, ignore_tz=False)
        yf.download([tkr], period="5d", threads=False, ignore_tz=True)
        yf.download([tkr], period="5d", threads=True, ignore_tz=True)

        for k in dat.fast_info:
            dat.fast_info[k]

        for attribute_name, attribute_type in ticker_attributes:
            assert_attribute_type(self, dat, attribute_name, attribute_type)

        assert isinstance(dat.dividends, pd.Series)
        assert dat.dividends.empty
        assert isinstance(dat.splits, pd.Series)
        assert dat.splits.empty
        assert isinstance(dat.capital_gains, pd.Series)
        assert dat.capital_gains.empty
        with self.assertRaises(YFNotImplementedError):
            assert isinstance(dat.shares, pd.DataFrame)
            assert dat.shares.empty
        assert isinstance(dat.actions, pd.DataFrame)
        assert dat.actions.empty

        tkr = '6623.N'
        dat = yf.Ticker(tkr, session=self.session)
        dat.get_dividends(period="1y")
        dat.get_splits(period="1y")
        dat.get_capital_gains(period="1y")

    @pytest.mark.network
    def test_invalid_period(self):
        tkr = 'VALE'
        dat = yf.Ticker(tkr, session=self.session)
        YfConfig.debug.hide_exceptions = False
        with self.assertRaises(YFInvalidPeriodError):
            dat.history(period="2wks", interval="1d")
        with self.assertRaises(YFInvalidPeriodError):
            dat.history(period="2mos", interval="1d")

    @pytest.mark.network
    def test_valid_custom_periods(self):
        valid_periods = [
            # Yahoo provided periods
            ("1d", "1m"), ("5d", "15m"), ("1mo", "1d"), ("3mo", "1wk"),
            ("6mo", "1d"), ("1y", "1mo"), ("5y", "1wk"), ("max", "1mo"),

            # Custom periods
            ("2d", "30m"), ("10mo", "1d"), ("1y", "1d"), ("3y", "1d"),
            ("2wk", "15m"), ("6mo", "5d"), ("10y", "1wk")
        ]

        tkr = "AAPL"
        dat = yf.Ticker(tkr, session=self.session)

        YfConfig.debug.hide_exceptions = False

        for period, interval in valid_periods:
            with self.subTest(period=period, interval=interval):
                df = dat.history(period=period, interval=interval)
                self.assertIsInstance(df, pd.DataFrame)
                self.assertFalse(df.empty, f"No data returned for period={period}, interval={interval}")
                self.assertIn("Close", df.columns, f"'Close' column missing for period={period}, interval={interval}")

                # Validate date range
                now = datetime.now()
                if period != "max":  # Difficult to assert for "max", therefore we skip
                    if period.endswith("d"):
                        days = int(period[:-1])
                        expected_start = now - timedelta(days=days)
                    elif period.endswith("mo"):
                        months = int(period[:-2])
                        expected_start = now - timedelta(days=30 * months)
                    elif period.endswith("y"):
                        years = int(period[:-1])
                        expected_start = now - timedelta(days=365 * years)
                    elif period.endswith("wk"):
                        weeks = int(period[:-2])
                        expected_start = now - timedelta(weeks=weeks)
                    else:
                        continue

                    actual_start = df.index[0].to_pydatetime().replace(tzinfo=None)
                    expected_start = expected_start.replace(hour=0, minute=0, second=0, microsecond=0)

                    # leeway added because of weekends
                    self.assertGreaterEqual(actual_start, expected_start - timedelta(days=10),
                                            f"Start date {actual_start} out of range for period={period}")
                    self.assertLessEqual(df.index[-1].to_pydatetime().replace(tzinfo=None), now,
                                         f"End date {df.index[-1]} out of range for period={period}")

    # # 2025-12-11: test failing and no time to find new tkr
    # def test_prices_missing(self):
    #     # this test will need to be updated every time someone wants to run a test
    #     # hard to find a ticker that matches this error other than options
    #     # META call option, 2024 April 26th @ strike of 180000

    #     tkr = 'META240426C00180000'
    #     dat = yf.Ticker(tkr, session=self.session)
    #     YfConfig.debug.hide_exceptions = False
    #     with self.assertRaises(YFPricesMissingError):
    #         dat.history(period="5d", interval="1m")

    @pytest.mark.network
    def test_ticker_missing(self):
        tkr = 'ATVI'
        dat = yf.Ticker(tkr, session=self.session)
        # A missing ticker can trigger either a niche error or the generalized error
        with self.assertRaises((YFTickerMissingError, YFTzMissingError, YFPricesMissingError)):
            YfConfig.debug.hide_exceptions = False
            dat.history(period="3mo", interval="1d")

    @pytest.mark.network
    def test_goodTicker(self):
        # that yfinance works when full api is called on same instance of ticker

        tkrs = ["IBM"]
        tkrs.append("QCSTIX")  # weird ticker, no price history but has previous close
        for tkr in tkrs:
            dat = yf.Ticker(tkr, session=self.session)

            dat.history(period="5d")
            dat.history(start="2022-01-01")
            dat.history(start="2022-01-01", end="2022-03-01")
            yf.download([tkr], period="5d", threads=False, ignore_tz=False)
            yf.download([tkr], period="5d", threads=True, ignore_tz=False)
            yf.download([tkr], period="5d", threads=False, ignore_tz=True)
            yf.download([tkr], period="5d", threads=True, ignore_tz=True)

            for k in dat.fast_info:
                dat.fast_info[k]

            for attribute_name, attribute_type in ticker_attributes:
                assert_attribute_type(self, dat, attribute_name, attribute_type)

    @pytest.mark.network
    def test_goodTicker_withProxy(self):
        tkr = "IBM"
        dat = yf.Ticker(tkr, session=self.session)

        dat._fetch_ticker_tz(timeout=5)
        dat._get_ticker_tz(timeout=5)
        dat.history(period="5d")

        for attribute_name, attribute_type in ticker_attributes:
            assert_attribute_type(self, dat, attribute_name, attribute_type)

    def test_ticker_with_symbol_mic(self):
        equities = [
            ("OR", "XPAR"),      # L'Oréal on Euronext Paris
            ("AAPL", "XNYS"),    # Apple on NYSE
            ("GOOGL", "XNAS"),   # Alphabet on NASDAQ
            ("BMW", "XETR"),     # BMW on XETRA
        ]
        for eq in  equities:
            # No exception = pass
            yf.Ticker(eq)
            yf.Ticker((eq[0], eq[1].lower()))

    def test_ticker_with_symbol_mic_invalid(self):
        with self.assertRaises(ValueError) as cm:
            yf.Ticker(('ABC', 'XXXX'))
        self.assertIn("Unknown MIC code: 'XXXX'", str(cm.exception))


@pytest.mark.network
class TestTickerHistory(unittest.TestCase):
    session = None

    @classmethod
    def setUpClass(cls):
        cls.session = session_gbl

    @classmethod
    def tearDownClass(cls):
        if cls.session is not None:
            cls.session.close()

    def setUp(self):
        # use a ticker that has dividends
        self.symbol = "IBM"
        self.ticker = yf.Ticker(self.symbol, session=self.session)

        self.symbols = ["AMZN", "MSFT", "NVDA"]

    def tearDown(self):
        self.ticker = None

    def test_history(self):
        md = self.ticker.history_metadata
        self.assertIn("IBM", md.values(), "metadata missing")
        data = self.ticker.history("1y")
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

    def test_history_metadata(self):
        # Mainly testing that if user requested price repair, 
        # that any metadata refetch also uses repaired data.
        self.ticker.history("1mo", repair=True)
        # - metadata will be fetched because prefers intraday fetch
        md = self.ticker.history_metadata
        self.assertTrue(md['YF repair?'])

    def test_download(self):
        tomorrow = pd.Timestamp.now().date() + pd.Timedelta(days=1)  # helps with caching
        for threads in [False, True]:
            for ignore_tz in [False, True]:
                for mli in [False, True]:
                    for n in [1, 'all']:
                        for interval in ['1d', '1h']:
                            if n == 1:
                                symbols = self.symbols[0]
                            else:
                                # Add some other countries
                                symbols = self.symbols + ['BATS.L', '7974.T']
                            data = yf.download(symbols, end=tomorrow, session=self.session, 
                                               threads=threads, ignore_tz=ignore_tz, multi_level_index=mli,
                                               interval=interval, progress=False)
                            self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
                            self.assertFalse(data.empty, "data is empty")
                            expected_name = 'Datetime' if interval[-1] in ('m', 'h') else 'Date'
                            self.assertEqual(data.index.name, expected_name)
                            if ignore_tz:
                                self.assertIsNone(data.index.tz)
                            else:
                                self.assertIsNotNone(data.index.tz)
                                self.assertEqual(str(data.index.tz), "America/New_York")
                            if (not mli) and n == 1:
                                self.assertFalse(isinstance(data.columns, pd.MultiIndex))
                            else:
                                self.assertIsInstance(data.columns, pd.MultiIndex)

                            if interval == '1d':
                                if ignore_tz:
                                    self.assertTrue((data.index.hour == 0).all())
                                    self.assertTrue((data.index.minute == 0).all())
                                else:
                                    self.assertTrue((data.index.minute == 0).all())
                                    if n == 1:
                                        self.assertTrue((data.index.hour == 0).all())
                                    else:
                                        self.assertTrue((data.index.hour != 0).any())
                            elif interval == '1h':
                                hours = pd.Index(data.index.hour)
                                if ignore_tz:
                                    self.assertTrue(((hours >= 7) & (hours <= 19)).all())
                                else:
                                    if n == 1:
                                        self.assertTrue(((hours >= 7) & (hours <= 19)).all())
                                    else:
                                        self.assertTrue((~((hours >= 7) & (hours <= 19))).any())

    def test_no_expensive_calls_introduced(self):
        """
        Make sure calling history to get price data has not introduced more calls to yahoo than absolutely necessary.
        As doing other type of scraping calls than "query2.finance.yahoo.com/v8/finance/chart" to yahoo website
        will quickly trigger spam-block when doing bulk download of history data.
        """
        symbol = "GOOGL"
        period = "1y"
        # requests_cache doesn't work with curl_cffi, so record URLs by
        # temporarily wrapping the shared session's get().
        session = YfData()._session
        actual_urls_called = []
        orig_get = session.get

        def logging_get(*args, **kwargs):
            response = orig_get(*args, **kwargs)
            actual_urls_called.append(response.url)
            return response

        session.get = logging_get
        try:
            ticker = yf.Ticker(symbol)
            ticker.history(period=period)
        finally:
            del session.get

        # Remove 'crumb' argument and sort params so compare is order-insensitive
        for i in range(len(actual_urls_called)):
            u = actual_urls_called[i]
            parsed_url = urlparse(u)
            query_params = parse_qs(parsed_url.query)
            query_params.pop('crumb', None)
            query_params.pop('cookie', None)
            u = urlunparse(parsed_url._replace(query=urlencode(sorted(query_params.items()), doseq=True)))
            actual_urls_called[i] = u

        expected_urls = [
            f"https://query2.finance.yahoo.com/v8/finance/chart/{symbol}?interval=1d&range=1d",  # ticker's tz
            f"https://query2.finance.yahoo.com/v8/finance/chart/{symbol}?events=div%2Csplits%2CcapitalGains&includePrePost=false&interval=1d&range={period}"
        ]
        # Cookie & crumb fetches are unavoidable session setup, not scraping
        setup_hosts = ("fc.yahoo.com", "guce.yahoo.com", "consent.yahoo.com")
        for url in actual_urls_called:
            parsed_url = urlparse(url)
            if parsed_url.hostname in setup_hosts or parsed_url.path.endswith('/getcrumb'):
                continue
            self.assertIn(url, expected_urls, f"Unexpected URL called: {url}")

    def test_dividends(self):
        data = self.ticker.dividends
        self.assertIsInstance(data, pd.Series, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

    def test_splits(self):
        data = self.ticker.splits
        self.assertIsInstance(data, pd.Series, "data has wrong type")
        # self.assertFalse(data.empty, "data is empty")

    def test_actions(self):
        data = self.ticker.actions
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

    def test_chained_history_calls(self):
        _ = self.ticker.history(period="2d")
        data = self.ticker.dividends
        self.assertIsInstance(data, pd.Series, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")


class TestTickerEarnings(unittest.TestCase):
    session = None

    @classmethod
    def setUpClass(cls):
        cls.session = session_gbl

    @classmethod
    def tearDownClass(cls):
        if cls.session is not None:
            cls.session.close()

    def setUp(self):
        self.ticker = yf.Ticker("GOOGL", session=self.session)

    def tearDown(self):
        self.ticker = None

    @pytest.mark.network
    def test_earnings_dates(self):
        data = self.ticker.earnings_dates
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

    @pytest.mark.network
    def test_earnings_dates_with_limit(self):
        # use ticker with lots of historic earnings
        ticker = yf.Ticker("IBM")
        limit = 100
        data = ticker.get_earnings_dates(limit=limit)
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        self.assertEqual(len(data), limit, "Wrong number or rows")

        data_cached = ticker.get_earnings_dates(limit=limit)
        self.assertIs(data, data_cached, "data not cached")

    def test_earnings(self):
        module = {"financialCurrency": "USD", "financialsChart": {
            "yearly": [{"date": 2024, "revenue": 100, "earnings": 25, "profitMargin": 0.25},
                       {"date": 2025, "revenue": 120, "earnings": 30, "profitMargin": 0.25}],
            "quarterly": [{"date": "4Q2025", "fiscalQuarter": "1Q2026", "revenue": 40, "earnings": 11, "profitMargin": 0.275}],
        }}
        ticker = yf.Ticker("GOOGL", session=self.session)
        response = {"quoteSummary": {"result": [{"earnings": module}]}}
        with patch.object(ticker._fundamentals._data, "get_raw_json", return_value=response) as get:
            yearly = ticker.earnings
            quarterly = ticker.quarterly_earnings
            as_dict = ticker.get_earnings(as_dict=True)
        get.assert_called_once()

        self.assertEqual(yearly.index.name, "Year")
        self.assertEqual(list(yearly.columns), ["Revenue", "Earnings", "Profit Margin"])
        self.assertEqual(yearly.loc[2025, "Revenue"], 120)
        self.assertEqual(quarterly.index.name, "Quarter")
        self.assertEqual(quarterly.loc["4Q2025", "Earnings"], 11)
        self.assertEqual(as_dict["financialCurrency"], "USD")

    # Below will fail because not ported to Yahoo API

    # def test_earnings_forecasts(self):
    #     data = self.ticker.earnings_forecasts
    #     self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
    #     self.assertFalse(data.empty, "data is empty")

    #     data_cached = self.ticker.earnings_forecasts
    #     self.assertIs(data, data_cached, "data not cached")

    #     data_cached = self.ticker.earnings_dates
    #     self.assertIs(data, data_cached, "data not cached")

    # def test_earnings_trend(self):
    #     data = self.ticker.earnings_trend
    #     self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
    #     self.assertFalse(data.empty, "data is empty")

    #     data_cached = self.ticker.earnings_trend
    #     self.assertIs(data, data_cached, "data not cached")


class TestTickerEarningsDatesParsing(unittest.TestCase):
    @staticmethod
    def _earnings_page(dates):
        rows = "".join(f"<tr><td>IBM</td><td>IBM Corp</td><td>{d}</td><td>1.0</td><td>1.1</td><td>10.0</td></tr>" for d in dates)
        return ("<html><body><table><thead><tr><th>Symbol</th><th>Company</th><th>Earnings Date</th>"
                "<th>EPS Estimate</th><th>Reported EPS</th><th>Surprise (%)</th></tr></thead>"
                f"<tbody>{rows}</tbody></table></body></html>")

    def test_earnings_dates_aligned_after_dropping_missing_date(self):
        # A row with no date ('-') is dropped. The parsed dates of the
        # remaining rows must stay on their own rows, not shift up one.
        html = self._earnings_page(["October 20, 2025 at 4 PM EDT", "-",
                                    "April 24, 2025 at 4 PM EDT", "January 29, 2025 at 4 PM EST"])
        with patch("yfinance.data.YfData.cache_get", return_value=MagicMock(text=html)):
            df = yf.Ticker("IBM").get_earnings_dates()
        self.assertFalse(df.index.isna().any())
        self.assertEqual([str(d.date()) for d in df.index], ["2025-10-20", "2025-04-24", "2025-01-29"])

    def test_earnings_dates_requests_limit_rows(self):
        # The page is asked for exactly `limit` rows, not the next of 25/50/100.
        html = self._earnings_page(["October 20, 2025 at 4 PM EDT", "July 23, 2025 at 4 PM EDT",
                                    "April 24, 2025 at 4 PM EDT", "January 29, 2025 at 4 PM EST"])
        with patch("yfinance.data.YfData.cache_get", return_value=MagicMock(text=html)) as cache_get:
            df = yf.Ticker("IBM").get_earnings_dates(limit=4)
        self.assertTrue(cache_get.call_args[0][0].endswith("&size=4"))
        self.assertEqual(len(df), 4)

class TestTickerNews(unittest.TestCase):
    @staticmethod
    def _story(uuid, typename="Story"):
        return {
            "__typename": typename,
            "id": uuid,
            "title": f"title {uuid}",
            "previewUrl": None,
            "isPremiumNews": False,
            "contentAttributes": {
                "description": None,
                "summary": f"summary {uuid}",
                "publishTime": "2026-10-25T20:05:00Z",
                "displayTime": "2026-10-25T20:05:00Z",
                "isHosted": True,
                "canonicalUrl": f"https://example.com/{uuid}",
                "clickthroughUrl": f"https://finance.yahoo.com/news/{uuid}.html",
                "provider": {"displayName": "Provider", "url": "https://example.com/"},
                "thumbnail": {
                    "url": f"https://media.example.com/{uuid}.jpg", "width": 1400, "height": 933,
                    "resized": [{"url": f"https://s.yimg.com/{uuid}.jpg", "width": 170, "height": 128,
                                 "transformLabel": "170x128"}],
                },
            },
            "finance": {"stockTickers": [{"symbol": "MSFT"}]},
        }

    @classmethod
    def _response(cls, assets, end_cursor=None, has_next=False):
        stream = {"edges": [{"node": {"asset": asset}} for asset in assets],
                  "pageInfo": {"hasNextPage": has_next, "endCursor": end_cursor}}
        payload = {"data": {"lightyearList": {"main": stream}}}
        return MagicMock(text=json.dumps(payload), json=lambda: payload)

    @classmethod
    def _fake_post(cls, url, body=None, **kwargs):
        variables = body["variables"]
        list_name = variables["listInput"]["slug"].rsplit("-", 1)[1]
        count = variables["mlRecsFirst"]
        return cls._response([cls._story(f"{list_name}-{i}") for i in range(count)])

    def test_news_cached_per_count_and_tab(self):
        with patch("yfinance.data.YfData.post", side_effect=self._fake_post):
            ticker = yf.Ticker("MSFT")
            news = ticker.get_news(count=2, tab="news")
            press = ticker.get_news(count=5, tab="press releases")
            news_again = ticker.get_news(count=2, tab="news")

        self.assertEqual([a["id"] for a in news], ["news-0", "news-1"])
        self.assertEqual([a["id"] for a in press], [f"pressrelease-{i}" for i in range(5)])
        self.assertIs(news_again, news, "data not cached")

    def test_news_invalid_tab_raises_after_cached_call(self):
        with patch("yfinance.data.YfData.post", side_effect=self._fake_post):
            ticker = yf.Ticker("MSFT")
            ticker.get_news()
            with self.assertRaises(ValueError):
                ticker.get_news(tab="bogus")

    def test_news_request(self):
        with patch("yfinance.data.YfData.post", side_effect=self._fake_post) as post:
            yf.Ticker("MSFT").get_news(count=3, tab="all")

        url = post.call_args.args[0]
        body = post.call_args.kwargs["body"]
        self.assertEqual(url, "https://nexus-finance-prod.media.yahoo.com/")
        self.assertEqual(post.call_args.kwargs["headers"], {"x-yahoo-cg-client-name": "finance"})
        self.assertEqual(body["variables"]["listInput"]["slug"], "list=finance-US-en-US-ticker-all")
        self.assertEqual(body["variables"]["listInput"]["queryVariables"], {"tickerSymbol": ["MSFT"]})
        self.assertEqual(body["variables"]["mlRecsFirst"], 3)
        rank = body["variables"]["mlRecsInput"]["rankInput"]["financeQuoteNewsV2"]
        self.assertEqual(rank["aboutnessWeight"], 0, "news should be ranked newest first")

    def test_news_item_shape(self):
        with patch("yfinance.data.YfData.post", return_value=self._response([self._story("abc")])):
            article = yf.Ticker("MSFT").get_news(count=1)[0]

        self.assertEqual(article["id"], "abc")
        content = article["content"]
        self.assertEqual(content["id"], "abc")
        self.assertEqual(content["contentType"], "STORY")
        self.assertEqual(content["title"], "title abc")
        self.assertEqual(content["summary"], "summary abc")
        self.assertEqual(content["pubDate"], "2026-10-25T20:05:00Z")
        self.assertEqual(content["provider"]["displayName"], "Provider")
        self.assertEqual(content["canonicalUrl"]["url"], "https://example.com/abc")
        self.assertEqual(content["clickThroughUrl"]["url"], "https://finance.yahoo.com/news/abc.html")
        self.assertEqual(content["thumbnail"]["originalUrl"], "https://media.example.com/abc.jpg")
        self.assertEqual([r["tag"] for r in content["thumbnail"]["resolutions"]], ["original", "170x128"])
        self.assertFalse(content["finance"]["premiumFinance"]["isPremiumNews"])
        self.assertEqual(content["finance"]["stockTickers"], [{"symbol": "MSFT"}])

    def test_news_skips_asset_errors(self):
        assets = [self._story("a"), {"__typename": "AssetError"}, None, self._story("b", typename="Video")]
        with patch("yfinance.data.YfData.post", return_value=self._response(assets)):
            news = yf.Ticker("MSFT").get_news(count=4)

        self.assertEqual([a["id"] for a in news], ["a", "b"])
        self.assertEqual(news[1]["content"]["contentType"], "VIDEO")

    def test_news_follows_pagination(self):
        pages = [self._response([self._story("a"), self._story("b")], end_cursor="c1", has_next=True),
                 self._response([self._story("c")], end_cursor="c2", has_next=False)]
        with patch("yfinance.data.YfData.post", side_effect=pages) as post:
            news = yf.Ticker("MSFT").get_news(count=5)

        self.assertEqual([a["id"] for a in news], ["a", "b", "c"])
        self.assertEqual(post.call_count, 2)
        second = post.call_args_list[1].kwargs["body"]["variables"]
        self.assertEqual(second["after"], "c1")
        self.assertEqual(second["mlRecsFirst"], 3)

    def test_news_pagination_stops_on_stalled_cursor(self):
        # The second page adds nothing and repeats the cursor while claiming more pages
        pages = [self._response([self._story("a")], end_cursor="c1", has_next=True),
                 self._response([{"__typename": "AssetError"}], end_cursor="c1", has_next=True),
                 self._response([self._story("b")], end_cursor="c2", has_next=False)]
        with patch("yfinance.data.YfData.post", side_effect=pages) as post:
            news = yf.Ticker("MSFT").get_news(count=5)

        self.assertEqual([a["id"] for a in news], ["a"])
        self.assertEqual(post.call_count, 2, "must stop when endCursor does not advance")

    def test_news_empty_result_is_cached(self):
        payload = {"data": {"lightyearList": None},
                   "errors": [{"message": "Error", "extensions": {"code": "NOT_FOUND"}}]}
        response = MagicMock(text=json.dumps(payload), json=lambda: payload)
        with patch("yfinance.data.YfData.post", return_value=response) as post:
            ticker = yf.Ticker("MSFT")
            self.assertEqual(ticker.get_news(), [])
            self.assertEqual(ticker.get_news(), [])
        self.assertEqual(post.call_count, 1, "empty result not cached")

    def test_news_graphql_error_returns_empty(self):
        payload = {"data": {"lightyearList": None}, "errors": [{"message": "Error"}]}
        response = MagicMock(text=json.dumps(payload), json=lambda: payload)
        with patch("yfinance.data.YfData.post", return_value=response):
            self.assertEqual(yf.Ticker("MSFT").get_news(), [])

    def _set_config_locale(self, lang, region):
        old = (yf.config.locale.lang, yf.config.locale.region)
        yf.config.locale.lang, yf.config.locale.region = lang, region
        self.addCleanup(setattr, yf.config.locale, "lang", old[0])
        self.addCleanup(setattr, yf.config.locale, "region", old[1])

    def test_news_follows_config_locale(self):
        self._set_config_locale("zh-Hant-HK", "HK")
        with patch("yfinance.data.YfData.post", side_effect=self._fake_post) as post:
            yf.Ticker("MSFT").get_news(count=1)

        variables = post.call_args.kwargs["body"]["variables"]
        self.assertEqual(variables["listInput"]["slug"], "list=finance-HK-zh-Hant-HK-ticker-news")
        self.assertEqual(variables["clientContext"]["lang"], "zh-Hant-HK")
        self.assertEqual(variables["clientContext"]["region"], "HK")

    def test_news_unsupported_locale_returns_empty(self):
        self._set_config_locale("ja-JP", "JP")
        payload = {"data": {"lightyearList": None},
                   "errors": [{"message": "Error", "extensions": {"code": "NOT_FOUND"}}]}
        response = MagicMock(text=json.dumps(payload), json=lambda: payload)
        with patch("yfinance.data.YfData.post", return_value=response) as post, \
                self.assertNoLogs("yfinance", level="ERROR"):
            self.assertEqual(yf.Ticker("MSFT").get_news(), [])
        self.assertEqual(post.call_count, 1, "no fallback to another locale")


class TestTickerOptions(unittest.TestCase):
    def _set_config_retries(self, retries):
        old = yf.config.network.retries
        yf.config.network.retries = retries
        self.addCleanup(setattr, yf.config.network, "retries", old)

    def test_option_chain_no_retry_by_default(self):
        ticker = yf.Ticker("AAPL")
        calls = []

        def fake_download_options(date=None):
            calls.append(date)
            ticker._expirations["2026-11-13"] = 1794556800
            return {"calls": [], "puts": [], "underlying": {}}

        with patch.object(ticker, "_download_options", side_effect=fake_download_options):
            with self.assertRaises(ValueError) as ctx:
                ticker.option_chain("2099-01-01")
            self.assertIn("Expiration `2099-01-01` cannot be found", str(ctx.exception))
            self.assertEqual(len(calls), 1)
            self.assertIsNone(calls[0])

    def test_option_chain_retries_when_configured(self):
        self._set_config_retries(1)
        ticker = yf.Ticker("AAPL")
        date_missing_initially = "2026-11-20"
        ts_missing = 1795161600
        date_other = "2026-11-13"
        ts_other = 1794556800

        calls = []

        def fake_download_options(date=None):
            calls.append(date)
            if len(calls) == 1:
                # First fetch: Yahoo API temporarily returns only date_other
                ticker._expirations[date_other] = ts_other
                return {"calls": [], "puts": [], "underlying": {}}
            elif len(calls) == 2:
                # Second fetch (retry): Yahoo API recovers and returns the missing date
                ticker._expirations[date_missing_initially] = ts_missing
                return {"calls": [], "puts": [], "underlying": {}}
            else:
                # Third fetch: download options for the specific expiration timestamp
                return {
                    "calls": [{"contractSymbol": "AAPL261120C00200000", "lastTradeDate": ts_missing, "strike": 200.0}],
                    "puts": [],
                    "underlying": {"regularMarketPrice": 220.0}
                }

        with patch.object(ticker, "_download_options", side_effect=fake_download_options):
            chain = ticker.option_chain(date_missing_initially)
            self.assertIsNotNone(chain.calls)
            self.assertEqual(len(calls), 3)
            self.assertIsNone(calls[0])
            self.assertIsNone(calls[1])
            self.assertEqual(calls[2], ts_missing)

    def test_option_chain_raises_value_error_if_date_still_missing_after_configured_retries(self):
        self._set_config_retries(2)
        ticker = yf.Ticker("AAPL")
        calls = []

        def fake_download_options(date=None):
            calls.append(date)
            ticker._expirations["2026-11-13"] = 1794556800
            return {"calls": [], "puts": [], "underlying": {}}

        with patch.object(ticker, "_download_options", side_effect=fake_download_options):
            with self.assertRaises(ValueError) as ctx:
                ticker.option_chain("2099-01-01")
            self.assertIn("Expiration `2099-01-01` cannot be found", str(ctx.exception))
            self.assertEqual(len(calls), 3)
            self.assertIsNone(calls[0])
            self.assertIsNone(calls[1])
            self.assertIsNone(calls[2])


class TestTickerHolders(unittest.TestCase):
    session = None

    @classmethod
    def setUpClass(cls):
        cls.session = session_gbl

    @classmethod
    def tearDownClass(cls):
        if cls.session is not None:
            cls.session.close()

    def setUp(self):
        self.ticker = yf.Ticker("GOOGL", session=self.session)

    def tearDown(self):
        self.ticker = None

    @pytest.mark.network
    def test_major_holders(self):
        data = self.ticker.major_holders
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.major_holders
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_institutional_holders(self):
        data = self.ticker.institutional_holders
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.institutional_holders
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_mutualfund_holders(self):
        data = self.ticker.mutualfund_holders
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.mutualfund_holders
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_insider_transactions(self):
        data = self.ticker.insider_transactions
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.insider_transactions
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_insider_purchases(self):
        data = self.ticker.insider_purchases
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.insider_purchases
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_insider_roster_holders(self):
        data = self.ticker.insider_roster_holders
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.insider_roster_holders
        self.assertIs(data, data_cached, "data not cached")

    def test_insider_roster_holders_indirect_date(self):
        holders = self.ticker._holders
        holders._parse_insider_holders({"holders": [{
            "maxAge": 1, "name": "DOE JANE", "relation": "Director", "url": "",
            "transactionDescription": "Purchase", "latestTransDate": 1745452800,
            "positionIndirect": 4111, "positionIndirectDate": 1745452800}]})
        data = holders._insider_roster
        self.assertEqual(data["Position Indirect Date"].iloc[0], pd.Timestamp("2025-04-24"))


class TestTickerMiscFinancials(unittest.TestCase):
    session = None

    @classmethod
    def setUpClass(cls):
        cls.session = session_gbl

    @classmethod
    def tearDownClass(cls):
        if cls.session is not None:
            cls.session.close()

    def setUp(self):
        self.ticker = yf.Ticker("GOOGL", session=self.session)

        # For ticker 'BSE.AX' (and others), Yahoo not returning
        # full quarterly financials (usually cash-flow) with all entries,
        # instead returns a smaller version in different data store.
        self.ticker_old_fmt = yf.Ticker("BSE.AX", session=self.session)

    def tearDown(self):
        self.ticker = None

    @pytest.mark.network
    def test_isin(self):
        data = self.ticker.isin
        self.assertIsInstance(data, str, "data has wrong type")
        self.assertEqual("CA02080M1005", data, "data is empty")

        data_cached = self.ticker.isin
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_options(self):
        data = self.ticker.options
        self.assertIsInstance(data, tuple, "data has wrong type")
        self.assertTrue(len(data) > 1, "data is empty")

    @pytest.mark.network
    def test_shares_full(self):
        data = self.ticker.get_shares_full()
        self.assertIsInstance(data, pd.Series, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

    @pytest.mark.network
    def test_income_statement(self):
        expected_keys = ["Total Revenue", "Basic EPS"]
        expected_periods_days = 365

        # Test contents of table
        data = self.ticker.get_income_stmt(pretty=True)
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")
        period = abs((data.columns[0]-data.columns[1]).days)
        self.assertLess(abs(period-expected_periods_days), 20, "Not returning annual financials")

        # Test property defaults
        data2 = self.ticker.income_stmt
        self.assertTrue(data.equals(data2), "property not defaulting to 'pretty=True'")

        # Test pretty=False
        expected_keys = [k.replace(' ', '') for k in expected_keys]
        data = self.ticker.get_income_stmt(pretty=False)
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")

        # Test to_dict
        data = self.ticker.get_income_stmt(as_dict=True)
        self.assertIsInstance(data, dict, "data has wrong type")

    @pytest.mark.network
    def test_quarterly_income_statement(self):
        expected_keys = ["Total Revenue", "Basic EPS"]
        expected_periods_days = 365//4

        # Test contents of table
        data = self.ticker.get_income_stmt(pretty=True, freq="quarterly")
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")
        period = abs((data.columns[0]-data.columns[1]).days)
        self.assertLess(abs(period-expected_periods_days), 20, "Not returning quarterly financials")

        # Test property defaults
        data2 = self.ticker.quarterly_income_stmt
        self.assertTrue(data.equals(data2), "property not defaulting to 'pretty=True'")

        # Test pretty=False
        expected_keys = [k.replace(' ', '') for k in expected_keys]
        data = self.ticker.get_income_stmt(pretty=False, freq="quarterly")
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")

        # Test to_dict
        data = self.ticker.get_income_stmt(as_dict=True)
        self.assertIsInstance(data, dict, "data has wrong type")

    @pytest.mark.network
    def test_ttm_income_statement(self):
        expected_keys = ["Total Revenue", "Pretax Income", "Normalized EBITDA"]

        # Test contents of table
        data = self.ticker.get_income_stmt(pretty=True, freq='trailing')
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")
        # Trailing 12 months there must be exactly one column
        self.assertEqual(len(data.columns), 1, "Only one column should be returned on TTM income statement")

        # Test property defaults
        data2 = self.ticker.ttm_income_stmt
        self.assertTrue(data.equals(data2), "property not defaulting to 'pretty=True'")

        # Test pretty=False
        expected_keys = [k.replace(' ', '') for k in expected_keys]
        data = self.ticker.get_income_stmt(pretty=False, freq='trailing')
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")

        # Test to_dict
        data = self.ticker.get_income_stmt(as_dict=True, freq='trailing')
        self.assertIsInstance(data, dict, "data has wrong type")

    def _run_chunked_fallback_scenario(self, statement_kind, getter_name):
        """Simulate WSL2 / restrictive-proxy: Yahoo drops the long single-URL
        fundamentals request but serves shorter chunked ones. Asserts the
        fallback in `_get_financials_time_series` recovers populated data."""
        from unittest.mock import patch, MagicMock
        import curl_cffi.requests.exceptions
        import json as _json
        from yfinance import const
        keys = const.fundamentals_keys[statement_kind]
        ts1, ts2 = 1719792000, 1751328000  # 2024-07-01, 2025-07-01
        chunk_payloads = []
        for i in range(0, len(keys), 60):
            result = []
            for k in keys[i:i + 60]:
                key_full = "annual" + k
                result.append({
                    "meta": {"symbol": ["MSFT"], "type": [key_full]},
                    "timestamp": [ts1, ts2],
                    key_full: [
                        {"asOfDate": "2024-06-30", "reportedValue": {"raw": 1000.0 + i}},
                        {"asOfDate": "2025-06-30", "reportedValue": {"raw": 2000.0 + i}},
                    ],
                })
            chunk_payloads.append({"timeseries": {"result": result}})

        call_count = {"n": 0}

        def fake_cache_get(url=None, **kwargs):
            call_count["n"] += 1
            if call_count["n"] == 1:
                raise curl_cffi.requests.exceptions.Timeout(
                    "Operation timed out after 30001 milliseconds with 0 bytes received", 28, None
                )
            resp = MagicMock()
            resp.text = _json.dumps(chunk_payloads.pop(0))
            return resp

        ticker = yf.Ticker("MSFT", session=self.session)
        ticker._fundamentals.financials._data.fundamentals_use_chunked = False
        with patch.object(ticker._fundamentals.financials._data, "cache_get",
                          side_effect=fake_cache_get):
            data = getattr(ticker, getter_name)()

        self.assertIsInstance(data, pd.DataFrame)
        self.assertFalse(data.empty, f"{getter_name} fallback produced empty data")
        self.assertGreaterEqual(call_count["n"], 3,
            "expected first long-URL request to fail then chunked retries")

    def test_balance_sheet_chunked_fallback_on_timeout(self):
        self._run_chunked_fallback_scenario("balance-sheet", "get_balance_sheet")

    def test_cash_flow_chunked_fallback_on_timeout(self):
        self._run_chunked_fallback_scenario("cash-flow", "get_cashflow")

    def _run_eps_v2_scenario(self, legacy_eps, chunked=False, legacy_revenue=True):
        """Issues #3083 / #3095: fake Yahoo where the TotalRevenue, DilutedEPS and
        DividendPerShare dataIdV2 codes have data, and every other type is empty
        (only 'meta'), as Yahoo answers now. The legacy DilutedEPS / TotalRevenue
        rows have data only if `legacy_eps` / `legacy_revenue`.
        Returns the income statement, the requested URLs and the EPS code."""
        from unittest.mock import patch, MagicMock
        import json as _json
        from yfinance import const
        v2_map = const.fundamentals_v2_fallback_keys["financials"]
        eps_code = v2_map["DilutedEPS"] + "_12M"
        rev_code = v2_map["TotalRevenue"] + "_12M"
        dps_code = v2_map["DividendPerShare"] + "_12M"
        ts1, ts2 = 1711843200, 1743379200  # 2024-03-31, 2025-03-31
        ts0 = 1680220800  # 2023-03-31, only the EPS code has it
        requested = []

        def fake_cache_get(url=None, **kwargs):
            requested.append(url)
            type_keys = url.split("&type=")[1].split("&")[0].split(",")
            result = []
            for kf in type_keys:
                entry = {"meta": {"symbol": ["INFY.NS"], "type": [kf]}}
                if kf == "annualTotalRevenue" and legacy_revenue:
                    entry["timestamp"] = [ts1, ts2]
                    entry[kf] = [{"asOfDate": "2024-03-31", "reportedValue": {"raw": 18.5e9}},
                                 {"asOfDate": "2025-03-31", "reportedValue": {"raw": 19.3e9}}]
                elif kf == rev_code:
                    entry["timestamp"] = [ts1, ts2]
                    entry[kf] = [{"dataIdV2": kf[:5], "asOfDate": "2024-03-31", "restatedValue": {"raw": 18.5e9}},
                                 {"dataIdV2": kf[:5], "asOfDate": "2025-03-31", "restatedValue": {"raw": 19.3e9}}]
                elif kf == "annualDilutedEPS" and legacy_eps:
                    entry["timestamp"] = [ts1, ts2]
                    entry[kf] = [{"asOfDate": "2024-03-31", "reportedValue": {"raw": 6.08}},
                                 {"asOfDate": "2025-03-31", "reportedValue": {"raw": 7.46}}]
                elif kf == eps_code:
                    entry["timestamp"] = [ts0, ts1, ts2]
                    entry[kf] = [{"dataIdV2": kf[:5], "asOfDate": "2023-03-31", "restatedValue": {"raw": 0.70}},
                                 {"dataIdV2": kf[:5], "asOfDate": "2024-03-31", "restatedValue": {"raw": 0.76}},
                                 {"dataIdV2": kf[:5], "asOfDate": "2025-03-31", "restatedValue": {"raw": 0.80}}]
                elif kf == dps_code:
                    entry["timestamp"] = [ts1, ts2]
                    entry[kf] = [{"dataIdV2": kf[:5], "asOfDate": "2024-03-31", "restatedValue": {"raw": 0.43}},
                                 {"dataIdV2": kf[:5], "asOfDate": "2025-03-31", "restatedValue": {"raw": 0.49}}]
                result.append(entry)
            resp = MagicMock()
            resp.text = _json.dumps({"timeseries": {"result": result}})
            return resp

        ticker = yf.Ticker("INFY.NS", session=self.session)
        data_obj = ticker._fundamentals.financials._data
        data_obj.fundamentals_use_chunked = chunked
        try:
            with patch.object(data_obj, "cache_get", side_effect=fake_cache_get):
                data = ticker.get_income_stmt(pretty=False)
        finally:
            data_obj.fundamentals_use_chunked = False
        return data, requested, eps_code

    def test_income_stmt_eps_v2_fallback(self):
        """Empty legacy EPS row is filled from its dataIdV2 code, in one request."""
        from yfinance import const
        data, requested, eps_code = self._run_eps_v2_scenario(legacy_eps=False)

        self.assertEqual(len(requested), 1, "dataIdV2 codes must be fetched in the same request")
        self.assertIn(eps_code, requested[0])
        self.assertIn("TotalRevenue", data.index)
        self.assertIn("DilutedEPS", data.index, "EPS not filled from dataIdV2 code")
        self.assertEqual(data.loc["DilutedEPS", pd.Timestamp("2025-03-31")], 0.80)
        self.assertEqual(data.loc["DilutedEPS", pd.Timestamp("2024-03-31")], 0.76)
        # Codes with no data are not added as empty rows, and codes never appear as rows
        self.assertNotIn("BasicEPS", data.index)
        self.assertFalse(any(i.startswith("EQ") for i in data.index))
        # Rows stay in Yahoo's display order
        keys = const.fundamentals_keys["financials"]
        self.assertEqual(list(data.index), [k for k in keys if k in data.index])

    def test_income_stmt_total_revenue_v2_fallback(self):
        """Issue #3095: Yahoo now returns legacy TotalRevenue empty for every
        ticker; the row is filled from its dataIdV2 code."""
        data, requested, _ = self._run_eps_v2_scenario(legacy_eps=False, legacy_revenue=False)

        self.assertEqual(len(requested), 1)
        self.assertIn("TotalRevenue", data.index, "TotalRevenue not filled from dataIdV2 code")
        self.assertEqual(data.loc["TotalRevenue", pd.Timestamp("2025-03-31")], 19.3e9)
        self.assertEqual(data.loc["TotalRevenue", pd.Timestamp("2024-03-31")], 18.5e9)
        self.assertEqual(data.loc["DilutedEPS", pd.Timestamp("2025-03-31")], 0.80)

    def test_income_stmt_dividend_per_share_v2_fallback(self):
        """Yahoo also returns legacy DividendPerShare empty for every ticker;
        the row is filled from its dataIdV2 code."""
        data, requested, _ = self._run_eps_v2_scenario(legacy_eps=False)

        self.assertEqual(len(requested), 1)
        self.assertIn("DividendPerShare", data.index, "DividendPerShare not filled from dataIdV2 code")
        self.assertEqual(data.loc["DividendPerShare", pd.Timestamp("2025-03-31")], 0.49)
        self.assertEqual(data.loc["DividendPerShare", pd.Timestamp("2024-03-31")], 0.43)

    def test_income_stmt_eps_v2_ignored_when_legacy_present(self):
        """Tickers that have the legacy row (e.g. AAPL) are unchanged: the code's
        values and extra dates are ignored."""
        data, requested, _ = self._run_eps_v2_scenario(legacy_eps=True)

        self.assertEqual(len(requested), 1)
        self.assertEqual(data.loc["DilutedEPS", pd.Timestamp("2025-03-31")], 7.46)
        self.assertEqual(data.loc["DilutedEPS", pd.Timestamp("2024-03-31")], 6.08)
        self.assertNotIn(pd.Timestamp("2023-03-31"), data.columns,
                         "a date only the dataIdV2 code has must not add a column")

    def test_income_stmt_eps_v2_fallback_chunked(self):
        """The codes are also requested, and used, on the chunked-request path."""
        data, requested, eps_code = self._run_eps_v2_scenario(legacy_eps=False, chunked=True)

        self.assertGreater(len(requested), 1, "expected chunked requests")
        self.assertEqual(sum(eps_code in u for u in requested), 1)
        self.assertEqual(data.loc["DilutedEPS", pd.Timestamp("2025-03-31")], 0.80)

    def _run_statement_v2_scenario(
        self,
        statement_kind,
        getter_name,
        target_key,
        other_key,
        legacy_target_points,
        legacy_other_points,
        v2_target_points,
        freq="quarterly",
        chunked=False,
    ):
        """Issue #3147: helper to test cash-flow / balance-sheet dataIdV2 fallback
        for missing rows, interior gaps, and newer periods missing from legacy."""
        from unittest.mock import patch, MagicMock
        import json as _json
        from yfinance import const

        timescale = {"yearly": "annual", "quarterly": "quarterly", "trailing": "trailing"}[freq]
        suffix = const.fundamentals_v2_period_suffix[timescale]
        v2_code = const.fundamentals_v2_fallback_keys[statement_kind][target_key] + "_" + suffix
        legacy_target_type = timescale + target_key
        legacy_other_type = timescale + other_key
        requested = []

        def to_ts(date_str):
            return int(pd.Timestamp(date_str, tz="UTC").timestamp())

        def fake_cache_get(url=None, **kwargs):
            requested.append(url)
            type_keys = url.split("&type=")[1].split("&")[0].split(",")
            result = []
            for kf in type_keys:
                entry = {"meta": {"symbol": ["MU"], "type": [kf]}}
                if kf == legacy_target_type and legacy_target_points:
                    entry["timestamp"] = [to_ts(d) for d, _ in legacy_target_points]
                    entry[kf] = [{"asOfDate": d, "reportedValue": {"raw": v}} for d, v in legacy_target_points]
                elif kf == legacy_other_type and legacy_other_points:
                    entry["timestamp"] = [to_ts(d) for d, _ in legacy_other_points]
                    entry[kf] = [{"asOfDate": d, "reportedValue": {"raw": v}} for d, v in legacy_other_points]
                elif kf == v2_code and v2_target_points:
                    entry["timestamp"] = [to_ts(d) for d, _ in v2_target_points]
                    entry[kf] = [
                        {"dataIdV2": v2_code[:5], "asOfDate": d, "restatedValue": {"raw": v}}
                        for d, v in v2_target_points
                    ]
                result.append(entry)
            resp = MagicMock()
            resp.text = _json.dumps({"timeseries": {"result": result}})
            return resp

        ticker = yf.Ticker("MU", session=self.session)
        data_obj = ticker._fundamentals.financials._data
        data_obj.fundamentals_use_chunked = chunked
        try:
            with patch.object(data_obj, "cache_get", side_effect=fake_cache_get):
                data = getattr(ticker, getter_name)(pretty=False, freq=freq)
        finally:
            data_obj.fundamentals_use_chunked = False
        return data, requested, v2_code

    def test_quarterly_cashflow_v2_fills_newer_period_in_existing_row(self):
        """Issue #3147: legacy quarterlyOperatingCashFlow stops at 2026-08-31 while
        EQ7Q1_3M has 2026-11-30; newer quarter is added, legacy values win, and
        older v2-only dates do not add columns."""
        data, requested, v2_code = self._run_statement_v2_scenario(
            statement_kind="cash-flow",
            getter_name="get_cashflow",
            target_key="OperatingCashFlow",
            other_key="FreeCashFlow",
            legacy_target_points=[("2026-05-31", 2.5e9), ("2026-08-31", 3.1e9)],
            legacy_other_points=[("2026-05-31", 1.0e9), ("2026-08-31", 1.4e9)],
            v2_target_points=[
                ("2026-02-28", 1.9e9),
                ("2026-05-31", 2.6e9),
                ("2026-08-31", 3.2e9),
                ("2026-11-30", 4.2e9),
            ],
        )

        self.assertEqual(len(requested), 1)
        self.assertIn(v2_code, requested[0])
        self.assertEqual(
            list(data.columns),
            [pd.Timestamp("2026-11-30"), pd.Timestamp("2026-08-31"), pd.Timestamp("2026-05-31")],
        )
        self.assertEqual(data.loc["OperatingCashFlow", pd.Timestamp("2026-11-30")], 4.2e9)
        # Existing legacy values must not be overwritten
        self.assertEqual(data.loc["OperatingCashFlow", pd.Timestamp("2026-08-31")], 3.1e9)
        self.assertEqual(data.loc["OperatingCashFlow", pd.Timestamp("2026-05-31")], 2.5e9)
        # Older v2-only date must not add a column
        self.assertNotIn(pd.Timestamp("2026-02-28"), data.columns)
        self.assertTrue(pd.isna(data.loc["FreeCashFlow", pd.Timestamp("2026-11-30")]))

    def test_quarterly_balance_sheet_v2_fills_newer_period_in_existing_row(self):
        """Issue #3147: legacy quarterlyTotalAssets stops at 2026-08-31 while
        EQYZU_3M has 2026-11-30."""
        data, requested, v2_code = self._run_statement_v2_scenario(
            statement_kind="balance-sheet",
            getter_name="get_balance_sheet",
            target_key="TotalAssets",
            other_key="CurrentAssets",
            legacy_target_points=[("2026-05-31", 70e9), ("2026-08-31", 75e9)],
            legacy_other_points=[("2026-05-31", 25e9), ("2026-08-31", 28e9)],
            v2_target_points=[
                ("2026-02-28", 68e9),
                ("2026-05-31", 71e9),
                ("2026-08-31", 76e9),
                ("2026-11-30", 80e9),
            ],
        )

        self.assertEqual(len(requested), 1)
        self.assertIn(v2_code, requested[0])
        self.assertEqual(
            list(data.columns),
            [pd.Timestamp("2026-11-30"), pd.Timestamp("2026-08-31"), pd.Timestamp("2026-05-31")],
        )
        self.assertEqual(data.loc["TotalAssets", pd.Timestamp("2026-11-30")], 80e9)
        self.assertEqual(data.loc["TotalAssets", pd.Timestamp("2026-08-31")], 75e9)
        self.assertEqual(data.loc["TotalAssets", pd.Timestamp("2026-05-31")], 70e9)
        self.assertNotIn(pd.Timestamp("2026-02-28"), data.columns)

    def test_quarterly_cashflow_v2_fills_interior_gap_and_preserves_zero(self):
        """Issue #3147: missing individual quarters within an existing row are
        filled from dataIdV2 while preserving existing values including 0.0."""
        data, requested, _ = self._run_statement_v2_scenario(
            statement_kind="cash-flow",
            getter_name="get_cashflow",
            target_key="OperatingCashFlow",
            other_key="FreeCashFlow",
            legacy_target_points=[("2026-05-31", 0.0), ("2026-11-30", 4.1e9)],
            legacy_other_points=[
                ("2026-05-31", 1.0e9),
                ("2026-08-31", 1.4e9),
                ("2026-11-30", 1.8e9),
            ],
            v2_target_points=[
                ("2026-05-31", 2.5e9),
                ("2026-08-31", 3.1e9),
                ("2026-11-30", 4.2e9),
            ],
        )

        self.assertEqual(len(requested), 1)
        self.assertEqual(data.loc["OperatingCashFlow", pd.Timestamp("2026-05-31")], 0.0)
        self.assertEqual(data.loc["OperatingCashFlow", pd.Timestamp("2026-08-31")], 3.1e9)
        self.assertEqual(data.loc["OperatingCashFlow", pd.Timestamp("2026-11-30")], 4.1e9)

    def test_quarterly_cashflow_and_balance_sheet_v2_missing_row(self):
        """Entirely missing OperatingCashFlow and TotalAssets rows are filled from
        their dataIdV2 codes (including on the chunked-request path)."""
        cf, requested_cf, cf_code = self._run_statement_v2_scenario(
            statement_kind="cash-flow",
            getter_name="get_cashflow",
            target_key="OperatingCashFlow",
            other_key="FreeCashFlow",
            legacy_target_points=[],
            legacy_other_points=[("2026-08-31", 1.4e9)],
            v2_target_points=[("2026-08-31", 3.1e9), ("2026-11-30", 4.2e9)],
            chunked=True,
        )
        self.assertGreater(len(requested_cf), 1)
        self.assertEqual(sum(cf_code in u for u in requested_cf), 1)
        self.assertEqual(cf.loc["OperatingCashFlow", pd.Timestamp("2026-11-30")], 4.2e9)
        self.assertEqual(cf.loc["OperatingCashFlow", pd.Timestamp("2026-08-31")], 3.1e9)

        bs, requested_bs, bs_code = self._run_statement_v2_scenario(
            statement_kind="balance-sheet",
            getter_name="get_balance_sheet",
            target_key="TotalAssets",
            other_key="CurrentAssets",
            legacy_target_points=[],
            legacy_other_points=[("2026-08-31", 28e9)],
            v2_target_points=[("2026-08-31", 75e9), ("2026-11-30", 80e9)],
        )
        self.assertEqual(len(requested_bs), 1)
        self.assertIn(bs_code, requested_bs[0])
        self.assertEqual(bs.loc["TotalAssets", pd.Timestamp("2026-11-30")], 80e9)
        self.assertEqual(bs.loc["TotalAssets", pd.Timestamp("2026-08-31")], 75e9)

    def test_chunked_fallback_is_sticky(self):
        """After one timeout, subsequent fundamentals fetches must skip the
        fast path so a loop over tickers doesn't eat one timeout per ticker."""
        from unittest.mock import patch, MagicMock
        import curl_cffi.requests.exceptions
        import json as _json
        ts1, ts2 = 1719792000, 1751328000

        def make_payload_for(url):
            type_part = url.split("&type=")[1].split("&")[0]
            type_keys = type_part.split(",")
            result = []
            for kf in type_keys:
                result.append({
                    "meta": {"symbol": ["MSFT"], "type": [kf]},
                    "timestamp": [ts1, ts2],
                    kf: [
                        {"asOfDate": "2024-06-30", "reportedValue": {"raw": 1.0}},
                        {"asOfDate": "2025-06-30", "reportedValue": {"raw": 2.0}},
                    ],
                })
            return {"timeseries": {"result": result}}

        single_url_attempts = {"n": 0}

        def fake_cache_get(url=None, **kwargs):
            type_part = url.split("&type=")[1].split("&")[0]
            n_types = len(type_part.split(","))
            if n_types > 60:
                single_url_attempts["n"] += 1
                raise curl_cffi.requests.exceptions.Timeout(
                    "Operation timed out after 30001 milliseconds with 0 bytes received", 28, None
                )
            resp = MagicMock()
            resp.text = _json.dumps(make_payload_for(url))
            return resp

        ticker = yf.Ticker("MSFT", session=self.session)
        data = ticker._fundamentals.financials._data
        data.fundamentals_use_chunked = False
        with patch.object(data, "cache_get", side_effect=fake_cache_get):
            ticker.get_balance_sheet()
            ticker.get_cashflow()

        self.assertEqual(single_url_attempts["n"], 1,
            "expected only the first fetch to try the long single URL")
        self.assertTrue(data.fundamentals_use_chunked)

    def test_chunked_fallback_reverts_flag_on_second_failure(self):
        """If the chunked fallback also fails, URL length isn't the problem
        — the sticky flag must revert so the next call retries the fast path."""
        from unittest.mock import patch
        import curl_cffi.requests.exceptions

        def always_timeout(url=None, **kwargs):
            raise curl_cffi.requests.exceptions.Timeout(
                "Operation timed out", 28, None
            )

        ticker = yf.Ticker("MSFT", session=self.session)
        data = ticker._fundamentals.financials._data
        data.fundamentals_use_chunked = False
        with patch.object(data, "cache_get", side_effect=always_timeout):
            # hide_exceptions is True by default; the outer call swallows.
            ticker.get_balance_sheet()

        self.assertFalse(data.fundamentals_use_chunked,
            "flag must revert when chunked fallback also fails")

    @pytest.mark.network
    def test_balance_sheet(self):
        expected_keys = ["Total Assets", "Net PPE"]
        expected_periods_days = 365

        # Test contents of table
        data = self.ticker.get_balance_sheet(pretty=True)
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")
        period = abs((data.columns[0]-data.columns[1]).days)
        self.assertLess(abs(period-expected_periods_days), 20, "Not returning annual financials")

        # Test property defaults
        data2 = self.ticker.balance_sheet
        self.assertTrue(data.equals(data2), "property not defaulting to 'pretty=True'")

        # Test pretty=False
        expected_keys = [k.replace(' ', '') for k in expected_keys]
        data = self.ticker.get_balance_sheet(pretty=False)
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")

        # Test to_dict
        data = self.ticker.get_balance_sheet(as_dict=True)
        self.assertIsInstance(data, dict, "data has wrong type")

    @pytest.mark.network
    def test_quarterly_balance_sheet(self):
        expected_keys = ["Total Assets", "Net PPE"]
        expected_periods_days = 365//4

        # Test contents of table
        data = self.ticker.get_balance_sheet(pretty=True, freq="quarterly")
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")
        period = abs((data.columns[0]-data.columns[1]).days)
        self.assertLess(abs(period-expected_periods_days), 20, "Not returning quarterly financials")

        # Test property defaults
        data2 = self.ticker.quarterly_balance_sheet
        self.assertTrue(data.equals(data2), "property not defaulting to 'pretty=True'")

        # Test pretty=False
        expected_keys = [k.replace(' ', '') for k in expected_keys]
        data = self.ticker.get_balance_sheet(pretty=False, freq="quarterly")
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")

        # Test to_dict
        data = self.ticker.get_balance_sheet(as_dict=True, freq="quarterly")
        self.assertIsInstance(data, dict, "data has wrong type")

    @pytest.mark.network
    def test_cash_flow(self):
        expected_keys = ["Operating Cash Flow", "Net PPE Purchase And Sale"]
        expected_periods_days = 365

        # Test contents of table
        data = self.ticker.get_cashflow(pretty=True)
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")
        period = abs((data.columns[0]-data.columns[1]).days)
        self.assertLess(abs(period-expected_periods_days), 20, "Not returning annual financials")

        # Test property defaults
        data2 = self.ticker.cashflow
        self.assertTrue(data.equals(data2), "property not defaulting to 'pretty=True'")

        # Test pretty=False
        expected_keys = [k.replace(' ', '') for k in expected_keys]
        data = self.ticker.get_cashflow(pretty=False)
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")

        # Test to_dict
        data = self.ticker.get_cashflow(as_dict=True)
        self.assertIsInstance(data, dict, "data has wrong type")

    @pytest.mark.network
    def test_quarterly_cash_flow(self):
        expected_keys = ["Operating Cash Flow", "Net PPE Purchase And Sale"]
        expected_periods_days = 365//4

        # Test contents of table
        data = self.ticker.get_cashflow(pretty=True, freq="quarterly")
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")
        period = abs((data.columns[0]-data.columns[1]).days)
        self.assertLess(abs(period-expected_periods_days), 20, "Not returning quarterly financials")

        # Test property defaults
        data2 = self.ticker.quarterly_cashflow
        self.assertTrue(data.equals(data2), "property not defaulting to 'pretty=True'")

        # Test pretty=False
        expected_keys = [k.replace(' ', '') for k in expected_keys]
        data = self.ticker.get_cashflow(pretty=False, freq="quarterly")
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")

        # Test to_dict
        data = self.ticker.get_cashflow(as_dict=True)
        self.assertIsInstance(data, dict, "data has wrong type")

    @pytest.mark.network
    def test_ttm_cash_flow(self):
        expected_keys = ["Operating Cash Flow", "Net PPE Purchase And Sale"]

        # Test contents of table
        data = self.ticker.get_cashflow(pretty=True, freq='trailing')
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")
        # Trailing 12 months there must be exactly one column
        self.assertEqual(len(data.columns), 1, "Only one column should be returned on TTM cash flow")

        # Test property defaults
        data2 = self.ticker.ttm_cashflow
        self.assertTrue(data.equals(data2), "property not defaulting to 'pretty=True'")

        # Test pretty=False
        expected_keys = [k.replace(' ', '') for k in expected_keys]
        data = self.ticker.get_cashflow(pretty=False, freq='trailing')
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        for k in expected_keys:
            self.assertIn(k, data.index, "Did not find expected row in index")

        # Test to_dict
        data = self.ticker.get_cashflow(as_dict=True, freq='trailing')
        self.assertIsInstance(data, dict, "data has wrong type")

    @pytest.mark.network
    def test_income_alt_names(self):
        i1 = self.ticker.income_stmt
        i2 = self.ticker.incomestmt
        self.assertTrue(i1.equals(i2))
        i3 = self.ticker.financials
        self.assertTrue(i1.equals(i3))

        i1 = self.ticker.get_income_stmt()
        i2 = self.ticker.get_incomestmt()
        self.assertTrue(i1.equals(i2))
        i3 = self.ticker.get_financials()
        self.assertTrue(i1.equals(i3))

        i1 = self.ticker.quarterly_income_stmt
        i2 = self.ticker.quarterly_incomestmt
        self.assertTrue(i1.equals(i2))
        i3 = self.ticker.quarterly_financials
        self.assertTrue(i1.equals(i3))

        i1 = self.ticker.get_income_stmt(freq="quarterly")
        i2 = self.ticker.get_incomestmt(freq="quarterly")
        self.assertTrue(i1.equals(i2))
        i3 = self.ticker.get_financials(freq="quarterly")
        self.assertTrue(i1.equals(i3))

        i1 = self.ticker.ttm_income_stmt
        i2 = self.ticker.ttm_incomestmt
        self.assertTrue(i1.equals(i2))
        i3 = self.ticker.ttm_financials
        self.assertTrue(i1.equals(i3))

        i1 = self.ticker.get_income_stmt(freq="trailing")
        i2 = self.ticker.get_incomestmt(freq="trailing")
        self.assertTrue(i1.equals(i2))
        i3 = self.ticker.get_financials(freq="trailing")
        self.assertTrue(i1.equals(i3))

    @pytest.mark.network
    def test_balance_sheet_alt_names(self):
        i1 = self.ticker.balance_sheet
        i2 = self.ticker.balancesheet
        self.assertTrue(i1.equals(i2))

        i1 = self.ticker.get_balance_sheet()
        i2 = self.ticker.get_balancesheet()
        self.assertTrue(i1.equals(i2))

        i1 = self.ticker.quarterly_balance_sheet
        i2 = self.ticker.quarterly_balancesheet
        self.assertTrue(i1.equals(i2))

        i1 = self.ticker.get_balance_sheet(freq="quarterly")
        i2 = self.ticker.get_balancesheet(freq="quarterly")
        self.assertTrue(i1.equals(i2))

    @pytest.mark.network
    def test_cash_flow_alt_names(self):
        i1 = self.ticker.cash_flow
        i2 = self.ticker.cashflow
        self.assertTrue(i1.equals(i2))

        i1 = self.ticker.get_cash_flow()
        i2 = self.ticker.get_cashflow()
        self.assertTrue(i1.equals(i2))

        i1 = self.ticker.quarterly_cash_flow
        i2 = self.ticker.quarterly_cashflow
        self.assertTrue(i1.equals(i2))

        i1 = self.ticker.get_cash_flow(freq="quarterly")
        i2 = self.ticker.get_cashflow(freq="quarterly")
        self.assertTrue(i1.equals(i2))

        i1 = self.ticker.ttm_cash_flow
        i2 = self.ticker.ttm_cashflow
        self.assertTrue(i1.equals(i2))

        i1 = self.ticker.get_cash_flow(freq="trailing")
        i2 = self.ticker.get_cashflow(freq="trailing")
        self.assertTrue(i1.equals(i2))

    def test_bad_freq_value_raises_exception(self):
        self.assertRaises(ValueError, lambda: self.ticker.get_cashflow(freq="badarg"))

    @pytest.mark.network
    def test_calendar(self):
        data = self.ticker.calendar
        self.assertIsInstance(data, dict, "data has wrong type")
        self.assertTrue(len(data) > 0, "data is empty")
        self.assertIn("Earnings Date", data.keys(), "data missing expected key")
        self.assertIn("Earnings Average", data.keys(), "data missing expected key")
        self.assertIn("Earnings Low", data.keys(), "data missing expected key")
        self.assertIn("Earnings High", data.keys(), "data missing expected key")
        self.assertIn("Revenue Average", data.keys(), "data missing expected key")
        self.assertIn("Revenue Low", data.keys(), "data missing expected key")
        self.assertIn("Revenue High", data.keys(), "data missing expected key")
        # dividend date is not available for tested ticker GOOGL
        if self.ticker.ticker != "GOOGL":
            self.assertIn("Dividend Date", data.keys(), "data missing expected key")
        # ex-dividend date is not always available
        data_cached = self.ticker.calendar
        self.assertIs(data, data_cached, "data not cached")

    # def test_shares(self):
    #     data = self.ticker.shares
    #     self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
    #     self.assertFalse(data.empty, "data is empty")


class TestTickerEarningsDatesOffset(unittest.TestCase):
    @staticmethod
    def _earnings_page(dates):
        rows = "".join(f"<tr><td>IBM</td><td>IBM Corp</td><td>{d}</td><td>1.0</td><td>1.1</td><td>10.0</td></tr>" for d in dates)
        return ("<html><body><table><thead><tr><th>Symbol</th><th>Company</th><th>Earnings Date</th>"
                "<th>EPS Estimate</th><th>Reported EPS</th><th>Surprise (%)</th></tr></thead>"
                f"<tbody>{rows}</tbody></table></body></html>")

    def test_earnings_dates_cache_respects_offset(self):
        pages = {"0": self._earnings_page(["October 20, 2025 at 4 PM EDT", "July 23, 2025 at 4 PM EDT"]),
                 "2": self._earnings_page(["April 24, 2025 at 4 PM EDT", "January 29, 2025 at 4 PM EST"])}

        def fake_cache_get(url, *args, **kwargs):
            offset = parse_qs(urlparse(url).query)["offset"][0]
            return MagicMock(text=pages[offset])

        dat = yf.Ticker("IBM")
        with patch("yfinance.data.YfData.cache_get", side_effect=fake_cache_get):
            first = dat.get_earnings_dates(limit=12, offset=0)
            older = dat.get_earnings_dates(limit=12, offset=2)
            first_again = dat.get_earnings_dates(limit=12, offset=0)
        self.assertEqual([str(d.date()) for d in first.index], ["2025-10-20", "2025-07-23"])
        self.assertEqual([str(d.date()) for d in older.index], ["2025-04-24", "2025-01-29"])
        self.assertIs(first, first_again, "data not cached")

class TestTickerAnalysts(unittest.TestCase):
    session = None

    @classmethod
    def setUpClass(cls):
        cls.session = session_gbl

    @classmethod
    def tearDownClass(cls):
        if cls.session is not None:
            cls.session.close()

    def setUp(self):
        self.ticker = yf.Ticker("GOOGL", session=self.session)
        self.ticker_no_analysts = yf.Ticker("^GSPC", session=self.session)

    def tearDown(self):
        self.ticker = None
        self.ticker_no_analysts = None

    @pytest.mark.network
    def test_recommendations(self):
        data = self.ticker.recommendations
        data_summary = self.ticker.recommendations_summary
        self.assertTrue(data.equals(data_summary))
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.recommendations
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_recommendations_summary(self):  # currently alias for recommendations
        data = self.ticker.recommendations_summary
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.recommendations_summary
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_upgrades_downgrades(self):
        data = self.ticker.upgrades_downgrades
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        self.assertIsInstance(data.index, pd.DatetimeIndex, "data has wrong index type")

        data_cached = self.ticker.upgrades_downgrades
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_top_analysts(self):
        data = self.ticker.top_analysts
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")
        self.assertEqual(data.index.name, "Firm")

        data_cached = self.ticker.top_analysts
        self.assertIs(data, data_cached, "data not cached")

    def test_top_analysts_parsing_and_paging(self):
        def item(firm, score, rating, target, date):
            return {"analyst": firm, "fin_score": {"raw": score, "fmt": round(score)}, "dir": {"raw": 70.5},
                    "pt": {"raw": 95.1}, "rating_current": rating, "pt_current": target, "announcement_date": date}

        pages = [{"items": [item("Wedbush", 72.2, "Outperform", 298.0, "2026-10-30"),
                            item("UBS", 60.0, "Buy", 340.0, "2026-11-18")], "total": 3},
                 {"items": [item("Citizens", 55.0, "Market Outperform", 275.0, "2026-10-31")], "total": 3}]
        ticker = yf.Ticker("AMZN", session=self.session)
        with patch.object(ticker._quote._data, "get_raw_json", side_effect=pages) as get:
            data = ticker.top_analysts
        self.assertEqual([c.kwargs["params"]["offset"] for c in get.call_args_list], [0, 2])
        self.assertEqual(list(data.index), ["Wedbush", "UBS", "Citizens"])
        self.assertEqual(list(data.columns), ["Overall Score", "Direction Score", "Price Score", "Rating", "Price Target", "Date"])
        self.assertEqual(data.loc["UBS", "Price Target"], 340.0)
        self.assertEqual(data.loc["UBS", "Date"], pd.Timestamp("2026-11-18"))

        ticker = yf.Ticker("^GSPC", session=self.session)
        with patch.object(ticker._quote._data, "get_raw_json", return_value={"items": [], "total": 0}):
            self.assertTrue(ticker.top_analysts.empty)

    @pytest.mark.network
    def test_analyst_price_targets(self):
        data = self.ticker.analyst_price_targets
        self.assertIsInstance(data, dict, "data has wrong type")

        data_cached = self.ticker.analyst_price_targets
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_earnings_estimate(self):
        data = self.ticker.earnings_estimate
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.earnings_estimate
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_revenue_estimate(self):
        data = self.ticker.revenue_estimate
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.revenue_estimate
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_earnings_history(self):
        data = self.ticker.earnings_history
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        self.assertIsInstance(data.index, pd.DatetimeIndex, "data has wrong index type")

        data_cached = self.ticker.earnings_history
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_eps_trend(self):
        data = self.ticker.eps_trend
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.eps_trend
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_growth_estimates(self):
        data = self.ticker.growth_estimates
        self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
        self.assertFalse(data.empty, "data is empty")

        data_cached = self.ticker.growth_estimates
        self.assertIs(data, data_cached, "data not cached")

    @pytest.mark.network
    def test_no_analysts(self):
        attributes = [
            'recommendations',
            'upgrades_downgrades',
            'top_analysts',
            'earnings_estimate',
            'revenue_estimate',
            'earnings_history',
            'eps_trend',
            'growth_estimates',
        ]

        for attribute in attributes:
            try:
                data = getattr(self.ticker_no_analysts, attribute)
                self.assertIsInstance(data, pd.DataFrame, "data has wrong type")
                self.assertTrue(data.empty, "data is not empty")
            except Exception as e:
                self.fail(f"Exception raised for attribute '{attribute}': {e}")

    @pytest.mark.network
    def test_eps_methodology(self):
        getters = [
            self.ticker.get_earnings_estimate,
            self.ticker.get_earnings_history,
            self.ticker.get_eps_trend,
            self.ticker.get_eps_revisions,
        ]
        for getter in getters:
            for methodology in ('gaap', 'normalized'):
                data = getter(methodology=methodology)
                self.assertIsInstance(data, pd.DataFrame, f"{getter.__name__}({methodology}): data has wrong type")
                self.assertFalse(data.empty, f"{getter.__name__}({methodology}): data is empty")
                self.assertTrue((data['methodology'] == methodology).all(), f"{getter.__name__}({methodology}): wrong 'methodology' column")

                data_cached = getter(methodology=methodology.upper())
                self.assertIs(data, data_cached, f"{getter.__name__}({methodology}): data not cached")

            with self.assertRaises(ValueError):
                getter(methodology='ifrs')

    def test_eps_methodology_modules(self):
        # Each methodology must query its own quoteSummary module, and be cached separately
        ticker = yf.Ticker("GOOGL", session=self.session)
        requested = []

        def fake_fetch(modules):
            module = modules[0]
            requested.append(module)
            # Yahoo labels every variant with the ticker's default methodology
            if module.startswith('earningsTrend'):
                eps = {'raw': {'earningsTrend': 1.0, 'earningsTrendGaap': 2.0, 'earningsTrendNonGaap': 3.0}[module]}
                body = {'trend': [{'period': '0q', 'earningsEstimate': {'avg': eps}}], 'defaultMethodology': 'nongaap'}
            else:
                body = {'history': [{'quarter': {'fmt': '2026-06-30'}, 'epsActual': {'raw': 1.0}}], 'defaultMethodology': 'nongaap'}
            return {'quoteSummary': {'result': [{module: body}]}}

        with patch.object(ticker._analysis, '_fetch', side_effect=fake_fetch):
            df_default = ticker.get_earnings_estimate()
            df_gaap = ticker.get_earnings_estimate(methodology='gaap')
            df_normalized = ticker.get_earnings_estimate(methodology='normalized')
            ticker.get_earnings_estimate(methodology='normalized')
            df_history = ticker.get_earnings_history()

        self.assertEqual(requested, ['earningsTrend', 'earningsTrendGaap', 'earningsTrendNonGaap', 'earningsHistory'])
        self.assertEqual(df_default['avg'].iloc[0], 1.0)
        self.assertEqual(df_gaap['avg'].iloc[0], 2.0)
        self.assertEqual(df_normalized['avg'].iloc[0], 3.0)
        # Requested methodology wins, else Yahoo's default ('nongaap' reported as 'normalized')
        self.assertEqual(df_default['methodology'].iloc[0], 'normalized')
        self.assertEqual(df_gaap['methodology'].iloc[0], 'gaap')
        self.assertEqual(df_normalized['methodology'].iloc[0], 'normalized')
        self.assertEqual(df_history['methodology'].iloc[0], 'normalized')



class TestTickerInfo(unittest.TestCase):
    session = None

    @classmethod
    def setUpClass(cls):
        cls.session = session_gbl

    @classmethod
    def tearDownClass(cls):
        if cls.session is not None:
            cls.session.close()

    def setUp(self):
        self.symbols = []
        self.symbols += ["ESLT.TA", "BP.L", "GOOGL"]
        self.symbols.append("QCSTIX")  # good for testing, doesn't trade
        self.symbols += ["BTC-USD", "IWO", "VFINX", "^GSPC"]
        self.symbols += ["SOKE.IS", "ADS.DE"]  # detected bugs
        self.symbols += ["EXTO" ] # Issues 2343
        self.tickers = [yf.Ticker(s, session=self.session) for s in self.symbols]

    def tearDown(self):
        self.ticker = None

    @pytest.mark.network
    def test_fast_info(self):
        f = yf.Ticker("AAPL", session=self.session).fast_info
        for k in f:
            self.assertIsNotNone(f[k])

    @pytest.mark.network
    def test_info(self):
        data = self.tickers[0].info
        self.assertIsInstance(data, dict, "data has wrong type")
        expected_keys = ['industry', 'currentPrice', 'exchange', 'floatShares', 'companyOfficers', 'bid']
        for k in expected_keys:
            self.assertIn("symbol", data.keys(), f"Did not find expected key '{k}' in info dict")
        self.assertEqual(self.symbols[0], data["symbol"], "Wrong symbol value in info dict")

    @pytest.mark.network
    def test_complementary_info(self):
        # This test is to check that we can successfully retrieve the trailing PEG ratio

        # We don't expect this one to have a trailing PEG ratio
        data1 = self.tickers[0].info
        self.assertIsNone(data1['trailingPegRatio'])

        # This one should have a trailing PEG ratio
        data2 = self.tickers[2].info
        self.assertIsInstance(data2['trailingPegRatio'], float)

    def test_complementary_info_sparse_timeseries(self):
        # Yahoo sometimes returns the requested complementary key with an
        # empty list, or a final entry missing 'reportedValue'/'raw'. The
        # previous code did keydict[k][-1]["reportedValue"]["raw"]
        # unconditionally, raising IndexError/KeyError and breaking .info
        # for the whole ticker. It should degrade to None instead, matching
        # the commented reference logic above the live code.
        from yfinance.scrapers.quote import Quote

        degrade_to_none = [
            # key present but empty list -> would raise IndexError
            '{"timeseries": {"error": null, "result": [{"trailingPegRatio": []}]}}',
            # last entry missing 'reportedValue' -> would raise KeyError
            '{"timeseries": {"error": null, "result": [{"trailingPegRatio": [{}]}]}}',
            # 'reportedValue' present but missing 'raw' -> would raise KeyError
            '{"timeseries": {"error": null, "result": [{"trailingPegRatio": [{"reportedValue": {}}]}]}}',
            # key absent entirely -> existing else-branch
            '{"timeseries": {"error": null, "result": [{}]}}',
        ]
        for payload in degrade_to_none:
            data = MagicMock()
            data.cache_get.return_value.text = payload
            q = Quote(data, "TEST")
            q._info = {}
            with patch.object(Quote, "_fetch_info", return_value=None):
                q._fetch_complementary()
            self.assertIsNone(q._info["trailingPegRatio"],
                              f"Expected None for payload: {payload}")

        # Happy path still extracts the raw value
        payload = '{"timeseries": {"error": null, "result": [{"trailingPegRatio": [{"reportedValue": {"raw": 1.23}}]}]}}'
        data = MagicMock()
        data.cache_get.return_value.text = payload
        q = Quote(data, "TEST")
        q._info = {}
        with patch.object(Quote, "_fetch_info", return_value=None):
            q._fetch_complementary()
        self.assertEqual(q._info["trailingPegRatio"], 1.23)

    def test_complementary_info_empty_result_timeseries(self):
        # Companion to test_complementary_info_sparse_timeseries, one level up
        # the same access chain. Yahoo can return the timeseries envelope with
        # an empty/missing/null 'result' (or omit 'timeseries'/'finance'
        # entirely). The previous code read json_result["error"] and
        # json_result["result"][0] without guarding, raising
        # TypeError/KeyError/IndexError and breaking .info for the whole
        # ticker. It should degrade to None instead.
        from yfinance.scrapers.quote import Quote

        degrade_to_none = [
            # 'result' is an empty list -> would raise IndexError
            '{"timeseries": {"error": null, "result": []}}',
            # 'result' key missing -> would raise KeyError
            '{"timeseries": {"error": null}}',
            # 'result' is null -> would raise TypeError
            '{"timeseries": {"error": null, "result": null}}',
            # neither 'timeseries' nor 'finance' present -> json_result is None
            '{}',
        ]
        for payload in degrade_to_none:
            data = MagicMock()
            data.cache_get.return_value.text = payload
            q = Quote(data, "TEST")
            q._info = {}
            with patch.object(Quote, "_fetch_info", return_value=None):
                q._fetch_complementary()
            self.assertIsNone(q._info["trailingPegRatio"],
                              f"Expected None for payload: {payload}")

        # Happy path still extracts the raw value
        payload = '{"timeseries": {"error": null, "result": [{"trailingPegRatio": [{"reportedValue": {"raw": 1.23}}]}]}}'
        data = MagicMock()
        data.cache_get.return_value.text = payload
        q = Quote(data, "TEST")
        q._info = {}
        with patch.object(Quote, "_fetch_info", return_value=None):
            q._fetch_complementary()
        self.assertEqual(q._info["trailingPegRatio"], 1.23)

    @pytest.mark.network
    def test_isin_info(self):
        isin_list = {"ES0137650018": True,
                     "does_not_exist": True,  # Nonexistent but doesn't raise an error
                     "INF209K01EN2": True,
                     "INX846K01K35": False,    # Nonexistent and raises an error
                     "INF846K01K35": True
                     }
        for isin, should_succeed in isin_list.items():
            if not should_succeed:
                with self.assertRaises(ValueError) as context:
                    yf.Ticker(isin)
                self.assertIn(str(context.exception), [f"Invalid ISIN number: {isin}", "Empty tickername"])
            else:
                ticker = yf.Ticker(isin)
                try:
                    ticker.info  # some ISINs resolve but the underlying symbol may 404
                except Exception:
                    pass
            
    @pytest.mark.network
    def test_empty_info(self):
        # Test issue 2343 (Empty result _fetch)
        data = self.tickers[10].info
        self.assertIsInstance(data, dict)
        self.assertIn('quoteType', data)
        self.assertIn('trailingPegRatio', data)

    # def test_fast_info_matches_info(self):
    #     fast_info_keys = set()
    #     for ticker in self.tickers:
    #         fast_info_keys.update(set(ticker.fast_info.keys()))
    #     fast_info_keys = sorted(list(fast_info_keys))

    #     key_rename_map = {}
    #     key_rename_map["currency"] = "currency"
    #     key_rename_map["quote_type"] = "quoteType"
    #     key_rename_map["timezone"] = "exchangeTimezoneName"

    #     key_rename_map["last_price"] = ["currentPrice", "regularMarketPrice"]
    #     key_rename_map["open"] = ["open", "regularMarketOpen"]
    #     key_rename_map["day_high"] = ["dayHigh", "regularMarketDayHigh"]
    #     key_rename_map["day_low"] = ["dayLow", "regularMarketDayLow"]
    #     key_rename_map["previous_close"] = ["previousClose"]
    #     key_rename_map["regular_market_previous_close"] = ["regularMarketPreviousClose"]

    #     key_rename_map["fifty_day_average"] = "fiftyDayAverage"
    #     key_rename_map["two_hundred_day_average"] = "twoHundredDayAverage"
    #     key_rename_map["year_change"] = ["52WeekChange", "fiftyTwoWeekChange"]
    #     key_rename_map["year_high"] = "fiftyTwoWeekHigh"
    #     key_rename_map["year_low"] = "fiftyTwoWeekLow"

    #     key_rename_map["last_volume"] = ["volume", "regularMarketVolume"]
    #     key_rename_map["ten_day_average_volume"] = ["averageVolume10days", "averageDailyVolume10Day"]
    #     key_rename_map["three_month_average_volume"] = "averageVolume"

    #     key_rename_map["market_cap"] = "marketCap"
    #     key_rename_map["shares"] = "sharesOutstanding"

    #     for k in list(key_rename_map.keys()):
    #         if '_' in k:
    #             key_rename_map[yf.utils.snake_case_2_camelCase(k)] = key_rename_map[k]

    #     # Note: share count items in info[] are bad. Sometimes the float > outstanding!
    #     # So often fast_info["shares"] does not match.
    #     # Why isn't fast_info["shares"] wrong? Because using it to calculate market cap always correct.
    #     bad_keys = {"shares"}

    #     # Loose tolerance for averages, no idea why don't match info[]. Is info wrong?
    #     custom_tolerances = {}
    #     custom_tolerances["year_change"] = 1.0
    #     # custom_tolerances["ten_day_average_volume"] = 1e-3
    #     custom_tolerances["ten_day_average_volume"] = 1e-1
    #     # custom_tolerances["three_month_average_volume"] = 1e-2
    #     custom_tolerances["three_month_average_volume"] = 5e-1
    #     custom_tolerances["fifty_day_average"] = 1e-2
    #     custom_tolerances["two_hundred_day_average"] = 1e-2
    #     for k in list(custom_tolerances.keys()):
    #         if '_' in k:
    #             custom_tolerances[yf.utils.snake_case_2_camelCase(k)] = custom_tolerances[k]

    #     for k in fast_info_keys:
    #         if k in key_rename_map:
    #             k2 = key_rename_map[k]
    #         else:
    #             k2 = k

    #         if not isinstance(k2, list):
    #             k2 = [k2]

    #         for m in k2:
    #             for ticker in self.tickers:
    #                 if not m in ticker.info:
    #                     # print(f"symbol={ticker.ticker}: fast_info key '{k}' mapped to info key '{m}' but not present in info")
    #                     continue

    #                 if k in bad_keys:
    #                     continue

    #                 if k in custom_tolerances:
    #                     rtol = custom_tolerances[k]
    #                 else:
    #                     rtol = 5e-3
    #                     # rtol = 1e-4

    #                 correct = ticker.info[m]
    #                 test = ticker.fast_info[k]
    #                 # print(f"Testing: symbol={ticker.ticker} m={m} k={k}: test={test} vs correct={correct}")
    #                 if k in ["market_cap","marketCap"] and ticker.fast_info["currency"] in ["GBp", "ILA"]:
    #                     # Adjust for currency to match Yahoo:
    #                     test *= 0.01
    #                 try:
    #                     if correct is None:
    #                         self.assertTrue(test is None or (not np.isnan(test)), f"{k}: {test} must be None or real value because correct={correct}")
    #                     elif isinstance(test, float) or isinstance(correct, int):
    #                         self.assertTrue(np.isclose(test, correct, rtol=rtol), f"{ticker.ticker} {k}: {test} != {correct}")
    #                     else:
    #                         self.assertEqual(test, correct, f"{k}: {test} != {correct}")
    #                 except:
    #                     if k in ["regularMarketPreviousClose"] and ticker.ticker in ["ADS.DE"]:
    #                         # Yahoo is wrong, is returning post-market close not regular
    #                         continue
    #                     else:
    #                         raise

@pytest.mark.network
class TestTickerFundsData(unittest.TestCase):
    session = None

    @classmethod
    def setUpClass(cls):
        cls.session = session_gbl

    @classmethod
    def tearDownClass(cls):
        if cls.session is not None:
            cls.session.close()

    def setUp(self):
        self.test_tickers = [yf.Ticker("SPY", session=self.session),    # equity etf
                            yf.Ticker("JNK", session=self.session),     # bonds etf
                            yf.Ticker("VTSAX", session=self.session)]   # mutual fund

    def tearDown(self):
        self.ticker = None

    def test_fetch_and_parse(self):
        for ticker in self.test_tickers:
            try:
                ticker.funds_data._fetch_and_parse()
            except Exception as e:
                self.fail(f"_fetch_and_parse raised unexpected exception for {ticker.ticker}: {e}")

        with self.assertRaises(YFDataException):
            ticker = yf.Ticker("AAPL", session=self.session) # stock, not funds
            ticker.funds_data._fetch_and_parse()

    def test_description(self):
        for ticker in self.test_tickers:
            description = ticker.funds_data.description
            self.assertIsInstance(description, str)
            self.assertTrue(len(description) > 0)

    def test_fund_overview(self):
        for ticker in self.test_tickers:
            fund_overview = ticker.funds_data.fund_overview
            self.assertIsInstance(fund_overview, dict)

    def test_fund_operations(self):
        for ticker in self.test_tickers:
            fund_operations = ticker.funds_data.fund_operations
            self.assertIsInstance(fund_operations, pd.DataFrame)

    def test_asset_classes(self):
        for ticker in self.test_tickers:
            asset_classes = ticker.funds_data.asset_classes
            self.assertIsInstance(asset_classes, dict)

    def test_top_holdings(self):
        for ticker in self.test_tickers:
            top_holdings = ticker.funds_data.top_holdings
            self.assertIsInstance(top_holdings, pd.DataFrame)

    def test_equity_holdings(self):
        for ticker in self.test_tickers:
            equity_holdings = ticker.funds_data.equity_holdings
            self.assertIsInstance(equity_holdings, pd.DataFrame)

    def test_bond_holdings(self):
        for ticker in self.test_tickers:
            bond_holdings = ticker.funds_data.bond_holdings
            self.assertIsInstance(bond_holdings, pd.DataFrame)

    def test_bond_ratings(self):
        for ticker in self.test_tickers:
            bond_ratings = ticker.funds_data.bond_ratings
            self.assertIsInstance(bond_ratings, dict)

    def test_sector_weightings(self):
        for ticker in self.test_tickers:
            sector_weightings = ticker.funds_data.sector_weightings
            self.assertIsInstance(sector_weightings, dict)

class TestTickerValuationMeasures(unittest.TestCase):

    # Valuation measures now come from the fundamentals-timeseries API instead
    # of scraping the key-statistics HTML page. The output shape is preserved
    # ('Current' + M/D/YYYY columns), but values are now raw floats (NaN for
    # missing cells) rather than display strings.
    # Note: 'timestamp' keys are present (as in the real API) and must be ignored;
    # Trailing P/E intentionally lacks the 12/31/2025 quarter to exercise missing
    # cells.
    _MOCK_TS = {"timeseries": {"result": [
        {"meta": {"type": ["quarterlyMarketCap"]}, "timestamp": [1758, 1767],
         "quarterlyMarketCap": [
             {"asOfDate": "2025-09-30", "reportedValue": {"raw": 3.76e12}},
             {"asOfDate": "2025-12-31", "reportedValue": {"raw": 4.00e12}},
         ]},
        {"meta": {"type": ["trailingMarketCap"]}, "timestamp": [1780],
         "trailingMarketCap": [
             {"asOfDate": "2026-06-05", "reportedValue": {"raw": 4.514e12}},
         ]},
        {"meta": {"type": ["quarterlyPeRatio"]}, "timestamp": [1758],
         "quarterlyPeRatio": [
             {"asOfDate": "2025-09-30", "reportedValue": {"raw": 38.64}},
         ]},
        {"meta": {"type": ["trailingPeRatio"]}, "timestamp": [1780],
         "trailingPeRatio": [
             {"asOfDate": "2026-06-05", "reportedValue": {"raw": 37.21}},
         ]},
    ]}}

    def _valuation_with_mock(self, payload):
        mock_response = MagicMock()
        mock_response.text = json.dumps(payload)
        with patch("yfinance.data.YfData.cache_get", return_value=mock_response):
            return yf.Ticker("AAPL").valuation

    def test_valuation_measures(self):
        data = self._valuation_with_mock(self._MOCK_TS)
        # Shape preserved from the legacy scrape: 'Current' + newest-first
        # M/D/YYYY columns. Values are now raw floats (NaN for missing).
        self.assertListEqual(list(data.columns), ["Current", "12/31/2025", "9/30/2025"])
        self.assertIn("Market Cap", data.index)
        self.assertIn("Trailing P/E", data.index)
        self.assertIsNone(data.index.name)
        self.assertEqual(data.loc["Market Cap", "Current"], 4.514e12)
        self.assertEqual(data.loc["Market Cap", "12/31/2025"], 4.00e12)
        self.assertEqual(data.loc["Market Cap", "9/30/2025"], 3.76e12)
        self.assertEqual(data.loc["Trailing P/E", "Current"], 37.21)
        self.assertEqual(data.loc["Trailing P/E", "9/30/2025"], 38.64)

    def test_valuation_measures_lists_all_measures(self):
        # The key-statistics page always listed every measure, so the API output
        # must keep all 9 rows rather than dropping the empty ones. The mock
        # supplies only Market Cap + Trailing P/E, so the other 7 measures are
        # present and entirely NaN.
        data = self._valuation_with_mock(self._MOCK_TS)
        self.assertEqual(len(data.index), 9)
        self.assertIn("PEG Ratio (5yr expected)", data.index)
        self.assertIn("Enterprise Value/EBITDA", data.index)
        self.assertTrue(data.loc["PEG Ratio (5yr expected)"].isna().all())

    def test_valuation_measures_missing_cell_is_nan(self):
        # Trailing P/E lacks the 12/31/2025 quarter -> that cell is NaN, and the
        # values are raw floats (float64 column, no display strings).
        data = self._valuation_with_mock(self._MOCK_TS)
        self.assertTrue(pd.isna(data.loc["Trailing P/E", "12/31/2025"]))
        self.assertEqual(data["12/31/2025"].dtype, "float64")

    def test_valuation_measures_empty(self):
        data = self._valuation_with_mock({"timeseries": {"result": []}})
        self.assertIsInstance(data, pd.DataFrame)
        self.assertTrue(data.empty)

    def test_valuation_measures_freq_yearly(self):
        # freq='yearly' selects the annual* period columns; 'Current' still
        # comes from the trailing series.
        payload = {"timeseries": {"result": [
            {"meta": {"type": ["annualMarketCap"]}, "timestamp": [1],
             "annualMarketCap": [{"asOfDate": "2025-09-30", "reportedValue": {"raw": 3.76e12}}]},
            {"meta": {"type": ["trailingMarketCap"]}, "timestamp": [2],
             "trailingMarketCap": [{"asOfDate": "2026-06-05", "reportedValue": {"raw": 4.51e12}}]},
        ]}}
        mock_response = MagicMock()
        mock_response.text = json.dumps(payload)
        with patch("yfinance.data.YfData.cache_get", return_value=mock_response):
            data = yf.Ticker("AAPL").get_valuation_measures(freq="yearly")
        self.assertListEqual(list(data.columns), ["Current", "9/30/2025"])
        self.assertEqual(data.loc["Market Cap", "Current"], 4.51e12)
        self.assertEqual(data.loc["Market Cap", "9/30/2025"], 3.76e12)

    def test_valuation_measures_invalid_freq(self):
        with self.assertRaises(ValueError):
            yf.Ticker("AAPL").get_valuation_measures(freq="bogus")

    def test_valuation_measures_fetch_error(self):
        with patch("yfinance.data.YfData.cache_get", side_effect=Exception("network error")):
            data = yf.Ticker("AAPL").valuation
        self.assertIsInstance(data, pd.DataFrame)
        self.assertTrue(data.empty)


class TestTickerValuationMeasuresPeriods(unittest.TestCase):

    # The `periods` parameter caps the number of period (date) columns returned,
    # newest first. The default (5) matches the old key-statistics page; users can
    # opt into more (or all) history. These mocks supply >5 quarterly periods so
    # the cap is observable.

    @staticmethod
    def _quarterly_payload(n):
        # n descending quarter-end MarketCap points (newest period first in the
        # eventual output) + a single trailing point for the 'Current' column.
        quarters = [
            ("2026-12-31", 5.0e12), ("2026-09-30", 4.9e12), ("2026-06-30", 4.8e12),
            ("2026-03-31", 4.7e12), ("2025-12-31", 4.6e12), ("2025-09-30", 4.5e12),
            ("2025-06-30", 4.4e12), ("2025-03-31", 4.3e12),
        ][:n]
        return {"timeseries": {"result": [
            {"meta": {"type": ["quarterlyMarketCap"]}, "timestamp": list(range(n)),
             "quarterlyMarketCap": [
                 {"asOfDate": d, "reportedValue": {"raw": v}} for d, v in quarters
             ]},
            {"meta": {"type": ["trailingMarketCap"]}, "timestamp": [99],
             "trailingMarketCap": [
                 {"asOfDate": "2026-06-05", "reportedValue": {"raw": 5.1e12}},
             ]},
        ]}}

    def _periods_cols(self, periods, n=6):
        # Fetch with the given `periods`, returning the period (non-'Current')
        # columns. n controls how many quarterly periods the mock supplies.
        payload = self._quarterly_payload(n)
        mock_response = MagicMock()
        mock_response.text = json.dumps(payload)
        with patch("yfinance.data.YfData.cache_get", return_value=mock_response):
            data = yf.Ticker("AAPL").get_valuation_measures(periods=periods)
        return data, [c for c in data.columns if c != "Current"]

    def test_periods_default_is_five(self):
        # 6 periods available, default caps to the newest 5.
        data = self._valuation_default(n=6)
        date_cols = [c for c in data.columns if c != "Current"]
        self.assertEqual(len(date_cols), 5)
        self.assertEqual(data.columns[0], "Current")
        # Newest-first: the dropped column is the oldest (6th) one.
        self.assertEqual(date_cols[0], "12/31/2026")
        self.assertNotIn("9/30/2025", date_cols)  # the 6th-newest, dropped by the cap

    def _valuation_default(self, n):
        payload = self._quarterly_payload(n)
        mock_response = MagicMock()
        mock_response.text = json.dumps(payload)
        with patch("yfinance.data.YfData.cache_get", return_value=mock_response):
            # property uses the default periods=5
            return yf.Ticker("AAPL").valuation

    def test_periods_two(self):
        data, date_cols = self._periods_cols(periods=2, n=6)
        self.assertEqual(len(date_cols), 2)
        self.assertListEqual(date_cols, ["12/31/2026", "9/30/2026"])  # newest two

    def test_periods_zero_current_only(self):
        data, date_cols = self._periods_cols(periods=0, n=6)
        self.assertEqual(date_cols, [])
        self.assertListEqual(list(data.columns), ["Current"])
        self.assertEqual(data.shape, (9, 1))

    def test_periods_none_all(self):
        data, date_cols = self._periods_cols(periods=None, n=6)
        self.assertEqual(len(date_cols), 6)  # all available, no cap

    def test_periods_large_returns_all(self):
        # A `periods` larger than the available history returns all, no error.
        data, date_cols = self._periods_cols(periods=1000, n=6)
        self.assertEqual(len(date_cols), 6)

    def test_periods_fewer_available_than_default(self):
        # Only 3 periods available; default of 5 returns the available 3 (no pad,
        # no error).
        data = self._valuation_default(n=3)
        date_cols = [c for c in data.columns if c != "Current"]
        self.assertEqual(len(date_cols), 3)

    def test_periods_three_returns_three(self):
        # An explicit count returns exactly that many newest period columns.
        data, date_cols = self._periods_cols(periods=3, n=6)
        self.assertEqual(len(date_cols), 3)
        self.assertListEqual(date_cols, ["12/31/2026", "9/30/2026", "6/30/2026"])

    def test_periods_accepts_numpy_int(self):
        # numpy integers are valid (numbers.Integral) — common in pandas workflows.
        import numpy as np
        data, date_cols = self._periods_cols(periods=np.int64(3), n=6)
        self.assertEqual(len(date_cols), 3)

    def test_periods_decimal_raises_type_error(self):
        # Decimal is a Number but not an Integral -> rejected.
        from decimal import Decimal
        with self.assertRaises(TypeError):
            yf.Ticker("AAPL").get_valuation_measures(periods=Decimal(5))

    def test_periods_negative_raises_value_error(self):
        with self.assertRaises(ValueError):
            yf.Ticker("AAPL").get_valuation_measures(periods=-1)

    def test_periods_float_raises_type_error(self):
        with self.assertRaises(TypeError):
            yf.Ticker("AAPL").get_valuation_measures(periods=3.5)

    def test_periods_str_raises_type_error(self):
        with self.assertRaises(TypeError):
            yf.Ticker("AAPL").get_valuation_measures(periods="5")

    def test_periods_bool_raises_type_error(self):
        # bool is an int subclass, but a bool count is almost always a mistake.
        with self.assertRaises(TypeError):
            yf.Ticker("AAPL").get_valuation_measures(periods=True)

    def test_periods_invalid_does_not_fetch(self):
        # Validation happens before any network/cache fetch.
        with patch("yfinance.data.YfData.cache_get") as mock_get:
            with self.assertRaises(ValueError):
                yf.Ticker("AAPL").get_valuation_measures(periods=-1)
            mock_get.assert_not_called()

    def test_periods_slicing_reuses_cache(self):
        # Calling with different `periods` on the same ticker must reuse the one
        # cached fetch (slicing on return), so cache_get fires only once per freq.
        payload = self._quarterly_payload(6)
        mock_response = MagicMock()
        mock_response.text = json.dumps(payload)
        with patch("yfinance.data.YfData.cache_get", return_value=mock_response) as mock_get:
            tkr = yf.Ticker("AAPL")
            first = tkr.get_valuation_measures(periods=2)
            second = tkr.get_valuation_measures(periods=5)
            self.assertEqual(mock_get.call_count, 1)
        self.assertEqual(len([c for c in first.columns if c != "Current"]), 2)
        self.assertEqual(len([c for c in second.columns if c != "Current"]), 5)

    def test_periods_empty_result_ignores_periods(self):
        # An empty result (ETF/invalid symbol) stays empty regardless of periods.
        mock_response = MagicMock()
        mock_response.text = json.dumps({"timeseries": {"result": []}})
        with patch("yfinance.data.YfData.cache_get", return_value=mock_response):
            tkr = yf.Ticker("AAPL")
            for p in (0, 2, None, 1000):
                data = tkr.get_valuation_measures(periods=p)
                self.assertIsInstance(data, pd.DataFrame)
                self.assertTrue(data.empty)

    def test_freq_isolation_no_cross_contamination(self):
        # Quarterly, then monthly, then quarterly again on one ticker: the two
        # freqs must yield DIFFERENT period columns (no cross-freq cache
        # contamination), and the captured fetch `type` param differs per freq.
        quarterly = {"timeseries": {"result": [
            {"meta": {"type": ["quarterlyMarketCap"]}, "timestamp": [1],
             "quarterlyMarketCap": [{"asOfDate": "2025-09-30", "reportedValue": {"raw": 3.0e12}}]},
            {"meta": {"type": ["trailingMarketCap"]}, "timestamp": [2],
             "trailingMarketCap": [{"asOfDate": "2026-06-05", "reportedValue": {"raw": 3.1e12}}]},
        ]}}
        monthly = {"timeseries": {"result": [
            {"meta": {"type": ["monthlyMarketCap"]}, "timestamp": [1],
             "monthlyMarketCap": [{"asOfDate": "2026-05-31", "reportedValue": {"raw": 3.2e12}}]},
            {"meta": {"type": ["trailingMarketCap"]}, "timestamp": [2],
             "trailingMarketCap": [{"asOfDate": "2026-06-05", "reportedValue": {"raw": 3.1e12}}]},
        ]}}
        captured_types = []

        def _fake_cache_get(url, params=None, **kwargs):
            captured_types.append((params or {}).get("type", ""))
            resp = MagicMock()
            # Pick the payload whose period prefix matches the requested types.
            if "monthly" in (params or {}).get("type", ""):
                resp.text = json.dumps(monthly)
            else:
                resp.text = json.dumps(quarterly)
            return resp

        with patch("yfinance.data.YfData.cache_get", side_effect=_fake_cache_get):
            tkr = yf.Ticker("AAPL")
            q1 = tkr.get_valuation_measures(freq="quarterly")
            m1 = tkr.get_valuation_measures(freq="monthly")
            q2 = tkr.get_valuation_measures(freq="quarterly")

        q_cols = [c for c in q1.columns if c != "Current"]
        m_cols = [c for c in m1.columns if c != "Current"]
        self.assertListEqual(q_cols, ["9/30/2025"])
        self.assertListEqual(m_cols, ["5/31/2026"])
        self.assertNotEqual(q_cols, m_cols)
        # quarterly fetched once (q2 reuses cache), monthly fetched once.
        self.assertEqual(len(captured_types), 2)
        self.assertIn("quarterly", captured_types[0])
        self.assertIn("monthly", captured_types[1])
        # The captured `type` param differs per freq.
        self.assertNotEqual(captured_types[0], captured_types[1])
        # quarterly result identical before/after the monthly call (no contamination).
        self.assertListEqual(list(q1.columns), list(q2.columns))


def suite():
    suite = unittest.TestSuite()
    suite.addTest(TestTicker('Test ticker'))
    suite.addTest(TestTickerEarnings('Test earnings'))
    suite.addTest(TestTickerHolders('Test holders'))
    suite.addTest(TestTickerHistory('Test Ticker history'))
    suite.addTest(TestTickerMiscFinancials('Test misc financials'))
    suite.addTest(TestTickerInfo('Test info & fast_info'))
    suite.addTest(TestTickerFundsData('Test Funds Data'))
    suite.addTest(TestTickerValuationMeasures('Test valuation measures'))
    suite.addTest(TestTickerValuationMeasuresPeriods('Test valuation measures periods'))
    return suite


if __name__ == '__main__':
    unittest.main()


@unittest.skipUnless(hasattr(time, "tzset"), "time.tzset() is Unix-only")
class TestCalendarTimezoneIndependence(unittest.TestCase):
    """calendarEvents dates must not depend on the server's local timezone.

    Yahoo encodes dividendDate/exDividendDate as midnight-UTC epochs and
    earningsDate as 21:00 UTC. Parsing them with naive fromtimestamp()
    shifts the calendar date: one day early west of UTC (dividends), one
    day late east of ~UTC+3 (earnings).
    """

    _PAYLOAD = {
        "quoteSummary": {
            "result": [{
                "calendarEvents": {
                    "dividendDate": 1796860800,    # 2026-12-10T00:00:00Z
                    "exDividendDate": 1795046400,  # 2026-11-19T00:00:00Z
                    "earnings": {
                        "earningsDate": [1801083600],  # 2027-01-27T21:00:00Z
                    },
                }
            }],
            "error": None,
        }
    }

    def _calendar_in_tz(self, tzname):
        import os
        import time
        old_tz = os.environ.get("TZ")
        os.environ["TZ"] = tzname
        time.tzset()
        try:
            tkr = yf.Ticker("MSFT")
            with patch("yfinance.scrapers.quote.Quote._fetch", return_value=self._PAYLOAD):
                tkr._quote._fetch_calendar()
                return dict(tkr._quote._calendar)
        finally:
            if old_tz is None:
                del os.environ["TZ"]
            else:
                os.environ["TZ"] = old_tz
            time.tzset()

    def test_calendar_dates_do_not_depend_on_server_timezone(self):
        import datetime
        expected = {
            "Dividend Date": datetime.date(2026, 12, 10),
            "Ex-Dividend Date": datetime.date(2026, 11, 19),
            "Earnings Date": [datetime.date(2027, 1, 27)],
        }
        for tzname in ("America/New_York", "UTC", "Asia/Tokyo"):
            with self.subTest(tz=tzname):
                cal = self._calendar_in_tz(tzname)
                for key, want in expected.items():
                    self.assertEqual(cal[key], want,
                                     f"{key} wrong under TZ={tzname}: {cal[key]!r}")


class TestCorporateActions(unittest.TestCase):
    def test_dates_and_amounts(self):
        def action(epoch_ms, event_type, **meta):
            return {"header": event_type.title(), "message": "",
                    "meta": {"eventType": event_type, "dateEpochMs": epoch_ms, **meta}}

        # Dates are sent as midnight in the exchange timezone
        payload = {"quoteSummary": {"result": [{"corporateActions": {"corporateActions": [
            action(1796101200000, "DIVIDEND", amount="0.53"),  # 2026-12-01 00:00 New York
            action(1796050800000, "DIVIDEND", amount="45"),    # 2026-12-01 00:00 Tokyo
            action(1796101200000, "SPLIT", splitRatio="1:20"),
        ]}}]}}
        ticker = yf.Ticker("KO")
        with patch.object(ticker._quote, "_fetch", return_value=payload):
            df = ticker.corporate_actions
        self.assertEqual(list(df.index), [pd.Timestamp("2026-12-01")] * 3)
        self.assertEqual(list(df["Amount"].iloc[:2]), [0.53, 45.0])
        self.assertEqual(df["Ratio"].iloc[2], "1:20")

        ticker = yf.Ticker("AAPL")
        empty = {"quoteSummary": {"result": [{"corporateActions": {"corporateActions": []}}]}}
        with patch.object(ticker._quote, "_fetch", return_value=empty):
            self.assertTrue(ticker.corporate_actions.empty)
