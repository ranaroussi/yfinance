import json
import unittest
from unittest.mock import MagicMock, patch

from tests.context import yfinance as yf
from yfinance._http import new_session
from yfinance.data import YfData
import yfinance.tickers as tickers_mod


class TestTickersNews(unittest.TestCase):
    @staticmethod
    def _news_response(symbol):
        asset = {
            "__typename": "Story",
            "id": f"news-{symbol}",
            "title": f"Headline for {symbol}",
            "previewUrl": None,
            "isPremiumNews": False,
            "contentAttributes": {
                "description": None,
                "summary": f"Summary for {symbol}",
                "publishTime": "2026-10-25T20:05:00Z",
                "displayTime": "2026-10-25T20:05:00Z",
                "isHosted": True,
                "canonicalUrl": f"https://example.com/{symbol}",
                "clickthroughUrl": f"https://finance.yahoo.com/news/{symbol}.html",
                "provider": {"displayName": "Provider", "url": "https://example.com/"},
                "thumbnail": None,
            },
            "finance": {"stockTickers": [{"symbol": symbol}]},
        }
        payload = {
            "data": {
                "lightyearList": {
                    "main": {
                        "edges": [{"node": {"asset": asset}}],
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                    }
                }
            }
        }
        return MagicMock(text=json.dumps(payload), json=lambda: payload)

    @classmethod
    def _fake_post(cls, url, body=None, **kwargs):
        symbol = body["variables"]["listInput"]["queryVariables"]["tickerSymbol"][0]
        return cls._news_response(symbol)

    def test_news_reuses_self_tickers_without_creating_new_ticker(self):
        tickers = yf.Tickers("msft aapl")

        with patch.object(
            tickers_mod,
            "Ticker",
            side_effect=AssertionError("Tickers.news() must reuse self.tickers"),
        ), patch("yfinance.data.YfData.post", side_effect=self._fake_post):
            result = tickers.news()

        self.assertEqual(list(result.keys()), ["MSFT", "AAPL"])
        self.assertEqual([item["id"] for item in result["MSFT"]], ["news-MSFT"])
        self.assertEqual([item["id"] for item in result["AAPL"]], ["news-AAPL"])

        # Returned lists should not alias internal cached lists.
        result["MSFT"].append({"id": "mutated"})
        self.assertEqual(
            [item["id"] for item in tickers.tickers["MSFT"].news],
            ["news-MSFT"],
        )

    def test_news_reuses_per_ticker_cache_across_calls(self):
        tickers = yf.Tickers(["aapl", "msft", "AAPL"])

        with patch("yfinance.data.YfData.post", side_effect=self._fake_post) as post:
            first = tickers.news()
            second = tickers.news()
            direct = tickers.tickers["AAPL"].news

        self.assertEqual(post.call_count, 2)
        self.assertEqual(list(first.keys()), ["AAPL", "MSFT"])
        self.assertEqual(first, second)
        self.assertEqual(first["AAPL"], direct)

    def test_news_preserves_custom_session_on_stored_tickers(self):
        yf_data = YfData()
        original_session = yf_data._session
        self.addCleanup(yf_data._set_session, original_session)

        custom_session = new_session()
        tickers = yf.Tickers("aapl msft", session=custom_session)

        seen_instances = []

        def fake_get_news(tkr_self, count=10, tab="news"):
            seen_instances.append(tkr_self)
            return [{"id": f"item-{tkr_self.ticker}"}]

        with patch.object(
            tickers_mod,
            "Ticker",
            side_effect=AssertionError("Tickers.news() must reuse self.tickers"),
        ), patch.object(yf.Ticker, "get_news", autospec=True, side_effect=fake_get_news):
            result = tickers.news()

        self.assertEqual(seen_instances, [tickers.tickers["AAPL"], tickers.tickers["MSFT"]])
        self.assertTrue(all(inst.session is custom_session for inst in seen_instances))
        self.assertEqual(
            result,
            {"AAPL": [{"id": "item-AAPL"}], "MSFT": [{"id": "item-MSFT"}]},
        )


if __name__ == "__main__":
    unittest.main()
