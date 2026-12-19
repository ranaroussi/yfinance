from abc import ABC, abstractmethod

from yfinance import utils
from yfinance._http import HTTPError
from yfinance.config import YfConfig
from yfinance.const import _BASE_URL_, quote_summary_valid_modules
from yfinance.data import YfData
from yfinance.exceptions import YFException


class LazyScraper(ABC):
    """One response populates several fields. Retry fields that are still missing."""

    def _ensure_fetched(self, value):
        if value is None:
            self._fetch_and_parse()

    @abstractmethod
    def _fetch_and_parse(self):
        """Fetch the response and populate the scraper's fields."""


def raw_value(value, default=None):
    return value.get("raw", default) if isinstance(value, dict) else value


def get_quote_summary(data, symbol, modules, *, include_symbol=True, localized=False):
    """Request a comma-separated module list, leaving error handling to the scraper."""
    params = {"modules": modules, "corsDomain": "finance.yahoo.com", "formatted": "false"}
    if include_symbol:
        params["symbol"] = symbol
    if localized:
        params.update(lang=YfConfig.locale.lang, region=YfConfig.locale.region)
    return data.get_raw_json(f"{_BASE_URL_}/v10/finance/quoteSummary/{symbol}", params=params)


class QuoteSummary:
    """Quote and analysis fetch selected modules and tolerate hidden HTTP errors."""

    _localized = False

    def __init__(self, data: YfData, symbol: str):
        self._data = data
        self._symbol = symbol

    def _fetch(self, modules: list):
        if not isinstance(modules, list):
            raise YFException("Should provide a list of modules, see available modules using `valid_modules`")

        requested = ','.join(m for m in modules if m in quote_summary_valid_modules)
        if not requested:
            raise YFException("No valid modules provided, see available modules using `valid_modules`")
        try:
            return get_quote_summary(self._data, self._symbol, requested, localized=self._localized)
        except HTTPError as e:
            if not YfConfig.debug.hide_exceptions:
                raise
            utils.get_yf_logger().error(str(e) + e.response.text)
            return None
