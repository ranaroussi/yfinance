import pandas as _pd
from typing import Dict, Optional

from .domain import Domain, _QUERY_URL_

class Industry(Domain):
    """
    Represents an industry within a sector.
    """

    _domain = "industry"

    def __init__(self, key, session=None, region: str = "US"):
        """
        Args:
            key (str): The key identifier for the industry.
            session (optional): The session to use for requests.
            region (str): Yahoo region (ISO 3166-1 alpha-2 country code, e.g.
                "US", "GB", "FR", "DE", "JP"). Scopes top performing/growth
                company listings. Defaults to "US".
        """
        super().__init__(key, session, region)
        self._query_url = f'{_QUERY_URL_}/industries/{self._key}'

        self._sector_key = None
        self._sector_name = None
        self._top_performing_companies = None
        self._top_growth_companies = None

    def __repr__(self):
        """
        Returns a string representation of the Industry instance.
        
        Returns:
            str: String representation of the Industry instance.
        """
        return f'yfinance.Industry object <{self._key}>'
    
    @property
    def sector_key(self) -> str:
        """
        Returns the sector key of the industry.
        
        Returns:
            str: The sector key.
        """
        self._ensure_fetched(self._sector_key)
        return self._sector_key
    
    @property
    def sector_name(self) -> str:
        """
        Returns the sector name of the industry.
        
        Returns:
            str: The sector name.
        """
        self._ensure_fetched(self._sector_name)
        return self._sector_name
    
    @property
    def top_performing_companies(self) -> Optional[_pd.DataFrame]:
        """
        Returns the top performing companies in the industry.
        
        Returns:
            Optional[pd.DataFrame]: DataFrame containing top performing companies.
        """
        self._ensure_fetched(self._top_performing_companies)
        return self._top_performing_companies
    
    @property
    def top_growth_companies(self) -> Optional[_pd.DataFrame]:
        """
        Returns the top growth companies in the industry.
        
        Returns:
            Optional[pd.DataFrame]: DataFrame containing top growth companies.
        """
        self._ensure_fetched(self._top_growth_companies)
        return self._top_growth_companies
    
    @staticmethod
    def _parse_ranked_companies(companies, metrics) -> Optional[_pd.DataFrame]:
        rows = [(c.get('symbol'), c.get('name'), c.get('ytdReturn', {}).get('raw'),
                 *(c.get(key, {}).get('raw') for key in metrics)) for c in companies]
        if not rows:
            return None
        columns = _pd.Index(['symbol', 'name', 'ytd return', *metrics.values()])
        return _pd.DataFrame(rows, columns=columns).set_index('symbol')

    def _parse_domain(self, data: Dict) -> None:
        self._sector_key = data.get('sectorKey')
        self._sector_name = data.get('sectorName')
        self._top_performing_companies = self._parse_ranked_companies(
            data.get('topPerformingCompanies'), {'lastPrice': 'last price', 'targetPrice': 'target price'})
        self._top_growth_companies = self._parse_ranked_companies(
            data.get('topGrowthCompanies'), {'growthEstimate': 'growth estimate'})
