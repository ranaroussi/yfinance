import pytest

from yfinance.config import YfConfig


@pytest.fixture(autouse=True)
def network_retries(request, monkeypatch):
    if request.node.get_closest_marker("network"):
        monkeypatch.setattr(YfConfig.network, "retries", 2)
