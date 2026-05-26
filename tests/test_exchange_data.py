from bt_api_5paisa import FivePaisaExchangeDataStock
from bt_api_5paisa.exchange_data import FivePaisaExchangeData


def test_exchange_data_stock_exposes_expected_rest_url_and_exchange_name() -> None:
    data = FivePaisaExchangeDataStock()

    assert isinstance(data, FivePaisaExchangeData)
    assert data.exchange_name == "5PAISA"
    assert data.rest_url.startswith("https://")
    assert data.wss_url.startswith("wss://")
