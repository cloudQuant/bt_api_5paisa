from __future__ import annotations

from bt_api_base.containers.exchanges.exchange_data import ExchangeData

from bt_api_5paisa.auth import LIVE_BASE_URL, PAPER_BASE_URL

PAPER_WSS_URL = "wss://openfeed.5paisa.com/Feeds/api/chat?Value1="
LIVE_WSS_URL = "wss://openfeed.5paisa.com/Feeds/api/chat?Value1="
MARKET_DEPTH_WSS_URL = "wss://gateway.5paisa.com/ws"
HISTORICAL_DATA_URL = "https://openapi.5paisa.com/V2/historical/"
SCRIP_MASTER_URL = "https://Openapi.5paisa.com/VendorsAPI/Service1.svc/ScripMaster/segment/All"

__all__ = ["FivePaisaExchangeData", "FivePaisaExchangeDataStock"]


class FivePaisaExchangeData(ExchangeData):
    def __init__(self, asset_type: str = "STK", paper: bool = True) -> None:
        super().__init__()
        self.exchange_name = "5PAISA"
        self.asset_type = asset_type
        self.rest_url = PAPER_BASE_URL if paper else LIVE_BASE_URL
        self.wss_url = PAPER_WSS_URL if paper else LIVE_WSS_URL
        self.acct_wss_url = self.wss_url
        self.market_depth_wss_url = MARKET_DEPTH_WSS_URL
        self.history_url = HISTORICAL_DATA_URL
        self.scrip_master_url = SCRIP_MASTER_URL
        self.rest_paths = {
            "get_account": "V4/Margin",
            "get_balances": "V4/Margin",
            "get_positions": "V2/NetPositionNetWise",
            "get_orders": "V3/OrderBook",
            "get_quote": "MarketFeed",
            "get_history": "historical",
            "place_order": "V1/PlaceOrderRequest",
            "cancel_order": "V1/CancelOrderRequest",
        }
        self.kline_periods = {
            "1Min": "1m",
            "5Min": "5m",
            "15Min": "15m",
            "1D": "1d",
        }
        self.reverse_kline_periods = {value: key for key, value in self.kline_periods.items()}
        self.legal_currency = ["INR"]

    def get_rest_path(self, key: str) -> str:
        path = self.rest_paths.get(key)
        if not path:
            self.raise_path_error(self.exchange_name, key)
        return str(path)

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        path = self.get_rest_path(key).format(**params)
        return "POST", f"{self.rest_url}{path}"


class FivePaisaExchangeDataStock(FivePaisaExchangeData):
    def __init__(self) -> None:
        super().__init__(asset_type="STK", paper=True)
