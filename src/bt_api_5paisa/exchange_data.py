"""Official 5paisa Xstream `ExchangeData` metadata & verified REST endpoint catalog.

Fixes legacy defects in old `bt_api_5paisa/exchange_data.py`:
1. Legacy `PAPER_BASE_URL == LIVE_BASE_URL == "https://Openapi.5paisa.com/VendorsAPI/Service1.svc/"`
   routed `paper=True` to live 5paisa servers and could not address `/V2/historical/...`.
   Now `environment='live'` resolves root `https://openapi.5paisa.com` and `environment='paper'`
   resolves isolated `https://mock.5paisa.local`.
2. Covers all verified official 5paisa REST endpoints + public `ScripMaster`
   + streaming WebSocket (`wss://openfeed.5paisa.com/feeds/api/chat`).
"""

from __future__ import annotations

from typing import Any

from bt_api_base.containers.exchanges.exchange_data import ExchangeData
from bt_api_base.contracts.errors import ContractError

from bt_api_5paisa.endpoints import (
    FivePaisaEndpointProfile,
    FivePaisaEnvironment,
    parse_5paisa_environment,
    resolve_5paisa_endpoint_profile,
)

# Verified official 5paisa Xstream REST endpoint catalog: key -> (HTTP_METHOD, relative_path)
OFFICIAL_5PAISA_ENDPOINTS: dict[str, tuple[str, str]] = {
    # 1. Public Instrument Master (no auth required)
    "scrip_master": ("GET", "/VendorsAPI/Service1.svc/ScripMaster/segment/{segment}"),
    # 2. Authentication (TOTP Login & Access Token exchange)
    "totp_login": ("POST", "/VendorsAPI/Service1.svc/TOTPLogin"),
    "get_access_token": ("POST", "/VendorsAPI/Service1.svc/GetAccessToken"),
    # 3. Market Data (Quotes, Snapshot, Level-5 Depth, V2 Historical Candles)
    "market_feed": ("POST", "/VendorsAPI/Service1.svc/V1/MarketFeed"),
    "market_snapshot": ("POST", "/VendorsAPI/Service1.svc/MarketSnapshot"),
    "market_depth": ("POST", "/VendorsAPI/Service1.svc/V2/MarketDepth"),
    "historical_candles": (
        "GET",
        "/V2/historical/{exch}/{exch_type}/{scrip_code}/{interval}",
    ),
    # 4. Funds, Margins, Portfolio Holdings & Net-wise Positions
    "margin": ("POST", "/VendorsAPI/Service1.svc/V4/Margin"),
    "multi_order_margin": ("POST", "/VendorsAPI/Service1.svc/MultiOrderMargin"),
    "holdings": ("POST", "/VendorsAPI/Service1.svc/V3/Holding"),
    "positions": ("POST", "/VendorsAPI/Service1.svc/V3/NetPositionNetWise"),
    # 5. Order Management & Order/Trade Tracking
    "place_order": ("POST", "/VendorsAPI/Service1.svc/V1/PlaceOrderRequest"),
    "modify_order": ("POST", "/VendorsAPI/Service1.svc/V1/ModifyOrderRequest"),
    "cancel_order": ("POST", "/VendorsAPI/Service1.svc/V1/CancelOrderRequest"),
    "order_book": ("POST", "/VendorsAPI/Service1.svc/V4/OrderBook"),
    "order_status": ("POST", "/VendorsAPI/Service1.svc/V3/OrderStatus"),
    "trade_book": ("POST", "/VendorsAPI/Service1.svc/V1/TradeBook"),
    # Standard bt_api aliases mapped strictly to verified official 5paisa endpoints
    "get_account": ("POST", "/VendorsAPI/Service1.svc/V4/Margin"),
    "get_balance": ("POST", "/VendorsAPI/Service1.svc/V4/Margin"),
    "get_tick": ("POST", "/VendorsAPI/Service1.svc/V1/MarketFeed"),
    "get_depth": ("POST", "/VendorsAPI/Service1.svc/V2/MarketDepth"),
    "get_kline": (
        "GET",
        "/V2/historical/{exch}/{exch_type}/{scrip_code}/{interval}",
    ),
    "get_exchange_info": ("GET", "/VendorsAPI/Service1.svc/ScripMaster/segment/{segment}"),
    "make_order": ("POST", "/VendorsAPI/Service1.svc/V1/PlaceOrderRequest"),
    "amend_order": ("POST", "/VendorsAPI/Service1.svc/V1/ModifyOrderRequest"),
    "query_order": ("POST", "/VendorsAPI/Service1.svc/V3/OrderStatus"),
    "get_open_orders": ("POST", "/VendorsAPI/Service1.svc/V4/OrderBook"),
    "get_deals": ("POST", "/VendorsAPI/Service1.svc/V1/TradeBook"),
}

OFFICIAL_5PAISA_KLINE_PERIODS: dict[str, str] = {
    "1m": "1m",
    "3m": "3m",
    "5m": "5m",
    "10m": "10m",
    "15m": "15m",
    "30m": "30m",
    "1h": "60m",
    "60m": "60m",
    "1d": "1d",
}

__all__ = [
    "FivePaisaExchangeData",
    "FivePaisaExchangeDataStock",
    "OFFICIAL_5PAISA_ENDPOINTS",
    "OFFICIAL_5PAISA_KLINE_PERIODS",
]


class FivePaisaExchangeData(ExchangeData):
    """Official 5paisa Xstream exchange metadata with strict `paper` vs `live` separation."""

    def __init__(
        self,
        asset_type: str = "STK",
        *,
        paper: bool | None = None,
        environment: str | None = None,
        redirect_server: str | None = None,
        custom_rest_url: str | None = None,
        custom_ws_url: str | None = None,
        custom_scrip_master_url: str | None = None,
    ) -> None:
        super().__init__()
        self.exchange_name = "5PAISA"
        self.asset_type = str(asset_type or "STK").strip().upper()
        self.environment: FivePaisaEnvironment = parse_5paisa_environment(
            environment,
            paper=paper,
        )
        self.paper: bool = self.environment != "live"
        self.profile: FivePaisaEndpointProfile = resolve_5paisa_endpoint_profile(
            environment=self.environment,
            redirect_server=redirect_server,
            custom_rest_url=custom_rest_url,
            custom_ws_url=custom_ws_url,
            custom_scrip_master_url=custom_scrip_master_url,
        )
        self.rest_url = self.profile.rest_base_url
        self.oauth_login_url = self.profile.oauth_login_url
        self.wss_url = self.profile.market_ws_url
        self.acct_wss_url = self.profile.market_ws_url
        self.scrip_master_url = self.profile.scrip_master_url
        self.rest_methods: dict[str, str] = {
            k: method for k, (method, _path) in OFFICIAL_5PAISA_ENDPOINTS.items()
        }
        self.rest_paths: dict[str, str] = {
            k: path for k, (_method, path) in OFFICIAL_5PAISA_ENDPOINTS.items()
        }
        self.kline_periods: dict[str, str] = dict(OFFICIAL_5PAISA_KLINE_PERIODS)
        self.reverse_kline_periods: dict[str, str] = {v: k for k, v in self.kline_periods.items()}
        self.legal_currency = ["INR"]

    def get_rest_method(self, key: str) -> str:
        method = self.rest_methods.get(key)
        if not method:
            raise ContractError(f"[{self.exchange_name}] Unknown REST endpoint key {key!r}")
        return method

    @staticmethod
    def _sanitize_path_segment(name: str, value: Any) -> str:
        if value is None or isinstance(value, bool):
            raise ContractError(
                f"[5PAISA] REST path parameter {name!r} must be a non-empty string/int"
            )
        raw = str(value)
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw):
            raise ContractError(f"[5PAISA] Control characters are forbidden in path param {name!r}")
        clean = raw.strip()
        if (
            not clean
            or clean in {".", ".."}
            or ".." in clean
            or any(ch in clean for ch in ("/", "\\", "?", "#", "%"))
        ):
            raise ContractError(
                f"[5PAISA] Illegal path traversal/delimiter in path parameter {name}={value!r}"
            )
        return clean

    def get_rest_path(self, key: str, **params: Any) -> str:
        path = self.rest_paths.get(key)
        if not path:
            raise ContractError(f"[{self.exchange_name}] Unknown REST endpoint key {key!r}")
        if params:
            safe_params = {k: self._sanitize_path_segment(k, v) for k, v in params.items()}
            try:
                formatted = path.format(**safe_params)
            except KeyError as exc:
                raise ContractError(
                    f"[{self.exchange_name}] Missing REST path parameter {exc} for {key!r}"
                ) from exc
        else:
            formatted = path
        if "{" in formatted or "}" in formatted:
            raise ContractError(
                f"[{self.exchange_name}] Unresolved REST path placeholders in {formatted!r}"
            )
        return formatted

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        method = self.get_rest_method(key)
        path = self.get_rest_path(key, **params)
        return method, f"{self.rest_url}{path}"


class FivePaisaExchangeDataStock(FivePaisaExchangeData):
    """`5PAISA___STK` exchange metadata."""

    def __init__(
        self,
        *,
        paper: bool | None = None,
        environment: str | None = None,
        redirect_server: str | None = None,
        custom_rest_url: str | None = None,
        custom_ws_url: str | None = None,
        custom_scrip_master_url: str | None = None,
    ) -> None:
        super().__init__(
            asset_type="STK",
            paper=paper,
            environment=environment,
            redirect_server=redirect_server,
            custom_rest_url=custom_rest_url,
            custom_ws_url=custom_ws_url,
            custom_scrip_master_url=custom_scrip_master_url,
        )
