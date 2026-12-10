"""`bt_api_5paisa` — 5paisa Xstream Indian Stock, Derivatives & Commodities L1 provider."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from bt_api_5paisa.containers import (
        FivePaisaAccountData,
        FivePaisaBalanceData,
        FivePaisaBarData,
        FivePaisaOrderBookData,
        FivePaisaOrderData,
        FivePaisaPositionData,
        FivePaisaSymbolData,
        FivePaisaTickerData,
        FivePaisaTradeData,
    )
    from bt_api_5paisa.direct_write_provider import (
        FivePaisaDirectWriteProvider,
        create_5paisa_direct_write_provider,
    )
    from bt_api_5paisa.endpoints import (
        FIVEPAISA_LIVE_OAUTH_LOGIN_URL,
        FIVEPAISA_LIVE_REST_BASE_URL,
        FIVEPAISA_LIVE_SCRIP_MASTER_URL,
        FIVEPAISA_PAPER_MOCK_REST_BASE_URL,
        FivePaisaEndpointProfile,
        FivePaisaEnvironment,
        parse_5paisa_environment,
        resolve_5paisa_endpoint_profile,
    )
    from bt_api_5paisa.errors import FivePaisaErrorTranslator
    from bt_api_5paisa.exchange_data import FivePaisaExchangeData, FivePaisaExchangeDataStock
    from bt_api_5paisa.feeds import FivePaisaRequestData, FivePaisaRequestDataStock
    from bt_api_5paisa.live_route_driver import (
        FivePaisaLiveRouteDriver,
        create_5paisa_live_route_driver,
        create_fivepaisa_live_route_driver,
    )
    from bt_api_5paisa.manifest import build_manifest
    from bt_api_5paisa.symbol_codec import FivePaisaSymbolCodec, parse_5paisa_symbol
    from bt_api_5paisa.websocket import FivePaisaMarketStream, FivePaisaOrderStream

__version__ = "1.0.0"

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "FIVEPAISA_LIVE_OAUTH_LOGIN_URL": (
        "bt_api_5paisa.endpoints",
        "FIVEPAISA_LIVE_OAUTH_LOGIN_URL",
    ),
    "FIVEPAISA_LIVE_REST_BASE_URL": (
        "bt_api_5paisa.endpoints",
        "FIVEPAISA_LIVE_REST_BASE_URL",
    ),
    "FIVEPAISA_LIVE_SCRIP_MASTER_URL": (
        "bt_api_5paisa.endpoints",
        "FIVEPAISA_LIVE_SCRIP_MASTER_URL",
    ),
    "FIVEPAISA_PAPER_MOCK_REST_BASE_URL": (
        "bt_api_5paisa.endpoints",
        "FIVEPAISA_PAPER_MOCK_REST_BASE_URL",
    ),
    "FivePaisaAccountData": ("bt_api_5paisa.containers", "FivePaisaAccountData"),
    "FivePaisaBalanceData": ("bt_api_5paisa.containers", "FivePaisaBalanceData"),
    "FivePaisaBarData": ("bt_api_5paisa.containers", "FivePaisaBarData"),
    "FivePaisaDirectWriteProvider": (
        "bt_api_5paisa.direct_write_provider",
        "FivePaisaDirectWriteProvider",
    ),
    "FivePaisaEndpointProfile": ("bt_api_5paisa.endpoints", "FivePaisaEndpointProfile"),
    "FivePaisaEnvironment": ("bt_api_5paisa.endpoints", "FivePaisaEnvironment"),
    "FivePaisaErrorTranslator": ("bt_api_5paisa.errors", "FivePaisaErrorTranslator"),
    "FivePaisaExchangeData": ("bt_api_5paisa.exchange_data", "FivePaisaExchangeData"),
    "FivePaisaExchangeDataStock": (
        "bt_api_5paisa.exchange_data",
        "FivePaisaExchangeDataStock",
    ),
    "FivePaisaLiveRouteDriver": (
        "bt_api_5paisa.live_route_driver",
        "FivePaisaLiveRouteDriver",
    ),
    "FivePaisaMarketStream": ("bt_api_5paisa.websocket", "FivePaisaMarketStream"),
    "FivePaisaOrderBookData": ("bt_api_5paisa.containers", "FivePaisaOrderBookData"),
    "FivePaisaOrderData": ("bt_api_5paisa.containers", "FivePaisaOrderData"),
    "FivePaisaOrderStream": ("bt_api_5paisa.websocket", "FivePaisaOrderStream"),
    "FivePaisaPositionData": ("bt_api_5paisa.containers", "FivePaisaPositionData"),
    "FivePaisaRequestData": ("bt_api_5paisa.feeds", "FivePaisaRequestData"),
    "FivePaisaRequestDataStock": ("bt_api_5paisa.feeds", "FivePaisaRequestDataStock"),
    "FivePaisaSymbolCodec": ("bt_api_5paisa.symbol_codec", "FivePaisaSymbolCodec"),
    "FivePaisaSymbolData": ("bt_api_5paisa.containers", "FivePaisaSymbolData"),
    "FivePaisaTickerData": ("bt_api_5paisa.containers", "FivePaisaTickerData"),
    "FivePaisaTradeData": ("bt_api_5paisa.containers", "FivePaisaTradeData"),
    "build_manifest": ("bt_api_5paisa.manifest", "build_manifest"),
    "create_5paisa_direct_write_provider": (
        "bt_api_5paisa.direct_write_provider",
        "create_5paisa_direct_write_provider",
    ),
    "create_5paisa_live_route_driver": (
        "bt_api_5paisa.live_route_driver",
        "create_5paisa_live_route_driver",
    ),
    "create_fivepaisa_live_route_driver": (
        "bt_api_5paisa.live_route_driver",
        "create_fivepaisa_live_route_driver",
    ),
    "parse_5paisa_environment": ("bt_api_5paisa.endpoints", "parse_5paisa_environment"),
    "parse_5paisa_symbol": ("bt_api_5paisa.symbol_codec", "parse_5paisa_symbol"),
    "resolve_5paisa_endpoint_profile": (
        "bt_api_5paisa.endpoints",
        "resolve_5paisa_endpoint_profile",
    ),
}

__all__ = [
    "FIVEPAISA_LIVE_OAUTH_LOGIN_URL",
    "FIVEPAISA_LIVE_REST_BASE_URL",
    "FIVEPAISA_LIVE_SCRIP_MASTER_URL",
    "FIVEPAISA_PAPER_MOCK_REST_BASE_URL",
    "FivePaisaAccountData",
    "FivePaisaBalanceData",
    "FivePaisaBarData",
    "FivePaisaDirectWriteProvider",
    "FivePaisaEndpointProfile",
    "FivePaisaEnvironment",
    "FivePaisaErrorTranslator",
    "FivePaisaExchangeData",
    "FivePaisaExchangeDataStock",
    "FivePaisaLiveRouteDriver",
    "FivePaisaMarketStream",
    "FivePaisaOrderBookData",
    "FivePaisaOrderData",
    "FivePaisaOrderStream",
    "FivePaisaPositionData",
    "FivePaisaRequestData",
    "FivePaisaRequestDataStock",
    "FivePaisaSymbolCodec",
    "FivePaisaSymbolData",
    "FivePaisaTickerData",
    "FivePaisaTradeData",
    "__version__",
    "build_manifest",
    "create_5paisa_direct_write_provider",
    "create_5paisa_live_route_driver",
    "create_fivepaisa_live_route_driver",
    "parse_5paisa_environment",
    "parse_5paisa_symbol",
    "resolve_5paisa_endpoint_profile",
]


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr_name = target
    mod = importlib.import_module(mod_name)
    value = getattr(mod, attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
