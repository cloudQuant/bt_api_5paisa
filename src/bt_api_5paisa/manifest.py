"""Single `VenuePluginManifest` entry point for `bt_api_5paisa` under `bt_api.providers`.

Grounded 1-to-1 in official 5paisa Xstream documentation & official `py5paisa` SDK:
- `https://xstream.5paisa.com/dev-docs`
- `https://github.com/OpenApi-5p/py5paisa`

Honest capability matrix (`5PAISA___STK`):
- Declared capabilities (backed by verified official 5paisa Xstream REST & WebSocket endpoints):
  - `market_stream`: `MarketFeedV3` & `MarketDepthService` WebSocket streaming (up to 3,000 scrips).
  - `kline_history`: `GET /V2/historical/{Exch}/{ExchType}/{ScripCode}/{Interval}` (`1m`..`1d`).
  - `account_snapshot`: `POST /VendorsAPI/Service1.svc/V4/Margin`
  - `positions_snapshot`: `POST /VendorsAPI/Service1.svc/V3/NetPositionNetWise`
    (+ `POST /VendorsAPI/Service1.svc/V3/Holding`)
  - `orders_snapshot`: `POST /VendorsAPI/Service1.svc/V4/OrderBook` &
    `POST /VendorsAPI/Service1.svc/V3/OrderStatus`
  - `place_order`: `POST /VendorsAPI/Service1.svc/V1/PlaceOrderRequest`
  - `cancel_order`: `POST /VendorsAPI/Service1.svc/V1/CancelOrderRequest`
  - `amend_order`: `POST /VendorsAPI/Service1.svc/V1/ModifyOrderRequest`
    (`amend_semantics="amend_atomic"`)
- Intentionally EXCLUDED / marked unavailable (no fake capabilities mixed in):
  - `cancel_all`: EXCLUDED (official 5paisa Xstream provides no bulk cancel endpoint).
  - Broker-hosted UAT/testnet: UNAVAILABLE (`dev-openapi.5paisa.com` is the production OAuth login
    portal, not a trading sandbox; local paper ledger in `_paper_mixin.py` is strictly isolated
    with `simulated=True` and never mixed into `live`).
  - `20-MarketDepth` & `Ideas`: Require paid `Ultra-Trader-Pack` add-on (`SUBSCRIPTION_KEY`).
  - `EDIS`: Requires interactive browser CDSL TPIN authorisation redirect.
  - `Options greeks`: Listed in sidebar without a published public REST schema.
"""

from __future__ import annotations

from bt_api_base.contracts.plugins import (
    MANIFEST_SCHEMA_VERSION,
    RouteDescriptor,
    VenuePluginManifest,
)
from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
    SymbolCodecPort,
)

__all__ = ["build_manifest"]


def build_manifest() -> VenuePluginManifest:
    """Return the L1 `VenuePluginManifest` for 5paisa Xstream (`5PAISA___STK`)."""
    stk_route = RouteDescriptor(
        route_key="5PAISA___STK",
        market_type="STK",
        feed_ref="bt_api_5paisa.feeds.stock:FivePaisaRequestDataStock",
        exchange_data_ref="bt_api_5paisa.exchange_data:FivePaisaExchangeDataStock",
        market_stream_ref="bt_api_5paisa.typed_ports:create_5paisa_market_stream_port",
        history_provider_ref=None,
        symbol_codec_ref="bt_api_5paisa.typed_ports:create_5paisa_symbol_codec",
        normalization_spec_ref="bt_api_5paisa.normalization:build_5paisa_normalization_spec",
        quantity_unit_validator_ref=("bt_api_5paisa.normalization:validate_5paisa_quantity_unit"),
        instrument_rules_mapper_ref=(
            "bt_api_5paisa.instrument_rules:project_5paisa_instrument_rules"
        ),
        direct_write_provider_ref=(
            "bt_api_5paisa.direct_write_provider:create_5paisa_direct_write_provider"
        ),
        route_driver_ref="bt_api_5paisa.live_route_driver:create_5paisa_live_route_driver",
        execution_ids_trading_day_scoped=False,
        amend_semantics="amend_atomic",
        capabilities=frozenset(
            {
                "market_stream",
                "kline_history",
                "account_snapshot",
                "positions_snapshot",
                "orders_snapshot",
                "place_order",
                "cancel_order",
                "amend_order",
            }
        ),
        typed_ports={
            SymbolCodecPort: "bt_api_5paisa.typed_ports:create_5paisa_symbol_codec",
            MarketStreamPort: "bt_api_5paisa.typed_ports:create_5paisa_market_stream_port",
            AccountSessionPort: ("bt_api_5paisa.typed_ports:create_5paisa_account_session_port"),
            MarketSessionProviderPort: (
                "bt_api_5paisa.typed_ports:create_5paisa_market_session_port"
            ),
            ExecutionIdentityAssurancePort: (
                "bt_api_5paisa.typed_ports:create_5paisa_identity_assurance_port"
            ),
            OrderPositionEvidencePort: (
                "bt_api_5paisa.typed_ports:create_5paisa_order_position_evidence_port"
            ),
        },
    )

    return VenuePluginManifest(
        venue="5PAISA",
        schema_version=MANIFEST_SCHEMA_VERSION,
        supported_base_range=">=1.0.0,<2.0.0",
        credential_slots=(
            "app_key",
            "access_token",
            "client_code",
            "request_token",
            "encryption_key",
            "user_id",
            "pin",
            "totp",
        ),
        error_translator_ref="bt_api_5paisa.errors:FivePaisaErrorTranslator",
        routes={
            "5PAISA___STK": stk_route,
        },
    )
