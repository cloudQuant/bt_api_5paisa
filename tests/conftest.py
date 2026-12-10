"""Shared test helpers and scrubbed golden fixture loaders for `bt_api_5paisa`."""

from __future__ import annotations

import base64
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
from bt_api_base.contracts.write_safety import NativeOrderIdentity, WriteAdmissionGrant

from bt_api_5paisa.feeds.stock import FivePaisaRequestDataStock

GOLDEN_DIR = Path(__file__).resolve().parent / "golden"


def load_golden_text(filename: str) -> str:
    return (GOLDEN_DIR / filename).read_text(encoding="utf-8")


def load_golden(filename: str) -> Any:
    return json.loads(load_golden_text(filename))


def build_dummy_jwt(
    redirect_server: str = "C",
    exp: int = 4102444800,
    *,
    iat: int | None = None,
) -> str:
    header = base64.urlsafe_b64encode(b'{"alg":"HS256","typ":"JWT"}').decode("ascii").rstrip("=")
    claims: dict[str, Any] = {"RedirectServer": redirect_server, "exp": exp}
    if iat is not None:
        claims["iat"] = iat
    payload_bytes = json.dumps(claims).encode("utf-8")
    payload = base64.urlsafe_b64encode(payload_bytes).decode("ascii").rstrip("=")
    return f"{header}.{payload}.scrubbed_sig"


def make_write_grant(
    *,
    intent_id: str = "intent-5p-001",
    route: str = "5PAISA___STK",
    account_id: str = "59999999",
    client_order_id: str = "5PTAG001",
    session_generation: int = 1,
) -> WriteAdmissionGrant:
    native_id = NativeOrderIdentity(
        route=route,
        account_id=account_id,
        client_order_id=client_order_id,
        execution_ids_trading_day_scoped=False,
    )
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route=route,
        native_identity=native_id,
        session_generation=session_generation,
    )


def make_mock_5paisa_feed(
    handler: Callable[[httpx.Request], httpx.Response] | None = None,
    *,
    environment: str = "paper",
    redirect_server: str = "C",
) -> FivePaisaRequestDataStock:
    fixtures = load_golden("errors_and_ws.json")

    def default_handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if "/ScripMaster/" in path:
            return httpx.Response(200, text=load_golden_text("scrip_master.csv"))
        if path.endswith("/V1/MarketFeed"):
            return httpx.Response(200, json=load_golden("market_feed_v1.json"))
        if path.endswith("/V2/MarketDepth"):
            return httpx.Response(200, json=load_golden("market_depth_v2.json"))
        if "/V2/historical/" in path:
            return httpx.Response(200, json=load_golden("historical_candles_v2.json"))
        if path.endswith("/V4/Margin"):
            return httpx.Response(200, json=load_golden("margin_v4.json"))
        if path.endswith("/V3/Holding"):
            return httpx.Response(200, json=load_golden("holdings_v3.json"))
        if path.endswith("/V3/NetPositionNetWise"):
            return httpx.Response(200, json=load_golden("positions_v3.json"))
        if path.endswith("/V4/OrderBook"):
            return httpx.Response(200, json=load_golden("order_book_v4.json"))
        if path.endswith("/V3/OrderStatus"):
            return httpx.Response(200, json=load_golden("order_status_v3.json"))
        if path.endswith("/V1/TradeBook"):
            return httpx.Response(200, json=load_golden("trade_book_v1.json"))
        if path.endswith("/V1/PlaceOrderRequest"):
            return httpx.Response(200, json=load_golden("place_order_v1.json"))
        if path.endswith("/V1/ModifyOrderRequest"):
            return httpx.Response(200, json=fixtures["modify_order_success"])
        if path.endswith("/V1/CancelOrderRequest"):
            return httpx.Response(200, json=fixtures["cancel_order_success"])
        if path.endswith("/GetAccessToken"):
            return httpx.Response(200, json=load_golden("access_token.json"))
        return httpx.Response(404)

    transport = httpx.MockTransport(handler if handler is not None else default_handler)
    return FivePaisaRequestDataStock(
        environment=environment,
        app_key="DEMO_APP_KEY",
        access_token=build_dummy_jwt(redirect_server=redirect_server),
        client_code="59999999",
        request_token="DEMO_REQ_TOKEN",
        encryption_key="DEMO_ENC_KEY",
        user_id="DEMO_USER_ID",
        transport=transport,
    )
