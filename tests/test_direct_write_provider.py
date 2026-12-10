"""Tests for `FivePaisaDirectWriteProvider`: `SUBMITTED`, `ExchOrderID` & `EXECUTION_UNKNOWN`."""

from __future__ import annotations

import json
from decimal import Decimal

import httpx
import pytest
from bt_api_base.contracts.errors import WriteAdmissionDeniedError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
)
from bt_api_base.contracts.write_safety import WriteStatus

from bt_api_5paisa.direct_write_provider import FivePaisaDirectWriteProvider
from bt_api_5paisa.symbol_codec import build_default_5paisa_specs
from tests.conftest import load_golden, make_mock_5paisa_feed, make_write_grant


def test_place_order_submitted_semantics_and_broker_to_exch_order_id_resolution() -> None:
    fixtures = load_golden("errors_and_ws.json")
    specs = build_default_5paisa_specs()
    write_paths: list[tuple[str, dict[str, object]]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        payload = json.loads(req.content.decode("utf-8"))
        if req.url.path.endswith("OrderRequest"):
            write_paths.append((req.url.path, payload["body"]))
        if req.url.path.endswith("/V1/PlaceOrderRequest"):
            return httpx.Response(200, json=load_golden("place_order_v1.json"))
        if req.url.path.endswith("/V3/OrderStatus"):
            return httpx.Response(200, json=load_golden("order_status_v3.json"))
        if req.url.path.endswith("/V1/ModifyOrderRequest"):
            return httpx.Response(200, json=fixtures["modify_order_success"])
        if req.url.path.endswith("/V1/CancelOrderRequest"):
            return httpx.Response(200, json=fixtures["cancel_order_success"])
        return httpx.Response(404)

    feed = make_mock_5paisa_feed(handler)
    writer = FivePaisaDirectWriteProvider(
        feed,
        route="5PAISA___STK",
        spec_resolver=specs.get,
    )
    try:
        # 1. Place order -> BrokerOrderID=88703555, ExchOrderID="0" -> SUBMITTED (NOT FILLED!)
        g1 = make_write_grant(intent_id="i-place", client_order_id="5PTAG001")
        req_place = OrderRequest(
            symbol="NSE:2885",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("10"),
            quantity_unit="shares",
            price=Decimal("2945.00"),
            client_order_id="5PTAG001",
        )
        out_place = writer.send_single_write(g1, "place_order", req_place)
        assert out_place.status == WriteStatus.SENT
        assert out_place.order is not None
        assert out_place.order.status == OrderLifecycleStatus.SUBMITTED
        assert out_place.order.filled_quantity == Decimal("0")
        assert out_place.order.order_id == "88703555"

        # Grant is single-use: re-using g1 MUST raise WriteAdmissionDeniedError
        with pytest.raises(WriteAdmissionDeniedError):
            writer.send_single_write(g1, "place_order", req_place)

        # 2. Amend with BrokerOrderID="88703555" -> resolves ExchOrderID via V3/OrderStatus
        g2 = make_write_grant(intent_id="i-amend", client_order_id="5PTAG001")
        req_amend = AmendOrderRequest(
            symbol="N:C:2885",
            order_id="88703555",
            new_price=Decimal("2946.05"),
            new_quantity=Decimal("12"),
            quantity_unit="shares",
        )
        out_amend = writer.send_single_write(g2, "amend_order", req_amend)
        assert out_amend.status == WriteStatus.SENT
        assert out_amend.order is not None
        assert out_amend.order.order_id == "1100000018094512"
        assert write_paths[-1][1]["ExchOrderID"] == "1100000018094512"
        assert write_paths[-1][1]["Qty"] == 12

        # 3. Cancel order by client_order_id -> uses cached ExchOrderID="1100000018094512"
        g3 = make_write_grant(intent_id="i-cancel", client_order_id="5PTAG001")
        req_cancel = CancelOrderRequest(
            symbol="N:C:2885",
            client_order_id="5PTAG001",
        )
        out_cancel = writer.send_single_write(g3, "cancel_order", req_cancel)
        assert out_cancel.status == WriteStatus.SENT
        assert out_cancel.order is not None
        assert out_cancel.order.status == OrderLifecycleStatus.CANCELED
        assert write_paths[-1][1] == {"ExchOrderID": "1100000018094512"}
    finally:
        feed.disconnect()


def test_single_attempt_execution_unknown_on_timeout_5xx_and_wcf_minus_one() -> None:
    fixtures = load_golden("errors_and_ws.json")
    specs = build_default_5paisa_specs()

    # Case 1: Post-wire ReadTimeout -> 1 wire attempt, EXECUTION_UNKNOWN (0 retries!)
    attempts = 0

    def timeout_handler(req: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        raise httpx.ReadTimeout("simulated 5paisa gateway timeout", request=req)

    feed_to = make_mock_5paisa_feed(timeout_handler)
    writer_to = FivePaisaDirectWriteProvider(feed_to, route="5PAISA___STK", spec_resolver=specs.get)
    try:
        req = OrderRequest(
            symbol="N:C:2885",
            side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            quantity=Decimal("5"),
            quantity_unit="shares",
        )
        out_to = writer_to.send_single_write(
            make_write_grant(intent_id="i-timeout"), "place_order", req
        )
        assert attempts == 1
        assert out_to.status == WriteStatus.EXECUTION_UNKNOWN
        assert out_to.execution_unknown is True
    finally:
        feed_to.disconnect()

    # Case 2: WCF `head.status == "-1"` ("Server Unable...") -> EXECUTION_UNKNOWN
    wcf_calls = 0

    def wcf_amb_handler(_req: httpx.Request) -> httpx.Response:
        nonlocal wcf_calls
        wcf_calls += 1
        return httpx.Response(200, json=fixtures["server_unable_ambiguous"])

    feed_amb = make_mock_5paisa_feed(wcf_amb_handler)
    writer_amb = FivePaisaDirectWriteProvider(
        feed_amb, route="5PAISA___STK", spec_resolver=specs.get
    )
    try:
        req2 = OrderRequest(
            symbol="N:C:2885",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("5"),
            quantity_unit="shares",
            price=Decimal("2940.00"),
        )
        out_amb = writer_amb.send_single_write(
            make_write_grant(intent_id="i-wcf-amb"), "place_order", req2
        )
        assert wcf_calls == 1
        assert out_amb.status == WriteStatus.EXECUTION_UNKNOWN
        assert out_amb.execution_unknown is True
    finally:
        feed_amb.disconnect()

    # Case 3: RMS definite rejection (`RMSResponseCode: -15`, `Status: 1`) -> DEFINITE_REJECT
    feed_rej = make_mock_5paisa_feed(
        lambda _r: httpx.Response(200, json=fixtures["rms_exchange_closed"])
    )
    writer_rej = FivePaisaDirectWriteProvider(
        feed_rej, route="5PAISA___STK", spec_resolver=specs.get
    )
    try:
        req3 = OrderRequest(
            symbol="N:C:2885",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("5"),
            quantity_unit="shares",
            price=Decimal("2940.00"),
        )
        out_rej = writer_rej.send_single_write(
            make_write_grant(intent_id="i-rms-rej"), "place_order", req3
        )
        assert out_rej.status == WriteStatus.DEFINITE_REJECT
        assert out_rej.execution_unknown is False
        assert out_rej.error_code == "5P_RMS_-15"
    finally:
        feed_rej.disconnect()


def test_amend_rejects_negative_or_zero_limit_price_and_preserves_stop_loss() -> None:
    """BHS-03: negative/zero new_price must NEVER coerce into Price=0 market order, and
    partial STOP_LIMIT amends must preserve StopLossPrice and DisQty."""
    fixtures = load_golden("errors_and_ws.json")
    specs = build_default_5paisa_specs()
    modify_bodies: list[dict[str, object]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        payload = json.loads(req.content.decode("utf-8"))
        if req.url.path.endswith("/V1/PlaceOrderRequest"):
            return httpx.Response(200, json=load_golden("place_order_v1.json"))
        if req.url.path.endswith("/V3/OrderStatus"):
            return httpx.Response(200, json=load_golden("order_status_v3.json"))
        if req.url.path.endswith("/V1/ModifyOrderRequest"):
            modify_bodies.append(payload["body"])
            return httpx.Response(200, json=fixtures["modify_order_success"])
        return httpx.Response(404)

    feed = make_mock_5paisa_feed(handler)
    writer = FivePaisaDirectWriteProvider(feed, route="5PAISA___STK", spec_resolver=specs.get)
    try:
        out_sl = writer.send_single_write(
            make_write_grant(intent_id="i-sl-place", client_order_id="5PTAG001"),
            "place_order",
            OrderRequest(
                symbol="N:C:2885",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("2950.00"),
                stop_price=Decimal("2945.00"),
                client_order_id="5PTAG001",
                venue_extensions={"disclosed_quantity": 2},
            ),
        )
        assert out_sl.status == WriteStatus.SENT
        assert out_sl.order is not None
        assert out_sl.order.venue_extensions["stop_loss_price"] == "2945.00"
        assert out_sl.order.venue_extensions["disclosed_quantity"] == 2

        for bad_px in (Decimal("-2945.00"), Decimal("0")):
            bad_out = writer.send_single_write(
                make_write_grant(intent_id=f"i-bad-{bad_px}", client_order_id="5PTAG001"),
                "amend_order",
                AmendOrderRequest(
                    symbol="N:C:2885",
                    order_id="88703555",
                    new_price=bad_px,
                ),
            )
            assert bad_out.status == WriteStatus.DEFINITE_REJECT
            assert bad_out.error_code == "5P_INVALID_PRICE"
        assert len(modify_bodies) == 0

        ok_out = writer.send_single_write(
            make_write_grant(intent_id="i-sl-amend", client_order_id="5PTAG001"),
            "amend_order",
            AmendOrderRequest(
                symbol="N:C:2885",
                order_id="88703555",
                new_price=Decimal("2951.00"),
            ),
        )
        assert ok_out.status == WriteStatus.SENT
        assert len(modify_bodies) == 1
        assert modify_bodies[0]["Price"] == pytest.approx(2951.0)
        assert modify_bodies[0]["StopLossPrice"] == pytest.approx(2945.0)
        assert modify_bodies[0]["DisQty"] == 2
    finally:
        feed.disconnect()


def test_order_rate_limiter_isolated_from_50_rpm_and_wcf_xhtml_classified() -> None:
    """BHS-04: *OrderRequest must not consume the 50/min non-order bucket, and HTTP-200 WCF
    XHTML responses must map to 5P_WCF_REQUEST_ERROR with 1 attempt."""
    from bt_api_5paisa.feeds.request_base import build_default_5paisa_rate_limiter

    limiter = build_default_5paisa_rate_limiter()
    # Exhaust 50/min V1 non-order bucket completely with MarketFeed
    for _ in range(50):
        assert limiter.acquire("POST", "/VendorsAPI/Service1.svc/V1/MarketFeed") is True
    assert limiter.acquire("POST", "/VendorsAPI/Service1.svc/V1/MarketFeed") is False

    # Order placement/amend/cancel MUST still succeed under their dedicated 10/s & 600/min buckets!
    assert limiter.acquire("POST", "/VendorsAPI/Service1.svc/V1/PlaceOrderRequest") is True
    assert limiter.acquire("POST", "/VendorsAPI/Service1.svc/V1/ModifyOrderRequest") is True
    assert limiter.acquire("POST", "/VendorsAPI/Service1.svc/V1/CancelOrderRequest") is True

    specs = build_default_5paisa_specs()
    xhtml_calls = 0

    def xhtml_handler(_req: httpx.Request) -> httpx.Response:
        nonlocal xhtml_calls
        xhtml_calls += 1
        return httpx.Response(
            200,
            text="<html><body><div id='content'>Request Error</div></body></html>",
            headers={"Content-Type": "text/html"},
        )

    feed_xhtml = make_mock_5paisa_feed(xhtml_handler)
    writer_xhtml = FivePaisaDirectWriteProvider(
        feed_xhtml, route="5PAISA___STK", spec_resolver=specs.get
    )
    try:
        out_xhtml = writer_xhtml.send_single_write(
            make_write_grant(intent_id="i-xhtml"),
            "place_order",
            OrderRequest(
                symbol="N:C:2885",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("2950.00"),
            ),
        )
        assert xhtml_calls == 1
        assert out_xhtml.status == WriteStatus.EXECUTION_UNKNOWN
        assert out_xhtml.execution_unknown is True
        assert out_xhtml.error_code == "5P_WCF_REQUEST_ERROR"
    finally:
        feed_xhtml.disconnect()
