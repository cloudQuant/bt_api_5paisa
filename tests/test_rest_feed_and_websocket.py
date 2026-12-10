"""Tests for real 5paisa REST WCF/V2 endpoints & `MarketStream`/`OrderStream` WebSocket."""

from __future__ import annotations

import copy
import json
from decimal import Decimal

import httpx
import pytest
from bt_api_base.contracts.errors import CapabilityNotSupportedError, ContractError
from bt_api_base.contracts.models import (
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderSnapshot,
    TickerSnapshot,
)

from bt_api_5paisa.normalization import parse_strict_bool, parse_strict_int, to_decimal
from bt_api_5paisa.websocket import (
    MAX_5PAISA_WS_FRAME_BYTES,
    FivePaisaMarketStream,
    FivePaisaOrderStream,
    build_5paisa_ws_connect_url,
)
from tests.conftest import load_golden, load_golden_text, make_mock_5paisa_feed


def test_rest_feed_wcf_and_v2_historical_endpoints() -> None:
    seen_paths: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen_paths.append(req.url.path)
        if "/ScripMaster/" in req.url.path:
            return httpx.Response(200, text=load_golden_text("scrip_master.csv"))
        assert req.headers.get("Authorization", "").startswith("Bearer ")
        if req.url.path.endswith("/V1/MarketFeed"):
            payload = json.loads(req.content.decode("utf-8"))
            assert payload["head"]["key"] == "DEMO_APP_KEY"
            assert payload["body"]["ClientCode"] == "59999999"
            return httpx.Response(200, json=load_golden("market_feed_v1.json"))
        if req.url.path.endswith("/V2/MarketDepth"):
            return httpx.Response(200, json=load_golden("market_depth_v2.json"))
        if "/V2/historical/" in req.url.path:
            assert req.method == "GET"
            assert "from=" in str(req.url) and "end=" in str(req.url)
            return httpx.Response(200, json=load_golden("historical_candles_v2.json"))
        if req.url.path.endswith("/V4/Margin"):
            return httpx.Response(200, json=load_golden("margin_v4.json"))
        if req.url.path.endswith("/V3/Holding"):
            return httpx.Response(200, json=load_golden("holdings_v3.json"))
        if req.url.path.endswith("/V3/NetPositionNetWise"):
            return httpx.Response(200, json=load_golden("positions_v3.json"))
        return httpx.Response(404)

    feed = make_mock_5paisa_feed(handler)
    try:
        scrips = feed.fetch_public_scrip_master()
        assert len(scrips) == 5

        tick_rd = feed.get_tick("NSE:2885")
        assert tick_rd.get_status() is True
        raw_tk = tick_rd.get_data()[0]
        # OCR-03: containers returned by RequestData normalize_func are pre-initialized & frozen
        assert getattr(raw_tk, "_frozen", False) is True
        with pytest.raises(AttributeError):
            raw_tk.last_price = 1.0  # type: ignore[misc]
        tk = raw_tk.init_data()
        assert tk.get_last_price() == pytest.approx(2952.45)

        depth_rd = feed.get_depth("N:C:2885")
        raw_ob = depth_rd.get_data()[0]
        assert getattr(raw_ob, "_frozen", False) is True
        ob = raw_ob.init_data()
        bids, asks = ob.extract_decimal_levels()
        assert bids[0] == (Decimal("2952.4"), Decimal("120"))
        assert asks[0] == (Decimal("2952.45"), Decimal("95"))

        kline_rd = feed.get_kline("N:C:2885", "15m", count=3)
        bars = kline_rd.get_data()
        assert len(bars) == 3
        assert all(getattr(b, "_frozen", False) is True for b in bars)

        bal_rd = feed.get_balance()
        raw_bal = bal_rd.get_data()[0]
        assert getattr(raw_bal, "_frozen", False) is True
        bal = raw_bal.init_data()
        assert bal.available_margin == pytest.approx(275499.5)

        with pytest.raises(CapabilityNotSupportedError):
            feed.cancel_all()

        # OCR-03: fail-closed make_order validation (no silent BUY fallback, bool/float traps)
        with pytest.raises(ContractError, match="Unsupported order_type"):
            feed.make_order("N:C:2885", 10, 2950.0, order_type="sll-limit")
        with pytest.raises(ContractError, match="Explicit side"):
            feed.make_order("N:C:2885", 10, 2950.0, order_type="limit")
        with pytest.raises(ContractError, match="Conflicting side"):
            feed.make_order("N:C:2885", 10, 2950.0, order_type="buy-limit", side="SELL")
        with pytest.raises(ContractError, match="exact integer"):
            feed.make_order("N:C:2885", "10.5", 2950.0, order_type="buy-limit")
        with pytest.raises(ContractError, match="integer"):
            feed.make_order("N:C:2885", True, 2950.0, order_type="buy-limit")
        with pytest.raises(ContractError, match="requires a positive price"):
            feed.make_order("N:C:2885", 10, None, order_type="buy-limit")
        with pytest.raises(ContractError, match="stop_loss_price"):
            feed.make_order("N:C:2885", 10, 2950.0, order_type="buy-stop-limit")

        # BHS-01: ScripMaster segment allowlist & historical date range validation
        with pytest.raises(ContractError):
            feed.fetch_public_scrip_master("unknown_segment")
        with pytest.raises(ContractError):
            feed.fetch_public_scrip_master("All?extra=1")
        with pytest.raises(ContractError):
            feed.get_historical_candles(
                "N:C:2885", "15m", from_date="2026-02-10", to_date="2026-02-01"
            )
        with pytest.raises(ContractError):
            feed.get_historical_candles("N:C:2885", "15m", from_date="2026-99-99")
    finally:
        feed.disconnect()


def test_normalization_decimal_bounds_and_strict_primitives() -> None:
    assert parse_strict_bool(True) is True
    assert parse_strict_bool("false") is False
    assert parse_strict_bool("0") is False
    with pytest.raises(ContractError):
        parse_strict_bool("maybe")
    with pytest.raises(ContractError):
        parse_strict_int(True)
    with pytest.raises(ContractError):
        parse_strict_int("12.34")
    with pytest.raises(ContractError, match="exponent|magnitude"):
        to_decimal("1e999999")
    with pytest.raises(ContractError, match="length"):
        to_decimal("9" * 65)


def test_websocket_market_and_order_streams_offline_framing() -> None:
    fixtures = load_golden("errors_and_ws.json")
    feed = make_mock_5paisa_feed(lambda _r: httpx.Response(200), redirect_server="A")
    try:
        ws_url = build_5paisa_ws_connect_url(feed.credential_binding)
        assert "aopenfeed" in ws_url
        assert "Value1=" in ws_url and ("%7C59999999" in ws_url or "|59999999" in ws_url)
        # BHS-09: build_5paisa_ws_connect_url must reject untrusted WS hosts and fragments
        with pytest.raises(ContractError):
            build_5paisa_ws_connect_url(
                feed.credential_binding, base_ws_url="wss://other-broker.example/ws"
            )
        with pytest.raises(ContractError):
            build_5paisa_ws_connect_url(
                feed.credential_binding,
                base_ws_url="wss://mock-ws.5paisa.local/feeds/api/chat#frag",
            )
    finally:
        feed.disconnect()

    sent_frames: list[str] = []
    m_stream = FivePaisaMarketStream(
        route="5PAISA___STK",
        client_code="59999999",
        session_generation=3,
        on_send=sent_frames.append,
    )
    m_stream.start()
    assert m_stream.is_healthy is True

    m_stream.subscribe(["N:C:2885", "depth:N:C:2885"])
    assert len(sent_frames) == 2
    sub_feed = json.loads(sent_frames[0])
    sub_depth = json.loads(sent_frames[1])
    assert sub_feed["Method"] == "MarketFeedV3"
    assert sub_feed["Operation"] == "Subscribe"
    assert sub_feed["MarketFeedData"] == [{"Exch": "N", "ExchType": "C", "ScripCode": 2885}]
    assert sub_depth["Method"] == "MarketDepthService"

    tk_evs = m_stream.handle_raw_frame(json.dumps(fixtures["ws_market_feed_v3"]))
    assert len(tk_evs) == 1
    assert tk_evs[0].coalesceable is True
    assert tk_evs[0].session_generation == 3
    assert isinstance(tk_evs[0].payload, TickerSnapshot)
    assert tk_evs[0].payload.last_price == Decimal("2952.45")
    assert tk_evs[0].payload.bid_price == Decimal("2952.4")
    assert tk_evs[0].payload.ask_price == Decimal("2952.45")

    ob_evs = m_stream.handle_raw_frame(json.dumps(fixtures["ws_market_depth"]))
    assert len(ob_evs) == 1
    assert isinstance(ob_evs[0].payload, OrderBookSnapshot)
    assert ob_evs[0].payload.bids[0][0] == Decimal("2952.4")
    assert ob_evs[0].payload.asks[0][0] == Decimal("2952.45")

    # BHS-09: oversized frames (> 1 MiB) are rejected before json.loads
    oversized = b"[" + (b" " * MAX_5PAISA_WS_FRAME_BYTES) + b"]"
    with pytest.raises(ContractError, match="safety limit"):
        m_stream.handle_raw_frame(oversized)

    page = m_stream.poll_events(after_sequence=0)
    assert len(page.events) == 2
    m_stream.stop()

    # Private OrderTradeConfirmations stream: non-coalesceable OrderSnapshot + full port parity
    ord_sent: list[str] = []
    o_stream = FivePaisaOrderStream(
        route="5PAISA___STK",
        account_id="59999999",
        client_code="59999999",
        session_generation=2,
        on_send=ord_sent.append,
    )
    o_stream.start()
    o_stream.subscribe(["orders"])
    assert json.loads(ord_sent[0]) == {
        "Method": "OrderTradeConfirmations",
        "Operation": "Subscribe",
        "ClientCode": "59999999",
    }
    ord_ev = o_stream.handle_raw_frame(json.dumps(fixtures["ws_order_trade"]))
    assert ord_ev is not None
    assert ord_ev.coalesceable is False
    assert ord_ev.session_generation == 2
    assert isinstance(ord_ev.payload, OrderSnapshot)
    assert ord_ev.payload.status == OrderLifecycleStatus.FILLED
    assert ord_ev.payload.filled_quantity == Decimal("10")

    # BHS-09: OrderStream unsubscribe, frame size guard, mark_reconciled, strict poll_events
    with pytest.raises(ContractError, match="safety limit"):
        o_stream.handle_raw_frame(oversized)
    with pytest.raises(ContractError):
        o_stream.poll_events(after_sequence=-1)
    with pytest.raises(ContractError):
        o_stream.poll_events(limit=0)
    with pytest.raises(ContractError):
        o_stream.poll_events(limit=True)  # type: ignore[arg-type]

    unsub = o_stream.unsubscribe(["orders"])
    assert unsub == ("orders",)
    assert json.loads(ord_sent[-1]) == {
        "Method": "OrderTradeConfirmations",
        "Operation": "Unsubscribe",
        "ClientCode": "59999999",
    }
    assert o_stream.recovery_required is False
    o_stream.mark_reconciled()
    o_stream.stop()


def test_ocr08_ws_canonical_reconnect_and_aba_bbo_dedup_keys() -> None:
    """OCR-08: Unsubscribing via canonical alias removes reconnect topic, exact adjacent
    duplicate frames are suppressed, and sub-second A->B->A / BBO changes get distinct keys."""
    fixtures = load_golden("errors_and_ws.json")
    m_stream = FivePaisaMarketStream(route="5PAISA___STK", client_code="59999999")
    m_stream.start()
    try:
        # Subscribe via alias "NSE:2885" and "depth:NSE:2885", unsubscribe "N:C:2885"
        m_stream.subscribe(["NSE:2885", "depth:NSE:2885"])
        assert m_stream.subscription_count == 2
        m_stream.unsubscribe(["N:C:2885"])
        assert m_stream.subscription_count == 1
        assert m_stream.active_topics == ("depth:N:C:2885",)
        recon_frames = [json.loads(f) for f in m_stream.reconnect_subscription_frames()]
        assert len(recon_frames) == 1
        assert recon_frames[0]["Method"] == "MarketDepthService"

        # Ticker A -> duplicate A (suppressed) -> pure BBO change A' -> B -> A (all distinct keys!)
        tk_a = copy.deepcopy(fixtures["ws_market_feed_v3"])
        ev_a1 = m_stream.handle_raw_frame(json.dumps(tk_a))
        assert len(ev_a1) == 1
        # Exact adjacent duplicate frame is suppressed
        assert m_stream.handle_raw_frame(json.dumps(tk_a)) == ()

        # Pure BBO update at same 1-second Time & LastRate
        tk_bbo = copy.deepcopy(tk_a)
        tk_bbo[0]["BidRate"] = 2952.35
        ev_bbo = m_stream.handle_raw_frame(json.dumps(tk_bbo))
        assert len(ev_bbo) == 1

        # Sub-second A -> B -> A oscillation back to original tk_a
        ev_a2 = m_stream.handle_raw_frame(json.dumps(tk_a))
        assert len(ev_a2) == 1
        assert len({ev_a1[0].dedup_key, ev_bbo[0].dedup_key, ev_a2[0].dedup_key}) == 3
    finally:
        m_stream.stop()

    # OrderStream suppresses adjacent duplicate frame & filters foreign ClientCode
    o_stream = FivePaisaOrderStream(
        route="5PAISA___STK", account_id="59999999", client_code="59999999"
    )
    o_stream.start()
    try:
        ord_frame = copy.deepcopy(fixtures["ws_order_trade"])
        ev1 = o_stream.handle_raw_frame(json.dumps(ord_frame))
        assert ev1 is not None
        assert o_stream.handle_raw_frame(json.dumps(ord_frame)) is None

        foreign_frame = copy.deepcopy(ord_frame)
        foreign_frame["ClientCode"] = "61111111"
        assert o_stream.handle_raw_frame(json.dumps(foreign_frame)) is None
    finally:
        o_stream.stop()
