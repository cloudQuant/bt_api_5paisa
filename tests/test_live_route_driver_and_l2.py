"""Tests for `FivePaisaLiveRouteDriver` (11+ methods), typed ports, local paper & L2 `BtApi`."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_5paisa.feeds.stock import FivePaisaRequestDataStock
from bt_api_5paisa.live_route_driver import FivePaisaLiveRouteDriver
from bt_api_5paisa.manifest import build_manifest
from bt_api_5paisa.typed_ports import (
    create_5paisa_account_session_port,
    create_5paisa_identity_assurance_port,
    create_5paisa_market_session_port,
    create_5paisa_order_position_evidence_port,
)
from tests.conftest import build_dummy_jwt, load_golden_text, make_mock_5paisa_feed


@dataclass
class _StubRouteConfig:
    account_id: str = "59999999"
    environment: str = "paper"
    write_enabled: bool = True
    options: dict[str, str] = field(default_factory=dict)


def _driver_grant(
    driver: FivePaisaLiveRouteDriver,
    *,
    intent_id: str,
    account_id: str = "59999999",
    client_order_id: str | None = None,
) -> WriteAdmissionGrant:
    native = driver.reserve_native_identity(account_id=account_id, client_order_id=client_order_id)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="5PAISA___STK",
        session_generation=driver.current_session_generation(),
        native_identity=native,
    )


def test_live_route_driver_remote_wire_11_plus_methods_and_typed_ports() -> None:
    manifest = build_manifest()
    desc = manifest.routes["5PAISA___STK"]
    with make_mock_5paisa_feed(environment="paper") as feed:
        with FivePaisaLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=_StubRouteConfig(environment="paper", write_enabled=True),
            feed=feed,
        ) as driver:
            assert driver.active_backend == "venue_mock"

            # 1. get_instrument_spec (`force_refresh=True` loads ScripMaster CSV)
            spec = driver.get_instrument_spec("N:D:43899", force_refresh=True)
            assert spec.tick_size == Decimal("0.05")
            assert spec.lot_size == Decimal("15")

            # 2. get_ticker (`POST /VendorsAPI/Service1.svc/V1/MarketFeed`)
            tk = driver.get_ticker("NSE:2885")
            assert tk.symbol == "N:C:2885"
            assert tk.last_price == Decimal("2952.45")

            # 3. get_orderbook (`POST /VendorsAPI/Service1.svc/V2/MarketDepth`)
            ob = driver.get_orderbook("N:C:2885", depth=5)
            assert len(ob.bids) == 5
            assert ob.bids[0][0] == Decimal("2952.4")
            assert ob.asks[0][0] == Decimal("2952.45")

            # 4. get_bars (`GET /V2/historical/...`)
            bars = driver.get_bars("N:C:2885", "15m", limit=3)
            assert len(bars) == 3
            assert bars[0].open == Decimal("2920.0")
            assert bars[-1].close == Decimal("2958.1")

            # 5. fetch_balances & 6. get_account_summary (`POST /VendorsAPI/Service1.svc/V4/Margin`)
            bals = driver.fetch_balances("59999999")
            assert len(bals) == 1
            assert bals[0].currency == "INR"
            assert bals[0].available == Decimal("275499.5")
            assert bals[0].locked == Decimal("34500.5")

            summary = driver.get_account_summary("59999999")
            assert summary.valuation_currency == "INR"
            assert summary.available_margin == Decimal("275499.5")

            # 7. fetch_positions (`V3/NetPositionNetWise`) & 8. fetch_holdings (`V3/Holding`)
            positions = driver.fetch_positions("59999999")
            assert len(positions) == 1
            assert positions[0].symbol == "N:C:2885"
            assert positions[0].quantity == Decimal("20")
            assert positions[0].unrealized_pnl == Decimal("249.0")

            holdings = driver.fetch_holdings("59999999")
            assert len(holdings) == 1
            assert holdings[0].symbol == "N:C:1660"
            assert holdings[0].quantity == Decimal("50")

            # 9. fetch_open_orders (`V4/OrderBook` filters active `Pending` orders)
            open_orders = driver.fetch_open_orders("59999999")
            assert len(open_orders) == 1
            assert open_orders[0].order_id == "1100000018094512"
            assert open_orders[0].status == OrderLifecycleStatus.OPEN

            # 10. fetch_fills (`V1/TradeBook` + monotonic cursor pagination)
            fills, cur = driver.fetch_fills("59999999")
            assert len(fills) == 1
            assert fills[0].fill_id == "50009871"
            assert fills[0].price == Decimal("442.25")
            fills_after, _ = driver.fetch_fills("59999999", cursor=cur)
            assert fills_after == ()

            # 11. get_order (`V3/OrderStatus` & `V4/OrderBook`)
            ord_detail = driver.get_order("59999999", "N:C:2885", client_order_id="5PTAG001")
            assert ord_detail is not None
            assert ord_detail.order_id == "1100000018094512"

            ord_by_eoid = driver.get_order("59999999", "N:C:1660", order_id="1100000018094599")
            assert ord_by_eoid is not None
            assert ord_by_eoid.status == OrderLifecycleStatus.FILLED

            # 12. subscribe_symbols_batch, export_hot_state, raw_target
            assert driver.subscribe_symbols_batch(["NSE:2885", "N:C:1660"]) == (
                "N:C:2885",
                "N:C:1660",
            )
            hot = driver.export_hot_state()
            assert hot["execution_backend"] == "venue_mock"
            assert driver.raw_target() is feed

            # Verify typed ports against mock feed before close
            acct_port = create_5paisa_account_session_port(feed)
            assert acct_port.verify_once() is True
            assert acct_port.is_ready() is True

            mkt_port = create_5paisa_market_session_port(feed)
            assert mkt_port.is_market_ready() is True

            id_port = create_5paisa_identity_assurance_port(
                feed, account_id="59999999", expected_client_code="59999999"
            )
            assert id_port.verify_account_identity("59999999", "paper") is True
            assert id_port.verify_account_identity("59999999", "uat") is False

            ev_port = create_5paisa_order_position_evidence_port(feed, account_id="59999999")
            assert ev_port.has_authoritative_cut("59999999") is True

        # OCR-07: closing driver does NOT disconnect a caller-injected borrowed feed!
        assert feed.is_connected() is True
    assert feed.is_closed is True


def test_production_write_guard_and_isolated_local_paper_resting_orders() -> None:
    manifest = build_manifest()
    desc = manifest.routes["5PAISA___STK"]

    # Live production writes without `allow_production_write='true'` MUST fail closed
    with pytest.raises(ContractError, match="allow_production_write"):
        FivePaisaLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=_StubRouteConfig(environment="live", write_enabled=True),
        )

    # Local paper ledger marks snapshots `simulated=True`; resting orders stay OPEN until crossed
    with FivePaisaLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubRouteConfig(
            environment="paper",
            write_enabled=True,
            options={"initial_equity_inr": "100000"},
        ),
    ) as paper_drv:
        assert paper_drv.active_backend == "local_paper"
        bal0 = paper_drv.fetch_balances("59999999")[0]
        assert bal0.venue_extensions["simulated"] is True
        assert bal0.available == Decimal("100000")

        paper_drv.seed_ticker(
            TickerSnapshot(
                route="5PAISA___STK",
                symbol="N:C:1660",
                last_price=Decimal("445.00"),
                bid_price=Decimal("444.95"),
                ask_price=Decimal("445.05"),
                observed_at_utc=datetime.now(UTC),
            )
        )

        # Resting BUY LIMIT at 440.00 (< 445.05 ask) MUST stay OPEN, NOT auto-filled!
        out1 = paper_drv.send_single_write(
            _driver_grant(paper_drv, intent_id="p-int-1", client_order_id="P-001"),
            "place_order",
            OrderRequest(
                symbol="N:C:1660",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("440.00"),
                client_order_id="P-001",
            ),
        )
        assert out1.status == WriteStatus.SENT
        assert out1.order is not None
        assert out1.order.status == OrderLifecycleStatus.OPEN
        assert out1.order.venue_extensions["simulated"] is True
        assert len(paper_drv.fetch_open_orders("59999999")) == 1

        # Amend to 442.00
        out2 = paper_drv.send_single_write(
            _driver_grant(paper_drv, intent_id="p-int-2"),
            "amend_order",
            AmendOrderRequest(
                symbol="N:C:1660",
                client_order_id="P-001",
                new_price=Decimal("442.00"),
            ),
        )
        assert out2.status == WriteStatus.SENT
        assert out2.order is not None
        assert out2.order.price == Decimal("442.00")

        # Seed crossing ticker (ask drops to 441.50 <= 442.00) -> fills resting order!
        paper_drv.seed_ticker(
            TickerSnapshot(
                route="5PAISA___STK",
                symbol="N:C:1660",
                last_price=Decimal("441.50"),
                bid_price=Decimal("441.45"),
                ask_price=Decimal("441.50"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        assert paper_drv.fetch_open_orders("59999999") == ()
        pos = paper_drv.fetch_positions("59999999")
        assert len(pos) == 1
        assert pos[0].quantity == Decimal("10")
        assert pos[0].avg_entry_price == Decimal("441.50")

        # Place & cancel another order
        paper_drv.send_single_write(
            _driver_grant(paper_drv, intent_id="p-int-3", client_order_id="P-002"),
            "place_order",
            OrderRequest(
                symbol="N:C:1660",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("420.00"),
                client_order_id="P-002",
            ),
        )
        out_c = paper_drv.send_single_write(
            _driver_grant(paper_drv, intent_id="p-int-4"),
            "cancel_order",
            CancelOrderRequest(
                symbol="N:C:1660",
                client_order_id="P-002",
            ),
        )
        assert out_c.status == WriteStatus.SENT
        assert out_c.order is not None
        assert out_c.order.status == OrderLifecycleStatus.CANCELED


def test_local_paper_amend_margin_invariants_lots_notional_and_market_guard() -> None:
    """BHS-06: Failed amend keeps margin lock; lots multiply by lot_size; MARKET checks margin."""
    manifest = build_manifest()
    desc = manifest.routes["5PAISA___STK"]

    with FivePaisaLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubRouteConfig(
            environment="paper",
            write_enabled=True,
            options={"initial_equity_inr": "10000"},
        ),
    ) as drv:
        # Load derivative instrument with lot_size=15 (`N:D:43899`) from golden ScripMaster CSV
        drv.load_scrip_master_specs(load_golden_text("scrip_master.csv"))
        drv.seed_ticker(
            TickerSnapshot(
                route="5PAISA___STK",
                symbol="N:D:43899",
                last_price=Decimal("205.00"),
                bid_price=Decimal("204.50"),
                ask_price=Decimal("205.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )

        # 1. Place 2 lots (= 30 shares) @ 200.00 INR -> locks 6000.00 INR, free = 4000.00 INR
        placed = drv.send_single_write(
            _driver_grant(drv, intent_id="bhs06-1", client_order_id="P-LOTS-1"),
            "place_order",
            OrderRequest(
                symbol="N:D:43899",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("2"),
                quantity_unit="lots",
                price=Decimal("200.00"),
                client_order_id="P-LOTS-1",
            ),
        )
        assert placed.status == WriteStatus.SENT
        bal1 = drv.fetch_balances("59999999")[0]
        assert bal1.available == Decimal("4000.00")
        assert bal1.locked == Decimal("6000.00")

        # 2. Zero-price amend & non-lot-multiple amend must be rejected without touching 6000 lock
        bad_px_amend = drv.send_single_write(
            _driver_grant(drv, intent_id="bhs06-0a"),
            "amend_order",
            AmendOrderRequest(
                symbol="N:D:43899",
                client_order_id="P-LOTS-1",
                new_price=Decimal("0"),
            ),
        )
        assert bad_px_amend.status == WriteStatus.DEFINITE_REJECT
        assert bad_px_amend.error_code == "5P_INVALID_ORDER_PARAM"

        bad_lot_amend = drv.send_single_write(
            _driver_grant(drv, intent_id="bhs06-0b"),
            "amend_order",
            AmendOrderRequest(
                symbol="N:D:43899",
                client_order_id="P-LOTS-1",
                new_quantity=Decimal("10"),
                quantity_unit="shares",
            ),
        )
        assert bad_lot_amend.status == WriteStatus.DEFINITE_REJECT
        assert bad_lot_amend.error_code == "5P_INVALID_ORDER_PARAM"

        # 3. Failed amend to 4 lots (= 60 shares) @ 200.00 MUST NOT release the 6000 lock!
        failed_amend = drv.send_single_write(
            _driver_grant(drv, intent_id="bhs06-2"),
            "amend_order",
            AmendOrderRequest(
                symbol="N:D:43899",
                client_order_id="P-LOTS-1",
                new_quantity=Decimal("4"),
                quantity_unit="lots",
                new_price=Decimal("200.00"),
            ),
        )
        assert failed_amend.status == WriteStatus.DEFINITE_REJECT
        assert failed_amend.error_code == "INSUFFICIENT_MARGIN"
        bal_after_fail = drv.fetch_balances("59999999")[0]
        assert bal_after_fail.available == Decimal("4000.00")
        assert bal_after_fail.locked == Decimal("6000.00")

        # 4. Amending price up to 206.00 (>= ask 205.00) fills at 205.00 for 30 shares (6150 INR)!
        filled_amend = drv.send_single_write(
            _driver_grant(drv, intent_id="bhs06-3"),
            "amend_order",
            AmendOrderRequest(
                symbol="N:D:43899",
                client_order_id="P-LOTS-1",
                new_price=Decimal("206.00"),
            ),
        )
        assert filled_amend.status == WriteStatus.SENT
        assert filled_amend.order is not None
        assert filled_amend.order.status == OrderLifecycleStatus.FILLED
        assert filled_amend.order.avg_fill_price == Decimal("205.00")
        bal_after_fill = drv.fetch_balances("59999999")[0]
        # 10000 - (205 * 30 = 6150) == 3850.00 INR (locked == 0)
        assert bal_after_fill.available == Decimal("3850.00")
        assert bal_after_fill.locked == Decimal("0")

        # 5. MARKET BUY exceeding remaining 3850 INR free balance is rejected (no negative balance)
        over_mkt = drv.send_single_write(
            _driver_grant(drv, intent_id="bhs06-4", client_order_id="P-MKT-OVER"),
            "place_order",
            OrderRequest(
                symbol="N:D:43899",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("2"),
                quantity_unit="lots",
                client_order_id="P-MKT-OVER",
            ),
        )
        assert over_mkt.status == WriteStatus.DEFINITE_REJECT
        assert over_mkt.error_code == "INSUFFICIENT_MARGIN"
        assert drv.fetch_balances("59999999")[0].available == Decimal("3850.00")

        # 6. Unseeded unknown symbol MARKET order fails closed instead of resting with price=None
        unseeded_mkt = drv.send_single_write(
            _driver_grant(drv, intent_id="bhs06-5", client_order_id="P-MKT-NONE"),
            "place_order",
            OrderRequest(
                symbol="N:C:999999",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("1"),
                quantity_unit="shares",
                client_order_id="P-MKT-NONE",
            ),
        )
        assert unseeded_mkt.status == WriteStatus.DEFINITE_REJECT
        assert unseeded_mkt.error_code == "5P_NO_MARKET_PRICE"


def test_numeric_fill_cursor_pagination_and_no_reliance_2885_fallback() -> None:
    """BHS-08: Numeric fill_id cursor pagination, sentinel ts, and no N:C:2885 fallback."""
    import json

    from bt_api_5paisa.websocket import FivePaisaOrderStream

    trade_payload = {
        "head": {"status": "0", "statusDescription": "Success"},
        "body": {
            "Status": 0,
            "Message": "Success",
            "TradeBookDetail": [
                {
                    "Exch": "N",
                    "ExchType": "C",
                    "ScripCode": 1660,
                    "ScripName": "ITC",
                    "BuySell": "B",
                    "Qty": 5,
                    "Rate": 442.25,
                    "ExchOrderID": "1100001",
                    "ExchangeTradeID": "10",
                    "ExchangeTradeTime": "/Date(1706956047000+0530)/",
                },
                {
                    "Exch": "N",
                    "ExchType": "C",
                    "ScripCode": 1660,
                    "ScripName": "ITC",
                    "BuySell": "B",
                    "Qty": 5,
                    "Rate": 442.00,
                    "ExchOrderID": "1100001",
                    "ExchangeTradeID": "9",
                    "ExchangeTradeTime": "/Date(1706956047000+0530)/",
                },
                {
                    "Exch": "N",
                    "ExchType": "C",
                    "ScripCode": 1660,
                    "ScripName": "ITC",
                    "BuySell": "B",
                    "Qty": 2,
                    "Rate": 441.50,
                    "ExchOrderID": "1100000",
                    "ExchangeTradeID": "7",
                    "ExchangeTradeTime": "/Date(-62135596800000)/",
                },
            ],
        },
    }
    order_book_payload = {
        "head": {"status": "0", "statusDescription": "Success"},
        "body": {
            "Status": 0,
            "Message": "Success",
            "OrderBookDetail": [
                {
                    "Exch": "N",
                    "ExchType": "C",
                    "ScripCode": 0,
                    "BuySell": "B",
                    "Qty": 10,
                    "Rate": 100.0,
                    "OrderStatus": "Pending",
                    "ExchOrderID": "9990001",
                },
                {
                    "Exch": "N",
                    "ExchType": "C",
                    "ScripCode": 1660,
                    "BuySell": "B",
                    "Qty": 10,
                    "Rate": 440.0,
                    "OrderStatus": "Pending",
                    "BrokerOrderId": 88709999,
                    "ExchOrderID": "11009999",
                    "RemoteOrderID": "5PTAG999",
                },
            ],
        },
    }

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/V1/TradeBook"):
            return httpx.Response(200, json=trade_payload)
        if req.url.path.endswith("/V4/OrderBook"):
            return httpx.Response(200, json=order_book_payload)
        if req.url.path.endswith("/V3/OrderStatus"):
            return httpx.Response(
                200,
                json={
                    "head": {"status": "0", "statusDescription": "Success"},
                    "body": {"Status": 0, "OrdStatusResLst": []},
                },
            )
        if req.url.path.endswith("/V1/PlaceOrderRequest"):
            return httpx.Response(
                200,
                json={
                    "head": {"status": "0", "statusDescription": "Success"},
                    "body": {
                        "BrokerOrderID": 88709999,
                        "ClientCode": "59999999",
                        "Exch": "N",
                        "ExchOrderID": "0",
                        "ExchType": "C",
                        "Message": "Success",
                        "RMSResponseCode": 0,
                        "ScripCode": 1660,
                        "Status": 0,
                        "RemoteOrderID": "5PTAG999",
                    },
                },
            )
        return httpx.Response(404)

    with FivePaisaRequestDataStock(
        environment="paper",
        app_key="DEMO_APP_KEY",
        access_token=build_dummy_jwt("C"),
        client_code="59999999",
        transport=httpx.MockTransport(handler),
    ) as feed:
        manifest = build_manifest()
        desc = manifest.routes["5PAISA___STK"]
        with FivePaisaLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=_StubRouteConfig(environment="paper", write_enabled=True),
            feed=feed,
        ) as drv:
            fills, cur = drv.fetch_fills("59999999")
            assert [f.fill_id for f in fills] == ["7", "9", "10"]
            assert cur == "1706956047000:10"
            # Next poll must return empty (neither sentinel ts fill "7" nor numeric "10" re-emits!)
            fills2, cur2 = drv.fetch_fills("59999999", cursor=cur)
            assert fills2 == ()
            assert cur2 == cur

            # Place order with strategy_id, then verify open_orders & get_order resolution
            placed = drv.send_single_write(
                _driver_grant(drv, intent_id="bhs08-1", client_order_id="5PTAG999"),
                "place_order",
                OrderRequest(
                    symbol="N:C:1660",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=Decimal("10"),
                    quantity_unit="shares",
                    price=Decimal("440.00"),
                    client_order_id="5PTAG999",
                    strategy_id="strat-alpha",
                ),
            )
            assert placed.status == WriteStatus.SENT

            # Malformed ScripCode=0 row is skipped instead of fabricating RELIANCE N:C:2885
            open_ords = drv.fetch_open_orders("59999999")
            assert [o.symbol for o in open_ords] == ["N:C:1660"]
            assert open_ords[0].strategy_id == "strat-alpha"

            resolved = drv.get_order("59999999", "N:C:1660", order_id="88709999")
            assert resolved is not None
            assert resolved.order_id == "11009999"
            assert resolved.strategy_id == "strat-alpha"

    ord_ws = FivePaisaOrderStream(wss_url="wss://mock-ws.5paisa.local/feeds/api/chat")
    ord_ws.start()
    try:
        bad_ev = ord_ws.handle_raw_frame(
            json.dumps(
                {"Exch": "N", "ExchType": "C", "ExchOrderID": "11001", "OrderStatus": "Pending"}
            )
        )
        assert bad_ev is None
    finally:
        ord_ws.stop()


def test_l2_bt_api_discovery_and_execution_integration() -> None:
    bt_api_py = pytest.importorskip("bt_api_py")
    from bt_api_py.config import BtApiConfig, RouteConfig
    from bt_api_py.discovery import PluginCatalog

    manifest = build_manifest()
    catalog = PluginCatalog([manifest])
    assert catalog.get_manifest("5PAISA") == manifest
    assert "5PAISA___STK" in catalog.list_routes()

    with make_mock_5paisa_feed(environment="paper") as feed:
        rc = RouteConfig(
            route="5PAISA___STK",
            account_id="59999999",
            environment="paper",
            driver_mode="live",
            write_enabled=True,
        )
        cfg = BtApiConfig(write_enabled=True, routes=(rc,))
        drv = FivePaisaLiveRouteDriver(
            manifest=manifest,
            descriptor=manifest.routes["5PAISA___STK"],
            route_config=rc,
            feed=feed,
        )
        with bt_api_py.BtApi(cfg, catalog=catalog, drivers={"5PAISA___STK": drv}) as api:
            caps = api.capabilities("5PAISA___STK")
            assert caps.supports("place_order") is True
            assert caps.supports("amend_order") is True
            assert caps.supports("kline_history") is True
            assert caps.supports("market_stream") is True
            assert caps.supports("cancel_all") is False

            tk = api.get_ticker("5PAISA___STK", "N:C:2885")
            assert tk.last_price == Decimal("2952.45")

            bars = api.get_bars("5PAISA___STK", "N:C:2885", "15m", limit=3)
            assert len(bars) == 3

            bals = api.list_balances("5PAISA___STK").unwrap_verified()
            assert bals[0].available == Decimal("275499.5")

            placed = api.place_order(
                "5PAISA___STK",
                OrderRequest(
                    symbol="N:C:2885",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=Decimal("10"),
                    quantity_unit="shares",
                    price=Decimal("2945.00"),
                    client_order_id="5PTAG001",
                ),
            )
            assert placed.status == WriteStatus.SENT
            assert placed.order is not None
            assert placed.order.status == OrderLifecycleStatus.SUBMITTED

            amended = api.amend_order(
                "5PAISA___STK",
                AmendOrderRequest(
                    symbol="N:C:2885",
                    order_id=placed.order.order_id,
                    new_price=Decimal("2946.05"),
                ),
            )
            assert amended.status == WriteStatus.SENT
            assert amended.order is not None
            assert amended.order.price == Decimal("2946.05")

            canceled = api.cancel_order(
                "5PAISA___STK",
                CancelOrderRequest(
                    symbol="N:C:2885",
                    order_id=placed.order.order_id,
                ),
            )
            assert canceled.status == WriteStatus.SENT
            assert canceled.order is not None
            assert canceled.order.status == OrderLifecycleStatus.CANCELED


def test_ocr05_paper_short_collateral_conservation_and_stop_order_triggers() -> None:
    """OCR-05: Naked short locks 100% collateral (zero phantom equity inflation), short cover
    settles exact realized PnL, STOP_LIMIT/STOP_MARKET trigger only at stop_price, and
    duplicate active client_order_id / cross-symbol mutations fail closed."""
    manifest = build_manifest()
    desc = manifest.routes["5PAISA___STK"]

    with FivePaisaLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubRouteConfig(
            environment="paper",
            write_enabled=True,
            options={"initial_equity_inr": "10000"},
        ),
    ) as drv:
        drv.seed_ticker(
            TickerSnapshot(
                route="5PAISA___STK",
                symbol="N:C:1660",
                last_price=Decimal("500.00"),
                bid_price=Decimal("500.00"),
                ask_price=Decimal("500.05"),
                observed_at_utc=datetime.now(UTC),
            )
        )

        # 1. Naked SELL exceeding 10000 INR equity (25 shares @ 500 = 12500) rejected
        over_short = drv.send_single_write(
            _driver_grant(drv, intent_id="ocr05-over", client_order_id="S-OVER"),
            "place_order",
            OrderRequest(
                symbol="N:C:1660",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("25"),
                quantity_unit="shares",
                client_order_id="S-OVER",
            ),
        )
        assert over_short.status == WriteStatus.DEFINITE_REJECT
        assert over_short.error_code == "INSUFFICIENT_MARGIN"

        # 2. Naked SELL 10 shares @ 500.00 -> locks 5000.00 collateral; total stays 10000.00!
        short_open = drv.send_single_write(
            _driver_grant(drv, intent_id="ocr05-s1", client_order_id="S-OPEN"),
            "place_order",
            OrderRequest(
                symbol="N:C:1660",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
                client_order_id="S-OPEN",
            ),
        )
        assert short_open.status == WriteStatus.SENT
        bal_short = drv.fetch_balances("59999999")[0]
        assert bal_short.available == Decimal("5000.00")
        assert bal_short.locked == Decimal("5000.00")
        assert bal_short.total == Decimal("10000.00")
        pos_short = drv.fetch_positions("59999999")
        assert len(pos_short) == 1
        assert pos_short[0].position_side == "SHORT"
        assert pos_short[0].quantity == Decimal("10")

        # 3. Place BUY STOP_LIMIT cover (stop_price=510.00, price=512.00): stays OPEN at last=500!
        sl_cover = drv.send_single_write(
            _driver_grant(drv, intent_id="ocr05-sl", client_order_id="S-STOP-COV"),
            "place_order",
            OrderRequest(
                symbol="N:C:1660",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("512.00"),
                stop_price=Decimal("510.00"),
                client_order_id="S-STOP-COV",
            ),
        )
        assert sl_cover.status == WriteStatus.SENT
        assert sl_cover.order is not None
        assert sl_cover.order.status == OrderLifecycleStatus.OPEN
        assert sl_cover.order.venue_extensions["stop_triggered"] is False

        # Duplicate active client_order_id & cross-symbol cancel rejected
        dup_paper = drv.send_single_write(
            _driver_grant(drv, intent_id="ocr05-dup", client_order_id="S-STOP-COV"),
            "place_order",
            OrderRequest(
                symbol="N:C:1660",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("480.00"),
                client_order_id="S-STOP-COV",
            ),
        )
        assert dup_paper.status == WriteStatus.DEFINITE_REJECT
        assert dup_paper.error_code == "DUPLICATE_CLIENT_ORDER_ID"

        cross_cancel = drv.send_single_write(
            _driver_grant(drv, intent_id="ocr05-xcan"),
            "cancel_order",
            CancelOrderRequest(symbol="N:C:2885", client_order_id="S-STOP-COV"),
        )
        assert cross_cancel.status == WriteStatus.DEFINITE_REJECT
        assert cross_cancel.error_code == "ORDER_SYMBOL_MISMATCH"

        # 4. Market rallies to 510.50 (>= stop 510.00, <= limit 512.00) -> triggers & fills!
        # Realized loss on 10 shares shorted @ 500.00 covered @ 510.50 = -105 -> total = 9895.00!
        drv.seed_ticker(
            TickerSnapshot(
                route="5PAISA___STK",
                symbol="N:C:1660",
                last_price=Decimal("510.50"),
                bid_price=Decimal("510.45"),
                ask_price=Decimal("510.50"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        assert drv.fetch_open_orders("59999999") == ()
        assert drv.fetch_positions("59999999") == ()
        bal_flat = drv.fetch_balances("59999999")[0]
        assert bal_flat.locked == Decimal("0.00")
        assert bal_flat.available == Decimal("9895.00")
        assert bal_flat.total == Decimal("9895.00")


def test_ocr07_borrowed_feed_closed_guards_bar_lru_and_cross_client_filtering() -> None:
    """OCR-07: Closed driver blocks seed_*/subscribe_symbols_batch, _bars is bounded LRU, and
    foreign ClientCode / OrderRequesterCode rows are filtered while preserving 5paisa-default."""
    manifest = build_manifest()
    desc = manifest.routes["5PAISA___STK"]

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/V3/NetPositionNetWise"):
            return httpx.Response(
                200,
                json={
                    "head": {"status": "0"},
                    "body": {
                        "Status": 0,
                        "NetPositionDetail": [
                            {
                                "ClientCode": "59999999",
                                "Exch": "N",
                                "ExchType": "C",
                                "ScripCode": 2885,
                                "NetQty": 10,
                                "BuyAvgRate": 2900.0,
                            },
                            {
                                "ClientCode": "61111111",
                                "Exch": "N",
                                "ExchType": "C",
                                "ScripCode": 1660,
                                "NetQty": 99,
                                "BuyAvgRate": 440.0,
                            },
                        ],
                    },
                },
            )
        if req.url.path.endswith("/V4/OrderBook"):
            return httpx.Response(
                200,
                json={
                    "head": {"status": "0"},
                    "body": {
                        "Status": 0,
                        "OrderBookDetail": [
                            {
                                "OrderRequesterCode": "59999999",
                                "Exch": "N",
                                "ExchType": "C",
                                "ScripCode": 2885,
                                "BuySell": "B",
                                "Qty": 5,
                                "Rate": 2910.0,
                                "OrderStatus": "Pending",
                                "ExchOrderID": "1100001",
                            },
                            {
                                "OrderRequesterCode": "61111111",
                                "Exch": "N",
                                "ExchType": "C",
                                "ScripCode": 1660,
                                "BuySell": "B",
                                "Qty": 50,
                                "Rate": 440.0,
                                "OrderStatus": "Pending",
                                "ExchOrderID": "2200002",
                            },
                        ],
                    },
                },
            )
        return httpx.Response(404)

    with FivePaisaRequestDataStock(
        environment="paper",
        app_key="DEMO_APP_KEY",
        access_token=build_dummy_jwt("C"),
        client_code="59999999",
        transport=httpx.MockTransport(handler),
    ) as feed:
        # Note default account_id='5paisa-default' still keeps ClientCode='59999999' rows
        # while dropping foreign '61111111' rows!
        with FivePaisaLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=_StubRouteConfig(
                account_id="5paisa-default", environment="paper", write_enabled=False
            ),
            feed=feed,
        ) as drv:
            pos = drv.fetch_positions("5paisa-default")
            assert [p.symbol for p in pos] == ["N:C:2885"]
            ords = drv.fetch_open_orders("5paisa-default")
            assert [o.order_id for o in ords] == ["1100001"]
            assert drv.get_order("5paisa-default", "N:C:1660", order_id="2200002") is None

            # Verify _bars LRU bounded at _MAX_SNAPSHOT_CACHE (512)
            for idx in range(1, 525):
                drv.seed_bars(f"N:C:{idx}", "1m", ())
            assert len(drv._bars) == 512

        # Borrowed feed stays connected after driver closes; closed driver rejects mutations
        assert feed.is_connected() is True
        with pytest.raises(ContractError, match="closed"):
            drv.subscribe_symbols_batch(["N:C:2885"])
        with pytest.raises(ContractError, match="closed"):
            drv.seed_bars("N:C:2885", "1m", ())
