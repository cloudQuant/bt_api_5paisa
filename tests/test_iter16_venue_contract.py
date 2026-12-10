"""L1 Venue Contract Suite for `bt_api_5paisa` (`BaseVenueContractSuite` + golden containers)."""

from __future__ import annotations

import ast
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
from bt_api_base.adapter.plugins import resolve_lazy_ref
from bt_api_base.containers.orders.order import OrderStatus
from bt_api_base.error import UnifiedErrorCode
from bt_api_base.testing.contract_suite import BaseVenueContractSuite

import bt_api_5paisa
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
from bt_api_5paisa.errors import (
    FivePaisaErrorTranslator,
    classify_5paisa_error,
    is_5paisa_empty_cut_payload,
    is_5paisa_payload_success,
    redact_5paisa_sensitive_data,
)
from bt_api_5paisa.manifest import build_manifest
from tests.conftest import load_golden, load_golden_text

REPO_ROOT = Path(__file__).resolve().parents[1]


class TestFivePaisaVenueContract(BaseVenueContractSuite):
    manifest_factory = staticmethod(build_manifest)
    expected_venue = "5PAISA"

    def test_pyproject_single_entrypoint_src_layout_and_python_311(self) -> None:
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        project = pyproject["project"]
        assert project["requires-python"] == ">=3.11"
        assert any("bt_api_base>=1.0.0,<2.0.0" in dep for dep in project["dependencies"])

        entry_points = project["entry-points"]
        assert list(entry_points.keys()) == ["bt_api.providers"]
        assert "bt_api.plugins" not in entry_points
        assert entry_points["bt_api.providers"] == {
            "5paisa": "bt_api_5paisa.manifest:build_manifest"
        }

        assert not (REPO_ROOT / "bt_api_5paisa").exists()
        assert (REPO_ROOT / "src" / "bt_api_5paisa" / "manifest.py").is_file()

    def test_zero_bt_api_py_reverse_imports_in_src(self) -> None:
        src_root = REPO_ROOT / "src" / "bt_api_5paisa"
        for py_file in src_root.rglob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        assert not alias.name.startswith("bt_api_py"), (
                            f"Reverse import in {py_file}"
                        )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    assert not node.module.startswith("bt_api_py"), f"Reverse import in {py_file}"

    def test_honest_capability_matrix_and_manifest_descriptors(self) -> None:
        manifest = self.build_manifest()
        assert manifest.credential_slots == (
            "app_key",
            "access_token",
            "client_code",
            "request_token",
            "encryption_key",
            "user_id",
            "pin",
            "totp",
        )
        route = manifest.routes["5PAISA___STK"]
        assert route.route_driver_ref is not None
        assert resolve_lazy_ref(route.route_driver_ref) is not None
        assert route.market_stream_ref is not None
        assert resolve_lazy_ref(route.market_stream_ref) is not None
        assert route.amend_semantics == "amend_atomic"
        assert route.capabilities == frozenset(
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
        )
        assert "cancel_all" not in route.capabilities

    def test_error_translator_empty_cuts_and_ambiguous_write_classification(self) -> None:
        fixtures = load_golden("errors_and_ws.json")

        tok_err = FivePaisaErrorTranslator.translate(fixtures["token_expired"], "5PAISA")
        assert tok_err is not None
        assert tok_err.code == UnifiedErrorCode.SESSION_EXPIRED

        rms_err = FivePaisaErrorTranslator.translate(fixtures["rms_exchange_closed"], "5PAISA")
        assert rms_err is not None
        assert rms_err.code == UnifiedErrorCode.MARKET_CLOSED

        inp_err = FivePaisaErrorTranslator.translate(fixtures["invalid_input"], "5PAISA")
        assert inp_err is not None
        assert inp_err.code == UnifiedErrorCode.INVALID_PARAMETER

        ok_res = FivePaisaErrorTranslator.translate(load_golden("place_order_v1.json"), "5PAISA")
        assert ok_res is None

        c_rms = classify_5paisa_error(fixtures["rms_exchange_closed"])
        assert c_rms is not None
        assert c_rms.definite_reject is True
        assert c_rms.execution_unknown is False

        c_amb = classify_5paisa_error(fixtures["server_unable_ambiguous"])
        assert c_amb is not None
        assert c_amb.execution_unknown is True
        assert c_amb.definite_reject is False

        c_xhtml = classify_5paisa_error("<html><body>Request Error</body></html>")
        assert c_xhtml is not None
        assert c_xhtml.execution_unknown is True

        assert is_5paisa_empty_cut_payload(fixtures["empty_order_book"]) is True
        assert is_5paisa_payload_success(fixtures["empty_order_book"], allow_empty_cut=True) is True
        assert (
            is_5paisa_payload_success(fixtures["empty_order_book"], allow_empty_cut=False) is False
        )

        # BHS-02: echoed tokens, keys, PIN, TOTP, and query secrets must never leak into context
        echoed_err = FivePaisaErrorTranslator.translate(
            {
                "head": {"Key": "DEMO_VK_ALPHA", "status": "1"},
                "body": {
                    "Status": 9,
                    "Message": "Token Expired for RequestToken=DEMO_RT_BETA",
                    "AccessToken": "DEMO_AT_GAMMA",
                    "EncryKey": "DEMO_EK_DELTA",
                    "PIN": "998877",
                    "TOTP": "112233",
                },
            },
            "5PAISA",
        )
        assert echoed_err is not None
        raw_ctx_str = str(echoed_err.context)
        for secret_val in (
            "DEMO_VK_ALPHA",
            "DEMO_RT_BETA",
            "DEMO_AT_GAMMA",
            "DEMO_EK_DELTA",
            "998877",
            "112233",
        ):
            assert secret_val not in echoed_err.message
            assert secret_val not in raw_ctx_str

        repr_redacted = redact_5paisa_sensitive_data(
            "{'access_token': 'DEMO_TOK_1', 'pin': '554433'} ?VendorKey=VK_99&RequestToken=RT_88"
        )
        for secret_val in ("DEMO_TOK_1", "554433", "VK_99", "RT_88"):
            assert secret_val not in repr_redacted

        # OCR-02: bare 3-part JWT redaction, string RMSResponseCode '-15', and raw_decode
        from bt_api_base.exceptions import RequestFailedError

        from bt_api_5paisa.errors import extract_5paisa_error_from_exception
        from tests.conftest import build_dummy_jwt

        bare_jwt = build_dummy_jwt("C")
        assert bare_jwt not in redact_5paisa_sensitive_data(f"Auth failure on {bare_jwt}")

        str_rms_payload = {
            "head": {"status": "0"},
            "body": {"Status": 0, "RMSResponseCode": "-15", "Message": "Exchange is closed."},
        }
        assert is_5paisa_payload_success(str_rms_payload) is False
        c_str_rms = classify_5paisa_error(str_rms_payload)
        assert c_str_rms is not None and c_str_rms.code == "5P_RMS_-15"
        assert c_str_rms.definite_reject is True

        trailing_exc = RequestFailedError(
            venue="5PAISA",
            status_code=400,
            message=(
                'HTTP 400: {"head":{"status":"0"},"body":{"Status":9,"Message":"Token Expired."}}'
                " (POST /VendorsAPI/Service1.svc/V1/PlaceOrderRequest)"
            ),
        )
        extracted_trailing = extract_5paisa_error_from_exception(trailing_exc)
        assert extracted_trailing is not None
        assert extracted_trailing.code == "5P_SESSION_EXPIRED"

    def test_all_frozen_containers_against_official_golden_samples(self) -> None:
        # 1. REST MarketFeed V1 Ticker (`LastRate`, WCF `/Date(...+0530)/`)
        ticker = FivePaisaTickerData(
            load_golden_text("market_feed_v1.json"), "N:C:2885", "STK", False
        )
        tk_data = self.assert_container_contract(ticker)
        assert tk_data["last_price"] == pytest.approx(2952.45)
        assert tk_data["high_24h"] == pytest.approx(2965.5)
        assert tk_data["low_24h"] == pytest.approx(2928.0)
        assert tk_data["vol_24h"] == pytest.approx(3845120.0)
        # BHS-07: after freeze() converts lists to tuples, extract_decimals_inr() still works!
        assert str(ticker.extract_decimals_inr()["last_price"]) == "2952.45"
        # BHS-07: mismatched target_symbol must NOT fall back to rows[0] (cross-symbol price leak)
        wrong_sym_tk = FivePaisaTickerData(
            load_golden_text("market_feed_v1.json"), "N:C:999999", "STK", False
        ).init_data()
        assert wrong_sym_tk.get_last_price() is None
        assert wrong_sym_tk.extract_decimals_inr()["last_price"] is None

        # 2. Level-5 MarketDepth V2 (`BbBuySellFlag` `66`=Bid descending, `83`=Ask ascending)
        book = FivePaisaOrderBookData(
            load_golden_text("market_depth_v2.json"), "N:C:2885", "STK", False
        )
        ob_data = self.assert_container_contract(book)
        assert len(ob_data["bid_price_list"]) == 5
        assert len(ob_data["ask_price_list"]) == 5
        assert ob_data["bid_price_list"][0] == pytest.approx(2952.40)
        assert ob_data["ask_price_list"][0] == pytest.approx(2952.45)

        # 3. Historical Candles V2 (`/V2/historical/...`)
        bar = FivePaisaBarData(
            load_golden_text("historical_candles_v2.json"),
            "N:C:2885",
            "STK",
            False,
            bar_period="15m",
        )
        bar_data = self.assert_container_contract(bar)
        assert bar_data["open_price"] == pytest.approx(2920.0)
        assert bar_data["high_price"] == pytest.approx(2942.5)
        assert bar_data["low_price"] == pytest.approx(2915.0)
        assert bar_data["close_price"] == pytest.approx(2938.25)
        assert bar_data["volume"] == pytest.approx(452100.0)
        assert bar_data["close_time"] == pytest.approx(bar_data["open_time"] + 900.0)

        # 4. Order (`PlaceOrderRequest` with `ExchOrderID: "0"` -> SUBMITTED, NEVER auto-FILLED!)
        place_ord = FivePaisaOrderData(
            load_golden_text("place_order_v1.json"), "N:C:2885", "STK", False
        )
        po_data = self.assert_container_contract(place_ord)
        assert po_data["order_id"] == "88703555"
        assert po_data["broker_order_id"] == "88703555"
        assert po_data["exch_order_id"] is None
        assert po_data["remote_order_id"] == "5PTAG001"
        assert po_data["order_status"] == OrderStatus.SUBMITTED.value

        # 5. OrderBook V4 (`Pending` -> ACCEPTED, `Fully Executed` -> COMPLETED)
        open_ord = FivePaisaOrderData(
            load_golden_text("order_book_v4.json"),
            "N:C:2885",
            "STK",
            False,
            target_order_id="1100000018094512",
        )
        oo_data = self.assert_container_contract(open_ord)
        assert oo_data["order_status"] == OrderStatus.ACCEPTED.value
        assert oo_data["client_order_id"] == "5PTAG001"
        assert oo_data["disclosed_qty"] == pytest.approx(0.0)

        exec_ord = FivePaisaOrderData(
            load_golden_text("order_book_v4.json"),
            "N:C:1660",
            "STK",
            False,
            target_order_id="1100000018094599",
        )
        eo_data = self.assert_container_contract(exec_ord)
        assert eo_data["order_status"] == OrderStatus.COMPLETED.value
        assert eo_data["executed_qty"] == pytest.approx(5.0)

        # 6. TradeBook V1 (`ExchangeTradeID`, `Rate`, `Qty`)
        trade = FivePaisaTradeData(load_golden_text("trade_book_v1.json"), "N:C:1660", "STK", False)
        tr_data = self.assert_container_contract(trade)
        assert tr_data["trade_id"] == "50009871"
        assert tr_data["trade_price"] == pytest.approx(442.25)
        assert tr_data["trade_volume"] == pytest.approx(5.0)

        # 7. NetPositionNetWise V3 & Holding V3
        pos = FivePaisaPositionData(load_golden_text("positions_v3.json"), "N:C:2885", "STK", False)
        pos_data = self.assert_container_contract(pos)
        assert pos_data["position_side"] == "LONG"
        assert pos_data["position_volume"] == pytest.approx(20.0)
        assert pos_data["avg_price"] == pytest.approx(2940.0)
        assert pos_data["position_unrealized_pnl"] == pytest.approx(249.0)

        hold = FivePaisaPositionData(load_golden_text("holdings_v3.json"), "N:C:1660", "STK", False)
        hold_data = self.assert_container_contract(hold)
        assert hold_data["position_volume"] == pytest.approx(50.0)
        assert hold_data["avg_price"] == pytest.approx(425.5)

        # OCR-09: DisClosedQty, whitespace ScripCode canonicalization, zero-holding NET side,
        # OHLC clamping / zero-price rejection, and depth sequence extraction
        dis_ord = FivePaisaOrderData(
            {
                "Exch": "n",
                "ExchType": "c",
                "ScripCode": " 2885 ",
                "BuySell": "B",
                "Qty": 10,
                "DisClosedQty": 3,
                "Rate": 2950.0,
                "OrderStatus": "Pending",
                "ExchOrderID": "110055",
            },
            "N:C:2885",
            "STK",
            True,
        ).init_data()
        assert dis_ord.order_symbol_name == "N:C:2885"
        assert dis_ord.get_all_data()["disclosed_qty"] == pytest.approx(3.0)

        zero_hold = FivePaisaPositionData(
            {"Exch": "N", "ExchType": "C", "NseCode": 1660, "Quantity": 0, "DPQty": 0},
            "N:C:1660",
            "STK",
            True,
        ).init_data()
        assert zero_hold.position_side == "NET"
        assert zero_hold.position_volume == pytest.approx(0.0)

        bad_ohlc_bar = FivePaisaBarData(
            [["2026-02-10T09:15:00", 300.0, 295.0, 305.0, 302.0, 100]],
            "N:C:1660",
            "STK",
            True,
            bar_period="5m",
        ).init_data()
        assert bad_ohlc_bar.high_price == pytest.approx(305.0)
        assert bad_ohlc_bar.low_price == pytest.approx(295.0)
        assert bad_ohlc_bar.bar_status is True

        zero_px_bar = FivePaisaBarData(
            [["2026-02-10T09:15:00", 0.0, 0.0, 0.0, 0.0, 0]],
            "N:C:1660",
            "STK",
            True,
        ).init_data()
        assert zero_px_bar.bar_status is False

        seq_book = FivePaisaOrderBookData(
            {
                "Exch": "N",
                "ExchType": "C",
                "Token": " 2885 ",
                "Sequence": 778899,
                "Details": [{"BbBuySellFlag": 66, "Price": 2950.0, "Quantity": 10}],
            },
            "N:C:2885",
            "STK",
            True,
        ).init_data()
        assert seq_book.order_book_symbol_name == "N:C:2885"
        assert seq_book.sequence == 778899

        # 8. Account & Balance (`V4/Margin`) & ScripMaster CSV
        acct = FivePaisaAccountData(
            load_golden_text("margin_v4.json"), "INR", "STK", False, account_id="59999999"
        )
        ac_data = self.assert_container_contract(acct)
        assert ac_data["account_id"] == "59999999"
        assert ac_data["total_available_margin"] == pytest.approx(275499.5)
        assert ac_data["total_used_margin"] == pytest.approx(34500.5)

        bal = FivePaisaBalanceData(
            load_golden_text("margin_v4.json"), "INR", "STK", False, account_id="59999999"
        )
        bal_data = self.assert_container_contract(bal)
        assert bal_data["available_margin"] == pytest.approx(275499.5)
        assert bal_data["cash_balance"] == pytest.approx(250000.0)

        sym = FivePaisaSymbolData(
            load_golden_text("scrip_master.csv"),
            False,
            target_scrip_code="43899",
        )
        sym_data = self.assert_container_contract(sym)
        assert sym_data["symbol_name"] == "N:D:43899"
        assert sym_data["price_tick"] == pytest.approx(0.05)
        assert sym_data["min_qty"] == pytest.approx(15.0)
        assert sym_data["strike_price"] == pytest.approx(48000.0)

        # BHS-10: canonical `N:D:43899` selector works, missing target raises MalformedPayloadError,
        # and cash/futures names ending in `CE`/`PE` (e.g. `BAJAJ FINANCE`) are NOT Call options!
        from bt_api_base.contracts.errors import MalformedPayloadError

        from bt_api_5paisa.instrument_rules import project_5paisa_instrument_rules

        canon_sym = FivePaisaSymbolData(
            load_golden_text("scrip_master.csv"),
            False,
            target_scrip_code="N:D:43899",
        ).init_data()
        assert canon_sym.get_all_data()["symbol_name"] == "N:D:43899"
        with pytest.raises(MalformedPayloadError):
            FivePaisaSymbolData(
                load_golden_text("scrip_master.csv"),
                False,
                target_scrip_code="N:D:9999999",
            ).init_data()

        projected = project_5paisa_instrument_rules(
            [
                {
                    "Exch": "N",
                    "ExchType": "C",
                    "ScripCode": "317",
                    "Name": "BAJAJ FINANCE",
                    "Series": "EQ",
                    "CpType": "XX",
                    "LotSize": "1",
                    "TickSize": "0.05",
                },
                {
                    "Exch": "N",
                    "ExchType": "C",
                    "ScripCode": "467",
                    "Name": "HDFC LIFE INSURANCE",
                    "LotSize": "1",
                    "TickSize": "0.05",
                },
                {
                    "Exch": "N",
                    "ExchType": "D",
                    "ScripCode": "55100",
                    "Name": "BAJAJ FINANCE 26 MAR 2026",
                    "CpType": "XX",
                    "Expiry": "2026-03-26",
                    "LotSize": "125",
                    "TickSize": "0.05",
                },
                {
                    "Exch": "N",
                    "ExchType": "D",
                    "ScripCode": "55101",
                    "Name": "BANKNIFTY 26 MAR 2026 CE",
                    "Expiry": "2026-03-26",
                    "StrikeRate": "48000.00",
                    "LotSize": "15",
                    "TickSize": "0.05",
                },
            ]
        )
        by_sym = {sp.instrument_id.canonical_symbol: sp for sp in projected}
        assert by_sym["N:C:317"].instrument_id.option_right is None
        assert by_sym["N:C:467"].instrument_id.option_right is None
        assert by_sym["N:D:55100"].instrument_id.option_right is None
        assert by_sym["N:D:55101"].instrument_id.option_right == "C"

    def test_ocr10_pep562_lazy_exports_and_ci_repo_hygiene(self) -> None:
        for export_name in bt_api_5paisa.__all__:
            assert export_name in dir(bt_api_5paisa)
            assert getattr(bt_api_5paisa, export_name) is not None

        with pytest.raises(AttributeError):
            _ = bt_api_5paisa.NonExistentFivePaisaSymbol  # type: ignore[attr-defined]

        probe = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import sys, bt_api_5paisa; "
                    "assert 'bt_api_5paisa.live_route_driver' not in sys.modules; "
                    "assert 'bt_api_5paisa.websocket' not in sys.modules; "
                    "assert bt_api_5paisa.__version__ == '1.0.0'"
                ),
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        assert probe.returncode == 0, probe.stderr

        license_text = (REPO_ROOT / "LICENSE").read_text(encoding="utf-8")
        assert "MIT License" in license_text

        ci_text = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
        assert "bt_api_base>=1.0.0,<2.0.0" in ci_text
        assert "ruff check src tests" in ci_text
        assert "persist-credentials: false" in ci_text
        assert "0.15" not in ci_text

        rel_text = (REPO_ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
        assert "permissions: {}" in rel_text
        assert "persist-credentials: false" in rel_text
