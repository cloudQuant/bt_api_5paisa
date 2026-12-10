"""Frozen-safe 5paisa Xstream Scrip Master instrument container (`ScripMaster/segment/*`)."""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from typing import Any

from bt_api_base.containers.symbols.symbol import SymbolData
from bt_api_base.contracts.errors import MalformedPayloadError

from bt_api_5paisa.containers._helpers import (
    decode_5paisa_json,
    opt_decimal_float,
    snapshot_payload,
)
from bt_api_5paisa.instrument_rules import parse_5paisa_scrip_master_csv

__all__ = [
    "FivePaisaSymbolData",
]


def _extract_scrip_row(raw: Any, *, target_scrip_code: str | None = None) -> Mapping[str, Any]:
    rows: Sequence[Mapping[str, Any]] = ()
    if isinstance(raw, str):
        stripped = raw.strip()
        if stripped.startswith(("{", "[")):
            parsed = decode_5paisa_json(stripped, container_name="FivePaisaSymbolData")
            return _extract_scrip_row(parsed, target_scrip_code=target_scrip_code)
        rows = parse_5paisa_scrip_master_csv(stripped)
        if not rows:
            raise MalformedPayloadError("[5PAISA] FivePaisaSymbolData received empty/invalid CSV")
    elif isinstance(raw, list | tuple):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        for key in ("Data", "data", "scrips"):
            val = raw.get(key)
            if isinstance(val, list | tuple):
                rows = [r for r in val if isinstance(r, Mapping)]
                break
        if not rows:
            return raw
    else:
        raise MalformedPayloadError(
            f"[5PAISA] FivePaisaSymbolData expected CSV/JSON or Mapping, got {type(raw).__name__}"
        )

    if not rows:
        return {}
    if target_scrip_code is not None:
        want = str(target_scrip_code).strip()
        for r in rows:
            code = str(r.get("ScripCode") or r.get("Token") or "").strip()
            if code == want:
                return r
        return {}
    return rows[0]


class FivePaisaSymbolData(SymbolData):
    """Frozen-safe 5paisa Xstream ScripMaster instrument container."""

    def __init__(
        self,
        symbol_info: Any,
        has_been_json_encoded: bool = False,
        *,
        asset_type: str = "STK",
        target_scrip_code: str | None = None,
    ) -> None:
        isolated = snapshot_payload(symbol_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "5PAISA"
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_scrip_code = target_scrip_code
        self.symbol_data: Any = isolated if has_been_json_encoded else None
        self.strike_price: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> FivePaisaSymbolData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            raw_val: Any = (
                self.symbol_info.decode("utf-8")
                if isinstance(self.symbol_info, bytes)
                else self.symbol_info
            )
            if isinstance(raw_val, str) and not raw_val.strip().startswith(("{", "[")):
                self.symbol_data = parse_5paisa_scrip_master_csv(raw_val)
                if not self.symbol_data:
                    raise MalformedPayloadError(
                        "[5PAISA] FivePaisaSymbolData received empty or invalid CSV"
                    )
            else:
                self.symbol_data = decode_5paisa_json(raw_val, container_name=type(self).__name__)
            self.has_been_json_encoded = True

        row = _extract_scrip_row(self.symbol_data, target_scrip_code=self._target_scrip_code)
        exch = str(row.get("Exch") or row.get("Exchange") or "").strip().upper()
        exch_type = str(row.get("ExchType") or row.get("ExchangeType") or "").strip().upper()
        code = row.get("ScripCode") if row.get("ScripCode") is not None else row.get("Token")
        self.symbol_name = (
            f"{exch}:{exch_type}:{code}" if (exch and exch_type and code is not None) else ""
        )
        self.base_asset = (
            str(row.get("Name") or row.get("SymbolRoot") or row.get("Root") or "").strip() or None
        )
        self.quote_asset = "INR"
        self.fee_currency = "INR"

        default_tick = 0.0025 if exch_type == "U" else 0.05
        tick = opt_decimal_float(row.get("TickSize"))
        self.price_unit = tick if (tick is not None and tick > 0) else default_tick

        lot = opt_decimal_float(row.get("LotSize"))
        eff_lot = lot if (lot is not None and lot > 0) else 1.0
        self.qty_unit = eff_lot
        self.min_qty = eff_lot
        mult = opt_decimal_float(row.get("Multiplier"))
        self.contract_multiplier = mult if (mult is not None and mult > 0) else 1.0

        st = opt_decimal_float(row.get("StrikeRate"))
        self.strike_price = st if (st is not None and st > 0) else None
        self.order_types = ("LIMIT", "MARKET", "STOP_LIMIT", "STOP_MARKET")
        self.time_in_force = ("DAY", "IOC")
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["price_tick"] = self.price_unit
        data["strike_price"] = self.strike_price
        return data
