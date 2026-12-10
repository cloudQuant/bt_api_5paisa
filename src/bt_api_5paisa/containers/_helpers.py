"""Shared pure helpers for frozen 5paisa Xstream containers."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import MalformedPayloadError

from bt_api_5paisa.normalization import (
    parse_5paisa_timestamp_utc,
    parse_wcf_epoch_ms,
    to_decimal,
)

__all__ = [
    "decode_5paisa_json",
    "extract_body_mapping",
    "extract_margin_v4_metrics",
    "opt_decimal_float",
    "parse_epoch_seconds",
    "snapshot_payload",
]


def snapshot_payload(value: Any) -> Any:
    """Create a detached plain copy of incoming JSON mappings/lists."""
    if isinstance(value, Mapping):
        return {str(k): snapshot_payload(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [snapshot_payload(v) for v in value]
    return value


def decode_5paisa_json(raw: Any, *, container_name: str) -> Any:
    """Decode JSON string/bytes or snapshot an already-parsed mapping/sequence."""
    if isinstance(raw, str | bytes):
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        try:
            parsed = json.loads(text)
        except Exception as exc:
            raise MalformedPayloadError(
                f"[5PAISA] {container_name} received malformed JSON payload: {exc}"
            ) from exc
        return snapshot_payload(parsed)
    if isinstance(raw, Mapping | list | tuple):
        return snapshot_payload(raw)
    raise MalformedPayloadError(
        f"[5PAISA] {container_name} expected JSON str or Mapping/list, got {type(raw).__name__}"
    )


def extract_body_mapping(raw: Any) -> Mapping[str, Any]:
    """Unwrap `{"head": ..., "body": {...}}` WCF envelope if present."""
    if isinstance(raw, Mapping):
        for key in ("body", "Body"):
            inner = raw.get(key)
            if isinstance(inner, Mapping):
                return inner
        return raw
    return {}


def opt_decimal_float(raw: Any) -> float | None:
    """Convert numeric field to finite `float` via `Decimal`, or `None` if absent."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text:
        return None
    dec = to_decimal(text, default=None)
    val = float(dec)
    return val if math.isfinite(val) else None


def parse_epoch_seconds(raw_ts: Any) -> float | None:
    """Parse 5paisa WCF `/Date(...+0530)/` or IST timestamp into Unix epoch seconds, or `None`."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    text = str(raw_ts).strip()
    if not text or text == "0":
        return None
    if "/Date(" in text:
        wcf_ms = parse_wcf_epoch_ms(text)
        return (wcf_ms / 1000.0) if wcf_ms is not None else None
    return parse_5paisa_timestamp_utc(raw_ts).timestamp()


def extract_margin_v4_metrics(raw: Any) -> dict[str, Decimal]:
    """Extract INR margin/fund metrics from official `V4/Margin` response.

    Official `V4/Margin` `body.EquityMargin[0]` keys (`https://xstream.5paisa.com/dev-docs/funds-management-system/margin`):
    - `NetAvailableMargin`: Net available margin for new orders
    - `Ledgerbalance` (or `ALB`): Cash ledger balance
    - `MarginUtilized`: Margin utilized across active positions/orders
    - `MarginBlockedForPendingOrders`: Margin blocked for pending orders
    - `CollateralValueAfterHairCut` / `TotalCollateralValue`: Pledged collateral
    - `FundsPayln` (`FundsPayIn`): Intraday funds pay-in
    - `FundsWithdrawal`: Funds withdrawal
    - `OptionsPremium`: Options premium utilized
    - `TodaysLoss`: Today's mark-to-market loss
    - `AdhocMargin`: Ad-hoc margin credit
    """
    body = extract_body_mapping(raw)
    eq_row: Mapping[str, Any] = {}
    eq_list = body.get("EquityMargin")
    if isinstance(eq_list, list | tuple) and eq_list and isinstance(eq_list[0], Mapping):
        eq_row = eq_list[0]
    elif isinstance(body, Mapping):
        eq_row = body

    net_avail = to_decimal(
        eq_row.get("NetAvailableMargin")
        if eq_row.get("NetAvailableMargin") is not None
        else eq_row.get("AvailableMargin"),
        "0",
    )
    ledger = to_decimal(
        eq_row.get("Ledgerbalance")
        if eq_row.get("Ledgerbalance") is not None
        else eq_row.get("LedgerBalance", eq_row.get("ALB")),
        "0",
    )
    utilized = max(Decimal("0"), to_decimal(eq_row.get("MarginUtilized"), "0"))
    blocked_pending = max(
        Decimal("0"), to_decimal(eq_row.get("MarginBlockedForPendingOrders"), "0")
    )
    collateral = to_decimal(
        eq_row.get("CollateralValueAfterHairCut")
        if eq_row.get("CollateralValueAfterHairCut") is not None
        else eq_row.get("TotalCollateralValue"),
        "0",
    )
    payin = to_decimal(
        eq_row.get("FundsPayln")
        if eq_row.get("FundsPayln") is not None
        else eq_row.get("FundsPayIn"),
        "0",
    )
    adhoc = to_decimal(eq_row.get("AdhocMargin"), "0")
    todays_loss = to_decimal(eq_row.get("TodaysLoss"), "0")
    unrealized_pnl = -abs(todays_loss) if todays_loss > Decimal("0") else Decimal("0")

    used_margin = utilized if utilized > Decimal("0") else blocked_pending
    available_margin = (
        net_avail
        if net_avail > Decimal("0") or "NetAvailableMargin" in eq_row
        else max(Decimal("0"), ledger + collateral + payin + adhoc - used_margin)
    )
    gross_funds = ledger + collateral + payin + adhoc
    total_margin = max(gross_funds, available_margin + used_margin)

    return {
        "total_margin": total_margin,
        "available_margin": available_margin,
        "used_margin": used_margin,
        "ledger_balance": ledger,
        "collateral": collateral,
        "intraday_payin": payin,
        "blocked_pending": blocked_pending,
        "unrealized_pnl": unrealized_pnl,
    }
