"""Segment-isolated canonical `SymbolCodecPort` for 5paisa Xstream (`5PAISA___STK`).

Official 5paisa ScripMaster (`ScripMaster/segment/All`) identifies every instrument by
`(Exch, ExchType, ScripCode)`:
- `Exch`: `'N'` (NSE), `'B'` (BSE), `'M'` (MCX)
- `ExchType`: `'C'` (Cash/Equity), `'D'` (Derivatives F&O), `'U'` (Currency Derivatives)

Canonical symbols use `<EXCH>:<EXCH_TYPE>:<SCRIP_CODE>` (e.g. `'N:C:2885'` RELIANCE,
`'N:C:1660'` ITC, `'B:C:500875'` ITC BSE, `'N:D:43899'` BANKNIFTY option), while also
normalizing shorthands `'NSE:2885'`, `'BSE:500875'`, `'NFO:43899'`, `'MCX:250001'`, `'CDS:1001'`.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal

from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec
from bt_api_base.contracts.ports import SymbolCodecPort

__all__ = [
    "VALID_5PAISA_SEGMENTS",
    "FivePaisaParsedSymbol",
    "FivePaisaSymbolCodec",
    "build_default_5paisa_specs",
    "parse_5paisa_symbol",
]

VALID_5PAISA_SEGMENTS: frozenset[tuple[str, str]] = frozenset(
    {
        ("N", "C"),  # NSE Cash
        ("B", "C"),  # BSE Cash
        ("N", "D"),  # NSE F&O
        ("B", "D"),  # BSE F&O
        ("M", "D"),  # MCX Commodity Derivatives
        ("N", "U"),  # NSE Currency Derivatives
        ("B", "U"),  # BSE Currency Derivatives
    }
)

_SHORTHAND_SEGMENT_MAP: dict[str, tuple[str, str]] = {
    "NSE": ("N", "C"),
    "NSE_EQ": ("N", "C"),
    "NSE_CM": ("N", "C"),
    "NC": ("N", "C"),
    "BSE": ("B", "C"),
    "BSE_EQ": ("B", "C"),
    "BSE_CM": ("B", "C"),
    "BC": ("B", "C"),
    "NFO": ("N", "D"),
    "NSE_FO": ("N", "D"),
    "ND": ("N", "D"),
    "BFO": ("B", "D"),
    "BSE_FO": ("B", "D"),
    "BD": ("B", "D"),
    "MCX": ("M", "D"),
    "MCX_FO": ("M", "D"),
    "MD": ("M", "D"),
    "CDS": ("N", "U"),
    "NSE_CUR": ("N", "U"),
    "NU": ("N", "U"),
    "BCD": ("B", "U"),
    "BSE_CUR": ("B", "U"),
    "BU": ("B", "U"),
}


@dataclass(frozen=True, slots=True)
class FivePaisaParsedSymbol:
    """Validated 5paisa `(exch, exch_type, scrip_code)` triple."""

    exch: str
    exch_type: str
    scrip_code: int

    @property
    def canonical(self) -> str:
        return f"{self.exch}:{self.exch_type}:{self.scrip_code}"


def parse_5paisa_symbol(symbol: str) -> FivePaisaParsedSymbol:
    """Parse `<EXCH>:<EXCH_TYPE>:<SCRIP_CODE>` or `<SEGMENT>:<SCRIP_CODE>`."""
    if not isinstance(symbol, str) or not symbol.strip():
        raise ContractError("[5PAISA] Symbol must be a non-empty string")

    cleaned = symbol.strip().upper().replace("-", ":")
    parts = [p.strip() for p in cleaned.split(":") if p.strip()]
    if len(parts) == 3:
        exch, exch_type, code_str = parts
    elif len(parts) == 2:
        prefix, code_str = parts
        mapped = _SHORTHAND_SEGMENT_MAP.get(prefix)
        if mapped is None:
            raise ContractError(
                f"[5PAISA] Unknown exchange shorthand {prefix!r} in {symbol!r}; "
                "expected 'N:C:<ScripCode>', 'B:C:<ScripCode>', 'N:D:<ScripCode>', "
                "or shorthands 'NSE:<ScripCode>', 'BSE:<ScripCode>', 'NFO:<ScripCode>'"
            )
        exch, exch_type = mapped
    else:
        raise ContractError(
            f"[5PAISA] Symbol {symbol!r} must include segment and numeric ScripCode "
            "(e.g. 'N:C:2885' or 'NSE:2885')"
        )

    if (exch, exch_type) not in VALID_5PAISA_SEGMENTS:
        supported = sorted(f"{e}:{t}" for e, t in VALID_5PAISA_SEGMENTS)
        raise ContractError(
            f"[5PAISA] Unsupported (Exch, ExchType)=({exch!r}, {exch_type!r}) in {symbol!r}; "
            f"supported segments: {supported}"
        )
    if not code_str.isdigit():
        raise ContractError(
            f"[5PAISA] ScripCode {code_str!r} in {symbol!r} must be a positive integer"
        )
    scrip_code = int(code_str)
    if scrip_code <= 0:
        raise ContractError(f"[5PAISA] ScripCode must be > 0, got {scrip_code}")

    return FivePaisaParsedSymbol(exch=exch, exch_type=exch_type, scrip_code=scrip_code)


class FivePaisaSymbolCodec(SymbolCodecPort):
    """Bidirectional `SymbolCodecPort` for `5PAISA___STK`."""

    venue: str = "5PAISA"
    market_type: str

    def __init__(self, market_type: str = "STK") -> None:
        self.venue = "5PAISA"
        self.market_type = market_type.strip().upper() or "STK"

    def to_canonical_symbol(self, native_symbol: str) -> str:
        return parse_5paisa_symbol(native_symbol).canonical

    def to_native_symbol(self, canonical_symbol: str) -> str:
        return parse_5paisa_symbol(canonical_symbol).canonical

    def to_instrument_id(
        self,
        symbol: str,
        *,
        catalog: Sequence[InstrumentSpec] | None = None,
        trading_symbol: str | None = None,
    ) -> InstrumentId:
        parsed = parse_5paisa_symbol(symbol)
        if catalog is not None:
            for sp in catalog:
                if sp.instrument_id.canonical_symbol == parsed.canonical:
                    return sp.instrument_id
        base = (trading_symbol or str(parsed.scrip_code)).strip().upper()
        return InstrumentId(
            venue=self.venue,
            market_type=self.market_type,
            canonical_symbol=parsed.canonical,
            native_symbol=parsed.canonical,
            base_ccy=base,
            quote_ccy="INR",
            settle_ccy="INR",
            exchange_code=f"{parsed.exch}:{parsed.exch_type}",
            conid=parsed.scrip_code,
        )


def build_default_5paisa_specs(market_type: str = "STK") -> dict[str, InstrumentSpec]:
    """Return baseline `InstrumentSpec` entries for common NSE/BSE ScripCodes used offline."""
    codec = FivePaisaSymbolCodec(market_type)
    seed_rows: tuple[tuple[str, str, str, str], ...] = (
        ("N:C:2885", "RELIANCE", "0.05", "1"),
        ("N:C:1660", "ITC", "0.05", "1"),
        ("N:C:3045", "SBIN", "0.05", "1"),
        ("N:C:1594", "INFY", "0.05", "1"),
        ("N:C:11536", "TCS", "0.05", "1"),
        ("B:C:500875", "ITC", "0.05", "1"),
        ("B:C:500325", "RELIANCE", "0.05", "1"),
        ("N:D:43899", "BANKNIFTY", "0.05", "15"),
    )
    out: dict[str, InstrumentSpec] = {}
    for sym, name, tick, lot in seed_rows:
        lot_dec = Decimal(lot)
        out[sym] = InstrumentSpec(
            instrument_id=codec.to_instrument_id(sym, trading_symbol=name),
            native_quantity_unit="shares",
            tick_size=Decimal(tick),
            lot_size=lot_dec,
            min_qty=lot_dec,
            contract_multiplier=Decimal("1"),
        )
    return out
