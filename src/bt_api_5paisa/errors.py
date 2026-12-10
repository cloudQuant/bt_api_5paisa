"""Official 5paisa Xstream WCF & V2 REST error classifier and `DeclarativeErrorTranslator`.

Grounded in official 5paisa Xstream response envelopes (`https://xstream.5paisa.com/dev-docs`):
1. WCF endpoints (`/VendorsAPI/Service1.svc/...`):
   - `head`: `{"responseCode": "...", "status": "0"|"1"|"2"|"-1", "statusDescription": "..."}`
   - `body`: `{"Status": 0|1|2|9|-1, "Message": "...", "RMSResponseCode": 0|-15|...}`.
   - Authoritative empty cuts (NOT errors on read endpoints):
     - Holding V3: `body.Status == 1`, `Message == "No data found for this Client."`
     - NetPositionNetWise V3: `body.Status == 1`, `Message == "No record found"`
     - OrderBook V4: `body.Status == 1`, `Message == "No Order found for this Client."`
     - TradeBook V1: `body.Status == 1`, `Message == "No Trade found for this Client."`
   - Order write statuses:
     - `head.status == "0"` and `body.Status == 0` -> Success (`WriteStatus.SENT`).
     - `head.status == "-1"` or `"Server Unable to process your request"` / WCF XHTML
       `"Request Error"` -> Ambiguous server failure (`WriteStatus.EXECUTION_UNKNOWN`, 0 retries).
     - `body.Status == 1` with negative `RMSResponseCode` (e.g. `-15` `"Exchange is closed."`)
       or `body.Status == 2` (`"Invalid Input"`) -> `DEFINITE_REJECT`.
     - `body.Status == 9` or `"Token Expired"` -> Auth error (`DEFINITE_REJECT`).
2. V2 Historical Candles (`/V2/historical/...`):
   - Success: `{"status": "success", "data": {"candles": [...]}}`
   - Failure: `{"head": {"ResponseCode": "RPOpenAPI", "Status": 1}, "body": null}`.
"""

from __future__ import annotations

import contextlib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, ClassVar

from bt_api_base.adapter.errors import DeclarativeErrorTranslator
from bt_api_base.adapter.security import CredentialBinding, redact_sensitive_text
from bt_api_base.error import ErrorCategory, UnifiedError, UnifiedErrorCode
from bt_api_base.exceptions import RequestFailedError

__all__ = [
    "EMPTY_CUT_MESSAGES",
    "ClassifiedFivePaisaError",
    "FivePaisaErrorTranslator",
    "classify_5paisa_error",
    "extract_5paisa_error_from_exception",
    "is_5paisa_empty_cut_payload",
    "is_5paisa_payload_success",
    "redact_5paisa_mapping",
    "redact_5paisa_sensitive_data",
]

EMPTY_CUT_MESSAGES: frozenset[str] = frozenset(
    {
        "no data found for this client.",
        "no data found for this client",
        "no record found",
        "no record found.",
        "no order found for this client.",
        "no order found for this client",
        "no trade found for this client.",
        "no trade found for this client",
    }
)

_BEARER_RE = re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._~+/=-]+")
_BARE_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9._-]{4,}")
_QUERY_SECRET_RE = re.compile(
    r"(?i)((?:Value1|RequestToken|AccessToken|RefreshToken|VendorKey|EncryKey)=)[^&\s\"']+"
)
_QUOTED_SECRET_RE = re.compile(
    r"(?i)([\"'](?:AccessToken|access_token|RequestToken|request_token|RefreshToken|"
    r"refresh_token|EncryKey|encry_key|encryption_key|PIN|pin|TOTP|totp|VendorKey|"
    r"vendor_key|api_secret|passphrase|password|key|Key)[\"']\s*:\s*[\"'])([^\"']+)([\"'])"
)
_SENSITIVE_FIELD_NAMES: frozenset[str] = frozenset(
    {
        "accesstoken",
        "access_token",
        "requesttoken",
        "request_token",
        "refreshtoken",
        "refresh_token",
        "encrykey",
        "encry_key",
        "encryption_key",
        "pin",
        "totp",
        "key",
        "vendorkey",
        "vendor_key",
        "api_secret",
        "passphrase",
        "password",
        "authorization",
        "value1",
    }
)
_JSON_DECODER = json.JSONDecoder()


@dataclass(frozen=True, slots=True)
class ClassifiedFivePaisaError:
    """Structured classification of a 5paisa WCF or V2 failure payload."""

    code: str
    message: str
    category: ErrorCategory
    unified_code: UnifiedErrorCode
    is_auth_error: bool = False
    definite_reject: bool = False
    execution_unknown: bool = False


def _parse_rms_code(raw_rms: Any) -> int | None:
    """Parse numeric or string `RMSResponseCode` while rejecting `bool`."""
    if raw_rms is None or isinstance(raw_rms, bool):
        return None
    if isinstance(raw_rms, int):
        return raw_rms
    if isinstance(raw_rms, float):
        return int(raw_rms) if math.isfinite(raw_rms) else None
    text = str(raw_rms).strip()
    if not text or len(text) > 32:
        return None
    try:
        dec = Decimal(text)
    except InvalidOperation:
        return None
    if not dec.is_finite() or dec != dec.to_integral_value():
        return None
    return int(dec)


def redact_5paisa_sensitive_data(
    text: str,
    binding: CredentialBinding | None = None,
) -> str:
    """Redact Bearer JWTs, bare 3-part JWTs, WS/OAuth query secrets, WCF keys, and repr secrets."""
    redacted = redact_sensitive_text(text, binding) if binding is not None else text
    redacted = _BEARER_RE.sub(r"\1***REDACTED***", redacted)
    redacted = _BARE_JWT_RE.sub("***REDACTED_JWT***", redacted)
    redacted = _QUERY_SECRET_RE.sub(r"\1***REDACTED***", redacted)
    redacted = _QUOTED_SECRET_RE.sub(r"\1***REDACTED***\3", redacted)
    return redacted


def redact_5paisa_mapping(
    value: Any,
    binding: CredentialBinding | None = None,
) -> Any:
    """Recursively redact sensitive fields in raw 5paisa error payloads before attaching context."""
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for raw_key, raw_val in value.items():
            key_str = str(raw_key)
            if key_str.strip().lower() in _SENSITIVE_FIELD_NAMES and raw_val not in (None, ""):
                out[key_str] = "***REDACTED***"
            else:
                out[key_str] = redact_5paisa_mapping(raw_val, binding)
        return out
    if isinstance(value, list | tuple):
        return [redact_5paisa_mapping(item, binding) for item in value]
    if isinstance(value, str):
        return redact_5paisa_sensitive_data(value, binding)
    return value


def _get_ci(mapping: Mapping[str, Any], *names: str) -> Any:
    lower_map = {str(k).lower(): v for k, v in mapping.items()}
    for name in names:
        if name in mapping:
            return mapping[name]
        low = name.lower()
        if low in lower_map:
            return lower_map[low]
    return None


def _extract_head_and_body(
    payload: Mapping[str, Any],
) -> tuple[Mapping[str, Any], Mapping[str, Any] | None]:
    raw_head = _get_ci(payload, "head", "Head")
    head: Mapping[str, Any] = raw_head if isinstance(raw_head, Mapping) else {}
    raw_body = _get_ci(payload, "body", "Body")
    body: Mapping[str, Any] | None = raw_body if isinstance(raw_body, Mapping) else None
    return head, body


def is_5paisa_empty_cut_payload(payload: Any) -> bool:
    """Return True when a 5paisa read response signals an authoritative empty collection."""
    if not isinstance(payload, Mapping):
        return False
    head, body = _extract_head_and_body(payload)
    head_status = str(_get_ci(head, "status", "Status") or "0").strip()
    if head_status != "0" or body is None:
        return False
    msg = str(_get_ci(body, "Message", "message", "StatusDescription") or "").strip().lower()
    return msg in EMPTY_CUT_MESSAGES


def is_5paisa_payload_success(payload: Any, *, allow_empty_cut: bool = False) -> bool:
    """Return True when a 5paisa WCF or V2 Historical JSON payload succeeded."""
    if not isinstance(payload, Mapping):
        return False

    top_status = _get_ci(payload, "status")
    if isinstance(top_status, str) and "head" not in payload and "Head" not in payload:
        return top_status.strip().lower() in {"success", "ok", "0"}

    head, body = _extract_head_and_body(payload)
    head_status_raw = _get_ci(head, "status", "Status")
    if isinstance(head_status_raw, bool):
        return False
    head_status = str(head_status_raw).strip() if head_status_raw is not None else "0"
    if head_status not in {"0", "success", "Success", "SUCCESS"}:
        return False

    if body is None:
        return False

    body_status_raw = _get_ci(body, "Status", "status")
    if isinstance(body_status_raw, bool):
        return False
    rms_int = _parse_rms_code(_get_ci(body, "RMSResponseCode"))
    if body_status_raw is None:
        return not (rms_int is not None and rms_int < 0)

    body_status_str = str(body_status_raw).strip()
    if body_status_str in {"0", "success", "Success", "SUCCESS"}:
        return not (rms_int is not None and rms_int < 0)

    return bool(allow_empty_cut and is_5paisa_empty_cut_payload(payload))


def classify_5paisa_error(
    payload: Any,
    *,
    binding: CredentialBinding | None = None,
) -> ClassifiedFivePaisaError | None:
    """Classify a failed 5paisa WCF JSON, V2 JSON, or WCF XHTML response."""
    if isinstance(payload, str):
        text_low = payload.lower()
        safe_text = redact_5paisa_sensitive_data(payload.strip()[:240], binding)
        if "request error" in text_low or "<html" in text_low:
            return ClassifiedFivePaisaError(
                code="5P_WCF_REQUEST_ERROR",
                message=safe_text or "5paisa WCF Request Error XHTML response",
                category=ErrorCategory.API,
                unified_code=UnifiedErrorCode.API_ERROR,
                definite_reject=False,
                execution_unknown=True,
            )
        return None

    if not isinstance(payload, Mapping):
        return None
    if is_5paisa_payload_success(payload, allow_empty_cut=False):
        return None

    head, body = _extract_head_and_body(payload)
    head_status = str(_get_ci(head, "status", "Status") or "").strip()
    head_desc = str(_get_ci(head, "statusDescription", "Status_description") or "").strip()
    resp_code = str(_get_ci(head, "responseCode", "ResponseCode") or "").strip()

    body_status = str(_get_ci(body, "Status", "status") or "").strip() if body else ""
    body_msg = (
        str(_get_ci(body, "Message", "message", "Reason", "ErrMsg") or "").strip() if body else ""
    )
    rms_int = _parse_rms_code(_get_ci(body, "RMSResponseCode")) if body else None

    top_msg = str(_get_ci(payload, "message", "error") or "").strip()
    raw_msg = body_msg or head_desc or top_msg or "5paisa API request failed"
    safe_msg = redact_5paisa_sensitive_data(raw_msg, binding)
    msg_low = raw_msg.lower()

    # 1. Server / WCF ambiguous internal failures -> EXECUTION_UNKNOWN on writes
    if (
        head_status == "-1"
        or body_status == "-1"
        or "server unable to process" in msg_low
        or "error while processing" in msg_low
        or "internal server error" in msg_low
        or "timeout" in msg_low
    ):
        code = f"5P_SERVER_{head_status or body_status or 'ERR'}"
        return ClassifiedFivePaisaError(
            code=code,
            message=safe_msg,
            category=ErrorCategory.SYSTEM,
            unified_code=UnifiedErrorCode.INTERNAL_ERROR,
            definite_reject=False,
            execution_unknown=True,
        )

    # 2. Authentication / expired session (`Status == 9`, `"Token Expired."`, `"Invalid Session"`)
    if (
        body_status == "9"
        or head_status == "9"
        or "token expired" in msg_low
        or "invalid session" in msg_low
        or "session expired" in msg_low
    ):
        return ClassifiedFivePaisaError(
            code="5P_SESSION_EXPIRED",
            message=safe_msg,
            category=ErrorCategory.AUTH,
            unified_code=UnifiedErrorCode.SESSION_EXPIRED,
            is_auth_error=True,
            definite_reject=True,
            execution_unknown=False,
        )

    if (
        "invalid token" in msg_low
        or "unauthorized" in msg_low
        or "invalid key" in msg_low
        or "check url or key" in msg_low
        or "encryption key" in msg_low
    ):
        return ClassifiedFivePaisaError(
            code="5P_INVALID_API_KEY",
            message=safe_msg,
            category=ErrorCategory.AUTH,
            unified_code=UnifiedErrorCode.INVALID_API_KEY,
            is_auth_error=True,
            definite_reject=True,
            execution_unknown=False,
        )

    # 3. Rate limit
    if "rate limit" in msg_low or "too many requests" in msg_low:
        return ClassifiedFivePaisaError(
            code="5P_RATE_LIMIT",
            message=safe_msg,
            category=ErrorCategory.RATE_LIMIT,
            unified_code=UnifiedErrorCode.RATE_LIMIT_EXCEEDED,
            definite_reject=True,
            execution_unknown=False,
        )

    # 4. RMS rejection (e.g. `RMSResponseCode: -15` or `"-15"` `"Exchange is closed."`)
    if rms_int is not None and rms_int < 0:
        code = f"5P_RMS_{rms_int}"
        if "exchange is closed" in msg_low or "market is closed" in msg_low:
            u_code = UnifiedErrorCode.MARKET_CLOSED
        elif "margin" in msg_low or "insufficient" in msg_low or "fund" in msg_low:
            u_code = UnifiedErrorCode.INSUFFICIENT_MARGIN
        else:
            u_code = UnifiedErrorCode.INVALID_ORDER
        return ClassifiedFivePaisaError(
            code=code,
            message=safe_msg,
            category=ErrorCategory.BUSINESS,
            unified_code=u_code,
            definite_reject=True,
            execution_unknown=False,
        )

    # 5. Definite validation / input / business rejection (`Status == 1` or `Status == 2`)
    if body_status in {"1", "2"} or head_status in {"1", "2"}:
        st_tag = body_status or head_status
        prefix = resp_code or "5P"
        is_param = st_tag == "2"
        return ClassifiedFivePaisaError(
            code=f"{prefix}_STATUS_{st_tag}",
            message=safe_msg,
            category=ErrorCategory.VALIDATION if is_param else ErrorCategory.BUSINESS,
            unified_code=(
                UnifiedErrorCode.INVALID_PARAMETER if is_param else UnifiedErrorCode.INVALID_ORDER
            ),
            definite_reject=True,
            execution_unknown=False,
        )

    return ClassifiedFivePaisaError(
        code=resp_code or "5P_ERROR",
        message=safe_msg,
        category=ErrorCategory.API,
        unified_code=UnifiedErrorCode.API_ERROR,
        definite_reject=False,
        execution_unknown=True,
    )


def extract_5paisa_error_from_exception(
    exc: Exception,
    *,
    binding: CredentialBinding | None = None,
) -> ClassifiedFivePaisaError | None:
    """Extract a structured 5paisa error from `RequestFailedError` text via `raw_decode`."""
    body_text = getattr(exc, "response_text", None) or getattr(exc, "body", None) or str(exc)
    if isinstance(body_text, str):
        stripped = body_text.strip()
        idx = stripped.find("{")
        while idx >= 0:
            with contextlib.suppress(Exception):
                parsed, _end = _JSON_DECODER.raw_decode(stripped, idx)
                if isinstance(parsed, Mapping):
                    classified = classify_5paisa_error(parsed, binding=binding)
                    if classified is not None:
                        return classified
            idx = stripped.find("{", idx + 1)
        if "request error" in stripped.lower() or "<html" in stripped.lower():
            return classify_5paisa_error(stripped, binding=binding)

    status_code = (
        getattr(exc, "status_code", None)
        if isinstance(exc, RequestFailedError)
        else getattr(exc, "status_code", None)
    )
    if status_code is not None and not isinstance(status_code, bool):
        sc = int(status_code)
        safe_msg = redact_5paisa_sensitive_data(str(exc), binding)
        if sc in {401, 403}:
            return ClassifiedFivePaisaError(
                code=f"HTTP_{sc}",
                message=safe_msg,
                category=ErrorCategory.AUTH,
                unified_code=UnifiedErrorCode.INVALID_API_KEY,
                is_auth_error=True,
                definite_reject=True,
            )
        if sc == 429:
            return ClassifiedFivePaisaError(
                code="HTTP_429",
                message=safe_msg,
                category=ErrorCategory.RATE_LIMIT,
                unified_code=UnifiedErrorCode.RATE_LIMIT_EXCEEDED,
                definite_reject=True,
            )
        if sc >= 500 or sc == 408:
            return ClassifiedFivePaisaError(
                code=f"HTTP_{sc}",
                message=safe_msg,
                category=ErrorCategory.SYSTEM,
                unified_code=UnifiedErrorCode.INTERNAL_ERROR,
                execution_unknown=True,
            )
    return None


class FivePaisaErrorTranslator(DeclarativeErrorTranslator):
    """`DeclarativeErrorTranslator` registered on `VenuePluginManifest.error_translator_ref`."""

    ERROR_MAP: ClassVar[dict[Any, tuple[UnifiedErrorCode | None, str]]] = {
        "0": (None, "Success"),
        "5P_SESSION_EXPIRED": (UnifiedErrorCode.SESSION_EXPIRED, "Token Expired"),
        "5P_INVALID_API_KEY": (UnifiedErrorCode.INVALID_API_KEY, "Invalid API Key"),
        "5P_RATE_LIMIT": (UnifiedErrorCode.RATE_LIMIT_EXCEEDED, "Rate Limit Exceeded"),
        "5P_WCF_REQUEST_ERROR": (UnifiedErrorCode.API_ERROR, "5paisa WCF Request Error"),
    }

    @classmethod
    def translate(cls, raw_error: dict[str, Any], venue: str = "5PAISA") -> UnifiedError | None:
        if not isinstance(raw_error, Mapping):
            return UnifiedError(
                code=UnifiedErrorCode.INTERNAL_ERROR,
                category=ErrorCategory.SYSTEM,
                venue=venue,
                message="Malformed non-mapping 5paisa response",
            )
        if is_5paisa_payload_success(raw_error, allow_empty_cut=False):
            return None
        classified = classify_5paisa_error(raw_error)
        if classified is not None:
            return UnifiedError(
                code=classified.unified_code,
                category=classified.category,
                venue=venue,
                message=classified.message,
                original_error=f"{classified.code}: {classified.message}",
                context={"raw_response": redact_5paisa_mapping(raw_error)},
            )
        return super().translate(redact_5paisa_mapping(raw_error), venue)
