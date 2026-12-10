"""Official 5paisa Xstream authentication, WCF envelope & daily 23:59 IST expiry rules.

Grounded in official 5paisa Xstream documentation & `py5paisa`:
- OAuth Login (`https://xstream.5paisa.com/dev-docs/user-authentication-system/oauth-login`):
  `https://dev-openapi.5paisa.com/WebVendorLogin/VLogin/Index?VendorKey=<Key>&ResponseURL=<URL>&State=<State>`
  Callback query returns `?RequestToken=<token>&state=<state>` (valid for 60 minutes).
- TOTP Headless Login (`POST /VendorsAPI/Service1.svc/TOTPLogin`):
  `{"head": {"Key": "<app_key>"}, "body": {"Email_ID": "...", "TOTP": "...", "PIN": "..."}}`
  Returns `body.RequestToken`.
- Exchange RequestToken for AccessToken
  (`https://xstream.5paisa.com/dev-docs/user-authentication-system/access-token`):
  `POST /VendorsAPI/Service1.svc/GetAccessToken` with
  `{"head": {"Key": "<key>"}, "body": {"RequestToken": "...", "EncryKey": "...", "UserId": "..."}}`
  Returns `body.AccessToken`, `body.ClientCode`, `body.RefreshToken`.
  Official expiry rule: access tokens expire at 11:59 PM IST on the day generated.
- Authenticated REST requests:
  - Header: `Content-Type: application/json` and `Authorization: Bearer <access_token>`
    (the legacy invented `"5Paisa-ClientCode"` header has been removed).
  - WCF JSON envelope: `{"head": {"key": "<app_key>"}, "body": {...}}`.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta, timezone
from typing import Any, Literal
from urllib.parse import parse_qs, urlencode, urlparse, urlsplit

from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.contracts.errors import ContractError

from bt_api_5paisa.endpoints import (
    FIVEPAISA_LIVE_OAUTH_LOGIN_URL,
    FIVEPAISA_PAPER_MOCK_OAUTH_URL,
    FivePaisaEnvironment,
    validate_5paisa_environment_url,
)

__all__ = [
    "IST_TIMEZONE",
    "build_5paisa_headers",
    "build_5paisa_wcf_envelope",
    "build_access_token_payload",
    "build_oauth_login_url",
    "build_totp_login_payload",
    "decode_5paisa_jwt_claims",
    "extract_5paisa_credentials",
    "extract_jwt_issued_at_utc",
    "extract_jwt_redirect_server",
    "extract_request_token_from_redirect",
    "has_exchangeable_request_token",
    "has_headless_totp_session_credentials",
    "has_totp_login_credentials",
    "has_usable_5paisa_session",
    "is_token_expired_by_ist_day_end",
    "normalize_bearer_token",
    "validate_no_control_chars",
]

IST_TIMEZONE = timezone(timedelta(hours=5, minutes=30), name="IST")


def validate_no_control_chars(value: str, *, field_name: str) -> str:
    """Reject CR/LF/NUL/tab control characters BEFORE stripping whitespace."""
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ContractError(f"[5PAISA] Control characters are forbidden in {field_name}")
    return value


def normalize_bearer_token(raw_token: str) -> str:
    """Strip optional `Bearer ` / `bearer ` prefix and reject internal whitespace/control chars."""
    checked = validate_no_control_chars(raw_token, field_name="access_token")
    cleaned = checked.strip()
    if cleaned.lower().startswith("bearer "):
        cleaned = cleaned[7:].strip()
    if not cleaned or any(ch.isspace() for ch in cleaned):
        raise ContractError("[5PAISA] Malformed access_token (empty or contains whitespace)")
    return cleaned


def decode_5paisa_jwt_claims(token: str) -> dict[str, Any]:
    """Decode unverified JWT payload claims (e.g. `exp`, `RedirectServer`) when token is a JWT."""
    parts = token.split(".")
    if len(parts) != 3 or not parts[1]:
        return {}
    segment = parts[1]
    padded = segment + ("=" * (-len(segment) % 4))
    try:
        raw_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
        parsed = json.loads(raw_bytes.decode("utf-8"))
        return dict(parsed) if isinstance(parsed, Mapping) else {}
    except Exception:
        return {}


def extract_jwt_redirect_server(token: str | None) -> str | None:
    """Extract `RedirectServer` (`'A'`, `'B'`, or `'C'`) from 5paisa JWT access token if present."""
    if not token:
        return None
    claims = decode_5paisa_jwt_claims(token)
    val = claims.get("RedirectServer")
    if isinstance(val, str) and val.strip().upper() in {"A", "B", "C"}:
        return val.strip().upper()
    return None


def extract_jwt_issued_at_utc(token: str | None) -> datetime | None:
    """Extract numeric `iat` claim as UTC `datetime` when present on a 5paisa JWT."""
    if not token:
        return None
    claims = decode_5paisa_jwt_claims(token)
    iat_val = claims.get("iat")
    if isinstance(iat_val, int | float) and not isinstance(iat_val, bool) and float(iat_val) > 0:
        try:
            return datetime.fromtimestamp(float(iat_val), tz=UTC)
        except (OSError, OverflowError, ValueError):
            return None
    return None


def is_token_expired_by_ist_day_end(
    issued_at_utc: datetime,
    *,
    now_utc: datetime | None = None,
    access_token: str | None = None,
) -> bool:
    """Return True if JWT `exp` has passed OR IST calendar date rolled past 23:59:59 IST.

    Official 5paisa Access Token rule:
    `"The lifespan of an access token is limited till 11:59 PM on the day it is generated."`
    """
    current_utc = (
        now_utc.astimezone(UTC)
        if now_utc is not None and now_utc.tzinfo is not None
        else (now_utc.replace(tzinfo=UTC) if now_utc is not None else datetime.now(UTC))
    )
    eff_issued_utc = (
        issued_at_utc.astimezone(UTC)
        if issued_at_utc.tzinfo is not None
        else issued_at_utc.replace(tzinfo=UTC)
    )
    if access_token:
        claims = decode_5paisa_jwt_claims(access_token)
        exp_val = claims.get("exp")
        if (
            isinstance(exp_val, int | float)
            and not isinstance(exp_val, bool)
            and current_utc.timestamp() >= float(exp_val)
        ):
            return True
        jwt_iat = extract_jwt_issued_at_utc(access_token)
        if jwt_iat is not None and jwt_iat < eff_issued_utc:
            eff_issued_utc = jwt_iat

    issued = eff_issued_utc.astimezone(IST_TIMEZONE)
    current_ist = current_utc.astimezone(IST_TIMEZONE)
    if current_ist.date() > issued.date():
        return True
    # Also treat 23:59:59+ IST on the same calendar day as expired
    day_end_ist = issued.replace(hour=23, minute=59, second=59, microsecond=0)
    return current_ist > day_end_ist


def _pick_first_str(source: Mapping[str, Any], keys: tuple[str, ...]) -> str:
    for key in keys:
        val = source.get(key)
        if val is not None:
            raw_text = validate_no_control_chars(str(val), field_name=key)
            if raw_text.strip():
                return raw_text.strip()
    return ""


def extract_5paisa_credentials(source: Mapping[str, Any]) -> CredentialBinding:
    """Extract and validate 5paisa credential slots into a redaction-safe `CredentialBinding`."""
    app_key_raw = _pick_first_str(
        source, ("app_key", "user_key", "vendor_key", "api_key", "public_key")
    )
    app_key = validate_no_control_chars(app_key_raw, field_name="app_key") if app_key_raw else None

    enc_key_raw = _pick_first_str(
        source, ("encryption_key", "encry_key", "api_secret", "private_key", "secret_key")
    )
    enc_key = (
        validate_no_control_chars(enc_key_raw, field_name="encryption_key") if enc_key_raw else None
    )

    pin_raw = _pick_first_str(source, ("pin", "passphrase", "password"))
    pin = validate_no_control_chars(pin_raw, field_name="pin") if pin_raw else None

    access_raw = _pick_first_str(source, ("access_token", "jwt_token", "bearer_token", "token"))
    access_token = normalize_bearer_token(access_raw) if access_raw else ""

    req_tok_raw = _pick_first_str(source, ("request_token",))
    req_tok = (
        validate_no_control_chars(req_tok_raw, field_name="request_token") if req_tok_raw else ""
    )

    totp_raw = _pick_first_str(source, ("totp",))
    totp = validate_no_control_chars(totp_raw, field_name="totp") if totp_raw else ""

    refresh_raw = _pick_first_str(source, ("refresh_token",))
    refresh_tok = (
        validate_no_control_chars(refresh_raw, field_name="refresh_token") if refresh_raw else ""
    )

    client_code_raw = _pick_first_str(source, ("client_code", "clientcode", "email_id"))
    client_code = (
        validate_no_control_chars(client_code_raw.upper(), field_name="client_code")
        if client_code_raw
        else ""
    )

    user_id_raw = _pick_first_str(source, ("user_id", "userid", "app_user_id"))
    user_id = validate_no_control_chars(user_id_raw, field_name="user_id") if user_id_raw else ""

    app_name_raw = _pick_first_str(source, ("app_name",))
    app_source_raw = _pick_first_str(source, ("app_source",))

    extra_secrets: dict[str, str] = {}
    if access_token:
        extra_secrets["access_token"] = access_token
    if req_tok:
        extra_secrets["request_token"] = req_tok
    if enc_key:
        extra_secrets["encryption_key"] = enc_key
    if pin:
        extra_secrets["pin"] = pin
    if totp:
        extra_secrets["totp"] = totp
    if refresh_tok:
        extra_secrets["refresh_token"] = refresh_tok

    public_meta: dict[str, str] = {}
    if client_code:
        public_meta["client_code"] = client_code
    if user_id:
        public_meta["user_id"] = user_id
    if app_name_raw:
        public_meta["app_name"] = validate_no_control_chars(app_name_raw, field_name="app_name")
    if app_source_raw:
        public_meta["app_source"] = validate_no_control_chars(
            app_source_raw, field_name="app_source"
        )

    redirect_srv = extract_jwt_redirect_server(access_token)
    if redirect_srv:
        public_meta["redirect_server"] = redirect_srv

    return CredentialBinding(
        venue="5PAISA",
        api_key=app_key,
        api_secret=enc_key,
        passphrase=pin,
        extra_secrets=extra_secrets,
        public_metadata=public_meta,
    )


def has_usable_5paisa_session(binding: CredentialBinding) -> bool:
    """Return True when `app_key`, `access_token`, and `client_code` are all populated."""
    return bool(
        binding.api_key
        and binding.extra_secrets.get("access_token")
        and binding.public_metadata.get("client_code")
    )


def has_exchangeable_request_token(binding: CredentialBinding) -> bool:
    """Return True when `app_key`, `request_token`, `encryption_key`, and `user_id` exist."""
    return bool(
        binding.api_key
        and binding.extra_secrets.get("request_token")
        and (binding.api_secret or binding.extra_secrets.get("encryption_key"))
        and binding.public_metadata.get("user_id")
    )


def has_totp_login_credentials(binding: CredentialBinding) -> bool:
    """Return True when `app_key`, `client_code`, `pin`, and `totp` are available."""
    return bool(
        binding.api_key
        and binding.public_metadata.get("client_code")
        and (binding.passphrase or binding.extra_secrets.get("pin"))
        and binding.extra_secrets.get("totp")
    )


def has_headless_totp_session_credentials(binding: CredentialBinding) -> bool:
    """Return True when full two-step headless `TOTPLogin -> GetAccessToken` slots exist."""
    return bool(
        has_totp_login_credentials(binding)
        and (binding.api_secret or binding.extra_secrets.get("encryption_key"))
        and binding.public_metadata.get("user_id")
    )


def build_5paisa_headers(
    binding: CredentialBinding,
    *,
    include_authorization: bool = True,
) -> dict[str, str]:
    """Build official 5paisa Xstream HTTP JSON headers (no invented custom headers)."""
    headers: dict[str, str] = {
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    if include_authorization:
        raw_tok = binding.extra_secrets.get("access_token", "")
        validate_no_control_chars(raw_tok, field_name="access_token")
        token = raw_tok.strip()
        if not token:
            raise ContractError("[5PAISA] Missing access_token for authenticated REST request")
        headers["Authorization"] = f"Bearer {normalize_bearer_token(token)}"
    return headers


def build_5paisa_wcf_envelope(
    binding: CredentialBinding,
    body: Mapping[str, Any],
    *,
    head_key_field: Literal["key", "Key"] = "key",
) -> dict[str, Any]:
    """Wrap request `body` in official 5paisa WCF `{"head": {"key": "<app_key>"}, "body": ...}`."""
    raw_key = binding.api_key or ""
    validate_no_control_chars(raw_key, field_name="app_key")
    app_key = raw_key.strip()
    if not app_key:
        raise ContractError("[5PAISA] Missing app_key (User Key) for WCF request envelope")
    return {
        "head": {head_key_field: app_key},
        "body": dict(body),
    }


def _validate_oauth_redirect_uri(
    redirect_url: str,
    *,
    environment: FivePaisaEnvironment,
) -> str:
    checked = validate_no_control_chars(redirect_url, field_name="redirect_url")
    cleaned = checked.strip()
    parts = urlsplit(cleaned)
    scheme = (parts.scheme or "").lower()
    host = (parts.hostname or "").lower()
    if scheme not in {"https", "http"} or not host:
        raise ContractError(
            f"[5PAISA] OAuth redirect_url must be an https/http URL with host, got {redirect_url!r}"
        )
    if parts.username is not None or parts.password is not None or parts.fragment:
        raise ContractError(
            "[5PAISA] OAuth redirect_url must not contain userinfo credentials or #fragment"
        )
    if environment == "live" and scheme != "https" and host not in {"localhost", "127.0.0.1"}:
        raise ContractError("[5PAISA] Live OAuth redirect_url must use https:// (or localhost)")
    return cleaned


def build_oauth_login_url(
    vendor_key: str,
    *,
    redirect_url: str | None = None,
    state: str | None = None,
    environment: FivePaisaEnvironment = "live",
    base_login_url: str | None = None,
) -> str:
    """Build official 5paisa OAuth WebVendorLogin URL (`VendorKey`, `ResponseURL`, `State`)."""
    vk = validate_no_control_chars(vendor_key, field_name="vendor_key").strip()
    if not vk:
        raise ContractError("[5PAISA] vendor_key (app_key) is required for OAuth login URL")
    if base_login_url is not None and base_login_url.strip():
        root = validate_5paisa_environment_url(
            environment,
            base_login_url,
            label="oauth_login_url",
            expected_scheme="https",
        )
    else:
        root = (
            FIVEPAISA_LIVE_OAUTH_LOGIN_URL
            if environment == "live"
            else FIVEPAISA_PAPER_MOCK_OAUTH_URL
        )
    query: dict[str, str] = {"VendorKey": vk}
    if redirect_url is not None:
        validate_no_control_chars(redirect_url, field_name="redirect_url")
        if redirect_url.strip():
            query["ResponseURL"] = _validate_oauth_redirect_uri(
                redirect_url, environment=environment
            )
    if state is not None:
        checked_state = validate_no_control_chars(state, field_name="state")
        if checked_state.strip():
            query["State"] = checked_state.strip()
    return f"{root}?{urlencode(query)}"


def extract_request_token_from_redirect(redirect_url: str) -> dict[str, str]:
    """Parse `?RequestToken=<token>&state=<state>` from 5paisa OAuth redirect callback URL."""
    checked_url = validate_no_control_chars(redirect_url, field_name="redirect_url")
    parsed = urlparse(checked_url.strip())
    if parsed.scheme and parsed.scheme.lower() not in {"https", "http"}:
        raise ContractError(
            f"[5PAISA] Invalid OAuth callback URL scheme {parsed.scheme!r} in {redirect_url!r}"
        )
    qs = parse_qs(parsed.query)
    req_tok_vals = qs.get("RequestToken") or qs.get("requestToken") or qs.get("request_token")
    if not req_tok_vals:
        raise ContractError(
            "[5PAISA] OAuth redirect URL does not contain a non-empty RequestToken parameter"
        )
    raw_tok = validate_no_control_chars(req_tok_vals[0], field_name="RequestToken")
    req_tok = raw_tok.strip()
    if not req_tok or any(ch.isspace() for ch in req_tok):
        raise ContractError(
            "[5PAISA] OAuth redirect URL contains an empty or whitespace-tainted RequestToken"
        )
    out: dict[str, str] = {"request_token": req_tok}
    state_vals = qs.get("State") or qs.get("state")
    if state_vals:
        raw_st = validate_no_control_chars(state_vals[0], field_name="state")
        if raw_st.strip():
            out["state"] = raw_st.strip()
    return out


def build_totp_login_payload(
    binding: CredentialBinding,
    *,
    client_code: str | None = None,
    totp: str | None = None,
    pin: str | None = None,
) -> dict[str, Any]:
    """Build official `POST /VendorsAPI/Service1.svc/TOTPLogin` JSON payload."""
    raw_cc = (
        client_code
        if client_code is not None
        else (binding.public_metadata.get("client_code") or "")
    )
    raw_totp = totp if totp is not None else (binding.extra_secrets.get("totp") or "")
    raw_pin = (
        pin if pin is not None else (binding.passphrase or binding.extra_secrets.get("pin") or "")
    )
    cc = validate_no_control_chars(raw_cc, field_name="Email_ID").strip()
    totp_val = validate_no_control_chars(raw_totp, field_name="TOTP").strip()
    pin_val = validate_no_control_chars(raw_pin, field_name="PIN").strip()
    if not cc or not totp_val or not pin_val:
        raise ContractError("[5PAISA] TOTPLogin requires client_code (Email_ID), totp, and pin")
    return build_5paisa_wcf_envelope(
        binding,
        {
            "Email_ID": cc,
            "TOTP": totp_val,
            "PIN": pin_val,
        },
        head_key_field="Key",
    )


def build_access_token_payload(
    binding: CredentialBinding,
    *,
    request_token: str | None = None,
    encryption_key: str | None = None,
    user_id: str | None = None,
) -> dict[str, Any]:
    """Build official `POST /VendorsAPI/Service1.svc/GetAccessToken` JSON payload."""
    raw_rt = (
        request_token
        if request_token is not None
        else (binding.extra_secrets.get("request_token") or "")
    )
    raw_enc = (
        encryption_key
        if encryption_key is not None
        else (binding.api_secret or binding.extra_secrets.get("encryption_key") or "")
    )
    raw_uid = user_id if user_id is not None else (binding.public_metadata.get("user_id") or "")
    rt = validate_no_control_chars(raw_rt, field_name="RequestToken").strip()
    enc = validate_no_control_chars(raw_enc, field_name="EncryKey").strip()
    uid = validate_no_control_chars(raw_uid, field_name="UserId").strip()
    if not rt or not enc or not uid:
        raise ContractError(
            "[5PAISA] GetAccessToken requires request_token, encryption_key, and user_id"
        )
    return build_5paisa_wcf_envelope(
        binding,
        {
            "RequestToken": rt,
            "EncryKey": enc,
            "UserId": uid,
        },
        head_key_field="Key",
    )
