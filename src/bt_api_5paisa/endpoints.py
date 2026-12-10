"""Strict environment & endpoint profile resolution for 5paisa Xstream (`5PAISA___STK`)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal
from urllib.parse import urlsplit

from bt_api_base.contracts.errors import ContractError

FivePaisaEnvironment = Literal["live", "paper"]

_LIVE_DOMAIN = "5paisa.com"
_MOCK_DOMAIN = "5paisa.local"

FIVEPAISA_LIVE_REST_BASE_URL = f"https://openapi.{_LIVE_DOMAIN}"
FIVEPAISA_LIVE_OAUTH_LOGIN_URL = f"https://dev-openapi.{_LIVE_DOMAIN}/WebVendorLogin/VLogin/Index"
FIVEPAISA_LIVE_SCRIP_MASTER_URL = (
    f"{FIVEPAISA_LIVE_REST_BASE_URL}/VendorsAPI/Service1.svc/ScripMaster/segment/All"
)
FIVEPAISA_LIVE_WS_URLS_BY_REDIRECT: dict[str, str] = {
    "A": f"wss://aopenfeed.{_LIVE_DOMAIN}/feeds/api/chat",
    "B": f"wss://bopenfeed.{_LIVE_DOMAIN}/feeds/api/chat",
    "C": f"wss://openfeed.{_LIVE_DOMAIN}/feeds/api/chat",
}

FIVEPAISA_PAPER_MOCK_REST_BASE_URL = f"https://mock.{_MOCK_DOMAIN}"
FIVEPAISA_PAPER_MOCK_OAUTH_URL = f"{FIVEPAISA_PAPER_MOCK_REST_BASE_URL}/WebVendorLogin/VLogin/Index"
FIVEPAISA_PAPER_MOCK_SCRIP_MASTER_URL = (
    f"{FIVEPAISA_PAPER_MOCK_REST_BASE_URL}/VendorsAPI/Service1.svc/ScripMaster/segment/All"
)
FIVEPAISA_PAPER_MOCK_WS_URL = f"wss://mock.{_MOCK_DOMAIN}/feeds/api/chat"

__all__ = [
    "FIVEPAISA_LIVE_OAUTH_LOGIN_URL",
    "FIVEPAISA_LIVE_REST_BASE_URL",
    "FIVEPAISA_LIVE_SCRIP_MASTER_URL",
    "FIVEPAISA_LIVE_WS_URLS_BY_REDIRECT",
    "FIVEPAISA_PAPER_MOCK_OAUTH_URL",
    "FIVEPAISA_PAPER_MOCK_REST_BASE_URL",
    "FIVEPAISA_PAPER_MOCK_SCRIP_MASTER_URL",
    "FIVEPAISA_PAPER_MOCK_WS_URL",
    "FivePaisaEndpointProfile",
    "FivePaisaEnvironment",
    "parse_5paisa_environment",
    "resolve_5paisa_endpoint_profile",
    "resolve_5paisa_ws_base_url",
    "validate_5paisa_environment_url",
]


@dataclass(frozen=True, slots=True)
class FivePaisaEndpointProfile:
    """Resolved endpoint URLs for a concrete 5paisa Xstream environment."""

    environment: FivePaisaEnvironment
    rest_base_url: str
    oauth_login_url: str
    market_ws_url: str
    scrip_master_url: str

    @property
    def is_live(self) -> bool:
        return self.environment == "live"

    @property
    def is_paper(self) -> bool:
        return self.environment == "paper"


def parse_5paisa_environment(
    environment: str | None = None,
    *,
    paper: bool | None = None,
) -> FivePaisaEnvironment:
    """Normalize environment string / `paper` flag fail-closed."""
    if environment is not None:
        raw_env = str(environment)
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw_env):
            raise ContractError("[5PAISA] environment contains illegal control characters")
        if raw_env.strip():
            token = raw_env.strip().lower()
            if token in {"live", "prod", "production"}:
                if paper is True:
                    raise ContractError(
                        "[5PAISA] Conflicting config: paper=True with environment='live'"
                    )
                return "live"
            if token in {"paper", "local_paper", "mock", "paper_mock"}:
                if paper is False:
                    raise ContractError(
                        "[5PAISA] Conflicting config: paper=False with environment='paper'"
                    )
                return "paper"
            raise ContractError(
                f"[5PAISA] Unsupported or unavailable broker environment {environment!r}; "
                "5paisa Xstream has no public UAT trading server—use 'live' or 'paper'"
            )

    if paper is False:
        return "live"
    return "paper"


def validate_5paisa_environment_url(
    environment: FivePaisaEnvironment,
    url: str,
    *,
    label: str = "rest_base_url",
    expected_scheme: Literal["https", "wss"] | None = None,
) -> str:
    """Ensure a configured URL matches `environment` and expected TLS scheme (`https` vs `wss`)."""
    raw_url = str(url or "")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw_url):
        raise ContractError(f"[5PAISA] {label} contains illegal control characters")
    cleaned = raw_url.strip()
    if not cleaned:
        raise ContractError(f"[5PAISA] {label} must not be empty")

    for legacy_suffix in ("/VendorsAPI/Service1.svc/", "/VendorsAPI/Service1.svc"):
        if cleaned.lower().endswith(legacy_suffix.lower()):
            cleaned = cleaned[: -len(legacy_suffix)]
            break
    cleaned = cleaned.rstrip("/")

    parts = urlsplit(cleaned)
    scheme = (parts.scheme or "").lower()
    host = (parts.hostname or "").lower()
    try:
        port = parts.port
    except ValueError as exc:
        raise ContractError(f"[5PAISA] Invalid port in {label} URL: {url!r}") from exc

    allowed_schemes = {expected_scheme} if expected_scheme is not None else {"https", "wss"}
    if (
        scheme not in allowed_schemes
        or not host
        or parts.username
        or parts.password
        or parts.query
        or parts.fragment
    ):
        raise ContractError(f"[5PAISA] Invalid TLS {label} URL: {url!r}")

    is_mock_host = host.endswith(f".{_MOCK_DOMAIN}") or host == _MOCK_DOMAIN
    is_live_host = host.endswith(f".{_LIVE_DOMAIN}") or host == _LIVE_DOMAIN

    if environment == "paper":
        if is_live_host or not is_mock_host:
            raise ContractError(
                f"[5PAISA] Environment 'paper' refuses non-mock {label} host {host!r}"
            )
    else:
        if is_mock_host or not is_live_host:
            raise ContractError(
                f"[5PAISA] Environment 'live' refuses untrusted non-5paisa {label} host {host!r}"
            )
        if port not in (None, 443):
            raise ContractError(
                f"[5PAISA] Environment 'live' refuses non-443 port {port} in {label}"
            )
    return cleaned


def resolve_5paisa_ws_base_url(
    *,
    environment: FivePaisaEnvironment = "live",
    redirect_server: str | None = None,
    custom_ws_url: str | None = None,
) -> str:
    """Resolve streaming WebSocket base URL, honoring JWT `RedirectServer` (`A`/`B`/`C`)."""
    if custom_ws_url is not None:
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in str(custom_ws_url)):
            raise ContractError("[5PAISA] custom_ws_url contains illegal control characters")
        if custom_ws_url.strip():
            return validate_5paisa_environment_url(
                environment,
                custom_ws_url,
                label="custom_ws_url",
                expected_scheme="wss",
            )
    if environment == "paper":
        return FIVEPAISA_PAPER_MOCK_WS_URL
    code = (redirect_server or "C").strip().upper()
    return FIVEPAISA_LIVE_WS_URLS_BY_REDIRECT.get(code, FIVEPAISA_LIVE_WS_URLS_BY_REDIRECT["C"])


def resolve_5paisa_endpoint_profile(
    *,
    environment: str | None = None,
    paper: bool | None = None,
    redirect_server: str | None = None,
    custom_rest_url: str | None = None,
    custom_ws_url: str | None = None,
    custom_scrip_master_url: str | None = None,
) -> FivePaisaEndpointProfile:
    """Resolve and validate the complete 5paisa Xstream URL profile."""
    env = parse_5paisa_environment(environment, paper=paper)
    if custom_rest_url is not None and any(
        ord(ch) < 32 or ord(ch) == 127 for ch in str(custom_rest_url)
    ):
        raise ContractError("[5PAISA] custom_rest_url contains illegal control characters")
    if custom_scrip_master_url is not None and any(
        ord(ch) < 32 or ord(ch) == 127 for ch in str(custom_scrip_master_url)
    ):
        raise ContractError("[5PAISA] custom_scrip_master_url contains illegal control characters")
    default_rest = (
        FIVEPAISA_LIVE_REST_BASE_URL if env == "live" else FIVEPAISA_PAPER_MOCK_REST_BASE_URL
    )
    rest_url = validate_5paisa_environment_url(
        env,
        custom_rest_url if (custom_rest_url and custom_rest_url.strip()) else default_rest,
        label="custom_rest_url"
        if (custom_rest_url and custom_rest_url.strip())
        else "rest_base_url",
        expected_scheme="https",
    )
    ws_url = resolve_5paisa_ws_base_url(
        environment=env,
        redirect_server=redirect_server,
        custom_ws_url=custom_ws_url,
    )
    if custom_scrip_master_url is not None and custom_scrip_master_url.strip():
        scrip_url = validate_5paisa_environment_url(
            env,
            custom_scrip_master_url,
            label="custom_scrip_master_url",
            expected_scheme="https",
        )
    elif custom_rest_url is not None and custom_rest_url.strip():
        scrip_url = f"{rest_url}/VendorsAPI/Service1.svc/ScripMaster/segment/All"
    else:
        scrip_url = (
            FIVEPAISA_LIVE_SCRIP_MASTER_URL
            if env == "live"
            else FIVEPAISA_PAPER_MOCK_SCRIP_MASTER_URL
        )

    oauth_url = FIVEPAISA_LIVE_OAUTH_LOGIN_URL if env == "live" else FIVEPAISA_PAPER_MOCK_OAUTH_URL
    return FivePaisaEndpointProfile(
        environment=env,
        rest_base_url=rest_url,
        oauth_login_url=oauth_url,
        market_ws_url=ws_url,
        scrip_master_url=scrip_url,
    )
