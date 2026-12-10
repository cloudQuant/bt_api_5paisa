"""Tests for strict `live`/`paper` endpoint isolation, OAuth/TOTP auth, & 23:59 IST expiry."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_5paisa.auth import (
    build_5paisa_headers,
    build_5paisa_wcf_envelope,
    build_oauth_login_url,
    extract_5paisa_credentials,
    extract_jwt_redirect_server,
    extract_request_token_from_redirect,
    is_token_expired_by_ist_day_end,
)
from bt_api_5paisa.endpoints import (
    FIVEPAISA_LIVE_REST_BASE_URL,
    FIVEPAISA_PAPER_MOCK_REST_BASE_URL,
    parse_5paisa_environment,
    resolve_5paisa_endpoint_profile,
    resolve_5paisa_ws_base_url,
)
from bt_api_5paisa.feeds.stock import FivePaisaRequestDataStock
from bt_api_5paisa.typed_ports import FivePaisaAccountSessionAdapter
from tests.conftest import build_dummy_jwt, load_golden


def test_environment_isolation_and_fail_closed_uat() -> None:
    live_prof = resolve_5paisa_endpoint_profile(environment="live")
    paper_prof = resolve_5paisa_endpoint_profile(environment="paper")

    assert live_prof.rest_base_url == FIVEPAISA_LIVE_REST_BASE_URL
    assert paper_prof.rest_base_url == FIVEPAISA_PAPER_MOCK_REST_BASE_URL
    assert live_prof.rest_base_url != paper_prof.rest_base_url

    with pytest.raises(ContractError):
        parse_5paisa_environment("uat")
    with pytest.raises(ContractError):
        parse_5paisa_environment("live", paper=True)

    with pytest.raises(ContractError):
        resolve_5paisa_endpoint_profile(
            environment="paper", custom_rest_url=FIVEPAISA_LIVE_REST_BASE_URL
        )
    with pytest.raises(ContractError):
        resolve_5paisa_endpoint_profile(
            environment="live", custom_rest_url=FIVEPAISA_PAPER_MOCK_REST_BASE_URL
        )
    # BHS-01: live mode must reject non-5paisa hosts, non-443 ports, and query parameters
    with pytest.raises(ContractError):
        resolve_5paisa_endpoint_profile(
            environment="live", custom_rest_url="https://other-broker.example"
        )
    with pytest.raises(ContractError):
        resolve_5paisa_endpoint_profile(
            environment="live", custom_ws_url="wss://other-broker.example/stream"
        )
    with pytest.raises(ContractError):
        resolve_5paisa_endpoint_profile(
            environment="live", custom_rest_url=f"{FIVEPAISA_LIVE_REST_BASE_URL}:8443"
        )
    with pytest.raises(ContractError):
        resolve_5paisa_endpoint_profile(
            environment="live", custom_rest_url=f"{FIVEPAISA_LIVE_REST_BASE_URL}?extra=1"
        )
    # OCR-01: scheme mismatch (`wss://` on REST or `https://` on WS), pre-strip control chars,
    # OAuth redirect_url scheme/fragment guard, and get_rest_path traversal guard
    with pytest.raises(ContractError):
        resolve_5paisa_endpoint_profile(
            environment="paper", custom_rest_url="wss://mock.5paisa.local"
        )
    with pytest.raises(ContractError):
        resolve_5paisa_endpoint_profile(
            environment="paper", custom_ws_url=FIVEPAISA_PAPER_MOCK_REST_BASE_URL
        )
    with pytest.raises(ContractError):
        extract_5paisa_credentials({"app_key": "DEMO_KEY\r\n"})
    with pytest.raises(ContractError):
        build_oauth_login_url(
            "DEMO_KEY",
            redirect_url="javascript:alert(1)",
            environment="paper",
        )
    with pytest.raises(ContractError):
        build_oauth_login_url(
            "DEMO_KEY",
            redirect_url="https://mock.5paisa.local/cb#frag",
            environment="paper",
        )
    from bt_api_5paisa.exchange_data import FivePaisaExchangeDataStock

    ex_data = FivePaisaExchangeDataStock(environment="paper")
    with pytest.raises(ContractError):
        ex_data.get_rest_path("scrip_master", segment="../V1/CancelOrderRequest")
    with pytest.raises(ContractError):
        ex_data.get_rest_path("scrip_master")


def test_jwt_redirect_server_routing_and_2359_ist_expiry() -> None:
    jwt_a = build_dummy_jwt(redirect_server="A")
    jwt_b = build_dummy_jwt(redirect_server="B")
    assert extract_jwt_redirect_server(jwt_a) == "A"
    assert "aopenfeed" in resolve_5paisa_ws_base_url(environment="live", redirect_server="A")
    assert "bopenfeed" in resolve_5paisa_ws_base_url(
        environment="live", redirect_server=extract_jwt_redirect_server(jwt_b)
    )

    issued_utc = datetime(2026, 2, 10, 4, 30, 0, tzinfo=UTC)
    same_day_afternoon = datetime(2026, 2, 10, 10, 0, 0, tzinfo=UTC)
    next_day_after_midnight = datetime(2026, 2, 10, 18, 31, 0, tzinfo=UTC)

    assert is_token_expired_by_ist_day_end(issued_utc, now_utc=same_day_afternoon) is False
    assert is_token_expired_by_ist_day_end(issued_utc, now_utc=next_day_after_midnight) is True


def test_official_headers_wcf_envelope_and_two_step_totp_access_token_exchange() -> None:
    binding = extract_5paisa_credentials(
        {
            "app_key": "DEMO_APP_KEY",
            "access_token": "Bearer " + build_dummy_jwt("C"),
            "client_code": "59999999",
            "encryption_key": "DEMO_ENC",
            "user_id": "DEMO_UID",
            "pin": "123456",
            "totp": "654321",
        }
    )
    headers = build_5paisa_headers(binding)
    assert headers["Authorization"].startswith("Bearer ")
    assert "5Paisa-ClientCode" not in headers

    wcf = build_5paisa_wcf_envelope(binding, {"ClientCode": "59999999"})
    assert wcf == {"head": {"key": "DEMO_APP_KEY"}, "body": {"ClientCode": "59999999"}}

    login_url = build_oauth_login_url(
        "DEMO_APP_KEY",
        redirect_url="https://mock.5paisa.local/cb",
        state="st42",
        environment="paper",
    )
    assert "VendorKey=DEMO_APP_KEY" in login_url
    assert "State=st42" in login_url

    parsed_cb = extract_request_token_from_redirect(
        "https://mock.5paisa.local/cb?RequestToken=REQ_JWT_123&state=st42"
    )
    assert parsed_cb == {"request_token": "REQ_JWT_123", "state": "st42"}

    captured: list[tuple[str, dict[str, object], str | None]] = []
    access_golden = dict(load_golden("access_token.json"))
    access_golden["body"] = dict(access_golden["body"])
    access_golden["body"]["AccessToken"] = build_dummy_jwt(redirect_server="B")

    def handler(req: httpx.Request) -> httpx.Response:
        body_obj = json.loads(req.content.decode("utf-8"))
        captured.append((req.url.path, body_obj, req.headers.get("Authorization")))
        if req.url.path.endswith("/TOTPLogin"):
            return httpx.Response(
                200,
                json={
                    "head": {"Status": 0, "StatusDescription": "Success"},
                    "body": {"RequestToken": "REQ_TOK_FROM_TOTP", "Status": 0},
                },
            )
        if req.url.path.endswith("/GetAccessToken"):
            return httpx.Response(200, json=access_golden)
        return httpx.Response(404)

    feed = FivePaisaRequestDataStock(
        environment="paper",
        app_key="DEMO_APP_KEY",
        client_code="59999999",
        encryption_key="DEMO_ENC",
        user_id="DEMO_UID",
        pin="123456",
        totp="654321",
        transport=httpx.MockTransport(handler),
    )
    try:
        assert feed.has_credentials() is False
        # BHS-05: FivePaisaAccountSessionAdapter.refresh_and_bump() must work on fresh TOTP feeds
        # without requiring a pre-existing request_token!
        sess_port = FivePaisaAccountSessionAdapter(feed)
        assert sess_port.session_generation() == 1
        assert sess_port.refresh_and_bump() is True
        assert sess_port.session_generation() == 2
        assert feed.has_credentials() is True
        assert feed.get_environment_info()["redirect_server"] == "B"
        assert len(captured) == 2
        assert captured[0][0] == "/VendorsAPI/Service1.svc/TOTPLogin"
        assert captured[0][2] is None
        assert captured[1][0] == "/VendorsAPI/Service1.svc/GetAccessToken"
        assert captured[1][1]["body"] == {
            "RequestToken": "REQ_TOK_FROM_TOTP",
            "EncryKey": "DEMO_ENC",
            "UserId": "DEMO_UID",
        }
    finally:
        feed.disconnect()

    # BHS-05 & OCR-06: JWT minted 2 days ago (via `iat`) must fail closed pre-wire
    wire_hits = 0

    def never_hit_handler(_req: httpx.Request) -> httpx.Response:
        nonlocal wire_hits
        wire_hits += 1
        return httpx.Response(200, json={})

    stale_iat = int((datetime.now(UTC) - timedelta(days=2)).timestamp())
    with FivePaisaRequestDataStock(
        environment="paper",
        app_key="DEMO_APP_KEY",
        client_code="59999999",
        access_token=build_dummy_jwt(redirect_server="C", iat=stale_iat),
        transport=httpx.MockTransport(never_hit_handler),
    ) as stale_feed:
        assert stale_feed.has_credentials() is False
        # OCR-06: Lazy AsyncHttpEngine is NOT allocated on sync-only feeds
        assert stale_feed._async_http_engine is None
        # OCR-06: Direct feed calls with an expired token fail closed BEFORE wire entry!
        with pytest.raises(ContractError, match="expired"):
            stale_feed.get_tick("N:C:2885")
        assert wire_hits == 0
    assert stale_feed.is_closed is True

    # OCR-06: Strict validation on timeout_sec and max_read_retries
    bad_options: tuple[dict[str, object], ...] = (
        {"timeout_sec": 0},
        {"timeout_sec": -5},
        {"timeout_sec": float("nan")},
        {"timeout_sec": True},
        {"max_read_retries": -1},
        {"max_read_retries": True},
    )
    for bad_kwargs in bad_options:
        with pytest.raises(ContractError):
            FivePaisaRequestDataStock(environment="paper", **bad_kwargs)
