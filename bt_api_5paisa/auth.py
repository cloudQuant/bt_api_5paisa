from __future__ import annotations

PAPER_BASE_URL = "https://Openapi.5paisa.com/VendorsAPI/Service1.svc/"
LIVE_BASE_URL = "https://Openapi.5paisa.com/VendorsAPI/Service1.svc/"


def resolve_base_url(paper: bool) -> str:
    return PAPER_BASE_URL if paper else LIVE_BASE_URL


def validate_credentials(*, access_token: str, client_code: str) -> None:
    if not access_token:
        raise ValueError("5paisa access_token must not be empty")
    if not client_code:
        raise ValueError("5paisa client_code must not be empty")


def build_auth_headers(*, access_token: str, client_code: str) -> dict[str, str]:
    validate_credentials(access_token=access_token, client_code=client_code)
    return {
        "Authorization": f"Bearer {access_token}",
        "5Paisa-ClientCode": client_code,
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
