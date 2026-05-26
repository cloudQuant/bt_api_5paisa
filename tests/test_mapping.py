from bt_api_5paisa.mapping import (
    environment_account_id,
    environment_client_code,
    map_balance_payload,
    map_order_payload,
    map_position_payload,
    map_quote_payload,
)


def test_environment_defaults_use_paper_and_live_names() -> None:
    assert environment_account_id(True) == "5paisa-paper"
    assert environment_account_id(False) == "5paisa-live"
    assert environment_client_code(True) == "5paisa-paper-client"
    assert environment_client_code(False) == "5paisa-live-client"


def test_map_quote_payload_returns_stable_quote_shape() -> None:
    quote = map_quote_payload("N:C:2885", {"LastRate": 440.0}, provider="5paisa")

    assert quote == {
        "symbol": "N:C:2885",
        "price": 440.0,
        "provider": "5paisa",
    }


def test_map_balance_payload_returns_gateway_balance_shape() -> None:
    account = map_balance_payload(
        {
            "AvailableMargin": 10000.0,
            "NetMarginAvailable": 10250.0,
            "buying_power": 19800.0,
        }
    )

    assert account["cash"] == 10000.0
    assert account["value"] == 10250.0
    assert account["buying_power"] == 19800.0


def test_map_order_payload_returns_gateway_order_shape() -> None:
    order = map_order_payload(
        {
            "ExchOrderID": "ord-1",
            "ScripData": "N:C:2885",
            "OrderType": "B",
            "Qty": 2.0,
            "Message": "complete",
        }
    )

    assert order["order_id"] == "ord-1"
    assert order["symbol"] == "N:C:2885"
    assert order["status"] == "complete"
    assert order["quantity"] == 2.0


def test_map_position_payload_returns_gateway_position_shape() -> None:
    position = map_position_payload(
        {
            "ScripName": "N:C:2885",
            "NetQty": 3,
            "BuyAvgRate": 440.0,
            "MTOM": 1320.0,
        }
    )

    assert position["instrument"] == "N:C:2885"
    assert position["volume"] == 3.0
    assert position["price"] == 440.0
    assert position["market_value"] == 1320.0
