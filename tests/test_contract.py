from bt_api_5paisa.gateway.adapter import FivePaisaGatewayAdapter


def test_gateway_adapter_connect_balance_and_positions() -> None:
    adapter = FivePaisaGatewayAdapter(access_token="demo-token", client_code="demo-client", paper=True)

    adapter.connect()
    balance = adapter.get_balance()
    positions = adapter.get_positions()
    adapter.disconnect()

    assert balance["cash"] == 315000.0
    assert balance["value"] == 315000.0
    assert balance["buying_power"] == 630000.0
    assert positions == []


def test_gateway_adapter_subscribe_place_and_cancel_order() -> None:
    adapter = FivePaisaGatewayAdapter(access_token="demo-token", client_code="demo-client", paper=True)

    subscribed = adapter.subscribe_symbols(["N:C:2885"])
    order = adapter.place_order({"symbol": "N:C:2885", "side": "buy", "volume": 2, "price": 440.0})
    cancelled = adapter.cancel_order({"order_id": order["order_id"]})

    assert subscribed == {"symbols": ["N:C:2885"]}
    assert order["symbol"] == "N:C:2885"
    assert order["status"] == "complete"
    assert cancelled["order_id"] == order["order_id"]
