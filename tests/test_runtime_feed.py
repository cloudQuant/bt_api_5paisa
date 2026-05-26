from bt_api_base.balance_utils import simple_balance_handler

from bt_api_5paisa.runtime.feed import FivePaisaRequestDataStock


def test_runtime_feed_balance_returns_request_data_with_account_container() -> None:
    feed = FivePaisaRequestDataStock(account_id="5paisa-paper", client_code="5paisa-paper-client")

    balance_data = feed.get_balance()
    balance_data.init_data()
    accounts = balance_data.get_data()
    value_result, cash_result = simple_balance_handler(accounts)

    assert len(accounts) == 1
    assert accounts[0].get_account_id() == "5paisa-paper"
    assert value_result["INR"]["value"] == 315000.0
    assert cash_result["INR"]["cash"] == 630000.0


def test_runtime_feed_kline_make_order_and_cancel_order_have_minimal_behavior() -> None:
    feed = FivePaisaRequestDataStock(account_id="5paisa-paper", client_code="5paisa-paper-client")

    bars = feed.get_kline("N:C:2885", "1D", count=3)
    order = feed.make_order("N:C:2885", 2, 440.0, "limit")
    cancelled = feed.cancel_order("N:C:2885", order["order_id"])

    bars.init_data()
    rows = bars.get_data()

    assert len(rows) == 3
    assert rows[0]["symbol"] == "N:C:2885"
    assert order["symbol"] == "N:C:2885"
    assert order["status"] == "complete"
    assert cancelled["status"] == "canceled"
