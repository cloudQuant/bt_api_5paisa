from bt_api_base.plugins.protocol import PluginInfo
from bt_api_base.registry import ExchangeRegistry

from bt_api_5paisa import __version__
from bt_api_5paisa.exchange_data import FivePaisaExchangeDataStock
from bt_api_5paisa.gateway.adapter import FivePaisaGatewayAdapter
from bt_api_5paisa.plugin import register_plugin
from bt_api_5paisa.runtime.feed import FivePaisaRequestDataStock


class _RuntimeFactory:
    adapters: dict[str, type] = {}

    @classmethod
    def register_adapter(cls, exchange: str, adapter: type) -> None:
        cls.adapters[exchange] = adapter


def test_register_plugin_returns_plugin_info() -> None:
    _RuntimeFactory.adapters = {}
    ExchangeRegistry.clear()

    info = register_plugin(ExchangeRegistry, _RuntimeFactory)

    assert isinstance(info, PluginInfo)
    assert info.name == "bt_api_5paisa"
    assert info.version == __version__
    assert info.core_requires == ">=0.15,<1.0"
    assert info.supported_exchanges == ("5PAISA___STK",)
    assert info.supported_asset_types == ("STK",)
    assert _RuntimeFactory.adapters["5PAISA"] is FivePaisaGatewayAdapter
    assert ExchangeRegistry.get_feed_class("5PAISA___STK") is FivePaisaRequestDataStock
    assert ExchangeRegistry.get_exchange_data_class("5PAISA___STK") is FivePaisaExchangeDataStock
    assert ExchangeRegistry.get_balance_handler("5PAISA___STK") is not None
    assert ExchangeRegistry.get_stream_class("5PAISA___STK", "subscribe") is not None
