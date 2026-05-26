from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from bt_api_base.gateway.registrar import GatewayRuntimeRegistrar
    from bt_api_base.registry import ExchangeRegistry

from bt_api_base.plugins.protocol import PluginInfo

from bt_api_5paisa import __version__
from bt_api_5paisa.gateway.adapter import FivePaisaGatewayAdapter
from bt_api_5paisa.registry_registration import register_5paisa


def register_plugin(
    registry: type[ExchangeRegistry], runtime_factory: type[GatewayRuntimeRegistrar]
) -> PluginInfo:
    register_5paisa(registry)
    runtime_factory.register_adapter("5PAISA", FivePaisaGatewayAdapter)

    return PluginInfo(
        name="bt_api_5paisa",
        version=__version__,
        core_requires=">=0.15,<1.0",
        supported_exchanges=("5PAISA___STK",),
        supported_asset_types=("STK",),
    )
