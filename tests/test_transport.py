from bt_api_5paisa.transport import FivePaisaTransportConfig, build_request_context


def test_transport_config_uses_timeout_and_base_url() -> None:
    config = FivePaisaTransportConfig(
        base_url="https://Openapi.5paisa.com/VendorsAPI/Service1.svc/", timeout_sec=12.5
    )

    assert config.base_url == "https://Openapi.5paisa.com/VendorsAPI/Service1.svc/"
    assert config.timeout_sec == 12.5


def test_build_request_context_combines_method_path_headers_and_timeout() -> None:
    context = build_request_context(
        method="POST",
        path="V4/Margin",
        headers={"Authorization": "Bearer demo-token"},
        timeout_sec=8.0,
    )

    assert context["method"] == "POST"
    assert context["path"] == "V4/Margin"
    assert context["headers"]["Authorization"] == "Bearer demo-token"
    assert context["timeout_sec"] == 8.0
