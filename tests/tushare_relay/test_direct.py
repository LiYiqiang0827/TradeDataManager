import requests
from coreClient.tushare_network import direct_tushare

def test_no_global_proxy_change(monkeypatch):
    for key in ("no_proxy","NO_PROXY"):
        monkeypatch.setenv(key,"localhost,127.0.0.1")
    monkeypatch.setenv("http_proxy","http://127.0.0.1:7890")
    direct_tushare()
    direct_tushare()
    for host in ("api.waditu.com","api.tushare.pro","localhost"):
        assert not requests.utils.get_environ_proxies("http://"+host)
    assert requests.utils.get_environ_proxies("http://example.invalid")["http"]=="http://127.0.0.1:7890"


def test_direct_child_environment_keeps_parent_intact(monkeypatch):
    import os
    from coreClient.direct_download import download_env

    for k in ("https_proxy", "HTTP_PROXY", "ALL_PROXY", "Socks_Proxy", "NODE_USE_ENV_PROXY"):
        monkeypatch.setenv(k, "test")
    monkeypatch.setenv("NO_PROXY", "localhost")
    env = download_env()
    assert all(k not in env for k in ("https_proxy", "HTTP_PROXY", "ALL_PROXY", "Socks_Proxy",
                                      "NODE_USE_ENV_PROXY"))
    assert env["no_proxy"] == env["NO_PROXY"] == "*"
    assert os.environ["NO_PROXY"] == "localhost" and os.environ["HTTP_PROXY"] == "test"


def test_sdk_preserves_both_exception_lists(monkeypatch):
    import os
    from urllib.request import proxy_bypass

    monkeypatch.setenv("NO_PROXY", "first.invalid")
    monkeypatch.setenv("no_proxy", "second.invalid")
    monkeypatch.setenv("https_proxy", "http://127.0.0.1:7890")
    direct_tushare("custom.invalid")
    direct_tushare("custom.invalid")
    assert os.environ["NO_PROXY"] == os.environ["no_proxy"]
    assert os.environ["NO_PROXY"].count("custom.invalid") == 1
    for name in ("first.invalid", "second.invalid", "custom.invalid", "datacenter-web.eastmoney.com"):
        assert proxy_bypass(name) and not requests.utils.get_environ_proxies("https://" + name)


def test_macos_tunnel_is_blocked_before_http(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock
    import pytest
    from coreClient import direct_download as net

    monkeypatch.setattr(net.sys, "platform", "darwin")
    addr = (net.socket.AF_INET, 1, 6, "", ("192.0.2.1", 443))
    monkeypatch.setattr(net.socket, "getaddrinfo", lambda *a, **kw: [addr])
    route = Mock(return_value=SimpleNamespace(returncode=0, stdout="  interface: utun9\n"))
    monkeypatch.setattr(net.subprocess, "run", route)
    send = Mock(return_value=object())
    monkeypatch.setattr(requests.Session, "send", send)
    with net.DirectSession() as session:
        assert not session.trust_env
        with pytest.raises(net.DirectRouteError):
            session.get("https://example.invalid/")
        send.assert_not_called()
        route.return_value = SimpleNamespace(returncode=0, stdout="interface: en1\n")
        session.get("https://example.invalid/", proxies={"https":"http://127.0.0.1:7890"})
        assert send.call_args.kwargs["proxies"] == {}


def test_macos_unrouted_ipv6_does_not_block_ipv4(monkeypatch):
    from types import SimpleNamespace
    from coreClient import direct_download as net

    monkeypatch.setattr(net.sys, "platform", "darwin")
    addrs = [(net.socket.AF_INET, 1, 6, "", ("192.0.2.1", 443)),
             (net.socket.AF_INET6, 1, 6, "", ("2001:db8::1", 443, 0, 0))]
    monkeypatch.setattr(net.socket, "getaddrinfo", lambda *a, **kw: addrs)
    def route(args, **kwargs):
        if "-inet6" in args:
            return SimpleNamespace(returncode=0, stdout="", stderr="route: not in table")
        return SimpleNamespace(returncode=0, stdout="interface: en0")
    monkeypatch.setattr(net.subprocess, "run", route)
    net.check_route("example.invalid")


def test_wildcard_stays_a_wildcard(monkeypatch):
    import os
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.setenv("NO_PROXY", "localhost")
    direct_tushare()
    assert os.environ["NO_PROXY"] == os.environ["no_proxy"] == "*"


def test_relay_deferred_on_tunnel_without_transmitting(tmp_path, monkeypatch):
    from unittest.mock import Mock
    import pytest
    from coreClient import direct_download as net
    from offlineDataManager.scripts.service.relay_sync.transport import Client, RelayError
    monkeypatch.setattr(net, "check_route", Mock(side_effect=net.DirectRouteError("blocked")))
    send = Mock()
    monkeypatch.setattr(requests.Session, "send", send)
    client = Client("https://example.invalid/", "test", tmp_path)
    try:
        with pytest.raises(RelayError, match="deferred"):
            client.fetch("daily", {})
        send.assert_not_called()
    finally:
        client.close()
