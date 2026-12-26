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
