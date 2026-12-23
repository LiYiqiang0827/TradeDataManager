from types import SimpleNamespace
import pytest
from coreClient.tdx_client import TdxClient
import coreClient.tdx_client as tdx
from core import minute_recovery as recovery


@pytest.mark.parametrize("value", [None, ValueError("malformed")])
def test_bad_page_is_not_an_empty_day(monkeypatch, value):
    def read(*args):
        if isinstance(value, Exception):
            raise value
        return value

    monkeypatch.setattr(tdx, "TDX_HISTORY_BAR_IP_POOL", [])
    c = TdxClient.__new__(TdxClient)
    c.ip, c.port = "stub", 7709
    c.api = SimpleNamespace(raise_exception=False, get_security_bars=read)
    with pytest.raises(RuntimeError):
        c._get_security_bars_page(8, 1, "600519", 0, 800, failover_on_empty=True)
    assert not c.api.raise_exception


@pytest.mark.parametrize("period", [1, 15])
def test_backup_only_on_probe_failure(monkeypatch, period):
    calls = []
    monkeypatch.setattr(recovery, "backup", lambda d, p: calls.append((d, p)) or 0)
    monkeypatch.setattr(recovery, "healthy", lambda d, p: True)
    assert recovery.scheduled("20261222", period) is None
    assert not calls
    monkeypatch.setattr(recovery, "healthy", lambda d, p: False)
    assert recovery.scheduled("20261222", period) == 0
    assert calls == [("20261222", period)]
