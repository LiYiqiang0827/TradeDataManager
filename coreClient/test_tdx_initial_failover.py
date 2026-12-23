"""Regression: a random unavailable host cannot abort the offline batch."""
import ast
from pathlib import Path
import pytest
from coreClient.tdx_client import TdxClient


def test_random_initial_host_fails_over(monkeypatch):
    monkeypatch.setattr(TdxClient, '_connect', lambda self: (_ for _ in ()).throw(RuntimeError('offline')))
    calls=[]
    monkeypatch.setattr(TdxClient, 'try_failover', lambda self: calls.append(self.ip) or True)
    client=TdxClient()
    assert len(calls)==1
    client.disconnect()


def test_explicit_host_does_not_silently_change(monkeypatch):
    monkeypatch.setattr(TdxClient, '_connect', lambda self: (_ for _ in ()).throw(RuntimeError('offline')))
    monkeypatch.setattr(TdxClient, 'try_failover', lambda self: pytest.fail('explicit host was changed'))
    with pytest.raises(RuntimeError, match='offline'):
        TdxClient(ip='192.0.2.1')


def test_all_hosts_failed_cleans_connection(monkeypatch):
    monkeypatch.setattr(TdxClient, '_connect', lambda self: (_ for _ in ()).throw(RuntimeError('offline')))
    monkeypatch.setattr(TdxClient, 'try_failover', lambda self: False)
    closed=[]
    monkeypatch.setattr(TdxClient, 'disconnect', lambda self: closed.append(True))
    with pytest.raises(RuntimeError): TdxClient()
    assert closed==[True]


def test_batch_initial_connection_error_is_a_stock_failure():
    source=Path(__file__).resolve().parents[1]/'offlineDataManager/scripts/service/service_fifteenMinute.py'
    tree=ast.parse(source.read_text())
    function=next(node for node in tree.body if isinstance(node,ast.FunctionDef) and node.name=='_download_job')
    def unavailable(): raise RuntimeError('all hosts unavailable')
    namespace={'_thread_client':unavailable}
    exec(compile(ast.Module(body=[function],type_ignores=[]),str(source),'exec'),namespace)
    result=namespace['_download_job']({'code':'002086.SZ'},0)
    assert result['code']=='002086.SZ' and result['rows']==[] and result['host'] is None
    assert isinstance(result['error'],RuntimeError)
