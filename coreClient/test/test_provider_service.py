import json
from pathlib import Path
import socketserver
from tempfile import TemporaryDirectory
from threading import Thread

import pytest
from coreClient import provider_service as service


def test_private_provider_roundtrip_and_rejection(monkeypatch):
    with TemporaryDirectory(dir="/tmp") as root:
        path = Path(root) / "test.sock"
        assert service.forward(b"{}", path.parent / "absent" / "provider.sock") is None
        with socketserver.UnixStreamServer(str(path), service.Reader) as server:
            reader = Thread(target=server.serve_forever, daemon=True)
            reader.start()
            try:
                bad = dict(protocol=1, provider="get_oneMin", params={"path": "/tmp/test"})
                with pytest.raises(RuntimeError):
                    service.forward(json.dumps(bad).encode(), path)
                with pytest.raises(RuntimeError):
                    service.forward(b"[]", path)
                monkeypatch.setattr(service, "_run_remote_query", lambda q: (b"arrow\0data", {}))
                assert service.forward(b"{}", path) == b"arrow\0data"
            finally:
                server.shutdown()
                reader.join()
        with pytest.raises(OSError):
            service.forward(b"{}", path)
