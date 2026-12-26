"""Optional per-user, local-only database reader for SSH provider requests."""
from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import socketserver
import stat
import struct

from coreClient.remote_data_provider import _MAX_REQUEST_BYTES, _run_remote_query

SOCKET = Path(__file__).resolve().parents[1] / ".runtime" / "reader" / "provider.sock"
HEADER = struct.Struct("!BQ")


def forward(raw: bytes, path: Path = SOCKET) -> bytes | None:
    """Use local dispatch on hosts without an installed reader."""
    if not path.parent.exists():
        return None
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(120)
        client.connect(str(path))
        client.sendall(raw)
        client.shutdown(socket.SHUT_WR)
        with client.makefile("rb") as stream:
            status, size = HEADER.unpack(stream.read(HEADER.size))
            payload = stream.read(size)
            if len(payload) != size:
                raise OSError("incomplete response")
            if status:
                raise RuntimeError("database reader failed")
            return payload


class Reader(socketserver.StreamRequestHandler):
    timeout = 120

    def handle(self):
        try:
            raw = self.rfile.read(_MAX_REQUEST_BYTES + 1)
            if len(raw) > _MAX_REQUEST_BYTES:
                raise ValueError("oversize")
            request = json.loads(raw.decode("utf-8"))
            if not isinstance(request, dict):
                raise ValueError("invalid request")
            payload, _ = _run_remote_query(request)
        except Exception as exc:
            self.wfile.write(HEADER.pack(1, 0))
            print(f"reader failed: {type(exc).__name__}", flush=True)
            return
        self.wfile.write(HEADER.pack(0, len(payload)))
        self.wfile.write(payload)


def serve():
    os.umask(0o077)
    folder = SOCKET.parent
    folder.mkdir(parents=True, mode=0o700, exist_ok=True)
    info = folder.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError("reader directory must be private")
    import fcntl
    with (folder / "reader.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if SOCKET.is_socket():
            SOCKET.unlink()
        with socketserver.UnixStreamServer(str(SOCKET), Reader) as server:
            SOCKET.chmod(0o600)
            server.serve_forever()


if __name__ == "__main__":
    serve()
