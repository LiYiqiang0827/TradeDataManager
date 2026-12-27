"""Direct connections for TradingDataManager market-data downloads only."""
import os
import socket
import subprocess
import sys
from urllib.parse import urlsplit

import requests


def download_env():
    """Do not change the parent shell, other services or macOS proxy preferences."""
    env = {key: value for key, value in os.environ.items()
           if key.lower() not in {"http_proxy", "https_proxy", "all_proxy", "socks_proxy",
                                  "node_use_env_proxy", "npm_config_proxy", "npm_config_https_proxy"}}
    env.update(NO_PROXY="*", no_proxy="*")
    return env


class DirectRouteError(requests.RequestException):
    """The network has no verified direct route for this download."""


def check_route(host):
    """Reject tunnel routes on the Mac, even with application proxies disabled."""
    if sys.platform != "darwin":
        return
    try:
        addresses = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise requests.ConnectionError("Market data name resolution failed") from exc
    found = False
    for family, address in {(row[0], row[4][0]) for row in addresses}:
        flag = "-inet6" if family == socket.AF_INET6 else "-inet"
        try:
            result = subprocess.run(["/sbin/route", "-n", "get", flag, address],
                                    capture_output=True, text=True, timeout=2)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise DirectRouteError("Cannot check direct route") from exc
        # A host can have AAAA records with no usable IPv6 route.
        if result.returncode or (not result.stdout and "not in table" in result.stderr):
            continue
        interface = next((s.split(":", 1)[1].strip() for s in result.stdout.splitlines()
                          if s.strip().startswith("interface:")), "")
        if not interface or interface.startswith(("utun", "tun", "tap", "ppp", "ipsec", "wg")):
            raise DirectRouteError("Market download requires a direct interface")
        found = True
    if not found:
        raise DirectRouteError("No direct route to market data source")


class DirectSession(requests.Session):
    def __init__(self):
        super().__init__()
        self.trust_env = False

    def send(self, request, **kwargs):
        # Also applies to redirects. Re-check at dispatch after quota waits.
        check_route(urlsplit(request.url).hostname)
        kwargs["proxies"] = {}
        return super().send(request, **kwargs)
