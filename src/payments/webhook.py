import ipaddress

import aiohttp
from aiohttp import ClientTimeout, TCPConnector

from payments.config import get_settings


class UnsafeDestination(ValueError):
    pass


# Transition mechanisms may route an apparently public IPv6 address to private IPv4.
TRANSITION_NETWORKS = tuple(
    ipaddress.ip_network(network)
    for network in (
        "64:ff9b::/96",
        "64:ff9b:1::/48",
        "2002::/16",
        "2001::/32",
        "::ffff:0:0/96",
        "::/96",
    )
)


def is_safe_ip(value: str) -> bool:
    ip = ipaddress.ip_address(value)
    return (
        ip.is_global
        and not ip.is_multicast
        and not ip.is_reserved
        and not getattr(ip, "is_site_local", False)
        and not (
            isinstance(ip, ipaddress.IPv6Address) and any(ip in n for n in TRANSITION_NETWORKS)
        )
    )


class SafeConnector(TCPConnector):
    async def _resolve_host(self, host, port, traces=None):
        addresses = await super()._resolve_host(host, port, traces)
        if not get_settings().webhook_allow_private:
            for entry in addresses:
                if not is_safe_ip(entry["host"]):
                    raise UnsafeDestination("Webhook destination is not a public address")
        return addresses


async def send_webhook(url: str, payload: dict) -> None:
    timeout = ClientTimeout(total=get_settings().webhook_timeout)
    # The connector validates the actual addresses used to connect, including literal IPs.
    async with aiohttp.ClientSession(
        connector=SafeConnector(), timeout=timeout, trust_env=False
    ) as client:
        async with client.post(url, json=payload, allow_redirects=False) as response:
            if not 200 <= response.status < 300:
                raise RuntimeError(f"Webhook returned HTTP {response.status}")
