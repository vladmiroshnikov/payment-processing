import pytest

from payments.webhook import UnsafeDestination, is_safe_ip, send_webhook


async def test_private_literal_ip_is_rejected():
    with pytest.raises(UnsafeDestination):
        await send_webhook("http://127.0.0.1:1234/hook", {})


@pytest.mark.parametrize(
    "address",
    [
        "64:ff9b::a00:1",
        "2002:0808:0808::1",
        "::ffff:8.8.8.8",
        "10.0.0.1",
        "::1",
        "fec0::1",
        "::a00:1",
        "224.0.0.1",
        "ff02::1",
    ],
)
def test_transition_and_private_addresses_are_denied(address):
    assert not is_safe_ip(address)


def test_public_ipv4_is_allowed():
    assert is_safe_ip("8.8.8.8")
