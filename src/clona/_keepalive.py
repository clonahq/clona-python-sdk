"""The TCP keepalive of the connections: a wait of minutes for an answer is no idle connection to a NAT or a firewall."""

from __future__ import annotations

import socket
import sys

_ENABLED = (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
_IDLE_SECS = 15
_INTERVAL_SECS = 15
_PROBES = 3


def keepalive_options() -> tuple[tuple[int, int, int], ...]:
    """The options that a connection's socket is given, each as the arguments of ``setsockopt``."""
    try:
        if sys.platform == "darwin":
            idle = socket.TCP_KEEPALIVE
        else:
            idle = socket.TCP_KEEPIDLE
        interval = socket.TCP_KEEPINTVL
        probes = socket.TCP_KEEPCNT
    except AttributeError:
        # OpenBSD and Windows Server 2016 have no time per socket: the machine's own applies.
        return (_ENABLED,)
    return (
        _ENABLED,
        (socket.IPPROTO_TCP, idle, _IDLE_SECS),
        (socket.IPPROTO_TCP, interval, _INTERVAL_SECS),
        (socket.IPPROTO_TCP, probes, _PROBES),
    )
