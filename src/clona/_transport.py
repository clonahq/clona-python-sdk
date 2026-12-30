"""The transport of the synchronous client, on the HTTP client of the standard library."""

from __future__ import annotations

import http.client
import socket
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from clona._keepalive import keepalive_options
from clona._settings import Settings
from clona._wire import Request, Response, answer_secs_left
from clona.errors import TransportError


class _AuthSafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Prevents forwarding ``Authorization`` headers across origins or HTTPS downgrades."""

    def redirect_request(  # type: ignore[override]
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request | None:
        has_auth = any(k.lower() == "authorization" for k, _ in req.header_items())
        if has_auth:
            old_p = urllib.parse.urlsplit(req.full_url)
            new_p = urllib.parse.urlsplit(urllib.parse.urljoin(req.full_url, newurl))
            default_ports = {"http": 80, "https": 443}
            old_scheme = old_p.scheme.lower()
            new_scheme = new_p.scheme.lower()
            old_port = old_p.port or default_ports.get(old_scheme)
            new_port = new_p.port or default_ports.get(new_scheme)
            same_origin = (
                old_scheme == new_scheme
                and (old_p.hostname or "").lower() == (new_p.hostname or "").lower()
                and old_port == new_port
            )
            if not same_origin:
                raise TransportError(
                    f"refused cross-origin redirect ({code}) for authenticated request",
                    code="transport",
                    status_code=code,
                )
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _open_socket(address: tuple[str, int], timeout_secs: float | None, source_address: Any = None) -> socket.socket:
    """``socket.create_connection``, but the addresses of a host share the time that is left when there is a deadline."""
    if answer_secs_left() is None:
        return socket.create_connection(address, timeout_secs, source_address)

    failure = OSError("the host has no address")
    for family, kind, protocol, _, place in socket.getaddrinfo(*address, type=socket.SOCK_STREAM):
        opened = socket.socket(family, kind, protocol)
        try:
            opened.settimeout(timeout_secs)
            _limit_wait(opened)
            opened.connect(place)
            return opened
        except OSError as error:
            opened.close()
            failure = error
    raise failure


def _limit_wait(opened: socket.socket) -> None:
    """Cuts the timeout of ``opened`` to the time that is left when there is a deadline."""
    left_secs = answer_secs_left()
    if left_secs is not None:
        opened.settimeout(min(opened.gettimeout() or left_secs, left_secs))


def _set_up(opened: socket.socket) -> None:
    for level, option, value in keepalive_options():
        opened.setsockopt(level, option, value)
    # The time that the connection took is no longer there for the answer.
    _limit_wait(opened)


class _HTTPConnection(http.client.HTTPConnection):
    def connect(self) -> None:
        self._create_connection = _open_socket
        super().connect()
        _set_up(self.sock)


class _HTTPSConnection(http.client.HTTPSConnection):
    def connect(self) -> None:
        self._create_connection = _open_socket
        super().connect()
        _set_up(self.sock)


class _HTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req: urllib.request.Request) -> http.client.HTTPResponse:
        return self.do_open(_HTTPConnection, req)


class _HTTPSHandler(urllib.request.HTTPSHandler):
    # urllib gives its TLS context in http_conn_args, by names that change with the version of Python.
    def do_open(self, http_class: Any, req: urllib.request.Request, **http_conn_args: Any) -> http.client.HTTPResponse:
        return super().do_open(_HTTPSConnection, req, **http_conn_args)


class UrllibTransport:
    """Sends each request once, on a connection of its own."""

    def __init__(self, settings: Settings) -> None:
        self.opener = urllib.request.build_opener(_HTTPHandler(), _HTTPSHandler(), _AuthSafeRedirectHandler())
        self._settings = settings

    def send(self, request: Request) -> Response:
        """The whole answer to ``request``, accepted or refused. Raises ``TransportError`` when there is none."""
        endpoint = self._settings.endpoint
        sent = urllib.request.Request(
            f"{endpoint}{request.path}",
            data=request.content(),
            headers=request.headers(self._settings.api_key, self._settings.traceparent),
            method=request.method,
        )
        try:
            with self.opener.open(sent, timeout=request.effective_timeout_secs(self._settings.timeout_secs)) as answer:
                return Response(int(answer.status), bytes(answer.read()))
        except urllib.error.HTTPError as refusal:
            return self._read_refusal(request, refusal)
        except urllib.error.URLError as exc:
            raise request.unsent_error(endpoint, exc.reason) from exc
        except http.client.InvalidURL as exc:
            raise request.unsent_error(endpoint, exc) from exc
        except (OSError, http.client.HTTPException) as exc:
            raise request.unanswered_error(endpoint, exc) from exc

    def _read_refusal(self, request: Request, refusal: urllib.error.HTTPError) -> Response:
        status_code = int(refusal.code)
        try:
            return Response(status_code, refusal.read())
        except (OSError, http.client.HTTPException) as exc:
            raise request.unanswered_error(self._settings.endpoint, exc, status_code=status_code) from exc
        finally:
            refusal.close()
