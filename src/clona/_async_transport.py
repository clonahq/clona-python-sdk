"""The transport of the asynchronous client, on httpx."""

from __future__ import annotations

import asyncio
import contextlib
import ssl
import time
import urllib.parse
import urllib.request
from collections import deque
from collections.abc import AsyncIterator, Mapping
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Any

import httpx

from clona._keepalive import keepalive_options
from clona._settings import Settings
from clona._tasks import finish
from clona._wire import Request, Response, answer_secs_left
from clona.errors import ClonaError, TransportError

# Less than the time after which a server or a proxy in front of the API closes a connection that sends nothing.
_KEPT_OPEN_SECS = 60.0
# httpx raises these before anything of the request is sent.
_UNSENT = (httpx.ConnectError, httpx.ConnectTimeout, httpx.InvalidURL, httpx.ProxyError, httpx.UnsupportedProtocol)


class Connections:
    """The connections to one endpoint, for a client and its copies. They stay open for the next requests.

    Each has an ``httpx.AsyncClient`` of its own, which one request uses at a time. In a pool of httpx that is shared, a
    request that is cancelled can keep its place for good, and each request looks through all the connections several times.
    """

    def __init__(self, endpoint: str, max_connections: int) -> None:
        # The machine's own store of authorities, as the synchronous transport has.
        self._authorities = ssl.create_default_context()
        self._proxy_url = self._proxy(endpoint)
        self._places = asyncio.Semaphore(max_connections)
        self._used: set[httpx.AsyncClient] = set()
        # Those that wait for a request, each with the time of its last one, the oldest first.
        self._idle: deque[tuple[float, httpx.AsyncClient]] = deque()
        self._is_closed = False

    @contextlib.asynccontextmanager
    async def take(self) -> AsyncIterator[httpx.AsyncClient]:
        """A connection for one request, which waits until one of them is free."""
        async with self._places:
            while self._idle and time.monotonic() - self._idle[0][0] > _KEPT_OPEN_SECS:
                await finish(self._idle.popleft()[1].aclose())

            # Nothing is awaited from here until the connection is among the used ones, which `close` closes.
            self._check_open()
            connection = self._idle.pop()[1] if self._idle else self._new()
            self._used.add(connection)
            try:
                yield connection
                self._idle.append((time.monotonic(), connection))
            except BaseException as error:
                await finish(connection.aclose(), error)
                raise
            finally:
                self._used.remove(connection)

    def _check_open(self) -> None:
        if self._is_closed:
            raise ClonaError("the client is closed", code="client_closed", details={"sandbox_created": False})

    def _new(self) -> httpx.AsyncClient:
        # httpx lets it through, and the connection would then raise an error that is none of its own.
        if self._proxy_url is not None and (httpx.URL(self._proxy_url).port or 0) > 65535:
            raise httpx.ProxyError("the port of the proxy is above 65535")
        try:
            transport = httpx.AsyncHTTPTransport(
                verify=self._authorities,
                limits=httpx.Limits(max_connections=1, keepalive_expiry=_KEPT_OPEN_SECS),
                proxy=self._proxy_url,
                # httpx gives these to no connection that goes through a proxy.
                socket_options=keepalive_options(),
            )
        except (ValueError, ImportError) as exc:
            # What httpx raises for a proxy that it cannot use, or that needs a package which is not installed.
            raise httpx.ProxyError(str(exc)) from exc
        # A jar that accepts no cookie: one key's would leave with the requests of another.
        return httpx.AsyncClient(transport=transport, cookies=CookieJar(DefaultCookiePolicy(allowed_domains=())))

    async def trace(self, event: str, info: Mapping[str, Any]) -> None:
        """Called by httpx at each step of a request: one whose connection was still opening as `close` ran is not sent."""
        if event.endswith(".send_request_headers.started"):
            self._check_open()

    async def close(self) -> None:
        """Closes every connection. A request that is under way fails."""
        self._is_closed = True
        connections = [*self._used, *(connection for _, connection in self._idle)]
        self._idle.clear()
        # At once, in one task: a cancellation, or one that fails, leaves none open.
        await finish(asyncio.gather(*(connection.aclose() for connection in connections), return_exceptions=True))

    @staticmethod
    def _proxy(endpoint: str) -> str | None:
        """The proxy that the environment names for ``endpoint``, by the rules that ``urllib`` applies."""
        address = urllib.parse.urlsplit(endpoint)
        proxy = urllib.request.getproxies().get(address.scheme)
        if proxy is None or urllib.request.proxy_bypass(address.netloc):
            return None
        return proxy if "://" in proxy else f"http://{proxy}"


class HttpxTransport:
    """Sends each request of one client once, on ``connections``."""

    def __init__(self, settings: Settings, connections: Connections) -> None:
        self._settings = settings
        self._connections = connections

    def with_settings(self, settings: Settings) -> HttpxTransport:
        """A transport on the same connections."""
        return HttpxTransport(settings, self._connections)

    async def send(self, request: Request) -> Response:
        """The whole answer to ``request``, accepted or refused. Raises ``TransportError`` when there is none.

        Its time limit counts once it has a connection, and the deadline of ``answers_until`` holds before that too.
        """
        endpoint = self._settings.endpoint
        refusal_status: int | None = None
        try:
            async with (
                asyncio.timeout(answer_secs_left()),
                self._connections.take() as connection,
                connection.stream(
                    request.method,
                    f"{endpoint}{request.path}",
                    content=request.content(),
                    headers=request.headers(self._settings.api_key, self._settings.traceparent),
                    timeout=request.effective_timeout_secs(self._settings.timeout_secs),
                    extensions={"trace": self._connections.trace},
                ) as answer,
            ):
                # Any redirect: the synchronous transport follows that of a GET to the same origin.
                if answer.is_redirect:
                    raise TransportError(
                        f"refused redirect ({answer.status_code}) of {endpoint}{request.path}",
                        code="transport",
                        status_code=answer.status_code,
                    )
                if not answer.is_success:
                    refusal_status = answer.status_code
                return Response(answer.status_code, await answer.aread())
        except _UNSENT as exc:
            raise request.unsent_error(endpoint, self._reason(exc)) from exc
        except (httpx.HTTPError, TimeoutError) as exc:
            raise request.unanswered_error(endpoint, self._reason(exc), status_code=refusal_status) from exc

    @staticmethod
    def _reason(error: Exception) -> str:
        """What ``error`` says, or its name: httpx gives most of its timeouts no text."""
        return str(error) or type(error).__name__

    async def close(self) -> None:
        await self._connections.close()
