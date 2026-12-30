"""Location-transparent service request declarations, local/remote dispatch, and HTTPS keepalive.

Unifies local in-process / child-process execution (``LocalServiceAccess``) and
authenticated HTTPS JSON-RPC + WebSocket observation (``RemoteServiceAccess``)
behind one nominal ``ServiceRequest`` / ``ServiceAccess`` hierarchy.
"""

from __future__ import annotations

import asyncio
import gzip
import http.client
import io
import json
import socket
import ssl
import threading
import time
import urllib.error
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from functools import cached_property
from typing import Annotated, ClassVar, Generic, Literal, TypeVar, get_args

from metaclass_registry.declared_family import DeclaredFamily
from metaclass_registry.mro_dispatch import MroDispatch, handles
from python_introspect.nominal import (
    DeclaredRecord,
    FieldCodec,
    JsonValue,
    MalformedRecord,
    WireName,
    WireOmitDefault,
)

from zmqruntime.remote_access.observation_service import (
    ObservationRequest,
    ObservationServiceResult,
    ConcurrentObservationRead,
    ObservationPeer,
    ObservationProcess,
    ObservationSource,
    ObserverDiedError,
    RemoteObserverClosedError,
    SerialObservationRead,
)
from zmqruntime.remote_access.observation_wire import (
    WEBSOCKET_HEARTBEAT_SECONDS,
    WEBSOCKET_MAX_MESSAGE_BYTES,
    AiohttpWebSocketChannel,
    EncodedConnection,
    RecordConnection,
    ObservationRetired,
    RelayConnection,
    RelayEnding,
    RemoteEndpointUnreachable,
    RemotePeerClosed,
    RemoteServiceFailed,
    WebSocketChannel,
    relay_frames,
)
from zmqruntime.remote_access.profiles import (
    DEFAULT_OBSERVE_PATH,
    UiConnectionProfile,
)

_ResultT = TypeVar("_ResultT", bound="ServiceResultRecord")
_SendT = TypeVar("_SendT")
_RecvT = TypeVar("_RecvT")
_RemoteAccessT = TypeVar("_RemoteAccessT", bound="RemoteServiceAccess")
_CoroT = TypeVar("_CoroT")


class ConnectionDroppedError(ConnectionError):
    """Raised when a kept HTTPS connection drops mid-exchange."""


class RemoteCallFailedError(RuntimeError):
    """Raised when a remote JSON-RPC tool returns an application error reply."""


class ServiceHTTPError(urllib.error.HTTPError):
    """Picklable ``urllib.error.HTTPError`` safe across ``RemoteReadProcess`` worker boundaries."""

    def __reduce__(self) -> tuple[type[ServiceHTTPError], tuple[object, ...]]:
        return (type(self), (self.url, self.code, self.msg, self.hdrs, None))


@dataclass(frozen=True)
class ServiceResultRecord(DeclaredRecord):
    """Base nominal result record returned by ``ServiceRequest`` calls."""


@dataclass(frozen=True)
class ServiceHealthResult(ServiceResultRecord):
    """Standard health/ping reply record."""

    service_namespace: str
    healthy: bool = True
    detail: str = ""


@dataclass(frozen=True)
class ServiceCommandAck(ServiceResultRecord):
    """Standard command/mutation acknowledgement record."""

    accepted: bool
    detail: str = ""

    def require_accepted(self) -> ServiceCommandAck:
        if not self.accepted:
            raise RemoteCallFailedError(self.detail or "Service command was rejected.")
        return self


def _extract_declared_result_type(request_cls: type) -> type[ServiceResultRecord] | None:
    for cls in request_cls.__mro__:
        orig_bases = cls.__dict__.get("__orig_bases__", ())
        for orig_base in orig_bases:
            for arg in get_args(orig_base):
                if isinstance(arg, type) and issubclass(arg, ServiceResultRecord):
                    return arg
    return None


class ServiceRequest(
    DeclaredRecord,
    DeclaredFamily,
    Generic[_ResultT],
    affix="Request",
    declared_name=None,
):
    """Nominal RPC request deriving its ``ServiceResultRecord`` type from its generic base."""

    @classmethod
    def result_type(cls) -> type[_ResultT]:
        """Return the concrete ``ServiceResultRecord`` declared in ``ServiceRequest[R]``."""
        resolved = _extract_declared_result_type(cls)
        if not resolved:
            raise TypeError(f"{cls.__name__} must specialize ServiceRequest[ResultRecord].")
        return resolved  # type: ignore[return-value]

    @classmethod
    def tool_name(cls) -> str:
        return str(cls.selection_key() or cls.__name__)

    def encode_arguments(self) -> dict[str, JsonValue]:
        return FieldCodec.encode_record(self)

    def decode_result(self, payload: object) -> _ResultT:
        return FieldCodec.decode(self.result_type(), payload)

    def on_dropped_connection(
        self,
        poster: RemoteServiceAccess,
        dropped: ConnectionDroppedError,
    ) -> dict[str, JsonValue]:
        del poster
        raise dropped


class ReadServiceRequest(ServiceRequest[_ResultT], declared_name=None):
    """Idempotent read request eligible for off-GIL ``RemoteReadProcess`` workers and 1 retry."""

    def on_dropped_connection(
        self,
        poster: RemoteServiceAccess,
        dropped: ConnectionDroppedError,
    ) -> dict[str, JsonValue]:
        del dropped
        return poster.exchange(self)


class ExternalReadServiceRequest(ReadServiceRequest[_ResultT], declared_name=None):
    """Multi-second external probe sparing bounded ``RemoteReadProcess`` view-read slots."""


class MutationServiceRequest(ServiceRequest[_ResultT], declared_name=None):
    """State-mutating request executed in-place without automatic replay on dropped socket."""


@dataclass(frozen=True)
class ServiceHealthReadRequest(ReadServiceRequest[ServiceHealthResult]):
    """Built-in idempotent service health read."""

    include_detail: bool = False


@dataclass(frozen=True)
class ExternalProbeReadRequest(ExternalReadServiceRequest[ServiceHealthResult]):
    """Built-in external network probe read."""

    target_host: str


@dataclass(frozen=True)
class PeerDiscoveryReadRequest(ExternalReadServiceRequest[ServiceHealthResult]):
    """Built-in peer discovery sweep read."""

    service_namespace: str = "zmqruntime"


@dataclass(frozen=True)
class ServiceCommandRequest(MutationServiceRequest[ServiceCommandAck]):
    """Built-in mutation command request."""

    command: str
    arguments: dict[str, JsonValue] = field(default_factory=dict)


@dataclass(frozen=True)
class RevokeGrantMutationRequest(MutationServiceRequest[ServiceCommandAck]):
    """Built-in grant revocation mutation request."""

    grant_id: str


@dataclass(frozen=True)
class JsonRpcToolCallParams(DeclaredRecord):
    """MCP/JSON-RPC ``tools/call`` parameters."""

    name: str
    arguments: dict[str, JsonValue] = field(default_factory=dict)


@dataclass(frozen=True, kw_only=True)
class JsonRpcCallEnvelope(DeclaredRecord):
    """JSON-RPC 2.0 ``tools/call`` request envelope."""

    id: int | str = 1
    params: JsonRpcToolCallParams
    method: Literal["tools/call"] = "tools/call"
    jsonrpc: Literal["2.0"] = "2.0"


@dataclass(frozen=True, kw_only=True)
class JsonRpcToolsListEnvelope(DeclaredRecord):
    """JSON-RPC 2.0 ``tools/list`` request envelope."""

    id: int | str = 1
    params: dict[str, JsonValue] = field(default_factory=dict)
    method: Literal["tools/list"] = "tools/list"
    jsonrpc: Literal["2.0"] = "2.0"


@dataclass(frozen=True)
class JsonRpcTextContent(DeclaredRecord):
    """Text content item in an MCP ``tools/call`` result."""

    text: str
    type: Literal["text"] = "text"


@dataclass(frozen=True)
class JsonRpcCallResultBody(DeclaredRecord):
    """Result payload of an MCP ``tools/call`` response."""

    content: tuple[JsonRpcTextContent, ...] = ()
    is_error: Annotated[bool, WireName("isError")] = False
    structured_content: Annotated[
        dict[str, JsonValue],
        WireName("structuredContent"),
        WireOmitDefault(),
    ] = field(default_factory=dict)


@dataclass(frozen=True)
class JsonRpcErrorBody(DeclaredRecord):
    """JSON-RPC 2.0 error payload."""

    code: int = -32000
    message: str = "JSON-RPC error"


@dataclass(frozen=True)
class JsonRpcErrorReply(DeclaredRecord):
    """JSON-RPC 2.0 error response envelope."""

    id: int | str | None = None
    error: JsonRpcErrorBody = field(default_factory=JsonRpcErrorBody)
    jsonrpc: Literal["2.0"] = "2.0"


@dataclass(frozen=True)
class JsonRpcCallReply(DeclaredRecord):
    """JSON-RPC 2.0 ``tools/call`` response envelope."""

    id: int | str
    result: JsonRpcCallResultBody
    jsonrpc: Literal["2.0"] = "2.0"

    def structured(self) -> dict[str, JsonValue]:
        if self.result.is_error:
            detail = self.result.content[0].text if self.result.content else "Remote call failed"
            raise RemoteCallFailedError(detail)
        if self.result.structured_content:
            return self.result.structured_content
        if self.result.content:
            return FieldCodec.decode(
                dict[str, JsonValue],
                FieldCodec.parse(self.result.content[0].text.encode("utf-8")),
            )
        return {}


@dataclass(frozen=True)
class JsonRpcToolSummary(DeclaredRecord):
    """Tool metadata entry in ``tools/list``."""

    name: str
    description: str = ""


@dataclass(frozen=True)
class JsonRpcToolsListBody(DeclaredRecord):
    tools: tuple[JsonRpcToolSummary, ...] = ()


@dataclass(frozen=True)
class JsonRpcToolsListReply(DeclaredRecord):
    id: int | str
    result: JsonRpcToolsListBody
    jsonrpc: Literal["2.0"] = "2.0"


class ServiceAccess(ABC):
    """Location-transparent client interface answering ``ServiceRequest`` instances."""

    @abstractmethod
    def call(self, request: ServiceRequest[_ResultT]) -> _ResultT:
        """Execute ``request`` locally or remotely and return its typed result."""

    def serves(self, request_type: type[ServiceRequest[ServiceResultRecord]]) -> bool:
        del request_type
        return True


class DispatchedServiceAccess(MroDispatch, ServiceAccess):
    """``ServiceAccess`` routing calls polymorphically by ``ServiceRequest`` MRO."""

    def call(self, request: ServiceRequest[_ResultT]) -> _ResultT:
        handler = type(self).handler_for(type(request))
        result: _ResultT = handler(self, request)
        return result


LocalRequestHandler = Callable[[ServiceRequest[ServiceResultRecord]], ServiceResultRecord]


class LocalServiceAccess(DispatchedServiceAccess):
    """In-process / local observation-child ``ServiceAccess``."""

    def __init__(
        self,
        handler: LocalRequestHandler,
        *,
        observation: ObservationProcess | None = None,
    ) -> None:
        self._handler = handler
        self._observation = observation

    @handles(ExternalReadServiceRequest)
    def apply_external_read(self, request: ExternalReadServiceRequest[_ResultT]) -> _ResultT:
        if self._observation:
            payload = self._observation.read_from_thread(
                ConcurrentObservationRead(
                    query_name=request.tool_name(),
                    parameters=request.encode_arguments(),
                )
            )
            return request.decode_result(payload)
        return self._call_handler(request)

    @handles(ReadServiceRequest)
    def apply_read(self, request: ReadServiceRequest[_ResultT]) -> _ResultT:
        if self._observation:
            payload = self._observation.read_from_thread(
                SerialObservationRead(
                    query_name=request.tool_name(),
                    parameters=request.encode_arguments(),
                )
            )
            return request.decode_result(payload)
        return self._call_handler(request)

    @handles(ServiceRequest)
    def apply_mutation(self, request: ServiceRequest[_ResultT]) -> _ResultT:
        return self._call_handler(request)

    def _call_handler(self, request: ServiceRequest[_ResultT]) -> _ResultT:
        outcome: _ResultT = self._handler(request)  # type: ignore[assignment]
        return outcome


class ConnectionEpoch:
    """Thread-safe monotonic connection generation synced across worker processes."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.value = 0

    def bump(self) -> int:
        with self._lock:
            self.value += 1
            return self.value

    def advance_to(self, target: int) -> None:
        with self._lock:
            if target > self.value:
                self.value = target


class ThreadConnection(threading.local):
    """Per-thread keepalive ``HTTPSConnection`` resetting on epoch bump or idle timeout."""

    def __init__(
        self,
        profile: UiConnectionProfile,
        context: ssl.SSLContext,
        timeout: float,
        epoch: ConnectionEpoch,
    ) -> None:
        self.connection = profile.connection(context, timeout)
        self.generation = epoch.value
        self.last_used = 0.0

    def prepare(
        self,
        generation: int,
        idle_seconds: float,
        now: float,
    ) -> http.client.HTTPSConnection:
        idle = self.last_used > 0.0 and (now - self.last_used) >= idle_seconds
        if self.generation != generation or idle:
            self.connection.close()
            self.generation = generation
            self.last_used = 0.0
        return self.connection

    def mark_used(self, now: float) -> None:
        self.last_used = now


class RemoteObservationPeer(ObservationPeer):
    """Dedicated daemon event-loop thread relaying frames over an authenticated WebSocket."""

    def __init__(
        self,
        access: RemoteServiceAccess,
        codec: type[EncodedConnection[ObservationRequest, ObservationServiceResult]],
        *,
        observe_path: str = DEFAULT_OBSERVE_PATH,
    ) -> None:
        self.url_text = str(access.endpoint.url.with_path(observe_path))
        self._observe_path = observe_path
        viewer_sock, relay_sock = socket.socketpair()
        self.connection = access.viewer_end(viewer_sock.detach(), codec)
        self.ending: RelayEnding = RemotePeerClosed()
        self.loop = asyncio.new_event_loop()
        self.lifetime = threading.Lock()
        self.task = self.loop.create_task(self._carry(RelayConnection(relay_sock.detach()), access))
        self.thread = threading.Thread(
            target=self._run,
            name="zmqruntime-remote-observation",
            daemon=True,
        )
        self.thread.start()

    def _run(self) -> None:
        try:
            self.loop.run_until_complete(self.task)
        except asyncio.CancelledError:
            self.ending = ObservationRetired()
        finally:
            with self.lifetime:
                self.loop.run_until_complete(self.loop.shutdown_default_executor())
                self.loop.close()

    async def _carry(self, local: RelayConnection, access: RemoteServiceAccess) -> None:
        try:
            async with access.open_websocket_channel(self._observe_path) as remote_ws:
                self.ending = await relay_frames(local, remote_ws)
            access.reset_connections()
        except Exception as error:
            self.ending = RemoteEndpointUnreachable(error)
            access.reset_connections()
        finally:
            local.close()

    def join(self) -> None:
        self.thread.join()

    def await_end(self, seconds: float) -> None:
        self.thread.join(seconds)

    def retire(self) -> None:
        with self.lifetime:
            if not self.loop.is_closed():
                self.loop.call_soon_threadsafe(self.task.cancel)
        self.join()

    def service_failed(self, traceback_text: str) -> ObserverDiedError:
        return RemoteObserverClosedError(self.url_text, RemoteServiceFailed(traceback_text))

    def connection_closed(self) -> ObserverDiedError:
        return RemoteObserverClosedError(self.url_text, self.ending)


@dataclass(frozen=True)
class RemoteServiceAccess(UiConnectionProfile, ServiceAccess, ObservationSource):
    """Authenticated HTTPS keepalive JSON-RPC client and WebSocket ``ObservationSource``."""

    timeout_seconds: ClassVar[float] = 30.0
    keepalive_idle_seconds: ClassVar[float] = 60.0
    observe_path: ClassVar[str] = DEFAULT_OBSERVE_PATH

    @classmethod
    def from_profile(cls: type[_RemoteAccessT], profile: UiConnectionProfile) -> _RemoteAccessT:
        return cls(
            endpoint=profile.endpoint,
            credential=profile.credential,
            route=profile.route,
        )

    def viewer_end(self, handle: int, codec: type[EncodedConnection[_SendT, _RecvT]]) -> RecordConnection[_SendT, _RecvT]:
        return codec(handle)

    @cached_property
    def tls(self) -> ssl.SSLContext:
        return ssl.create_default_context()

    @cached_property
    def connection_epoch(self) -> ConnectionEpoch:
        return ConnectionEpoch()

    @cached_property
    def connections(self) -> ThreadConnection:
        return ThreadConnection(self, self.tls, self.timeout_seconds, self.connection_epoch)

    def reset_connections(self) -> None:
        self.connection_epoch.bump()

    @property
    def headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.credential.token}",
            "Content-Type": "application/json",
            "Accept-Encoding": "gzip",
        }

    def observation_peer(self, codec: type[EncodedConnection[ObservationRequest, ObservationServiceResult]]) -> RemoteObservationPeer:
        return RemoteObservationPeer(self, codec, observe_path=self.observe_path)

    @asynccontextmanager
    async def open_websocket_channel(
        self,
        path: str = DEFAULT_OBSERVE_PATH,
        *,
        heartbeat: float | None = WEBSOCKET_HEARTBEAT_SECONDS,
    ) -> AsyncIterator[WebSocketChannel]:
        import aiohttp

        ws_timeout = aiohttp.ClientWSTimeout(ws_receive=None, ws_close=2.0)
        session: aiohttp.ClientSession = self.route.create_aiohttp_session(  # type: ignore[assignment]
            ssl_context=self.tls
        )
        target_url = str(self.endpoint.url.with_path(path))
        async with (
            session,
            session.ws_connect(
                target_url,
                headers={"Authorization": f"Bearer {self.credential.token}"},
                ssl=self.tls,
                heartbeat=heartbeat,
                timeout=ws_timeout,
                max_msg_size=WEBSOCKET_MAX_MESSAGE_BYTES,
            ) as ws,
        ):
            yield AiohttpWebSocketChannel(ws)

    def call(self, request: ServiceRequest[_ResultT]) -> _ResultT:
        structured = self.post(request)
        return request.decode_result(structured)

    def post(self, request: ServiceRequest[_ResultT]) -> dict[str, JsonValue]:
        try:
            return self.exchange(request)
        except ConnectionDroppedError as dropped:
            return request.on_dropped_connection(self, dropped)

    def exchange(self, request: ServiceRequest[_ResultT]) -> dict[str, JsonValue]:
        envelope = JsonRpcCallEnvelope(
            id=1,
            params=JsonRpcToolCallParams(
                name=request.tool_name(),
                arguments=request.encode_arguments(),
            ),
        )
        raw_reply = self.round_trip(envelope, JsonRpcCallEnvelope)
        parsed = FieldCodec.parse(raw_reply)
        try:
            return FieldCodec.decode(JsonRpcCallReply, parsed).structured()
        except MalformedRecord:
            err_reply = FieldCodec.decode(JsonRpcErrorReply, parsed)
            raise RemoteCallFailedError(err_reply.error.message) from None

    def round_trip(self, envelope: object, envelope_type: type) -> bytes:
        body = FieldCodec.compact(FieldCodec.encode(envelope, envelope_type)).encode("utf-8")
        thread_conn = self.connections
        conn = thread_conn.prepare(
            self.connection_epoch.value,
            self.keepalive_idle_seconds,
            time.monotonic(),
        )
        try:
            conn.request("POST", self.endpoint.url.raw_path_qs, body, self.headers)
            response = conn.getresponse()
            payload = response.read()
        except (OSError, http.client.HTTPException) as error:
            conn.close()
            thread_conn.last_used = 0.0
            self.forget_served()
            raise ConnectionDroppedError(
                f"Connection to {self.endpoint.host} dropped: {error}"
            ) from error
        thread_conn.mark_used(time.monotonic())
        if response.headers.get("Content-Encoding") == "gzip":
            payload = gzip.decompress(payload)
        if response.status >= 400:
            raise ServiceHTTPError(
                str(self.endpoint.url),
                response.status,
                response.reason,
                response.headers,
                io.BytesIO(payload),
            )
        return payload

    @cached_property
    def served_tools(self) -> frozenset[str]:
        raw = self.round_trip(JsonRpcToolsListEnvelope(id=1), JsonRpcToolsListEnvelope)
        reply = FieldCodec.decode(JsonRpcToolsListReply, json.loads(raw.decode("utf-8")))
        return frozenset(tool.name for tool in reply.result.tools)

    def serves(self, request_type: type[ServiceRequest[ServiceResultRecord]]) -> bool:
        return request_type.tool_name() in self.served_tools

    def forget_served(self) -> None:
        self.__dict__.pop("served_tools", None)

    @staticmethod
    def run_awaited(work: Callable[[], Awaitable[_CoroT]]) -> _CoroT:
        """Run an async factory on an isolated worker thread even when the caller has a loop."""
        with ThreadPoolExecutor(max_workers=1) as pool:
            return pool.submit(lambda: asyncio.run(work())).result()
