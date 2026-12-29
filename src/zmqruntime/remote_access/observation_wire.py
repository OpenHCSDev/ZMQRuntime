"""Observation wire framing, duplex WebSocket relays, and relay termination records.

Carries nominal ``FieldCodec`` records (never ``pickle``) across process pipes and
WebSockets so local child processes and untrusted network peers share one contract.
"""

from __future__ import annotations

import asyncio
import errno
import os
import socket
import struct
from abc import ABC, abstractmethod
from dataclasses import dataclass
from multiprocessing.connection import Connection
from typing import TYPE_CHECKING, ClassVar

from python_introspect.nominal import FieldCodec, MalformedRecord

if TYPE_CHECKING:
    import aiohttp

WEBSOCKET_HEARTBEAT_SECONDS: float = 10.0
WEBSOCKET_MAX_MESSAGE_BYTES: int = 64 * 1024 * 1024
_CLOSED_SENTINEL = b""


class RelayEnding(ABC):
    """Nominal description of how a local-pipe <-> WebSocket frame relay terminated."""

    @abstractmethod
    def describe(self) -> str:
        """Human-readable ending reason."""


@dataclass(frozen=True)
class LocalSideEnded(RelayEnding):
    error: BaseException

    def describe(self) -> str:
        return f"the local side ended ({type(self.error).__name__})"


@dataclass(frozen=True)
class LocalSideStoppedReading(RelayEnding):
    error: BaseException

    def describe(self) -> str:
        return f"the local side stopped reading ({type(self.error).__name__})"


@dataclass(frozen=True)
class PeerSentFrame(RelayEnding):
    kind: str

    def describe(self) -> str:
        return f"the peer sent a non-binary {self.kind} frame"


@dataclass(frozen=True)
class PeerClosed(RelayEnding):
    def describe(self) -> str:
        return "the peer closed its socket"


@dataclass(frozen=True)
class RemotePeerClosed(RelayEnding):
    def describe(self) -> str:
        return "the remote service closed the observation"


@dataclass(frozen=True)
class ObservationRetired(RelayEnding):
    def describe(self) -> str:
        return "the client retired the observation"


@dataclass(frozen=True)
class RemoteEndpointUnreachable(RelayEnding):
    error: BaseException

    def describe(self) -> str:
        return f"{type(self.error).__name__}: {self.error}"


@dataclass(frozen=True)
class RemoteServiceFailed(RelayEnding):
    traceback: str

    def describe(self) -> str:
        return self.traceback


class RelayConnection(Connection):
    """Socket-backed ``multiprocessing.connection.Connection`` with bounded write timeout
    and ``SHUT_RDWR`` wakeup so closing unblocks concurrent worker ``recv_bytes`` calls."""

    write_timeout_seconds: ClassVar[int] = 30

    def __init__(self, handle: int, readable: bool = True, writable: bool = True) -> None:
        super().__init__(handle, readable, writable)
        self.configure_socket(handle)

    @classmethod
    def configure_socket(cls, handle: int) -> None:
        if os.name != "posix":
            return
        with socket.socket(fileno=os.dup(handle)) as peer:
            try:
                peer.setsockopt(
                    socket.SOL_SOCKET,
                    socket.SO_SNDTIMEO,
                    struct.pack("ll", cls.write_timeout_seconds, 0),
                )
            except OSError:
                pass

    @staticmethod
    def shutdown_handle(handle: int) -> None:
        if os.name != "posix":
            return
        with socket.socket(fileno=os.dup(handle)) as peer:
            try:
                peer.shutdown(socket.SHUT_RDWR)
            except OSError as error:
                if error.errno not in (errno.ENOTCONN, errno.ENOTSOCK):
                    raise

    def interrupt(self) -> None:
        """Unblock any concurrent reader/writer on this connection if still open."""
        if not self.closed:
            self.shutdown_handle(self.fileno())

    def close(self) -> None:
        self.interrupt()
        super().close()


class ReceivedWebSocketFrame(ABC):
    """Nominal inbound WebSocket frame classification avoiding nullable tuple returns."""

    @abstractmethod
    async def forward_to_local(self, connection: Connection) -> tuple[RelayEnding, ...]:
        """Forward binary payload to ``connection`` or return terminal ``(RelayEnding,)``."""


@dataclass(frozen=True)
class BinaryWebSocketFrame(ReceivedWebSocketFrame):
    """Valid binary record frame arriving from the WebSocket peer."""

    payload: bytes

    async def forward_to_local(self, connection: Connection) -> tuple[RelayEnding, ...]:
        await asyncio.to_thread(connection.send_bytes, self.payload)
        return ()


@dataclass(frozen=True)
class ClosedWebSocketFrame(ReceivedWebSocketFrame):
    """Clean WebSocket close/EOF frame."""

    async def forward_to_local(self, connection: Connection) -> tuple[RelayEnding, ...]:
        del connection
        return (PeerClosed(),)


@dataclass(frozen=True)
class InvalidWebSocketFrame(ReceivedWebSocketFrame):
    """Non-binary WebSocket frame rejected by the binary nominal protocol."""

    kind: str

    async def forward_to_local(self, connection: Connection) -> tuple[RelayEnding, ...]:
        del connection
        return (PeerSentFrame(self.kind),)


class WebSocketChannel(ABC):
    """Duplex binary frame channel bridged to a ``RelayConnection``."""

    @abstractmethod
    async def receive_frame(self) -> ReceivedWebSocketFrame:
        """Read and classify the next inbound WebSocket frame."""

    @abstractmethod
    async def send_bytes(self, data: bytes) -> None:
        """Send one binary record frame to the remote peer."""

    @abstractmethod
    async def close(self) -> None:
        """Close this WebSocket channel."""


class AiohttpWebSocketChannel(WebSocketChannel):
    """Production ``WebSocketChannel`` wrapping an ``aiohttp.ClientWebSocketResponse``."""

    def __init__(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        self._ws = ws

    async def receive_frame(self) -> ReceivedWebSocketFrame:
        from aiohttp import WSMsgType

        msg = await self._ws.receive()
        if msg.type is WSMsgType.BINARY:
            return BinaryWebSocketFrame(bytes(msg.data))
        if msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED):
            return ClosedWebSocketFrame()
        return InvalidWebSocketFrame(msg.type.name)

    async def send_bytes(self, data: bytes) -> None:
        await self._ws.send_bytes(data)

    async def close(self) -> None:
        await self._ws.close()


class MemoryWebSocketChannel(WebSocketChannel):
    """Paired in-memory async binary WebSocket channel for deterministic loopback tests."""

    def __init__(
        self,
        inbound: asyncio.Queue[tuple[bool, bytes]],
        outbound: asyncio.Queue[tuple[bool, bytes]],
    ) -> None:
        self._inbound = inbound
        self._outbound = outbound
        self._closed = False

    @classmethod
    def pair(cls) -> tuple[MemoryWebSocketChannel, MemoryWebSocketChannel]:
        q_ab: asyncio.Queue[tuple[bool, bytes]] = asyncio.Queue()
        q_ba: asyncio.Queue[tuple[bool, bytes]] = asyncio.Queue()
        return (cls(q_ab, q_ba), cls(q_ba, q_ab))

    async def receive_frame(self) -> ReceivedWebSocketFrame:
        is_open, payload = await self._inbound.get()
        if not is_open:
            return ClosedWebSocketFrame()
        return BinaryWebSocketFrame(payload)

    async def send_bytes(self, data: bytes) -> None:
        if self._closed:
            raise OSError("MemoryWebSocketChannel is closed.")
        await self._outbound.put((True, bytes(data)))

    async def close(self) -> None:
        if not self._closed:
            self._closed = True
            await self._outbound.put((False, _CLOSED_SENTINEL))


async def relay_frames(connection: Connection, peer: WebSocketChannel) -> RelayEnding:
    """Bidirectionally relay nominal binary record frames between ``connection`` and ``peer``."""
    loop = asyncio.get_running_loop()
    ended: asyncio.Future[RelayEnding] = loop.create_future()

    def record_end(ending: RelayEnding) -> None:
        if not ended.done():
            ended.set_result(ending)

    async def outward() -> None:
        try:
            while True:
                packet = await asyncio.to_thread(connection.recv_bytes)
                await peer.send_bytes(packet)
        except (EOFError, OSError) as error:
            record_end(LocalSideEnded(error))

    async def inward() -> None:
        try:
            while True:
                frame = await peer.receive_frame()
                endings = await frame.forward_to_local(connection)
                if endings:
                    record_end(endings[0])
                    return
        except OSError as error:
            record_end(LocalSideStoppedReading(error))

    directions = (asyncio.create_task(outward()), asyncio.create_task(inward()))
    try:
        await asyncio.wait((ended, *directions), return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in directions:
            task.cancel()
        await peer.close()
        await asyncio.wait(directions)
    for task in directions:
        if not task.cancelled():
            exc = task.exception()
            if exc:
                raise exc
    return ended.result()


class PeerRecordUnreadableError(MalformedRecord):
    """Peer sent a nominal wire record incompatible with this build's declarations."""

    @classmethod
    def reading(cls, cause: MalformedRecord) -> PeerRecordUnreadableError:
        first, _, _ = str(cause).partition("\n")
        return cls(
            "Client and service were built from incompatible nominal wire schemas; "
            f"update the older side. First record not read: {first}"
        )


class EncodedConnection(RelayConnection):
    """Pipe/socket framing encoding ``sends`` and decoding ``receives`` via ``FieldCodec``."""

    sends: ClassVar[type]
    receives: ClassVar[type]

    def send(self, obj: object) -> None:
        self.send_bytes(self.encode(obj))

    def recv(self) -> object:
        return self.decode(self.recv_bytes())

    @classmethod
    def encode(cls, obj: object) -> bytes:
        return FieldCodec.compact(FieldCodec.encode_document(obj, cls.sends)).encode("utf-8")

    @classmethod
    def decode(cls, packet: bytes) -> object:
        document = FieldCodec.parse(packet.decode("utf-8"))
        try:
            return FieldCodec.decode_document(cls.receives, document)
        except MalformedRecord as cause:
            raise PeerRecordUnreadableError.reading(cause) from cause
