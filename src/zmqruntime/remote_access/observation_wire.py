"""Observation wire framing, duplex WebSocket relays, and relay termination records.

Carries nominal ``FieldCodec`` records (never ``pickle``) across process pipes and
WebSockets so local child processes and untrusted network peers share one contract.
"""

from __future__ import annotations

import asyncio
import errno
import math
import os
import select
import socket
import struct
import threading
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, ClassVar, Generic, TypeVar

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


_FRAME_LENGTH = struct.Struct("!I")
_ATOMIC_SEND_LIMIT = 16384


class RelayConnection:
    """Pure-Python 4-byte length-prefixed socket connection with bounded write timeout
    and ``SHUT_RDWR`` wakeup (zero ``_multiprocessing`` C-extension dependency)."""

    write_timeout_seconds: ClassVar[int] = 30

    def __init__(self, handle: int, readable: bool = True, writable: bool = True) -> None:
        self._sock = socket.socket(fileno=handle)
        self._sock.setblocking(True)
        self._readable = readable
        self._writable = writable
        self._read_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self.configure_socket(handle)

    @property
    def closed(self) -> bool:
        return self._sock.fileno() < 0

    @property
    def readable(self) -> bool:
        return self._readable

    @property
    def writable(self) -> bool:
        return self._writable

    def fileno(self) -> int:
        fd = self._sock.fileno()
        if fd < 0:
            raise OSError("handle is closed")
        return fd

    @classmethod
    def configure_socket(cls, handle: int) -> None:
        if os.name != "posix" or handle < 0:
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
        if os.name != "posix" or handle < 0:
            return
        with socket.socket(fileno=os.dup(handle)) as peer:
            try:
                peer.shutdown(socket.SHUT_RDWR)
            except OSError as error:
                if error.errno not in (errno.ENOTCONN, errno.ENOTSOCK):
                    raise

    def poll(self, timeout: float = 0.0) -> bool:
        if not self._readable:
            raise OSError("connection is write-only")
        fd = self.fileno()
        if hasattr(select, "poll"):
            poller = select.poll()
            poller.register(fd, select.POLLIN | select.POLLPRI)
            if math.isinf(timeout) and timeout > 0:
                return bool(poller.poll())
            return bool(poller.poll(max(0, int(math.ceil(timeout * 1000.0)))))
        if math.isinf(timeout) and timeout > 0:
            ready, _, _ = select.select([self._sock], [], [])
            return bool(ready)
        ready, _, _ = select.select([self._sock], [], [], max(0.0, timeout))
        return bool(ready)

    def send_bytes(self, buf: bytes | bytearray | memoryview) -> None:
        if not self._writable:
            raise OSError("connection is read-only")
        self.fileno()
        view = memoryview(buf)
        header = _FRAME_LENGTH.pack(len(view))
        with self._write_lock:
            if len(view) <= _ATOMIC_SEND_LIMIT:
                self._sock.sendall(header + bytes(view))
            else:
                self._sock.sendall(header)
                self._sock.sendall(view)

    def _recv_exact(self, size: int) -> bytes:
        target = bytearray(size)
        view = memoryview(target)
        offset = 0
        while offset < size:
            nbytes = self._sock.recv_into(view[offset:])
            if nbytes == 0:
                raise EOFError
            offset += nbytes
        return bytes(target)

    def recv_bytes(self) -> bytes:
        if not self._readable:
            raise OSError("connection is write-only")
        self.fileno()
        with self._read_lock:
            (size,) = _FRAME_LENGTH.unpack(self._recv_exact(_FRAME_LENGTH.size))
            if size == 0:
                return b""
            return self._recv_exact(size)

    def interrupt(self) -> None:
        """Unblock any concurrent reader/writer on this connection if still open."""
        if not self.closed:
            try:
                self._sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def close(self) -> None:
        if not self.closed:
            self.interrupt()
            self._sock.close()

    def __enter__(self) -> RelayConnection:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        del exc_type, exc, tb
        self.close()


class ReceivedWebSocketFrame(ABC):
    """Nominal inbound WebSocket frame classification avoiding nullable tuple returns."""

    @abstractmethod
    async def forward_to_local(self, connection: RelayConnection) -> tuple[RelayEnding, ...]:
        """Forward binary payload to ``connection`` or return terminal ``(RelayEnding,)``."""


@dataclass(frozen=True)
class BinaryWebSocketFrame(ReceivedWebSocketFrame):
    """Valid binary record frame arriving from the WebSocket peer."""

    payload: bytes

    async def forward_to_local(self, connection: RelayConnection) -> tuple[RelayEnding, ...]:
        await asyncio.to_thread(connection.send_bytes, self.payload)
        return ()


@dataclass(frozen=True)
class ClosedWebSocketFrame(ReceivedWebSocketFrame):
    """Clean WebSocket close/EOF frame."""

    async def forward_to_local(self, connection: RelayConnection) -> tuple[RelayEnding, ...]:
        del connection
        return (PeerClosed(),)


@dataclass(frozen=True)
class InvalidWebSocketFrame(ReceivedWebSocketFrame):
    """Non-binary WebSocket frame rejected by the binary nominal protocol."""

    kind: str

    async def forward_to_local(self, connection: RelayConnection) -> tuple[RelayEnding, ...]:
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


async def relay_frames(connection: RelayConnection, peer: WebSocketChannel) -> RelayEnding:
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


_SendT = TypeVar("_SendT")
_RecvT = TypeVar("_RecvT")


class RecordConnection(RelayConnection, ABC, Generic[_SendT, _RecvT]):
    """Nominal record-framed socket connection encoding ``_SendT`` and decoding ``_RecvT``."""

    def send(self, obj: _SendT) -> None:
        self.send_bytes(self.encode_packet(obj))

    def recv(self) -> _RecvT:
        return self.decode_packet(self.recv_bytes())

    @abstractmethod
    def encode_packet(self, obj: _SendT) -> bytes:
        """Serialize ``obj`` into a wire packet."""

    @abstractmethod
    def decode_packet(self, packet: bytes) -> _RecvT:
        """Deserialize ``packet`` into a nominal record."""


class EncodedConnection(RecordConnection[_SendT, _RecvT]):
    """Pipe/socket framing encoding ``sends_type()`` and decoding ``receives_type()`` via ``FieldCodec``."""

    @classmethod
    @abstractmethod
    def sends_type(cls) -> type[_SendT]:
        """Nominal wire record root sent on this connection."""

    @classmethod
    @abstractmethod
    def receives_type(cls) -> type[_RecvT]:
        """Nominal wire record root received on this connection."""

    def encode_packet(self, obj: _SendT) -> bytes:
        return self.encode(obj)

    def decode_packet(self, packet: bytes) -> _RecvT:
        return self.decode(packet)

    @classmethod
    def encode(cls, obj: _SendT) -> bytes:
        return FieldCodec.compact(FieldCodec.encode_document(obj, cls.sends_type())).encode("utf-8")

    @classmethod
    def decode(cls, packet: bytes) -> _RecvT:
        document = FieldCodec.parse(packet.decode("utf-8"))
        try:
            return FieldCodec.decode_document(cls.receives_type(), document)
        except MalformedRecord as cause:
            raise PeerRecordUnreadableError.reading(cause) from cause
