"""Location-transparent ND-array and ROI transfer payloads.

Same-kernel local IPC/loopback transfers use ``LocalSharedMemoryTransferPayload``
zero-copy shared memory; cross-host TCP, SSH-tunnel, and Tailnet transfers use
``RemoteStreamTransferPayload`` wrapping ``ArrayWireFrame`` byte frames.
Thin clients inspect shapes, dtypes, and headers without importing NumPy.
"""

from __future__ import annotations

import os
import uuid
from abc import abstractmethod
from collections.abc import Iterable
from types import TracebackType
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Annotated, ClassVar

from annotated_types import Ge
from python_introspect.nominal import (
    DeclaredRecord,
    FieldCodec,
    JsonValue,
    TaggedRecordMember,
    TaggedUnion,
)

from zmqruntime.config import NonBlankString

if TYPE_CHECKING:
    from multiprocessing import shared_memory

    import numpy as np
    from arraybridge.wire_frame import (
        ArrayRoiSelection,
        ArrayWireCompression,
        ArrayWireFrame,
        ArrayWireHeader,
    )

TransferAxisExtent = Annotated[int, Ge(0)]
_IS_POSIX = os.name == "posix"


def _release_non_owning_receiver(memory: shared_memory.SharedMemory) -> None:
    """Prevent POSIX resource_tracker from unlinking sender-owned shared memory on exit."""
    if _IS_POSIX:
        from multiprocessing import resource_tracker

        resource_tracker.unregister(memory._name, "shared_memory")  # type: ignore[attr-defined]


class TransferPayload(TaggedUnion, affix="TransferPayload"):
    """Nominal wire union for location-transparent ND-array transfer."""

    wire_key: ClassVar[str] = "transfer"

    @abstractmethod
    def shape_tuple(self) -> tuple[int, ...]:
        """Return array shape without importing NumPy."""

    @abstractmethod
    def dtype_str(self) -> str:
        """Return array dtype descriptor string without importing NumPy."""

    @abstractmethod
    def raw_bytes(self) -> bytes:
        """Return uncompressed C-contiguous payload bytes (NumPy-free for remote streams)."""

    @abstractmethod
    def materialize_numpy(self) -> np.ndarray:
        """Materialize a writable host NumPy array from this transfer payload."""

    def to_item(
        self,
        *,
        path: str = "",
        metadata: dict[str, JsonValue] | None = None,
    ) -> TransferredImageItem:
        """Wrap this payload in a nominal ``TransferredImageItem`` envelope."""
        resolved_meta = dict(metadata) if metadata else {}
        return TransferredImageItem(transfer=self, path=path, metadata=resolved_meta)

    def to_item_wire(self, *, path: str) -> dict[str, JsonValue]:
        """Project a viewer batch item mapping retaining nominal transfer identity."""
        return FieldCodec.encode_record(self.to_item(path=path))


@dataclass(frozen=True)
class LocalSharedMemoryTransferPayload(TaggedRecordMember, TransferPayload):
    """Same-kernel POSIX/Windows shared-memory array transfer payload."""

    shm_name: NonBlankString
    shape: tuple[TransferAxisExtent, ...]
    dtype: NonBlankString
    unlink_on_read: bool = True

    def shape_tuple(self) -> tuple[int, ...]:
        return self.shape

    def dtype_str(self) -> str:
        return self.dtype

    def raw_bytes(self) -> bytes:
        return self.materialize_numpy().tobytes()

    @classmethod
    def allocate(
        cls,
        data: object,
        *,
        shm_prefix: str = "zmq_",
        unlink_on_read: bool = True,
    ) -> tuple[LocalSharedMemoryTransferPayload, shared_memory.SharedMemory]:
        """Allocate a shared-memory block populated with ``data`` and return ``(payload, shm)``."""
        from multiprocessing import shared_memory

        import numpy as np

        np_data = np.ascontiguousarray(np.asarray(data))
        shm_name = f"{shm_prefix}{uuid.uuid4().hex[:12]}"
        shm = shared_memory.SharedMemory(
            create=True,
            size=max(1, int(np_data.nbytes)),
            name=shm_name,
        )
        view: np.ndarray = np.ndarray(np_data.shape, dtype=np_data.dtype, buffer=shm.buf)
        view[:] = np_data[:]
        payload = cls(
            shm_name=shm_name,
            shape=tuple(int(dim) for dim in np_data.shape),
            dtype=str(np_data.dtype),
            unlink_on_read=unlink_on_read,
        )
        return payload, shm

    def materialize_numpy(self) -> np.ndarray:
        """Attach to shared memory, copy into a writable array, and close/unlink cleanly."""
        from multiprocessing import shared_memory

        import numpy as np

        memory = shared_memory.SharedMemory(name=self.shm_name)
        try:
            if not self.unlink_on_read:
                _release_non_owning_receiver(memory)
            result = np.ndarray(self.shape, dtype=np.dtype(self.dtype), buffer=memory.buf).copy()
        finally:
            memory.close()
            if self.unlink_on_read:
                memory.unlink()
        return result


@dataclass(frozen=True)
class _WireHeaderSummary(DeclaredRecord):
    """Thin-client projection of ``ArrayWireHeader`` geometry without importing ``arraybridge``."""

    shape: tuple[TransferAxisExtent, ...]
    dtype: NonBlankString
    itemsize: int
    compression: str = "raw"
    source_shape: tuple[TransferAxisExtent, ...] | None = None
    roi: JsonValue = None


@dataclass(frozen=True)
class RemoteStreamTransferPayload(TaggedRecordMember, TransferPayload):
    """Cross-host ND-array/ROI byte-frame transfer payload backed by ``ArrayWireFrame``."""

    header_bytes: bytes
    payload: bytes

    def _header_summary(self) -> _WireHeaderSummary:
        return FieldCodec.decode(_WireHeaderSummary, FieldCodec.parse(self.header_bytes))

    def shape_tuple(self) -> tuple[int, ...]:
        return self._header_summary().shape

    def dtype_str(self) -> str:
        return self._header_summary().dtype

    def raw_bytes(self) -> bytes:
        """Decompress payload bytes in pure Python without importing NumPy."""
        frame = self.to_wire_frame()
        return frame.header.compression.decode_bytes(frame.payload, frame.header.expected_nbytes)

    @classmethod
    def from_wire_frame(cls, frame: ArrayWireFrame) -> RemoteStreamTransferPayload:
        """Wrap an ``ArrayWireFrame`` as a network transfer payload without touching NumPy."""
        header_bytes, payload_bytes = frame.to_multipart()
        return cls(header_bytes=header_bytes, payload=payload_bytes)

    def to_wire_frame(self) -> ArrayWireFrame:
        """Reconstruct the ``ArrayWireFrame`` without touching NumPy."""
        from arraybridge.wire_frame import ArrayWireFrame

        return ArrayWireFrame.from_multipart(self.header_bytes, self.payload)

    def header_record(self) -> ArrayWireHeader:
        """Return the typed ``ArrayWireHeader`` without touching NumPy."""
        return self.to_wire_frame().header

    @classmethod
    def from_array(
        cls,
        data: object,
        *,
        roi: ArrayRoiSelection | None = None,
        compression: type[ArrayWireCompression] | None = None,
    ) -> RemoteStreamTransferPayload:
        """Slice ``data`` natively (when ``roi`` is given) and frame for remote transfer."""
        from arraybridge.wire_frame import ArrayWireFrame, ZlibArrayWireCompression

        selected_compression = compression or ZlibArrayWireCompression
        frame = ArrayWireFrame.from_array(data, roi=roi, compression=selected_compression)
        return cls.from_wire_frame(frame)

    def materialize_numpy(self) -> np.ndarray:
        """Decompress and decode into a writable host NumPy ``ndarray``."""
        return self.to_wire_frame().to_numpy()


@dataclass(frozen=True)
class TransferredImageItem(DeclaredRecord):
    """Nominal viewer image transfer envelope across local SHM and remote streams."""

    transfer: TransferPayload
    path: str = ""
    metadata: dict[str, JsonValue] = field(default_factory=dict)

    def materialize_item(self) -> dict[str, object]:
        """Materialize ``data`` from ``transfer`` alongside ``path`` and ``metadata``."""
        return {
            "path": self.path,
            "metadata": dict(self.metadata),
            "data": self.transfer.materialize_numpy(),
        }

    @classmethod
    def materialize_batch(cls, items: Iterable[object]) -> list[dict[str, object]]:
        """Decode and materialize a batch of ``TransferredImageItem`` wire records."""
        return [FieldCodec.decode(cls, item).materialize_item() for item in items]


class SharedMemoryLease:
    """RAII sender-side handle owner closing POSIX ``SharedMemory`` file descriptors cleanly."""

    def __init__(
        self,
        handles: Iterable[shared_memory.SharedMemory] = (),
        *,
        unlink_on_exit: bool = False,
    ) -> None:
        self._handles: tuple[shared_memory.SharedMemory, ...] = tuple(handles)
        self._unlink_on_exit = unlink_on_exit
        self._closed = False

    @property
    def handles(self) -> tuple[shared_memory.SharedMemory, ...]:
        return self._handles

    @property
    def segment_count(self) -> int:
        return len(self._handles)

    @property
    def closed(self) -> bool:
        return self._closed

    def close_handles(self, *, unlink: bool = False) -> None:
        """Close held file descriptors once and optionally unlink named SHM segments."""
        if self._closed:
            return
        self._closed = True
        for shm in self._handles:
            shm.close()
            if unlink:
                try:
                    shm.unlink()
                except FileNotFoundError:
                    pass

    def __enter__(self) -> SharedMemoryLease:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        del exc_type, exc, tb
        self.close_handles(unlink=self._unlink_on_exit)
