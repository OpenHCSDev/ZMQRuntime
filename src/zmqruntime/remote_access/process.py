"""Off-GIL worker-process pool for remote JSON-RPC reads and push-frame decoding.

``RemoteReadProcess`` reserves 1 dedicated worker slot for ``ProcessViewerEnd``
push-observation record decoding (`BoundedSemaphore(max_workers - 1)`), ensuring
slow WAN reads never stall incoming live observation frames under the UI's GIL.
"""

from __future__ import annotations

import multiprocessing
from collections.abc import Callable
from concurrent.futures import Future, ProcessPoolExecutor
from dataclasses import dataclass
from functools import cached_property
from threading import BoundedSemaphore, Lock
from typing import ClassVar, TypeVar

from metaclass_registry.mro_dispatch import handles
from python_introspect.nominal import FieldCodec

from zmqruntime.remote_access.dispatch import (
    DispatchedServiceAccess,
    ExternalReadServiceRequest,
    ReadServiceRequest,
    RemoteServiceAccess,
    ServiceRequest,
    ServiceResultRecord,
)
from zmqruntime.remote_access.observation_wire import EncodedConnection, RelayConnection
from zmqruntime.remote_access.profiles import UiConnectionProfile

_ResultT = TypeVar("_ResultT", bound=ServiceResultRecord)
_T = TypeVar("_T")

_WORKER_ACCESS_SLOT: list[RemoteServiceAccess] = []


def _initialize_remote_worker(profile_wire: dict[str, object]) -> None:
    """Initialize each worker process with its own TLS context and keepalive socket."""
    profile = FieldCodec.decode(UiConnectionProfile, profile_wire)
    _WORKER_ACCESS_SLOT.clear()
    _WORKER_ACCESS_SLOT.append(RemoteServiceAccess.from_profile(profile))


def _execute_remote_read(
    request: ReadServiceRequest[_ResultT],
    generation: int = 0,
) -> _ResultT:
    if not _WORKER_ACCESS_SLOT:
        raise RuntimeError("RemoteReadProcess worker was not initialized.")
    access = _WORKER_ACCESS_SLOT[0]
    access.connection_epoch.advance_to(generation)
    return RemoteServiceAccess.call(access, request)


class RemoteReadProcess:
    """Bounded worker-process pool executing HTTPS reads and FieldCodec decoding off-GIL."""

    def __init__(
        self,
        profile: UiConnectionProfile,
        *,
        max_workers: int = 4,
        start_method: str = "spawn",
    ) -> None:
        if max_workers < 2:
            raise ValueError(
                "RemoteReadProcess requires max_workers >= 2 to reserve a push-decode slot."
            )
        profile_wire = FieldCodec.encode_record(profile.as_connection_profile())
        mp_ctx = multiprocessing.get_context(start_method)
        self.max_workers = max_workers
        self.workers = ProcessPoolExecutor(
            max_workers=max_workers,
            mp_context=mp_ctx,
            initializer=_initialize_remote_worker,
            initargs=(profile_wire,),
        )
        self._read_slots = BoundedSemaphore(max_workers - 1)

    @property
    def read_slot_capacity(self) -> int:
        """Number of concurrent RPC reads permitted while reserving 1 push-decode worker."""
        return self.max_workers - 1

    def submit(self, fn: Callable[..., _T], *args: object) -> Future[_T]:
        return self.workers.submit(fn, *args)

    def read(self, request: ReadServiceRequest[_ResultT], generation: int = 0) -> _ResultT:
        with self._read_slots:
            return self.workers.submit(_execute_remote_read, request, generation).result()

    def decode(self, decoder: Callable[[bytes], _T], packet: bytes) -> _T:
        """Decode an arrived observation packet using the unthrottled reserved worker slot."""
        return self.workers.submit(decoder, packet).result()

    def close(self) -> None:
        self.workers.shutdown(wait=True)


class ProcessViewerEnd(RelayConnection):
    """Client-side observation pipe decoding nominal packets inside ``RemoteReadProcess``."""

    def __init__(
        self,
        handle: int,
        process: RemoteReadProcess,
        codec: type[EncodedConnection],
    ) -> None:
        super().__init__(handle)
        self.process = process
        self.codec = codec

    def send(self, obj: object) -> None:
        self.send_bytes(self.codec.encode(obj))

    def recv(self) -> object:
        return self.process.decode(self.codec.decode, self.recv_bytes())


@dataclass(frozen=True)
class ProcessRemoteServiceAccess(DispatchedServiceAccess, RemoteServiceAccess):
    """Off-GIL ``RemoteServiceAccess`` dispatching reads to ``RemoteReadProcess`` by MRO."""

    max_read_workers: ClassVar[int] = 4
    start_method: ClassVar[str] = "spawn"
    _creation_lock: ClassVar[Lock] = Lock()

    @classmethod
    def from_profile(cls, profile: UiConnectionProfile) -> ProcessRemoteServiceAccess:
        return cls(
            endpoint=profile.endpoint,
            credential=profile.credential,
            route=profile.route,
        )

    @property
    def read_process(self) -> RemoteReadProcess:
        with self._creation_lock:
            return self._read_process

    @cached_property
    def _read_process(self) -> RemoteReadProcess:
        return RemoteReadProcess(
            self.as_connection_profile(),
            max_workers=self.max_read_workers,
            start_method=self.start_method,
        )

    @handles(ExternalReadServiceRequest)
    def call_external_read(self, request: ExternalReadServiceRequest[_ResultT]) -> _ResultT:
        return RemoteServiceAccess.call(self, request)

    @handles(ReadServiceRequest)
    def read_in_process(self, request: ReadServiceRequest[_ResultT]) -> _ResultT:
        return self.read_process.read(request, self.connection_epoch.value)

    @handles(ServiceRequest)
    def call_in_place(self, request: ServiceRequest[_ResultT]) -> _ResultT:
        return RemoteServiceAccess.call(self, request)

    def viewer_end(self, handle: int, codec: type[EncodedConnection]) -> ProcessViewerEnd:
        return ProcessViewerEnd(handle, self.read_process, codec)

    def close(self) -> None:
        if "_read_process" in self.__dict__:
            self._read_process.close()
