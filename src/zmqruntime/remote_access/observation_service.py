"""View-scoped push observation service, latest-digest coalescing, and client process.

Provides ``ObservationService``, ``ReadingObservation``, ``UnwrittenResults``,
``LocalObservationPeer``, and ``ObservationProcess`` parameterized over
``python_introspect.nominal.ViewName`` families and compatible with Python 3.10+.
"""

from __future__ import annotations

import asyncio
import itertools
import math
import os
import signal
import socket
import traceback
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import AsyncExitStack, ExitStack, aclosing
from dataclasses import dataclass, field, replace
from functools import partial
from types import MappingProxyType
from typing import TYPE_CHECKING, ClassVar, Generic, TypeVar

from metaclass_registry.declared_family import DeclaredFamily
from metaclass_registry.mro_dispatch import MroDispatch, handles
from python_introspect.nominal import (
    DeclaredRecord,
    JsonValue,
    TaggedRecordMember,
    TaggedUnion,
    ViewName,
)

from zmqruntime.remote_access.observation_wire import (
    EncodedConnection,
    RecordConnection,
    RelayConnection,
    RelayEnding,
)

_InterestT = TypeVar("_InterestT", bound="InterestRequest")
_ViewT = TypeVar("_ViewT", bound=ViewName)
_EMPTY_SNAPSHOTS: Mapping[str, JsonValue] = MappingProxyType({})


class ObservationEndedError(RuntimeError):
    """Terminal observation lifecycle exception shared by retired and died observers."""


class ObserverUnattachedError(RuntimeError):
    """Raised when a cross-thread read awaits an unattached ``ObservationProcess``."""


class ObserverSameLoopError(RuntimeError):
    """Raised when ``read_from_thread`` is called from the observation delivery loop itself."""


class ContendedObservationReadError(RuntimeError):
    """Transient backend contention prompting a bounded ``retry_busy`` pause."""


class ObserverStatus(ABC):
    """Reported observer health governing whether new observation requests may proceed."""

    @abstractmethod
    def raise_if_failed(self) -> None:
        """Raise terminal failure when this observer is no longer active."""

    def failure(self, create: Callable[[], ObserverDiedError]) -> ObserverDiedError:
        return create()

    def retire(self, process: ObservationProcess) -> None:
        del process


class NoObserverFailure(ObserverStatus):
    """Active observer status with no recorded failure."""

    def raise_if_failed(self) -> None:
        return None

    def retire(self, process: ObservationProcess) -> None:
        retired = ObserverRetiredError("The observation retired before the read was answered.")
        process.status = retired
        process.abandon_reads(retired)


class StoppedObserverStatusError(ObservationEndedError, ObserverStatus):
    """Terminal observer status that raises itself on subsequent operations."""

    def raise_if_failed(self) -> None:
        raise self


class ObserverRetiredError(StoppedObserverStatusError):
    """Observer was cleanly closed by its owner; pending reads must not replay here."""


@dataclass(frozen=True)
class ObserverReadFailed(ObserverStatus):
    """Unhandled local reader exception recorded onto the observer process."""

    error: BaseException

    def raise_if_failed(self) -> None:
        raise self.error

    def settle(self, process: ObservationProcess) -> None:
        process.status = self
        process.abandon_reads(self.error)


class ObserverDiedError(StoppedObserverStatusError):
    """Observation peer terminated unexpectedly; retains first recorded cause."""

    def failure(self, create: Callable[[], ObserverDiedError]) -> ObserverDiedError:
        del create
        return self


class ObserverProcessDiedError(ObserverDiedError):
    """Local child observation process exited or was killed by signal."""

    def __init__(self, process: BaseProcess, error: str = "") -> None:
        self.process = process
        self.error = error
        suffix = f":\n{error}" if error else ""
        super().__init__(f"The local observer (pid {process.pid}) {self.ending(process)}{suffix}")

    @staticmethod
    def ending(process: BaseProcess) -> str:
        code = process.exitcode
        if code == 0:
            return "exited with status 0"
        if code and code < 0:
            sig = -code
            return f"was killed by signal {sig} ({signal.strsignal(sig)})"
        if code:
            return f"exited with status {code}"
        return "closed its pipe and has not exited"


class RemoteObserverClosedError(ObserverDiedError):
    """Remote WebSocket observation ended with a recorded ``RelayEnding``."""

    def __init__(self, url_text: str, ending: RelayEnding) -> None:
        self.url_text = url_text
        self.ending = ending
        super().__init__(f"The remote observation at {url_text} closed:\n{ending.describe()}")


class ObservationSource(ABC):
    """Endpoint or local backend capable of opening an ``ObservationPeer``."""

    @abstractmethod
    def observation_peer(self, codec: type[EncodedConnection[ObservationRequest, ObservationServiceResult]]) -> ObservationPeer:
        """Start and return the ``ObservationPeer`` using ``codec`` for client-side framing."""


class ObserverEnd(ABC):
    """Terminal event reported when an observation connection ends."""

    @abstractmethod
    def reported_by(self, peer: ObservationPeer) -> ObserverDiedError:
        """Translate into the peer's concrete ``ObserverDiedError`` exception."""


@dataclass(frozen=True)
class ServiceReported(ObserverEnd):
    traceback: str

    def reported_by(self, peer: ObservationPeer) -> ObserverDiedError:
        return peer.service_failed(self.traceback)


@dataclass(frozen=True)
class ConnectionClosed(ObserverEnd):
    def reported_by(self, peer: ObservationPeer) -> ObserverDiedError:
        return peer.connection_closed()


@dataclass(frozen=True)
class ConnectionBroken(ObserverEnd):
    error: str

    def reported_by(self, peer: ObservationPeer) -> ObserverDiedError:
        return peer.connection_broken(self.error)


class ObservationPeer(ABC):
    """Local child process or remote WebSocket relay serving an ``ObservationProcess``."""

    connection: RecordConnection[ObservationRequest, ObservationServiceResult]

    @abstractmethod
    def join(self) -> None:
        """Block until the peer terminates without initiating termination."""

    @abstractmethod
    def await_end(self, seconds: float) -> None:
        """Wait up to ``seconds`` for peer termination."""

    def retire(self) -> None:
        """Initiate peer shutdown and wait for completion."""
        self.join()

    def died(self, end: ObserverEnd) -> ObserverDiedError:
        return end.reported_by(self)

    @abstractmethod
    def service_failed(self, traceback_text: str) -> ObserverDiedError:
        """Build the ``ObserverDiedError`` error when the remote/local service sent a traceback."""

    @abstractmethod
    def connection_closed(self) -> ObserverDiedError:
        """Build the ``ObserverDiedError`` error when the stream reached EOF."""

    def connection_broken(self, error: str) -> ObserverDiedError:
        del error
        return self.connection_closed()


class DefaultObservationView(ViewName):
    """Default view family member for general snapshot readings."""


class StreamObservationView(ViewName):
    """View family member for chunked log/telemetry stream readings."""


class RetirementObservationView(ViewName):
    """View family member for tracked-key retirement notifications."""


class RevisionState(ABC):
    """Nominal revision state tracking per-view monotonic tokens."""

    @abstractmethod
    def token_for(self, view_key: str) -> int:
        """Return monotonic token recorded for ``view_key``, or ``-1`` when unobserved."""

    def changed_since(self, view: type[ViewName], previous: RevisionState) -> bool:
        key = str(view.selection_key() or view.__name__)
        return self.token_for(key) != previous.token_for(key)


class NoRevisionState(RevisionState):
    """Initial unobserved revision baseline."""

    def token_for(self, view_key: str) -> int:
        del view_key
        return -1


@dataclass(frozen=True)
class ObservedRevision(DeclaredRecord, RevisionState):
    """Snapshot of monotonic per-view tokens and optional view payloads."""

    sequence: int
    view_tokens: dict[str, int] = field(default_factory=dict)
    snapshots: dict[str, JsonValue] = field(default_factory=dict)

    def token_for(self, view_key: str) -> int:
        return self.view_tokens.get(view_key, self.sequence)

    def snapshot_answer(self, request_id: int, query_name: str) -> ObservationReadAnswer:
        return ObservationReadAnswer(
            request_id=request_id,
            payload=self.snapshots.get(query_name, self.snapshots),
        )


class ObservationRequest(TaggedUnion, affix="ObservationRequest"):
    """Client-to-service nominal observation protocol commands and reads."""


class InterestRequest(TaggedRecordMember, ObservationRequest, declared_name=None):
    """Base subscription request activating or updating a ``ReadingObservation``."""


@dataclass(frozen=True)
class ObserveViewsRequest(InterestRequest):
    """Subscribe to view snapshots for the named ``views``."""

    views: tuple[str, ...] = ("default",)


@dataclass(frozen=True)
class ObserveStreamRequest(InterestRequest):
    """Subscribe to incremental stream chunks for ``stream_id`` after ``offset``."""

    stream_id: str
    offset: int = 0


@dataclass(frozen=True)
class ObserveRetirementsRequest(InterestRequest):
    """Subscribe to notifications when tracked entity keys vanish."""

    tracked_keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class StopInterestRequest(TaggedRecordMember, ObservationRequest):
    """Unsubscribe one active observation reading by its selection key."""

    reading_key: str


@dataclass(frozen=True)
class StopObserving(TaggedRecordMember, ObservationRequest):
    """Retire all active interests on this observation connection."""


class AwaitedObservationRead(TaggedRecordMember, ObservationRequest, declared_name=None):
    """Base correlated read answered on the observation channel."""

    request_id: int = 0


@dataclass(frozen=True)
class SerialObservationRead(AwaitedObservationRead):
    """Serial store/state read answered in arrival order between observation steps."""

    query_name: str = "snapshot"
    parameters: dict[str, JsonValue] = field(default_factory=dict)
    request_id: int = 0


@dataclass(frozen=True)
class ConcurrentObservationRead(AwaitedObservationRead):
    """Concurrent off-loop read (external probe or owner RPC) answered asynchronously."""

    query_name: str = "probe"
    parameters: dict[str, JsonValue] = field(default_factory=dict)
    request_id: int = 0


@dataclass(frozen=True)
class CancelObservationRead(TaggedRecordMember, ObservationRequest):
    """Cancel an in-flight awaited read by ``request_id``."""

    request_id: int


class ObservationServiceResult(TaggedUnion, affix="ServiceResult"):
    """Service-to-client nominal push updates, read replies, and terminal errors."""

    def replaces(self, previous: ObservationServiceResult) -> bool:
        """Whether this result coalesces and supersedes ``previous`` at the queue tail."""
        del previous
        return False

    def matches_coalesced_view(self, view_key: str) -> bool:
        """Whether this result is a coalescable snapshot for ``view_key``."""
        del view_key
        return False

    async def received(
        self,
        process: ObservationProcess,
        callback: Callable[[ObservationServiceResult], Awaitable[None]],
    ) -> None:
        """Deliver this result onto ``process``'s event loop."""
        del process
        await callback(self)


@dataclass(frozen=True)
class RevisionObservedResult(TaggedRecordMember, ObservationServiceResult):
    """Coalescable latest-digest snapshot for ``view_key``."""

    view_key: str
    sequence: int
    payload: JsonValue

    def replaces(self, previous: ObservationServiceResult) -> bool:
        return previous.matches_coalesced_view(self.view_key)

    def matches_coalesced_view(self, view_key: str) -> bool:
        return self.view_key == view_key


@dataclass(frozen=True)
class StreamChunkObservedResult(TaggedRecordMember, ObservationServiceResult):
    """Ordered non-coalescing stream chunk update."""

    stream_id: str
    offset: int
    chunk: str


@dataclass(frozen=True)
class ViewsRetiredResult(TaggedRecordMember, ObservationServiceResult):
    """Ordered notification naming retired entity keys."""

    retired_keys: tuple[str, ...]


@dataclass(frozen=True)
class ObservationReadAnswer(TaggedRecordMember, ObservationServiceResult):
    """Correlated reply settling one ``AwaitedObservationRead`` waiter."""

    request_id: int
    payload: JsonValue = None
    error_message: str = ""

    async def received(
        self,
        process: ObservationProcess,
        callback: Callable[[ObservationServiceResult], Awaitable[None]],
    ) -> None:
        del callback
        process.settle_read_answer(self)


@dataclass(frozen=True)
class ObservationFailed(TaggedRecordMember, ObservationServiceResult):
    """Terminal service traceback emitted before closing the observation pipe."""

    traceback: str

    async def received(
        self,
        process: ObservationProcess,
        callback: Callable[[ObservationServiceResult], Awaitable[None]],
    ) -> None:
        del callback
        await process.run_worker(partial(process.peer.await_end, 2.0))
        raise process.ended(ServiceReported(self.traceback))


class UnwrittenResults:
    """Order-preserving outbound result queue coalescing only replaceable tail digests.

    Ordered stream chunks, read answers, and failures are never passed, reordered,
    or dropped behind a coalesced snapshot.
    """

    def __init__(self) -> None:
        self._queued: deque[ObservationServiceResult] = deque()

    def offer(self, result: ObservationServiceResult) -> None:
        if self._queued and result.replaces(self._queued[-1]):
            self._queued[-1] = result
            return
        self._queued.append(result)

    def take(self) -> ObservationServiceResult:
        return self._queued.popleft()

    def has_pending(self) -> bool:
        return len(self._queued) > 0

    def __bool__(self) -> bool:
        return self.has_pending()


class ObservationBackend(ABC):
    """Domain state source observed by ``ObservationService``."""

    @abstractmethod
    def current_revision(self) -> ObservedRevision:
        """Capture current monotonic revision and view snapshots."""

    @abstractmethod
    def watch_changes(self) -> AsyncGenerator[object, None]:
        """Yield change events whenever underlying state mutates."""

    def answer_serial_read(self, request: SerialObservationRead) -> ObservationReadAnswer:
        return self.current_revision().snapshot_answer(request.request_id, request.query_name)

    async def answer_concurrent_read(
        self,
        request: ConcurrentObservationRead,
    ) -> ObservationReadAnswer:
        rev = await asyncio.to_thread(self.current_revision)
        return rev.snapshot_answer(request.request_id, request.query_name)

    def read_stream_chunk(self, stream_id: str, offset: int) -> tuple[str, int]:
        del stream_id
        return ("", offset)

    def retired_keys(self, tracked_keys: tuple[str, ...]) -> tuple[str, ...]:
        del tracked_keys
        return ()

    def close(self) -> None:
        """Release any backend resources on service retirement."""


class InMemoryObservationBackend(ObservationBackend):
    """In-memory observable state backend supporting push updates, streams, and retirements."""

    def __init__(
        self,
        initial_snapshots: Mapping[str, JsonValue] = _EMPTY_SNAPSHOTS,
    ) -> None:
        self._sequence = 0
        self._snapshots: dict[str, JsonValue] = dict(initial_snapshots)
        self._view_tokens: dict[str, int] = {key: 0 for key in self._snapshots}
        self._streams: dict[str, str] = {}
        self._active_keys: set[str] = set()
        self._subscribers: set[asyncio.Queue[int]] = set()

    def publish_view(self, view_key: str, payload: JsonValue) -> int:
        self._sequence += 1
        self._snapshots[view_key] = payload
        self._view_tokens[view_key] = self._sequence
        for queue in tuple(self._subscribers):
            queue.put_nowait(self._sequence)
        return self._sequence

    def _bump_view(self, view: type[ViewName]) -> int:
        self._sequence += 1
        view_key = str(view.selection_key() or view.__name__)
        self._view_tokens[view_key] = self._sequence
        for queue in tuple(self._subscribers):
            queue.put_nowait(self._sequence)
        return self._sequence

    def append_stream(self, stream_id: str, text: str) -> int:
        self._streams[stream_id] = self._streams.get(stream_id, "") + text
        return self._bump_view(StreamObservationView)

    def set_active_keys(self, keys: tuple[str, ...]) -> None:
        self._active_keys = set(keys)
        self._bump_view(RetirementObservationView)

    def current_revision(self) -> ObservedRevision:
        return ObservedRevision(
            sequence=self._sequence,
            view_tokens=dict(self._view_tokens),
            snapshots=dict(self._snapshots),
        )

    async def watch_changes(self) -> AsyncGenerator[object, None]:
        queue: asyncio.Queue[int] = asyncio.Queue()
        self._subscribers.add(queue)
        try:
            while True:
                token = await queue.get()
                yield token
        finally:
            self._subscribers.discard(queue)

    def read_stream_chunk(self, stream_id: str, offset: int) -> tuple[str, int]:
        full = self._streams.get(stream_id, "")
        chunk = full[offset:]
        return (chunk, len(full))

    def retired_keys(self, tracked_keys: tuple[str, ...]) -> tuple[str, ...]:
        if not self._active_keys:
            return ()
        return tuple(key for key in tracked_keys if key not in self._active_keys)


class CallableObservationBackend(ObservationBackend):
    """Adapter backend wrapping a synchronous snapshot callable and poll interval."""

    def __init__(
        self,
        snapshot_fn: Callable[[], Mapping[str, JsonValue]],
        *,
        poll_interval_seconds: float = 0.25,
    ) -> None:
        self._snapshot_fn = snapshot_fn
        self._poll_interval_seconds = poll_interval_seconds
        self._sequence = 0
        self._closed = False

    def current_revision(self) -> ObservedRevision:
        self._sequence += 1
        data = dict(self._snapshot_fn())
        tokens = {key: self._sequence for key in data}
        return ObservedRevision(
            sequence=self._sequence,
            view_tokens=tokens,
            snapshots=data,
        )

    async def watch_changes(self) -> AsyncGenerator[object, None]:
        while not self._closed:
            await asyncio.sleep(self._poll_interval_seconds)
            yield self._sequence + 1

    def close(self) -> None:
        self._closed = True


class ObservationStep:
    """Single cooperative generator yield produced by a ``ReadingObservation``."""

    def publish(self, service: ObservationService) -> None:
        del service

    def continue_stepping(self, service: ObservationService) -> None:
        service.observe_again()


@dataclass(frozen=True)
class EmittedObservationStep(ObservationStep):
    """Step publishing one ``ObservationServiceResult`` and scheduling continuation."""

    result: ObservationServiceResult

    def publish(self, service: ObservationService) -> None:
        service.send(self.result)


@dataclass(frozen=True)
class RetryObservationStep(ObservationStep):
    """Step marking transient contention without tight-spinning the event loop."""

    reading: ReadingObservation[InterestRequest, ViewName]

    def publish(self, service: ObservationService) -> None:
        self.reading.invalidate()
        service.mark_busy()

    def continue_stepping(self, service: ObservationService) -> None:
        del service


class Observation(
    DeclaredFamily,
    Generic[_InterestT],
    affix="Reading",
    declared_name=None,
):
    """Base view observation ordered deterministically by class declaration position."""

    def __init__(self, request: _InterestT) -> None:
        self.request = request

    def activate(self, service: ObservationService) -> None:
        del service

    def advance_stream_cursor(self, stream_id: str, cursor: int) -> int:
        del stream_id
        return cursor

    def for_interest(
        self,
        requested: Observation[InterestRequest],
    ) -> Observation[InterestRequest]:
        if (
            self.declared_position() == requested.declared_position()
            and self.request == requested.request
        ):
            return self
        self.close()
        return requested.continue_from(self)

    def continue_from(self, previous: Observation[InterestRequest]) -> Observation[_InterestT]:
        del previous
        return self

    def close(self) -> None:
        return None

    def retire_step(self, service: ObservationService, revision: ObservedRevision) -> None:
        del service, revision

    def step(self, service: ObservationService, revision: ObservedRevision) -> None:
        del service, revision


class ReadingObservation(
    Observation[_InterestT],
    Generic[_InterestT, _ViewT],
    declared_name=None,
):
    """Incremental generator-driven view reader scoped to a nominal ``ViewName``."""

    view: ClassVar[type[ViewName]]

    def __init__(self, request: _InterestT) -> None:
        super().__init__(request)
        self.steps: Generator[ObservationStep, None, None] = (_ for _ in ())
        self.read_revision: RevisionState = NoRevisionState()

    def close(self) -> None:
        self.steps.close()

    def invalidate(self) -> None:
        self.read_revision = NoRevisionState()

    def retry_step(self) -> ObservationStep:
        return RetryObservationStep(self)

    def step(self, service: ObservationService, revision: ObservedRevision) -> None:
        try:
            current_step = next(self.steps)
        except StopIteration:
            self.after_read(service)
            if revision.changed_since(self.view, self.read_revision):
                self.read_revision = revision
                self.steps = self.read(service.backend, revision)
                self.step(service, revision)
        else:
            current_step.publish(service)
            current_step.continue_stepping(service)

    @abstractmethod
    def read(
        self,
        backend: ObservationBackend,
        revision: ObservedRevision,
    ) -> Generator[ObservationStep, None, None]:
        """Yield incremental ``ObservationStep`` items for ``revision``."""

    def after_read(self, service: ObservationService) -> None:
        del service


class ViewRetirementReading(Observation[ObserveRetirementsRequest]):
    """Emits ``ViewsRetiredResult`` before snapshot steps when tracked keys disappear."""

    def __init__(self, request: ObserveRetirementsRequest) -> None:
        super().__init__(request)
        self._last_retired: tuple[str, ...] = ()

    def retire_step(self, service: ObservationService, revision: ObservedRevision) -> None:
        del revision
        retired = service.backend.retired_keys(self.request.tracked_keys)
        if retired and retired != self._last_retired:
            self._last_retired = retired
            service.send(ViewsRetiredResult(retired_keys=retired))


class RevisionSnapshotReading(ReadingObservation[ObserveViewsRequest, DefaultObservationView]):
    """Coalescable view snapshot reader emitting ``RevisionObservedResult`` frames."""

    view = DefaultObservationView

    def read(
        self,
        backend: ObservationBackend,
        revision: ObservedRevision,
    ) -> Generator[ObservationStep, None, None]:
        del backend
        for view_key in self.request.views:
            if view_key in revision.snapshots:
                yield EmittedObservationStep(
                    RevisionObservedResult(
                        view_key=view_key,
                        sequence=revision.token_for(view_key),
                        payload=revision.snapshots.get(view_key),
                    )
                )


class StreamSourceReading(ReadingObservation[ObserveStreamRequest, StreamObservationView]):
    """Ordered incremental reader for append-only log and telemetry streams."""

    view = StreamObservationView

    def __init__(self, request: ObserveStreamRequest) -> None:
        super().__init__(request)
        self.cursor = request.offset

    def advance_stream_cursor(self, stream_id: str, cursor: int) -> int:
        if self.request.stream_id == stream_id:
            return max(cursor, self.cursor)
        return cursor

    def continue_from(
        self,
        previous: Observation[InterestRequest],
    ) -> Observation[ObserveStreamRequest]:
        self.cursor = previous.advance_stream_cursor(self.request.stream_id, self.cursor)
        return self

    def read(
        self,
        backend: ObservationBackend,
        revision: ObservedRevision,
    ) -> Generator[ObservationStep, None, None]:
        del revision
        chunk, next_offset = backend.read_stream_chunk(self.request.stream_id, self.cursor)
        if chunk:
            start_offset = self.cursor
            self.cursor = next_offset
            yield EmittedObservationStep(
                StreamChunkObservedResult(
                    stream_id=self.request.stream_id,
                    offset=start_offset,
                    chunk=chunk,
                )
            )


class ObservationInterest(ABC):
    """Active or stopped collection of ``Observation`` subscriptions."""

    @abstractmethod
    def receive(
        self,
        observation: Observation[InterestRequest],
        service: ObservationService,
    ) -> None:
        """Register or update ``observation``."""

    @abstractmethod
    def stop(self) -> ObservationInterest:
        """Close all observations and transition to ``StoppedObservationInterest``."""

    def remove_by_key(self, reading_key: str) -> None:
        del reading_key

    async def observe(
        self,
        service: ObservationService,
        revision: ObservedRevision,
        attempted: set[int],
    ) -> None:
        del service, revision, attempted


class StoppedObservationInterest(ObservationInterest):
    def receive(
        self,
        observation: Observation[InterestRequest],
        service: ObservationService,
    ) -> None:
        del observation, service
        raise RuntimeError("The observation service has stopped accepting interests.")

    def stop(self) -> ObservationInterest:
        return self


class LiveObservationInterest(ObservationInterest):
    def __init__(self) -> None:
        self.observations: dict[
            type[Observation[InterestRequest]], Observation[InterestRequest]
        ] = {}

    def receive(
        self,
        observation: Observation[InterestRequest],
        service: ObservationService,
    ) -> None:
        kind = type(observation)
        if kind in self.observations:
            previous = self.observations[kind]
            selected = previous.for_interest(observation)
            self.observations[kind] = selected
            if selected is not previous:
                selected.activate(service)
        else:
            self.observations[kind] = observation
            observation.activate(service)
        service.observe_again()

    def stop(self) -> ObservationInterest:
        for active in self.observations.values():
            active.close()
        self.observations.clear()
        return StoppedObservationInterest()

    def remove_by_key(self, reading_key: str) -> None:
        for kind in tuple(self.observations):
            key = str(kind.selection_key() or kind.__name__)
            if reading_key in (key, kind.__name__):
                removed = self.observations.pop(kind)
                removed.close()

    async def observe(
        self,
        service: ObservationService,
        revision: ObservedRevision,
        attempted: set[int],
    ) -> None:
        ordered = tuple(
            sorted(
                self.observations.items(),
                key=lambda pair: pair[0].declared_position(),
            )
        )
        for kind, observation in ordered:
            await service.answer_pending(attempted)
            if self.observations.get(kind) is not observation:
                continue
            observation.retire_step(service, revision)
            await service.answer_pending(attempted)
        for kind, observation in ordered:
            await service.answer_pending(attempted)
            if self.observations.get(kind) is not observation:
                continue
            observation.step(service, revision)
            await service.answer_pending(attempted)


class ScheduledAdoption(ABC):
    """Nominal timer state governing delayed storm-coalesced revision adoption."""

    @abstractmethod
    def cancel_scheduled(self) -> ScheduledAdoption:
        """Cancel any pending timer handle and return ``UnscheduledAdoption``."""

    @abstractmethod
    def schedule_if_idle(
        self,
        loop: asyncio.AbstractEventLoop,
        delay: float,
        callback: Callable[[], None],
    ) -> ScheduledAdoption:
        """Schedule ``callback`` when no timer is active, otherwise preserve active timer."""


class UnscheduledAdoption(ScheduledAdoption):
    """No delayed revision adoption timer is pending."""

    def cancel_scheduled(self) -> ScheduledAdoption:
        return self

    def schedule_if_idle(
        self,
        loop: asyncio.AbstractEventLoop,
        delay: float,
        callback: Callable[[], None],
    ) -> ScheduledAdoption:
        return PendingTimerAdoption(loop.call_later(delay, callback))


@dataclass(frozen=True)
class PendingTimerAdoption(ScheduledAdoption):
    """Active ``asyncio.TimerHandle`` scheduled to trigger revision adoption."""

    handle: asyncio.TimerHandle

    def cancel_scheduled(self) -> ScheduledAdoption:
        self.handle.cancel()
        return UnscheduledAdoption()

    def schedule_if_idle(
        self,
        loop: asyncio.AbstractEventLoop,
        delay: float,
        callback: Callable[[], None],
    ) -> ScheduledAdoption:
        del loop, delay, callback
        return self


class ServiceEnd(EncodedConnection[ObservationServiceResult, ObservationRequest]):
    """Service-side pipe framing: ``ObservationServiceResult`` out, ``ObservationRequest`` in."""

    @classmethod
    def sends_type(cls) -> type[ObservationServiceResult]:
        return ObservationServiceResult

    @classmethod
    def receives_type(cls) -> type[ObservationRequest]:
        return ObservationRequest


class ViewerEnd(EncodedConnection[ObservationRequest, ObservationServiceResult]):
    """Client-side pipe framing: ``ObservationRequest`` out, ``ObservationServiceResult`` in."""

    @classmethod
    def sends_type(cls) -> type[ObservationRequest]:
        return ObservationRequest

    @classmethod
    def receives_type(cls) -> type[ObservationServiceResult]:
        return ObservationServiceResult


class ObservationService(MroDispatch):
    """Server/child-side push observation multiplexer with storm-coalesced revisions."""

    observe_gap: ClassVar[float] = 0.05
    busy_retry_seconds: ClassVar[float] = 0.05

    def __init__(self, backend: ObservationBackend, connection: RecordConnection[ObservationServiceResult, ObservationRequest]) -> None:
        self.backend = backend
        self.connection = connection
        RelayConnection.configure_socket(connection.fileno())
        self.interest: ObservationInterest = LiveObservationInterest()
        self.changed = asyncio.Event()
        self.busy = asyncio.Event()
        self.revision: ObservedRevision = backend.current_revision()
        self._adopted_once = False
        self.observe_due = True
        self.stepping = False
        self.unsettled = False
        self.settled_at = -math.inf
        self.adoption_owed = False
        self.adoption: ScheduledAdoption = UnscheduledAdoption()
        self.pending: dict[int, SerialObservationRead] = {}
        self.concurrent_reads: dict[int, asyncio.Task[None]] = {}
        self._background_tasks: set[asyncio.Task[None]] = set()
        self.unwritten = UnwrittenResults()
        self.write_ready = asyncio.Event()
        self.writing = False
        self.closed = False

    def _spawn_task(self, coro: Awaitable[None]) -> asyncio.Task[None]:
        task: asyncio.Task[None] = asyncio.ensure_future(coro)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        return task

    def mark_busy(self) -> None:
        self.busy.set()

    def accept(self, request: ObservationRequest) -> None:
        self.dispatch_sync(request)

    @handles(ObserveViewsRequest)
    def handle_observe_views(self, request: ObserveViewsRequest) -> object:
        self.interest.receive(RevisionSnapshotReading(request), self)
        return self.DISCARD

    @handles(ObserveStreamRequest)
    def handle_observe_stream(self, request: ObserveStreamRequest) -> object:
        self.interest.receive(StreamSourceReading(request), self)
        return self.DISCARD

    @handles(ObserveRetirementsRequest)
    def handle_observe_retirements(self, request: ObserveRetirementsRequest) -> object:
        self.interest.receive(ViewRetirementReading(request), self)
        return self.DISCARD

    @handles(StopInterestRequest)
    def handle_stop_interest(self, request: StopInterestRequest) -> object:
        self.interest.remove_by_key(request.reading_key)
        return self.DISCARD

    @handles(StopObserving)
    def handle_stop_observing(self, request: StopObserving) -> object:
        del request
        self.interest = self.interest.stop()
        return self.DISCARD

    @handles(SerialObservationRead)
    def handle_serial_read(self, request: SerialObservationRead) -> object:
        self.pending[request.request_id] = request
        self.changed.set()
        return self.DISCARD

    @handles(ConcurrentObservationRead)
    def handle_concurrent_read(self, request: ConcurrentObservationRead) -> object:
        task = self._spawn_task(self._serve_concurrent_read(request))
        self.concurrent_reads[request.request_id] = task
        return self.DISCARD

    @handles(CancelObservationRead)
    def handle_cancel_read(self, request: CancelObservationRead) -> object:
        self.pending.pop(request.request_id, None)
        running = self.concurrent_reads.pop(request.request_id, None)
        if running:
            running.cancel()
        return self.DISCARD

    async def _serve_concurrent_read(self, request: ConcurrentObservationRead) -> None:
        try:
            answer = await self.backend.answer_concurrent_read(request)
        except Exception as error:
            answer = ObservationReadAnswer(
                request_id=request.request_id,
                error_message=f"{type(error).__name__}: {error}",
            )
        finally:
            self.concurrent_reads.pop(request.request_id, None)
        self.send(answer)

    def retire(self) -> None:
        if self.closed:
            return
        self.closed = True
        self.adoption = self.adoption.cancel_scheduled()
        self.interest = self.interest.stop()
        for running in tuple(self.concurrent_reads.values()):
            running.cancel()
        self.changed.set()
        self.write_ready.set()
        if self.writing:
            self.connection.interrupt()

    def send(self, result: ObservationServiceResult) -> None:
        if self.closed:
            return
        self.unwritten.offer(result)
        self.write_ready.set()

    async def write_one(self) -> bool:
        result = self.unwritten.take()
        self.writing = True
        try:
            await asyncio.to_thread(self.connection.send, result)
        except OSError:
            self.retire()
            return False
        finally:
            self.writing = False
        if not self.unwritten.has_pending():
            self.observe_again()
        return True

    async def write_loop(self) -> None:
        while not self.closed:
            if not self.unwritten.has_pending():
                self.write_ready.clear()
                if self.closed:
                    break
                await self.write_ready.wait()
                continue
            await self.write_one()

    def receive(self) -> None:
        if self.closed:
            return
        while not self.closed and self.connection.poll():
            try:
                incoming: ObservationRequest = self.connection.recv()
            except (EOFError, ConnectionResetError, OSError):
                self.retire()
                return
            self.accept(incoming)

    async def watch(self) -> None:
        async with aclosing(self.backend.watch_changes()) as stream:
            async for _ in stream:
                self.observe_again()

    def observe_again(self) -> None:
        if not self.closed:
            self.observe_due = True
            self.changed.set()

    async def answer_pending(self, attempted: set[int]) -> None:
        await asyncio.sleep(0)
        self.receive()
        for request_id, request in tuple(self.pending.items()):
            if self.closed:
                return
            if request_id in attempted or self.pending.get(request_id) is not request:
                continue
            attempted.add(request_id)
            try:
                answer = self.backend.answer_serial_read(request)
            except ContendedObservationReadError:
                self.mark_busy()
                continue
            except Exception as error:
                answer = ObservationReadAnswer(
                    request_id=request_id,
                    error_message=f"{type(error).__name__}: {error}",
                )
            self.pending.pop(request_id, None)
            self.send(answer)
            await asyncio.sleep(0)

    def adopt_revision(self) -> None:
        now = asyncio.get_running_loop().time()
        if self._adopted_once and (self.stepping or now < self.settled_at + self.observe_gap):
            self.adoption_owed = True
            return
        self.revision = self.backend.current_revision()
        self._adopted_once = True
        self.adoption_owed = False
        self.unsettled = True

    def _adopt_later(self) -> None:
        self.adoption = UnscheduledAdoption()
        self.observe_again()

    async def observe(self, attempted: set[int]) -> None:
        try:
            self.adopt_revision()
        except ContendedObservationReadError:
            self.mark_busy()
            return
        await self.interest.observe(self, self.revision, attempted)
        self.stepping = self.observe_due
        if self.stepping:
            return
        loop = asyncio.get_running_loop()
        if self.unsettled:
            self.settled_at = loop.time()
            self.unsettled = False
        if self.adoption_owed:
            delay = max(0.0, self.settled_at + self.observe_gap - loop.time())
            self.adoption = self.adoption.schedule_if_idle(loop, delay, self._adopt_later)

    async def retry_busy(self) -> None:
        while not self.closed:
            await self.busy.wait()
            self.busy.clear()
            if self.closed:
                break
            await asyncio.sleep(self.busy_retry_seconds)
            self.observe_again()

    async def pass_once(self) -> None:
        self.changed.clear()
        attempted: set[int] = set()
        await self.answer_pending(attempted)
        if self.observe_due and not self.closed:
            self.observe_due = False
            await self.observe(attempted)

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        reader_added = False
        try:
            loop.add_reader(self.connection.fileno(), self.receive)
            reader_added = True
        except (NotImplementedError, OSError, ValueError):
            reader_added = False

        daemons: list[asyncio.Task[None]] = [
            self._spawn_task(self.watch()),
            self._spawn_task(self.retry_busy()),
            self._spawn_task(self.write_loop()),
        ]
        if not reader_added:
            daemons.append(self._spawn_task(self._poll_connection_fallback()))
        try:
            self.receive()
            while not self.closed:
                if not self.observe_due and not self.pending:
                    await self.changed.wait()
                if self.closed:
                    break
                await self.pass_once()
        finally:
            self.retire()
            if reader_added:
                try:
                    loop.remove_reader(self.connection.fileno())
                except (OSError, ValueError):
                    pass
            for task in daemons:
                task.cancel()
            if self._background_tasks:
                await asyncio.gather(*tuple(self._background_tasks), return_exceptions=True)
            self.pending.clear()
            self.backend.close()

    async def _poll_connection_fallback(self) -> None:
        while not self.closed:
            self.receive()
            await asyncio.sleep(0.01)


def serve_observation_connection(
    backend_factory: Callable[[], ObservationBackend],
    connection: RecordConnection[ObservationServiceResult, ObservationRequest],
) -> None:
    """Entrypoint running ``ObservationService`` over ``connection`` with clean traceback report."""
    try:
        backend = backend_factory()
        asyncio.run(ObservationService(backend, connection).run())
    except BaseException:
        try:
            connection.send(ObservationFailed(traceback=traceback.format_exc()))
        except OSError:
            pass
        raise
    finally:
        connection.close()


def serve_encoded_socket(
    backend_factory: Callable[[], ObservationBackend],
    service_socket: socket.socket,
) -> None:
    """Serve a viewer over an OS socket using ``ServiceEnd`` nominal framing."""
    serve_observation_connection(backend_factory, ServiceEnd(service_socket.detach()))


class LocalObservationPeer(ObservationPeer):
    """Local spawned child process running ``ObservationService`` over an ``EncodedConnection``."""

    def __init__(
        self,
        backend_factory: Callable[[], ObservationBackend],
        *,
        codec: type[EncodedConnection[ObservationRequest, ObservationServiceResult]] = ViewerEnd,
    ) -> None:
        import multiprocessing

        ctx = multiprocessing.get_context("spawn")
        parent_sock, child_sock = socket.socketpair()
        self.connection = codec(parent_sock.detach())
        with ExitStack() as stack:
            stack.enter_context(self.connection)
            with child_sock:
                self.process = ctx.Process(
                    target=serve_encoded_socket,
                    args=(backend_factory, child_sock),
                    daemon=False,
                    name="zmqruntime-observation",
                )
                self.process.start()
            stack.pop_all()

    def join(self) -> None:
        self.process.join()

    def await_end(self, seconds: float) -> None:
        self.process.join(seconds)

    def retire(self) -> None:
        self.connection.close()
        self.process.join(timeout=5.0)
        if self.process.is_alive():
            self.process.terminate()
            self.process.join(timeout=2.0)

    def service_failed(self, traceback_text: str) -> ObserverDiedError:
        return ObserverProcessDiedError(self.process, traceback_text)

    def connection_closed(self) -> ObserverDiedError:
        return ObserverProcessDiedError(self.process)

    def connection_broken(self, error: str) -> ObserverDiedError:
        return ObserverProcessDiedError(self.process, error)


@dataclass(frozen=True)
class LocalObservationSource(ObservationSource):
    """Local ``ObservationSource`` spawning a child process for ``backend_factory``."""

    backend_factory: Callable[[], ObservationBackend]

    def observation_peer(self, codec: type[EncodedConnection] = ViewerEnd) -> LocalObservationPeer:
        return LocalObservationPeer(self.backend_factory, codec=codec)


@dataclass(frozen=True)
class _PendingObservationRead:
    request: AwaitedObservationRead
    waiter: asyncio.Future[JsonValue]


class ObservationProcess:
    """Client-side ordered receive/decode loop, correlated read multiplexer, and retirement."""

    attach_seconds: ClassVar[float] = 10.0

    def __init__(
        self,
        source: ObservationSource,
        *,
        codec: type[EncodedConnection[ObservationRequest, ObservationServiceResult]] = ViewerEnd,
    ) -> None:
        self._resources = ExitStack()
        self._worker = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix="zmqruntime-obs-recv",
        )
        self._resources.callback(self._worker.shutdown, wait=True)
        self._delivery: Future[asyncio.AbstractEventLoop] = Future()
        self.request_ids = itertools.count(1)
        self.reads: dict[int, _PendingObservationRead] = {}
        self.status: ObserverStatus = NoObserverFailure()
        self.peer = source.observation_peer(codec)
        self.connection = self.peer.connection
        self._resources.callback(self.peer.retire)
        self._resources.enter_context(self.connection)
        self._reader = AsyncExitStack()

    async def __aenter__(self) -> ObservationProcess:
        return self

    async def __aexit__(self, *exc: object) -> None:
        del exc
        await self.close()

    async def close(self) -> None:
        self.stop_observing()
        self.status.retire(self)
        await self._reader.aclose()
        await asyncio.to_thread(self._resources.close)

    def start_receiving(
        self,
        observed: Callable[[ObservationServiceResult], Awaitable[None]] | None = None,
        failed: Callable[[Exception], None] | None = None,
    ) -> None:
        on_observed = observed or self.observed
        on_failed = failed or self.failed
        if not self._delivery.done():
            self._delivery.set_result(asyncio.get_running_loop())
        receiving = asyncio.create_task(self.receive(on_observed, on_failed))
        receiving.add_done_callback(partial(self._on_receive_done, on_failed))
        self._reader.push_async_callback(self._stop_receiving, receiving)

    def _on_receive_done(
        self,
        failed: Callable[[Exception], None],
        receiving: asyncio.Task[None],
    ) -> None:
        if receiving.cancelled():
            return
        exc = receiving.exception()
        if not exc:
            return
        ObserverReadFailed(exc).settle(self)
        if isinstance(exc, Exception):
            failed(exc)
            return
        raise exc

    @staticmethod
    async def _stop_receiving(receiving: asyncio.Task[None]) -> None:
        receiving.cancel()
        await asyncio.gather(receiving, return_exceptions=True)

    async def observed(self, result: ObservationServiceResult) -> None:
        del result

    def failed(self, error: Exception) -> None:
        del error

    def settle_read_answer(self, answer: ObservationReadAnswer) -> None:
        pending = self.reads.pop(answer.request_id, None)
        if not pending or pending.waiter.done():
            return
        if answer.error_message:
            pending.waiter.set_exception(RuntimeError(answer.error_message))
            return
        pending.waiter.set_result(answer.payload)

    def stop_observing(self) -> None:
        try:
            self.request(StopObserving())
        except ObservationEndedError:
            pass

    def request(self, req: ObservationRequest) -> None:
        self.status.raise_if_failed()
        if self.connection.closed:
            raise ObserverRetiredError("Cannot request a retired observation process.")
        try:
            self.connection.send(req)
        except (BrokenPipeError, OSError) as error:
            died = self.ended(ConnectionBroken(str(error)))
            raise died from None

    def ended(self, end: ObserverEnd) -> ObserverDiedError:
        died = self.status.failure(partial(self.peer.died, end))
        self.status = died
        self.abandon_reads(died)
        return died

    def read_from_thread(self, req: SerialObservationRead | ConcurrentObservationRead) -> JsonValue:
        try:
            delivery = self._delivery.result(timeout=self.attach_seconds)
        except TimeoutError as unattached:
            raise ObserverUnattachedError(
                f"Observation process attached no reader within {self.attach_seconds:g}s."
            ) from unattached
        try:
            running: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running and running is delivery:
            raise ObserverSameLoopError(
                "read_from_thread called on the delivery loop itself would deadlock; await read()."
            )
        return asyncio.run_coroutine_threadsafe(self.read(req), delivery).result()

    async def read(self, req: SerialObservationRead | ConcurrentObservationRead) -> JsonValue:
        assigned = replace(req, request_id=next(self.request_ids))
        waiter: asyncio.Future[JsonValue] = asyncio.get_running_loop().create_future()
        self.reads[assigned.request_id] = _PendingObservationRead(assigned, waiter)
        try:
            self.request(assigned)
            return await waiter
        except asyncio.CancelledError:
            if self.reads.pop(assigned.request_id, None):
                try:
                    self.request(CancelObservationRead(request_id=assigned.request_id))
                except ObservationEndedError:
                    pass
            raise
        finally:
            self.reads.pop(assigned.request_id, None)
            if not waiter.done():
                waiter.cancel()
            elif not waiter.cancelled():
                _ = waiter.exception()

    def abandon_reads(self, error: BaseException) -> None:
        reads, self.reads = self.reads, {}
        for pending in reads.values():
            if not pending.waiter.done():
                pending.waiter.set_exception(error)

    async def run_worker(self, operation: Callable[[], object]) -> object:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._worker, operation)

    async def receive(
        self,
        observed: Callable[[ObservationServiceResult], Awaitable[None]],
        failed: Callable[[Exception], None],
    ) -> None:
        try:
            while True:
                raw: ObservationServiceResult = await self.run_worker(  # type: ignore[assignment]
                    self.connection.recv
                )
                await raw.received(self, observed)
        except (EOFError, ConnectionResetError, OSError):
            await self.run_worker(partial(self.peer.await_end, 2.0))
            failed(self.ended(ConnectionClosed()))
        except ObserverDiedError as error:
            failed(error)

if TYPE_CHECKING:
    from multiprocessing.process import BaseProcess
