"""Off-GIL worker-process pools for desktop (`SpawnedWorkers`) and Android (`ForkedWorkers`).

Desktop platforms with POSIX/Windows named semaphores (`_multiprocessing`) run
`SpawnedWorkers` over `ProcessPoolExecutor` (imported lazily when instantiated).
Platforms built without named semaphores (such as Android Bionic APKs) fork a
quiet single-threaded zygote (`ForkedTemplate`) once on the main thread after
startup imports and fork worker processes from that template on demand with zero
`_multiprocessing` dependency and zero re-import latency.
"""

from __future__ import annotations

import gc
import importlib.util
import logging
import os
import pickle
import signal
import socket
import sys
import threading
import time
import traceback
from abc import ABC, abstractmethod
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from struct import Struct
from typing import TYPE_CHECKING, ClassVar, NoReturn, ParamSpec, TypeVar

if TYPE_CHECKING:
    from concurrent.futures import ProcessPoolExecutor
    from multiprocessing.context import BaseContext

_P = ParamSpec("_P")
_T = TypeVar("_T")

_FRAME = Struct("!Q")
_PID = Struct("!q")


class HelperWorkers(ABC):
    """Bounded pool of off-GIL worker processes executing picklable callables."""

    @abstractmethod
    def start(self) -> None:
        """Eagerly materialize worker processes rather than waiting for the first call."""

    @abstractmethod
    def submit(self, fn: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs) -> Future[_T]:
        """Submit ``fn(*args, **kwargs)`` to a worker process and return its ``Future``."""

    @abstractmethod
    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        """Stop accepting calls and retire worker processes."""

    @abstractmethod
    def terminate_workers(self) -> None:
        """Immediately terminate running worker processes mid-call."""


class WorkerInitializer(ABC):
    """Nominal worker-process startup hook avoiding nullable callable pairs."""

    @abstractmethod
    def initialize(self) -> None:
        """Run inside each fresh worker process before serving requests."""

    @abstractmethod
    def create_process_pool(
        self,
        max_workers: int,
        mp_context: BaseContext,
    ) -> ProcessPoolExecutor:
        """Instantiate ``ProcessPoolExecutor`` with this initializer's configuration."""


@dataclass(frozen=True)
class NoWorkerInitializer(WorkerInitializer):
    """No-op worker initializer."""

    def initialize(self) -> None:
        return None

    def create_process_pool(
        self,
        max_workers: int,
        mp_context: BaseContext,
    ) -> ProcessPoolExecutor:
        from concurrent.futures import ProcessPoolExecutor

        return ProcessPoolExecutor(max_workers=max_workers, mp_context=mp_context)


@dataclass(frozen=True)
class BoundWorkerInitializer(WorkerInitializer):
    """Callable worker initializer carrying its bound positional arguments."""

    fn: Callable[..., object]
    args: tuple[object, ...] = ()

    def initialize(self) -> None:
        self.fn(*self.args)

    def create_process_pool(
        self,
        max_workers: int,
        mp_context: BaseContext,
    ) -> ProcessPoolExecutor:
        from concurrent.futures import ProcessPoolExecutor

        return ProcessPoolExecutor(
            max_workers=max_workers,
            mp_context=mp_context,
            initializer=self.fn,
            initargs=self.args,
        )


DEFAULT_WORKER_INITIALIZER = NoWorkerInitializer()


def _attach_worker_note(failure: BaseException, note: str) -> None:
    if sys.version_info >= (3, 11):
        failure.add_note(note)


def _copy_worker_notes(source: BaseException, target: BaseException) -> None:
    if sys.version_info >= (3, 11) and hasattr(source, "__notes__"):
        for item in source.__notes__:
            target.add_note(str(item))


def carried(failure: BaseException) -> BaseException:
    """Ensure a worker exception can round-trip across ``pickle`` without breaking the pool."""
    _attach_worker_note(failure, f"In helper worker {os.getpid()}:\n{traceback.format_exc()}")
    try:
        pickle.loads(pickle.dumps(failure, protocol=5))
    except (
        pickle.PicklingError,
        pickle.UnpicklingError,
        TypeError,
        AttributeError,
        ValueError,
        EOFError,
        ImportError,
        RecursionError,
    ):
        text = f"{type(failure).__qualname__}: {failure}"
        for ancestor in type(failure).__mro__:
            if ancestor.__module__ != "builtins":
                continue
            try:
                named = ancestor(text)
            except TypeError:
                continue
            _copy_worker_notes(failure, named)
            return named
    return failure


def _carrying(function: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs) -> _T:
    try:
        return function(*args, **kwargs)
    except (KeyboardInterrupt, SystemExit, GeneratorExit):
        raise
    except BaseException as failure:  # noqa: BLE001
        raise carried(failure) from None


class SpawnedWorkers(HelperWorkers):
    """Desktop worker pool backed by lazily imported ``ProcessPoolExecutor``."""

    def __init__(
        self,
        max_workers: int,
        *,
        start_method: str = "spawn",
        initializer: WorkerInitializer = DEFAULT_WORKER_INITIALIZER,
    ) -> None:
        if max_workers < 1:
            raise ValueError("Workers need at least one process")
        import multiprocessing

        mp_ctx = multiprocessing.get_context(start_method)
        self._executor = initializer.create_process_pool(max_workers, mp_ctx)

    def start(self) -> None:
        return None

    def submit(self, fn: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs) -> Future[_T]:
        return self._executor.submit(_carrying, fn, *args, **kwargs)

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        self._executor.shutdown(wait=wait, cancel_futures=cancel_futures)

    def terminate_workers(self) -> None:
        terminate = getattr(self._executor, "terminate_workers", None)
        if callable(terminate):
            terminate()
            return
        processes = getattr(self._executor, "_processes", None)
        if isinstance(processes, dict):
            for proc in tuple(processes.values()):
                proc.terminate()


class LostHelperWorkerError(ConnectionError):
    """A forked worker's socket closed mid-call because the worker exited or was killed."""


def _read_exact(stream: socket.socket, size: int) -> bytes:
    target = bytearray(size)
    view = memoryview(target)
    offset = 0
    while offset < size:
        nbytes = stream.recv_into(view[offset:])
        if nbytes == 0:
            raise LostHelperWorkerError("The other end of a helper worker socket closed")
        offset += nbytes
    return bytes(target)


def _read_frame(stream: socket.socket) -> bytes:
    (size,) = _FRAME.unpack(_read_exact(stream, _FRAME.size))
    return _read_exact(stream, size)


def _write_frame(stream: socket.socket, payload: bytes) -> None:
    stream.sendall(_FRAME.pack(len(payload)) + payload)


def _leave(serve: Callable[[], None]) -> NoReturn:
    status = 1
    try:
        serve()
        status = 0
    except BaseException as crash:  # noqa: BLE001
        logging.getLogger(__name__).debug("Helper worker serve crashed: %s", crash)
        traceback.print_exc()
    finally:
        os._exit(status)


def _serve_calls(stream: socket.socket) -> None:
    while True:
        try:
            request = _read_frame(stream)
        except OSError as read_error:
            logging.getLogger(__name__).debug("Helper worker stream closed: %s", read_error)
            return
        try:
            function, args, kwargs = pickle.loads(request)
            answer = pickle.dumps((True, function(*args, **kwargs)), protocol=5)
        except (KeyboardInterrupt, SystemExit, GeneratorExit):
            raise
        except BaseException as failure:  # noqa: BLE001
            answer = pickle.dumps((False, carried(failure)), protocol=5)
        try:
            _write_frame(stream, answer)
        except OSError as write_error:
            logging.getLogger(__name__).debug("Helper worker reply closed: %s", write_error)
            return


class ForkedWorker:
    """Single forked worker process paired with its dedicated UNIX domain stream socket."""

    def __init__(self, pid: int, stream: socket.socket) -> None:
        self.pid = pid
        self.stream = stream

    def alive(self) -> bool:
        try:
            return self.stream.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT) != b""
        except BlockingIOError:
            return True
        except OSError:
            return False

    def call(
        self,
        function: Callable[..., _T],
        args: tuple[object, ...],
        kwargs: dict[str, object],
    ) -> _T:
        request = pickle.dumps((function, args, kwargs), protocol=5)
        try:
            _write_frame(self.stream, request)
            succeeded, value = pickle.loads(_read_frame(self.stream))
        except LostHelperWorkerError:
            raise
        except OSError as failure:
            raise LostHelperWorkerError(str(failure)) from failure
        if not succeeded:
            raise value
        return value

    def close(self) -> None:
        try:
            self.stream.shutdown(socket.SHUT_WR)
            while self.stream.recv(4096):
                pass
        except OSError:
            pass
        self.stream.close()
        self._await_reap()

    def kill(self) -> None:
        if os.name == "posix":
            with suppress(ProcessLookupError):
                os.kill(self.pid, signal.SIGKILL)
        self.stream.close()
        self._await_reap()

    def _await_reap(self) -> None:
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            try:
                os.kill(self.pid, 0)
            except ProcessLookupError:
                return
            time.sleep(0.0005)


class ForkedTemplate:
    """Single-threaded zygote forked once from the main process to spawn off-GIL workers."""

    _pool: ClassVar[list[ForkedTemplate]] = []
    _creation: ClassVar[threading.Lock] = threading.Lock()

    def __init__(self) -> None:
        ours, theirs = socket.socketpair()
        gc.freeze()
        pid = os.fork()
        if pid == 0:
            _leave(partial(self._serve_forks, theirs))
        theirs.close()
        self.pid = pid
        self.control = ours
        self.requests = threading.Lock()

    @classmethod
    def current(cls) -> ForkedTemplate:
        with cls._creation:
            if not cls._pool or not cls._pool[0].alive():
                for stale in cls._pool:
                    stale.close()
                cls._pool = [cls()]
            return cls._pool[0]

    def alive(self) -> bool:
        try:
            return self.control.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT) != b""
        except BlockingIOError:
            return True
        except OSError:
            return False

    def close(self) -> None:
        self.control.close()
        with suppress(ChildProcessError):
            os.waitpid(self.pid, 0)

    @staticmethod
    def _keep_only(stream: socket.socket) -> None:
        signal.set_wakeup_fd(-1)
        if os.name == "posix":
            for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
                signal.signal(sig, signal.SIG_DFL)
            max_fd = min(os.sysconf("SC_OPEN_MAX"), 1 << 16)
        else:
            max_fd = 1 << 16
        keep = stream.fileno()
        os.closerange(3, keep)
        os.closerange(keep + 1, max_fd)

    @classmethod
    def _serve_forks(cls, control: socket.socket) -> None:
        cls._keep_only(control)
        if os.name == "posix":
            signal.signal(signal.SIGCHLD, signal.SIG_IGN)
        while True:
            try:
                initializer: WorkerInitializer = pickle.loads(_read_frame(control))
            except OSError:
                return
            application_end, worker_end = socket.socketpair()
            gc.freeze()
            pid = os.fork()
            if pid == 0:
                control.close()
                application_end.close()
                _leave(partial(cls._work, worker_end, initializer))
            worker_end.close()
            try:
                socket.send_fds(control, [_PID.pack(pid)], [application_end.fileno()])
            except OSError:
                return
            finally:
                application_end.close()

    @staticmethod
    def _work(stream: socket.socket, initializer: WorkerInitializer) -> None:
        initializer.initialize()
        _serve_calls(stream)

    def worker(self, initializer: WorkerInitializer) -> ForkedWorker:
        with self.requests:
            try:
                _write_frame(self.control, pickle.dumps(initializer, protocol=5))
                packed, descriptors, _flags, _address = socket.recv_fds(
                    self.control, _PID.size, 1
                )
            except OSError as failure:
                raise LostHelperWorkerError(f"The fork template is gone: {failure}") from failure
            if len(packed) != _PID.size or not descriptors:
                raise LostHelperWorkerError("The fork template is gone")
        (pid,) = _PID.unpack(packed)
        return ForkedWorker(pid, socket.socket(fileno=descriptors[0]))


class ForkedWorkers(HelperWorkers):
    """Semaphore-free worker pool forked from ``ForkedTemplate`` (Android Bionic & POSIX)."""

    def __init__(
        self,
        max_workers: int,
        *,
        initializer: WorkerInitializer = DEFAULT_WORKER_INITIALIZER,
    ) -> None:
        if max_workers < 1:
            raise ValueError("Workers need at least one process")
        self._count = max_workers
        self._initializer = initializer
        self._lock = threading.Lock()
        self._idle: list[ForkedWorker] = []
        self._busy: set[ForkedWorker] = set()
        self._closed = False
        self._dispatch = ThreadPoolExecutor(max_workers, thread_name_prefix="zmq-fork-worker")

    def _fill(self) -> None:
        while len(self._idle) + len(self._busy) < self._count:
            self._idle.append(ForkedTemplate.current().worker(self._initializer))

    def start(self) -> None:
        with self._lock:
            if self._closed:
                raise RuntimeError("These helper workers are shut down")
            self._fill()

    def _take(self) -> ForkedWorker:
        with self._lock:
            if self._closed:
                raise RuntimeError("These helper workers are shut down")
            for worker in tuple(self._idle):
                if not worker.alive():
                    self._idle.remove(worker)
                    worker.close()
            self._fill()
            worker = self._idle.pop()
            self._busy.add(worker)
            return worker

    def _call(
        self,
        function: Callable[..., _T],
        args: tuple[object, ...],
        kwargs: dict[str, object],
    ) -> _T:
        worker = self._take()
        lost = False
        try:
            return worker.call(function, args, kwargs)
        except LostHelperWorkerError:
            lost = True
            raise
        finally:
            with self._lock:
                self._busy.discard(worker)
                if lost or self._closed:
                    worker.close()
                else:
                    self._idle.append(worker)

    def submit(self, fn: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs) -> Future[_T]:
        return self._dispatch.submit(self._call, fn, args, dict(kwargs))

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        with self._lock:
            self._closed = True
            idle, self._idle = self._idle, []
        for worker in idle:
            worker.close()
        self._dispatch.shutdown(wait=wait, cancel_futures=cancel_futures)

    def terminate_workers(self) -> None:
        with self._lock:
            self._closed = True
            workers, self._idle = [*self._idle, *self._busy], []
        for worker in workers:
            worker.kill()


def _has_named_semaphores() -> bool:
    if sys.platform == "android":
        return False
    try:
        return bool(importlib.util.find_spec("_multiprocessing"))
    except ModuleNotFoundError:
        return False


def _uses_forked_template() -> bool:
    if os.name != "posix":
        return False
    return not _has_named_semaphores()


class WorkerStart(ABC):
    """Nominal strategy selecting how ``RemoteReadProcess`` launches worker processes."""

    def prepare(self) -> None:
        """Prepare worker template state on the main thread before UI threads start."""

    def bind_start_method(self, start_method: str) -> WorkerStart:
        """Resolve any platform-default worker strategy against ``start_method``."""
        del start_method
        return self

    @abstractmethod
    def workers(
        self,
        max_workers: int,
        initializer: WorkerInitializer = DEFAULT_WORKER_INITIALIZER,
    ) -> HelperWorkers:
        """Create a bounded ``HelperWorkers`` pool."""

    @staticmethod
    def for_platform(start_method: str = "spawn") -> WorkerStart:
        if _uses_forked_template():
            return ForkedWorkerStart()
        return SpawnedWorkerStart(start_method=start_method)


@dataclass(frozen=True)
class AutoWorkerStart(WorkerStart):
    """Platform-adaptive worker strategy resolved when creating ``RemoteReadProcess``."""

    def prepare(self) -> None:
        WorkerStart.for_platform().prepare()

    def bind_start_method(self, start_method: str) -> WorkerStart:
        return WorkerStart.for_platform(start_method)

    def workers(
        self,
        max_workers: int,
        initializer: WorkerInitializer = DEFAULT_WORKER_INITIALIZER,
    ) -> HelperWorkers:
        return WorkerStart.for_platform().workers(max_workers, initializer)


@dataclass(frozen=True)
class SpawnedWorkerStart(WorkerStart):
    """Desktop worker strategy backed by ``multiprocessing`` + ``ProcessPoolExecutor``."""

    start_method: str = "spawn"

    def workers(
        self,
        max_workers: int,
        initializer: WorkerInitializer = DEFAULT_WORKER_INITIALIZER,
    ) -> HelperWorkers:
        return SpawnedWorkers(
            max_workers,
            start_method=self.start_method,
            initializer=initializer,
        )


@dataclass(frozen=True)
class ForkedWorkerStart(WorkerStart):
    """Semaphore-free POSIX/Android worker strategy backed by ``ForkedTemplate``."""

    def prepare(self) -> None:
        ForkedTemplate.current()

    def workers(
        self,
        max_workers: int,
        initializer: WorkerInitializer = DEFAULT_WORKER_INITIALIZER,
    ) -> HelperWorkers:
        pool = ForkedWorkers(max_workers, initializer=initializer)
        pool.start()
        return pool


DEFAULT_WORKER_START = AutoWorkerStart()
