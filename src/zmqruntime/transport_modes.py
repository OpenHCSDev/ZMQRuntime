"""Nominal transport declarations owning complete endpoint behavior."""

from __future__ import annotations

import errno
import json
import os
import platform
import socket
import stat
import tempfile
from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import replace
from ipaddress import ip_address
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO, ClassVar
from metaclass_registry import AutoRegisterMeta

from zmqruntime.config import TransportMode, ZMQConfig
from zmqruntime.messages import ProcessIdentity
from zmqruntime.timeouts import OperationCancellation, OperationDeadline
from zmqruntime.transfer import (
    LocalSharedMemoryTransferPayload,
    RemoteStreamTransferPayload,
    TransferPayload,
)
from zmqruntime.transport import DataControlPortPairAuthority

if TYPE_CHECKING:
    from multiprocessing import shared_memory

    import zmq

# Startup lock handles this process holds, by lock path. Windows locks are
# mandatory, so the owner record inside a held lock file is readable and
# writable only through the handle that holds the lock.
_HELD_STARTUP_LOCKS: dict[Path, BinaryIO] = {}


class TransportDeclaration(ABC, metaclass=AutoRegisterMeta):
    """Complete behavior owned by one transport implementation."""

    __registry_key__ = "mode"
    __skip_if_no_key__ = True

    mode: ClassVar[TransportMode | None] = None
    default_priority: ClassVar[int]

    @classmethod
    def bind_ack_socket(
        cls,
        endpoint_socket: zmq.Socket,
        host: str,
        port: int,
        config: ZMQConfig,
        incarnation: str,
        cancellation: OperationCancellation,
    ) -> str:
        """Bind one producer destination and return its connectable wire URL."""
        with cls._ack_bind_context(host, port, config, incarnation, cancellation) as (
            advertised_host,
            bind_config,
        ):
            resolved = cls.bind_socket(endpoint_socket, host, port, bind_config)
        return cls.endpoint_url(resolved, advertised_host, bind_config)

    @classmethod
    @contextmanager
    def _ack_bind_context(
        cls,
        host: str,
        port: int,
        config: ZMQConfig,
        incarnation: str,
        cancellation: OperationCancellation,
    ) -> Iterator[tuple[str, ZMQConfig]]:
        """Yield the advertised host and effective config while holding any bind lock."""
        del port, incarnation, cancellation
        yield ("127.0.0.1" if host == "*" else host), config

    @classmethod
    def cleanup_ack_socket(cls, url: str) -> None:
        """Retire only resources created by a successful ACK bind."""

    @classmethod
    @abstractmethod
    def is_supported(cls) -> bool:
        """Return whether this transport can run on the current platform."""

    @classmethod
    @abstractmethod
    def endpoint_url(
        cls,
        port: int,
        host: str,
        config: ZMQConfig,
    ) -> str:
        """Build one transport endpoint URL."""

    @classmethod
    @abstractmethod
    def bind_socket(
        cls,
        endpoint_socket: zmq.Socket,
        host: str,
        port: int | None,
        config: ZMQConfig,
    ) -> int:
        """Bind a socket and return its resolved data port."""

    @classmethod
    @abstractmethod
    def endpoint_in_use(
        cls,
        port: int,
        host: str,
        config: ZMQConfig,
    ) -> bool:
        """Return whether an endpoint identity is occupied."""

    @classmethod
    @abstractmethod
    def endpoint_is_local(cls, host: str, port: int) -> bool:
        """Return whether the endpoint belongs to the local host."""

    @classmethod
    def create_transfer_payload(
        cls,
        data: object,
        *,
        host: str,
        port: int,
        shm_prefix: str = "zmq_",
        unlink_on_read: bool = True,
        force_remote_stream: bool = False,
    ) -> tuple[TransferPayload, shared_memory.SharedMemory | None]:
        """Select ``LocalSharedMemoryTransferPayload`` on same-kernel endpoints or
        ``RemoteStreamTransferPayload`` across remote hosts and SSH port-forward tunnels."""
        if not force_remote_stream and cls.endpoint_is_local(host, port):
            return LocalSharedMemoryTransferPayload.allocate(
                data,
                shm_prefix=shm_prefix,
                unlink_on_read=unlink_on_read,
            )
        return RemoteStreamTransferPayload.from_array(data), None

    @classmethod
    @abstractmethod
    def cleanup_endpoint(cls, port: int, config: ZMQConfig) -> bool:
        """Remove stale transport resources when applicable."""

    @classmethod
    @abstractmethod
    def preserve_unresponsive_endpoint(
        cls,
        port: int,
        config: ZMQConfig,
    ) -> bool:
        """Return whether an unresponsive endpoint must be preserved."""

    @classmethod
    @abstractmethod
    def kill_processes_on_port(cls, port: int, config: ZMQConfig) -> int:
        """Terminate local processes owning the endpoint."""

    @classmethod
    @abstractmethod
    def socket_path(
        cls,
        port: int,
        config: ZMQConfig,
    ) -> Path | None:
        """Return the filesystem identity when the transport has one."""

    @classmethod
    @abstractmethod
    def endpoint_is_stale(cls, port: int, config: ZMQConfig) -> bool:
        """Return whether a filesystem endpoint has no live owner."""

    @classmethod
    @abstractmethod
    def startup_lock_path(
        cls,
        port: int,
        config: ZMQConfig,
    ) -> Path:
        """Return the process-shared startup lock identity for one endpoint."""

    @classmethod
    @contextmanager
    def startup_lock(
        cls,
        port: int,
        config: ZMQConfig,
        operation_deadline: OperationDeadline | None,
        cancellation: OperationCancellation,
    ) -> Iterator[bool]:
        """Serialize startup across processes and preserve cancellation semantics."""
        import portalocker

        lock_path = cls.startup_lock_path(port, config)
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        # Read/write without append: the owner record is rewritten in place.
        descriptor = os.open(lock_path, os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0))
        with os.fdopen(descriptor, "r+b") as lock_file:
            while True:
                if cancellation.requested():
                    yield False
                    return
                if operation_deadline is not None:
                    operation_deadline.remaining_seconds()
                try:
                    portalocker.lock(
                        lock_file,
                        portalocker.LOCK_EX | portalocker.LOCK_NB,
                    )
                    break
                except portalocker.exceptions.AlreadyLocked:
                    wait_seconds = 0.05
                    if operation_deadline is not None:
                        wait_seconds = min(
                            wait_seconds,
                            operation_deadline.remaining_seconds(),
                        )
                    cancellation.wait(wait_seconds)
            _HELD_STARTUP_LOCKS[lock_path] = lock_file
            try:
                yield True
            finally:
                del _HELD_STARTUP_LOCKS[lock_path]
                portalocker.unlock(lock_file)

    @classmethod
    @contextmanager
    def _startup_record(cls, port: int, config: ZMQConfig) -> Iterator[BinaryIO | None]:
        """Yield the owner record stream: the held lock handle when this process holds it."""
        path = cls.startup_lock_path(port, config)
        held = _HELD_STARTUP_LOCKS.get(path)
        if held is not None:
            yield held
            return
        if not path.exists():
            yield None
            return
        with path.open("r+b") as stream:
            yield stream

    @classmethod
    def startup_owner(cls, port: int, config: ZMQConfig) -> ProcessIdentity | None:
        """Read the exact pre-bind reservation from the existing startup lock.

        Call under startup_lock. Invalid records fail closed, never as absence.
        """
        with cls._startup_record(port, config) as stream:
            if stream is None:
                return None
            stream.seek(0)
            source = stream.read().decode("utf-8")
        return ProcessIdentity.from_dict(json.loads(source)) if source else None

    @classmethod
    def record_startup_owner(
        cls,
        port: int,
        config: ZMQConfig,
        owner: ProcessIdentity,
    ) -> None:
        """Publish an exact invoker or child reservation under the held startup lock."""
        with cls._startup_record(port, config) as stream:
            if stream is None:
                raise FileNotFoundError(cls.startup_lock_path(port, config))
            stream.seek(0)
            stream.write(json.dumps(owner.to_dict()).encode("utf-8"))
            stream.truncate()
            stream.flush()

    @classmethod
    def release_startup_owner(
        cls,
        port: int,
        config: ZMQConfig,
        owner: ProcessIdentity,
    ) -> bool:
        """Release an exact provisional owner before spawn, under startup_lock.

        Unknown or changed records stay intact. Truncate the held lock's inode;
        unlinking it would let another caller bypass the process-shared lock.
        """
        try:
            recorded_owner = cls.startup_owner(port, config)
        except (ValueError, TypeError, KeyError):
            return False
        if recorded_owner != owner:
            return False
        with cls._startup_record(port, config) as stream:
            stream.truncate(0)
            stream.flush()
        return True

    @classmethod
    @abstractmethod
    def data_control_pair_is_available(
        cls,
        data_port: int,
        control_port: int,
        host: str,
        config: ZMQConfig,
    ) -> bool:
        """Return whether both endpoint identities can be acquired together."""

    @classmethod
    @abstractmethod
    def private_endpoint(cls, config: ZMQConfig) -> AbstractContextManager[ZMQConfig]:
        """Yield ``config`` moved to an address no other caller is given.

        A caller that starts its own server takes its address here instead of
        picking a free port in the shared namespace, which reserves nothing.
        """


class TcpTransportDeclaration(TransportDeclaration):
    """Complete TCP endpoint semantics."""

    mode = TransportMode.TCP
    default_priority = 1

    @classmethod
    def is_supported(cls) -> bool:
        return True

    @classmethod
    def endpoint_url(
        cls,
        port: int,
        host: str,
        config: ZMQConfig,
    ) -> str:
        del config
        return f"tcp://{host}:{port}"

    @classmethod
    def bind_socket(
        cls,
        endpoint_socket: zmq.Socket,
        host: str,
        port: int | None,
        config: ZMQConfig,
    ) -> int:
        del config
        base_url = f"tcp://{host}"
        if port in (None, 0):
            return endpoint_socket.bind_to_random_port(base_url)
        endpoint_socket.bind(f"{base_url}:{port}")
        return port

    @classmethod
    def endpoint_in_use(
        cls,
        port: int,
        host: str,
        config: ZMQConfig,
    ) -> bool:
        del config
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as endpoint_socket:
            endpoint_socket.settimeout(0.1)
            try:
                return endpoint_socket.connect_ex((host, port)) == 0
            except OSError:
                return False

    @classmethod
    def endpoint_is_local(cls, host: str, port: int) -> bool:
        try:
            addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
            return bool(addresses) and all(
                ip_address(address[4][0]).is_loopback for address in addresses
            )
        except (OSError, ValueError):
            return False

    @classmethod
    def cleanup_endpoint(cls, port: int, config: ZMQConfig) -> bool:
        del port, config
        return False

    @classmethod
    def preserve_unresponsive_endpoint(
        cls,
        port: int,
        config: ZMQConfig,
    ) -> bool:
        del port, config
        return False

    @classmethod
    def kill_processes_on_port(cls, port: int, config: ZMQConfig) -> int:
        del config
        import psutil

        try:
            connections = psutil.net_connections(kind="inet")
        except (OSError, psutil.Error):
            return 0

        killed = 0
        for connection in connections:
            if (
                connection.pid is None
                or connection.status != psutil.CONN_LISTEN
                or not connection.laddr
                or connection.laddr.port != port
            ):
                continue
            try:
                psutil.Process(connection.pid).kill()
                killed += 1
            except (psutil.AccessDenied, psutil.NoSuchProcess):
                continue
        return killed

    @classmethod
    def socket_path(
        cls,
        port: int,
        config: ZMQConfig,
    ) -> None:
        del port, config
        return None

    @classmethod
    def startup_lock_path(
        cls,
        port: int,
        config: ZMQConfig,
    ) -> Path:
        return config.socket_root() / "tcp" / f"{port}.startup.lock"

    @classmethod
    def endpoint_is_stale(cls, port: int, config: ZMQConfig) -> bool:
        del port, config
        return False

    @classmethod
    def data_control_pair_is_available(
        cls,
        data_port: int,
        control_port: int,
        host: str,
        config: ZMQConfig,
    ) -> bool:
        del config
        try:
            with (
                socket.socket(socket.AF_INET, socket.SOCK_STREAM) as data_socket,
                socket.socket(socket.AF_INET, socket.SOCK_STREAM) as control_socket,
            ):
                data_socket.bind((host, data_port))
                control_socket.bind((host, control_port))
        except OSError:
            return False
        return True

    @classmethod
    @contextmanager
    def private_endpoint(cls, config: ZMQConfig) -> Iterator[ZMQConfig]:
        """TCP ports are one namespace per host: take the first unbound pair.

        Another process can still bind the pair before the caller does. The
        client's launch check then refuses that server instead of using it.
        """

        pair = DataControlPortPairAuthority.acquire(config, transport_mode=cls.mode)
        yield replace(config, default_port=pair.data_port)


class IpcTransportDeclaration(TransportDeclaration):
    """Complete IPC endpoint semantics."""

    mode = TransportMode.IPC
    default_priority = 0

    @classmethod
    @contextmanager
    def _ack_bind_context(
        cls,
        host: str,
        port: int,
        config: ZMQConfig,
        incarnation: str,
        cancellation: OperationCancellation,
    ) -> Iterator[tuple[str, ZMQConfig]]:
        if port == 0:
            config = replace(config, ipc_socket_prefix=f"{config.ipc_socket_prefix}-{incarnation}")
        # Reuse the process-shared lock: IPC bind itself replaces a live inode.
        with cls.startup_lock(port, config, None, cancellation) as acquired:
            if not acquired:
                raise RuntimeError("ACK bind cancelled while waiting for endpoint ownership")
            if cls.endpoint_in_use(port, host, config):
                import zmq

                raise zmq.ZMQError(zmq.EADDRINUSE)
            yield host, config

    @classmethod
    def cleanup_ack_socket(cls, url: str) -> None:
        Path(url.removeprefix("ipc://")).unlink(missing_ok=True)

    @classmethod
    def is_supported(cls) -> bool:
        return platform.system() != "Windows"

    @classmethod
    def socket_path(
        cls,
        port: int,
        config: ZMQConfig,
    ) -> Path | None:
        if not cls.is_supported():
            return None
        ipc_dir = config.socket_root() / config.ipc_socket_dir
        socket_name = f"{config.ipc_socket_prefix}-{port}{config.ipc_socket_extension}"
        return ipc_dir / socket_name

    @classmethod
    def endpoint_url(
        cls,
        port: int,
        host: str,
        config: ZMQConfig,
    ) -> str:
        del host
        socket_path = cls.socket_path(port, config)
        if socket_path is None:
            raise ValueError("IPC transport is not supported on this host")
        socket_path.parent.mkdir(parents=True, exist_ok=True)
        return f"ipc://{socket_path}"

    @classmethod
    def bind_socket(
        cls,
        endpoint_socket: zmq.Socket,
        host: str,
        port: int | None,
        config: ZMQConfig,
    ) -> int:
        if port is None:
            raise ValueError("IPC socket binding requires an explicit port")
        endpoint_socket.bind(cls.endpoint_url(port, host, config))
        return port

    @classmethod
    def endpoint_in_use(
        cls,
        port: int,
        host: str,
        config: ZMQConfig,
    ) -> bool:
        del host
        socket_path = cls.socket_path(port, config)
        return socket_path.exists() if socket_path is not None else False

    @classmethod
    def endpoint_is_local(cls, host: str, port: int) -> bool:
        del host, port
        return True

    @classmethod
    def cleanup_endpoint(cls, port: int, config: ZMQConfig) -> bool:
        socket_path = cls.socket_path(port, config)
        if socket_path is None:
            return False
        try:
            socket_path.unlink()
        except FileNotFoundError:
            return False
        return True

    @classmethod
    def endpoint_is_stale(cls, port: int, config: ZMQConfig) -> bool:
        socket_path = cls.socket_path(port, config)
        if socket_path is None:
            return False
        try:
            mode = socket_path.lstat().st_mode
        except OSError:
            return False
        if not stat.S_ISSOCK(mode) or not hasattr(socket, "AF_UNIX"):
            return False
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
            probe.settimeout(0.1)
            try:
                err = probe.connect_ex(str(socket_path))
            except OSError:
                return False
        return err == errno.ECONNREFUSED

    @classmethod
    def startup_lock_path(
        cls,
        port: int,
        config: ZMQConfig,
    ) -> Path:
        socket_path = cls.socket_path(port, config)
        if socket_path is None:
            raise ValueError("IPC endpoint lock requires an IPC socket path")
        return socket_path.with_name(f"{socket_path.name}.startup.lock")

    @classmethod
    def preserve_unresponsive_endpoint(
        cls,
        port: int,
        config: ZMQConfig,
    ) -> bool:
        return not cls.endpoint_is_stale(port, config)

    @classmethod
    def kill_processes_on_port(cls, port: int, config: ZMQConfig) -> int:
        import psutil

        socket_path = cls.socket_path(port, config)
        killed = 0
        if socket_path is not None:
            try:
                connections = psutil.net_connections(kind="unix")
            except (OSError, psutil.Error):
                connections = ()
            for connection in connections:
                if connection.laddr != str(socket_path) or connection.pid is None:
                    continue
                try:
                    psutil.Process(connection.pid).kill()
                    killed += 1
                except (psutil.AccessDenied, psutil.NoSuchProcess):
                    continue
        cls.cleanup_endpoint(port, config)
        return killed

    @classmethod
    def data_control_pair_is_available(
        cls,
        data_port: int,
        control_port: int,
        host: str,
        config: ZMQConfig,
    ) -> bool:
        return not any(
            cls.endpoint_in_use(port, host, config) for port in (data_port, control_port)
        )

    @classmethod
    @contextmanager
    def private_endpoint(cls, config: ZMQConfig) -> Iterator[ZMQConfig]:
        """A new socket directory, removed when the caller is done with it.

        The directory is created beneath ``config.socket_root()``, so the
        length of its socket paths does not depend on ``TMPDIR``: a path
        longer than ``zmq.IPC_PATH_MAX_LEN`` cannot be bound.
        """
        root = config.socket_root()
        root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="private-", dir=root) as directory:
            yield replace(config, ipc_socket_dir=directory)
