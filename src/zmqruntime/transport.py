"""Transport utilities for ZMQ communication."""

from __future__ import annotations

import pickle
import time
from collections.abc import Mapping, Collection, Iterator
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING
from python_introspect.nominal import DeclaredRecord

from zmqruntime.config import (
    NonBlankString,
    PositiveInteger,
    TcpPort,
    TransportMode,
    ZMQConfig,
)
from zmqruntime.messages import (
    ControlMessageType,
    ControlRequestHeader,
    PongResponse,
    ProcessIdentity,
)
from zmqruntime.startup import (
    IDLE_ENDPOINT_STARTUP_OBSERVER,
    EndpointStartupObserver,
)
from zmqruntime.timeouts import OperationCancellation, OperationDeadline
from zmqruntime.transfer import SharedMemoryLease, TransferPayload

if TYPE_CHECKING:
    from multiprocessing import shared_memory

    import zmq

_default_config = ZMQConfig()


@dataclass(frozen=True, slots=True)
class DataControlPortPair:
    """One transport data/control port pair derived from a ZMQ configuration."""

    data_port: int
    control_port: int

    @property
    def ports(self) -> frozenset[int]:
        """Return both ports for subsequent allocation exclusion."""
        return frozenset((self.data_port, self.control_port))


@dataclass(frozen=True, slots=True)
class TransportEndpoint(DeclaredRecord):
    """Nominal address authority for one ZMQ data/control endpoint pair."""

    host: str
    port: int
    transport_mode: TransportMode

    @contextmanager
    def startup_lock(
        self,
        config: ZMQConfig,
        *,
        operation_deadline: OperationDeadline | None = None,
        cancellation: OperationCancellation | None = None,
    ) -> Iterator[bool]:
        """Hold this entire pair in canonical order through its transport owner."""
        with ExitStack() as locks:
            for port in sorted(self.port_pair(config).ports):
                acquired = locks.enter_context(
                    endpoint_startup_lock(
                        port,
                        self.transport_mode,
                        config,
                        operation_deadline=operation_deadline,
                        cancellation=cancellation,
                    )
                )
                if not acquired:
                    yield False
                    return
            yield True

    def require_available_startup(self, config: ZMQConfig) -> None:
        """Admit a new child under both held locks, never adopt a live owner."""
        declaration = self.transport_mode.declaration
        if self.has_live_startup_owner(config):
            raise RuntimeError("An existing startup owner reserves this endpoint")
        if self.occupied_ports(config):
            raise RuntimeError("Explicit startup requires an empty data/control pair")
        if not declaration.data_control_pair_is_available(
            self.port,
            self.control_port(config),
            self.host,
            config,
        ):
            raise RuntimeError("Execution endpoint pair is unavailable")

    def has_live_startup_owner(self, config: ZMQConfig) -> bool:
        """Observe pending ownership across both held addresses, fail closed."""
        for port in sorted(self.port_pair(config).ports):
            owner = self.transport_mode.declaration.startup_owner(port, config)
            if owner is not None and owner.is_alive() is not False:
                return True
        return False

    def record_startup_owner(self, config: ZMQConfig, owner: ProcessIdentity) -> None:
        """Publish the same incarnation to both existing records under held locks."""
        for port in sorted(self.port_pair(config).ports):
            self.transport_mode.declaration.record_startup_owner(port, config, owner)

    def reserve_startup_owner(
        self,
        config: ZMQConfig,
        owner: ProcessIdentity,
        *,
        operation_deadline: OperationDeadline,
        cancellation: OperationCancellation | None,
    ) -> bool:
        """Publish provisional ownership before spawn; undo only this no-child stage.

        Caller holds both locks. The declaration releases only an exact match
        and retains the inode. Child/unknown records and all post-spawn failures
        remain outside this transaction; no launch or retry belongs here.
        """
        reserved = False
        try:
            self.record_startup_owner(config, owner)
            operation_deadline.remaining_seconds()
            reserved = cancellation is None or not cancellation.requested()
            return reserved
        finally:
            if not reserved:
                for port in sorted(self.port_pair(config).ports):
                    self.transport_mode.declaration.release_startup_owner(port, config, owner)

    def require_startup_owner(self, config: ZMQConfig, owner: ProcessIdentity) -> None:
        """Require this exact incarnation at both addresses under held locks."""
        for port in sorted(self.port_pair(config).ports):
            if self.transport_mode.declaration.startup_owner(port, config) != owner:
                raise RuntimeError("Endpoint pair is not reserved by this exact child")

    def discovery_response(
        self,
        config: ZMQConfig,
        *,
        timeout_ms: int,
    ) -> PongResponse | None:
        """Project a typed discovery heartbeat onto its queried address owner."""
        pong = self.ping(config, timeout_ms=timeout_ms)
        return (
            None
            if pong is None
            else replace(
                pong,
                port=self.port,
                control_port=self.control_port(config),
            )
        )

    @classmethod
    def scan(
        cls,
        ports: Collection[int],
        *,
        host: str,
        transport_mode: TransportMode,
        config: ZMQConfig,
        timeout_ms: int,
    ) -> list[PongResponse]:
        """Collect bounded endpoint-owned observations in original query order."""
        ports = tuple(ports)
        if not ports:
            return []
        targets = tuple(cls(host, port, transport_mode) for port in ports)
        servers = []
        executor = ThreadPoolExecutor(max_workers=min(len(ports), 32))
        try:
            futures = tuple(
                executor.submit(
                    target.discovery_response,
                    config,
                    timeout_ms=timeout_ms,
                )
                for target in targets
            )
            done, _ = wait(futures, timeout=max(timeout_ms / 1000, 0.001))
            for future in done:
                server = future.result()
                if server is not None:
                    servers.append(server)
        finally:
            executor.shutdown(wait=False, cancel_futures=True)
        return sorted(servers, key=lambda server: ports.index(server.port))

    def data_url(self, config: ZMQConfig | None = None) -> str:
        """Return this endpoint's data socket URL."""

        return get_zmq_transport_url(
            self.port,
            host=self.host,
            mode=self.transport_mode,
            config=config,
        )

    def control_port(self, config: ZMQConfig) -> int:
        """Return this endpoint's derived control port."""

        return get_control_port(self.port, config)

    def port_pair(self, config: ZMQConfig) -> DataControlPortPair:
        """Return the configured data/control pair owned by this endpoint."""

        return DataControlPortPair(
            data_port=self.port,
            control_port=self.control_port(config),
        )

    def occupied_ports(self, config: ZMQConfig) -> frozenset[int]:
        """Return the addresses in this endpoint pair that are currently bound."""

        return frozenset(
            port
            for port in self.port_pair(config).ports
            if self.transport_mode.declaration.endpoint_in_use(
                port,
                self.host,
                config,
            )
        )

    def cleanup_stale_addresses(self, config: ZMQConfig) -> frozenset[int]:
        """Remove only pair addresses proven stale by this transport."""

        declaration = self.transport_mode.declaration
        return frozenset(
            port
            for port in self.port_pair(config).ports
            if declaration.endpoint_is_stale(port, config)
            and declaration.cleanup_endpoint(port, config)
        )

    def force_release_local_addresses(self, config: ZMQConfig) -> int:
        """Terminate local owners of both addresses through the declaration."""

        declaration = self.transport_mode.declaration
        return sum(
            declaration.kill_processes_on_port(port, config)
            for port in self.port_pair(config).ports
        )

    def control_url(self, config: ZMQConfig) -> str:
        """Return this endpoint's control socket URL."""

        return get_zmq_transport_url(
            self.control_port(config),
            host=self.host,
            mode=self.transport_mode,
            config=config,
        )

    def is_in_use(self, config: ZMQConfig) -> bool:
        """Return whether this endpoint's data address is occupied."""

        return self.transport_mode.declaration.endpoint_in_use(
            self.port,
            self.host,
            config,
        )

    def ping(
        self,
        config: ZMQConfig,
        *,
        timeout_ms: int = 500,
    ) -> PongResponse | None:
        """Return this endpoint's typed control heartbeat."""

        return request_control_ping(
            self.port,
            self.transport_mode,
            host=self.host,
            config=config,
            timeout_ms=timeout_ms,
        )

    def cleanup(self, config: ZMQConfig) -> None:
        """Remove residue for both addresses owned by this endpoint."""

        self.transport_mode.declaration.cleanup_endpoint(self.port, config)
        self.transport_mode.declaration.cleanup_endpoint(
            self.control_port(config),
            config,
        )

    def wait_until_ready(
        self,
        config: ZMQConfig,
        *,
        timeout: float,
        require_ready: bool,
        poll_interval: float,
        startup_observer: EndpointStartupObserver,
    ) -> bool:
        """Wait for this endpoint's declared addresses and heartbeat readiness."""

        return (
            self.wait_for_ready_response(
                config,
                timeout=timeout,
                require_ready=require_ready,
                poll_interval=poll_interval,
                startup_observer=startup_observer,
            )
            is not None
        )

    def wait_for_ready_response(
        self,
        config: ZMQConfig,
        *,
        timeout: float,
        require_ready: bool,
        poll_interval: float,
        startup_observer: EndpointStartupObserver,
        operation_deadline: OperationDeadline | None = None,
    ) -> PongResponse | None:
        """Return the first heartbeat that proves this endpoint is ready."""

        inactivity_deadline = time.monotonic() + timeout
        control_port = self.control_port(config)
        while True:
            if startup_observer.poll_activity():
                inactivity_deadline = time.monotonic() + timeout
            now = time.monotonic()
            if (
                startup_observer.should_abort()
                or now >= inactivity_deadline
                or (operation_deadline is not None and operation_deadline.expired())
            ):
                return None
            addresses_ready = self.transport_mode.declaration.endpoint_in_use(
                self.port,
                self.host,
                config,
            ) and self.transport_mode.declaration.endpoint_in_use(
                control_port,
                self.host,
                config,
            )
            if addresses_ready:
                remaining = inactivity_deadline - time.monotonic()
                if operation_deadline is not None:
                    remaining = min(
                        remaining,
                        operation_deadline.remaining_seconds_or_zero(),
                    )
                if remaining <= 0:
                    return None
                response = self.ping(
                    config,
                    timeout_ms=max(1, int(remaining * 1000)),
                )
                if response is not None and (response.ready or not require_ready):
                    return response
            sleep_deadline = inactivity_deadline
            if operation_deadline is not None:
                sleep_deadline = min(sleep_deadline, operation_deadline.expires_at)
            time.sleep(min(poll_interval, max(0.0, sleep_deadline - time.monotonic())))

    def create_transfer_payload(
        self,
        data: object,
        *,
        shm_prefix: str = "zmq_",
        unlink_on_read: bool = True,
        force_remote_stream: bool = False,
    ) -> tuple[TransferPayload, shared_memory.SharedMemory | None]:
        """Create the location-appropriate ``TransferPayload`` for this endpoint."""

        return self.transport_mode.declaration.create_transfer_payload(
            data,
            host=self.host,
            port=self.port,
            shm_prefix=shm_prefix,
            unlink_on_read=unlink_on_read,
            force_remote_stream=force_remote_stream,
        )

    def pack_transfer_channels(
        self,
        channels: Mapping[str, object],
        *,
        shm_prefix: str = "zmq_",
        unlink_on_read: bool = True,
        force_remote_stream: bool = False,
        unlink_on_exit: bool = False,
    ) -> tuple[dict[str, TransferPayload], SharedMemoryLease]:
        """Pack named ND-array channels into ``TransferPayload`` entries with an atomic ``SharedMemoryLease``."""
        packed: dict[str, TransferPayload] = {}
        handles: list[shared_memory.SharedMemory] = []
        try:
            for name, array in channels.items():
                payload, shm = self.create_transfer_payload(
                    array,
                    shm_prefix=shm_prefix,
                    unlink_on_read=unlink_on_read,
                    force_remote_stream=force_remote_stream,
                )
                packed[name] = payload
                if shm is not None:
                    handles.append(shm)
        except BaseException:
            SharedMemoryLease(handles).close_handles(unlink=True)
            raise
        return packed, SharedMemoryLease(handles, unlink_on_exit=unlink_on_exit)


class DataControlPortPairAuthority:
    """Acquire free data/control pairs through the selected transport owner."""

    @staticmethod
    def acquire(
        config: ZMQConfig,
        *,
        transport_mode: TransportMode,
        excluded: Collection[int] = (),
        host: str = "127.0.0.1",
    ) -> DataControlPortPair:
        """Return the first available configured data/control endpoint pair."""

        mode = resolve_transport_mode(transport_mode)
        if not mode.declaration.is_supported():
            raise ValueError(f"Transport mode {mode.value!r} is not supported.")
        first_port = config.default_port
        last_port = 65535 - config.control_port_offset
        for data_port in range(first_port, last_port + 1):
            control_port = get_control_port(data_port, config)
            if data_port in excluded or control_port in excluded:
                continue
            if not mode.declaration.data_control_pair_is_available(
                data_port,
                control_port,
                host,
                config,
            ):
                continue
            return DataControlPortPair(
                data_port=data_port,
                control_port=control_port,
            )
        raise RuntimeError(
            f"Could not allocate a free {mode.value.upper()} data/control port pair."
        )


class TcpDataControlPortPairAuthority:
    """Compatibility declaration for acquiring loopback TCP endpoint pairs."""

    @staticmethod
    def acquire(
        config: ZMQConfig,
        *,
        excluded: Collection[int] = (),
        host: str = "127.0.0.1",
    ) -> DataControlPortPair:
        return DataControlPortPairAuthority.acquire(
            config,
            transport_mode=TransportMode.TCP,
            excluded=excluded,
            host=host,
        )


TcpDataControlPortPair = DataControlPortPair


def get_default_transport_mode() -> TransportMode:
    """Get platform-appropriate transport mode."""
    return TransportMode.default()


def resolve_transport_mode(mode: TransportMode | None) -> TransportMode:
    """Resolve an omitted mode without accepting alternate representations."""

    return TransportMode.resolve(mode)


def get_ipc_socket_path(port: int, config: ZMQConfig | None = None) -> Path | None:
    """Get IPC socket path for a given port (Unix/Mac only)."""
    config = config or _default_config
    return TransportMode.IPC.declaration.socket_path(port, config)


def get_zmq_transport_url(
    port: int,
    host: str = "localhost",
    mode: TransportMode | None = None,
    config: ZMQConfig | None = None,
) -> str:
    """Get ZMQ transport URL for given port/host/mode."""
    config = config or _default_config
    mode = resolve_transport_mode(mode)
    return mode.declaration.endpoint_url(port, host, config)


def get_control_port(port: int, config: ZMQConfig | None = None) -> int:
    """Get control port for a data port."""
    config = config or _default_config
    return port + config.control_port_offset


def get_control_url(
    port: int,
    transport_mode: TransportMode | None,
    host: str = "localhost",
    config: ZMQConfig | None = None,
) -> str:
    """Get control socket URL for a given data port."""
    config = config or _default_config
    mode = resolve_transport_mode(transport_mode)
    return get_zmq_transport_url(
        get_control_port(port, config),
        host=host,
        mode=mode,
        config=config,
    )


@contextmanager
def endpoint_startup_lock(
    port: int,
    transport_mode: TransportMode | None,
    config: ZMQConfig | None = None,
    *,
    operation_deadline: OperationDeadline | None = None,
    cancellation: OperationCancellation | None = None,
):
    """Serialize discovery and startup for one IPC endpoint across clients."""

    config = config or _default_config
    mode = resolve_transport_mode(transport_mode)
    cancellation = cancellation or OperationCancellation()
    with mode.declaration.startup_lock(
        port,
        config,
        operation_deadline,
        cancellation,
    ) as acquired:
        yield acquired


def remove_ipc_socket(port: int, config: ZMQConfig | None = None) -> bool:
    """Remove stale IPC socket file."""
    return TransportMode.IPC.declaration.cleanup_endpoint(
        port,
        config or _default_config,
    )


def ipc_socket_is_stale(port: int, config: ZMQConfig | None = None) -> bool:
    """Return whether an IPC path exists without a kernel-owned Unix socket."""
    return TransportMode.IPC.declaration.endpoint_is_stale(
        port,
        config or _default_config,
    )


def is_port_in_use(
    port: int,
    transport_mode: TransportMode | None,
    host: str = "localhost",
    config: ZMQConfig | None = None,
) -> bool:
    """Check whether the given port is in use for the chosen transport."""
    config = config or _default_config
    mode = resolve_transport_mode(transport_mode)
    return mode.declaration.endpoint_in_use(port, host, config)


def ping_control_port(
    port: int,
    transport_mode: TransportMode | None,
    host: str = "localhost",
    config: ZMQConfig | None = None,
    timeout_ms: int = 500,
    require_ready: bool = True,
) -> bool:
    """Ping the control socket for a given data port."""
    response = request_control_ping(
        port,
        transport_mode,
        host=host,
        config=config,
        timeout_ms=timeout_ms,
    )
    if response is None:
        return False
    if require_ready:
        return response.ready
    return True


def request_control_ping(
    port: int,
    transport_mode: TransportMode | None,
    host: str = "localhost",
    config: ZMQConfig | None = None,
    timeout_ms: int = 500,
) -> PongResponse | None:
    """Return the typed control PONG for a data port, or None when unreachable."""
    if timeout_ms <= 0:
        return None
    config = config or _default_config
    control_url = get_control_url(port, transport_mode, host=host, config=config)
    deadline = OperationDeadline.after_milliseconds(timeout_ms, operation="control ping")

    import zmq

    ctx = zmq.Context.instance()
    sock = ctx.socket(zmq.REQ)
    try:
        deadline.apply_socket_options(sock, immediate=True)
        sock.connect(control_url)
        send_timeout_ms = deadline.remaining_milliseconds_or_zero()
        if send_timeout_ms <= 0 or not sock.poll(send_timeout_ms, zmq.POLLOUT):
            return None
        sock.send(
            ControlRequestHeader(ControlMessageType.PING).to_wire_payload(),
            flags=zmq.NOBLOCK,
        )
        receive_timeout_ms = deadline.remaining_milliseconds_or_zero()
        if receive_timeout_ms <= 0 or not sock.poll(
            receive_timeout_ms,
            zmq.POLLIN,
        ):
            return None
        response = pickle.loads(sock.recv(flags=zmq.NOBLOCK))
        if not isinstance(response, dict):
            return None
        return PongResponse.from_dict(response)
    except Exception:
        return None
    finally:
        sock.close(linger=0)


def wait_for_server_ready(
    port: int,
    transport_mode: TransportMode | None,
    host: str = "localhost",
    config: ZMQConfig | None = None,
    timeout: float = 10.0,
    require_ready: bool = True,
    poll_interval: float = 0.2,
    startup_observer: EndpointStartupObserver = IDLE_ENDPOINT_STARTUP_OBSERVER,
    operation_deadline: OperationDeadline | None = None,
) -> bool:
    """Wait for readiness, optionally treating child updates as startup activity."""
    return (
        wait_for_endpoint_ready(
            port,
            transport_mode,
            host=host,
            config=config,
            timeout=timeout,
            require_ready=require_ready,
            poll_interval=poll_interval,
            startup_observer=startup_observer,
            operation_deadline=operation_deadline,
        )
        is not None
    )


def wait_for_endpoint_ready(
    port: int,
    transport_mode: TransportMode | None,
    host: str = "localhost",
    config: ZMQConfig | None = None,
    timeout: float = 10.0,
    require_ready: bool = True,
    poll_interval: float = 0.2,
    startup_observer: EndpointStartupObserver = IDLE_ENDPOINT_STARTUP_OBSERVER,
    operation_deadline: OperationDeadline | None = None,
) -> PongResponse | None:
    """Return the first typed heartbeat that proves endpoint readiness."""

    config = config or _default_config
    endpoint = TransportEndpoint(
        host=host,
        port=port,
        transport_mode=resolve_transport_mode(transport_mode),
    )
    return endpoint.wait_for_ready_response(
        config,
        timeout=timeout,
        require_ready=require_ready,
        poll_interval=poll_interval,
        startup_observer=startup_observer,
        operation_deadline=operation_deadline,
    )


@dataclass(frozen=True, kw_only=True)
class ConnectionTimeoutFields(DeclaredRecord):
    """Composable Rung-5 request timeout state."""

    timeout_ms: PositiveInteger = 5000

    @property
    def timeout_seconds(self) -> float:
        return self.timeout_ms / 1000.0


@dataclass(frozen=True)
class EndpointConnectionTarget(ConnectionTimeoutFields):
    """Unauthenticated endpoint route paired with bounded request timeout."""

    host: NonBlankString = "localhost"
    port: TcpPort | None = None
    transport_mode: TransportMode | None = None
    persistent: bool = True

    def require_port(self, purpose: str = "ZMQ transport endpoint") -> int:
        if not self.port:
            raise ValueError(f"{purpose} requires an explicit port.")
        return self.port

    def transport_mode_value(self) -> str | None:
        return TransportMode.optional_to_text(self.transport_mode)

    def resolve_endpoint(
        self,
        *,
        purpose: str = "ZMQ transport endpoint",
    ) -> TransportEndpoint:
        return TransportEndpoint(
            host=self.host,
            port=self.require_port(purpose),
            transport_mode=resolve_transport_mode(self.transport_mode),
        )


@dataclass(frozen=True, kw_only=True)
class BridgeClientCredentials(ConnectionTimeoutFields):
    """Detached authentication and timeout policy for bridge requests."""

    auth_token: NonBlankString | None = None
    bridge_instance_id: NonBlankString | None = None


@dataclass(frozen=True)
class AuthenticatedEndpointTarget(EndpointConnectionTarget, BridgeClientCredentials):
    """Rung-5 diamond composition of state-bearing route and bridge credential parents."""

    def public_target(self) -> EndpointConnectionTarget:
        """Return the credential-free ``EndpointConnectionTarget`` projection."""
        return EndpointConnectionTarget(
            host=self.host,
            port=self.port,
            transport_mode=self.transport_mode,
            persistent=self.persistent,
            timeout_ms=self.timeout_ms,
        )

    def client_credentials(self) -> BridgeClientCredentials:
        """Return the detached ``BridgeClientCredentials`` projection."""
        return BridgeClientCredentials(
            auth_token=self.auth_token,
            bridge_instance_id=self.bridge_instance_id,
            timeout_ms=self.timeout_ms,
        )
