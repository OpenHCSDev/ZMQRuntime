"""End-to-end tests for Wave 2B remote access, observation, and transfer payloads."""

from __future__ import annotations

import importlib
import importlib.abc
import subprocess
import sys
import time

import asyncio
import json
import os
import socket
import ssl
import stat
import subprocess
import sys
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
from python_introspect.nominal import FieldCodec, MalformedRecord

from zmqruntime import (
    AuthenticatedEndpointTarget,
    BridgeClientCredentials,
    EndpointConnectionTarget,
    LocalSharedMemoryTransferPayload,
    RemoteStreamTransferPayload,
    TransferPayload,
    TransferredImageItem,
    TransportEndpoint,
    TransportMode,
)
from zmqruntime.remote_access import (
    DEFAULT_RPC_PATH,
    BearerSecret,
    ConcurrentObservationRead,
    ConnectionDroppedError,
    CopyCommandRemediation,
    EndpointUnreachable,
    ExpiredProfile,
    GrantUnauthorized,
    HeldUiProfiles,
    HoldingPeerProfile,
    HttpsEndpoint,
    HttpsUrl,
    InMemoryObservationBackend,
    LocalObservationSource,
    LocalServiceAccess,
    MemoryWebSocketChannel,
    MisdirectedProfile,
    NamedPeerHost,
    NothingTailnetOnly,
    ObservationProcess,
    ObservationReadAnswer,
    ObserveRetirementsRequest,
    ObserveStreamRequest,
    ObserveViewsRequest,
    OfferedByTailnet,
    OpenableProfile,
    PasteProfileRemediation,
    PeerClosed,
    PeerHoldsService,
    PeerNode,
    PeerOffline,
    PeerRefusalReason,
    PeerRefusedProfile,
    ProcessViewerEnd,
    ReachedRoute,
    RecordedIssue,
    RemoteReadProcess,
    RemoteServiceAccess,
    ResolvedRoute,
    RevisionObservedResult,
    SerialObservationRead,
    ServedEndpoints,
    ServiceCommandAck,
    ServiceCommandRequest,
    ServiceDaemonStopped,
    ServiceEnd,
    ServiceHealthReadRequest,
    ServiceHealthResult,
    SshTunnelPeerDiscovery,
    StreamChunkObservedResult,
    TailnetPeerDiscovery,
    TailnetSelf,
    TailnetServeUnconfigured,
    UiConnectionProfile,
    UiCredential,
    UnreadableProfile,
    UnrecordedIssue,
    UnwrittenResults,
    ViewerEnd,
    ViewsRetiredResult,
    relay_frames,
)

_HAS_ARRAY = True
try:
    import arraybridge  # noqa: F401
    import numpy as np  # noqa: F401
except ImportError:
    _HAS_ARRAY = False


def _sample_profile(
    url: str = "https://peer.tailnet.ts.net:10000/mcp",
    *,
    expires_at: float = 2_000_000_000.0,
) -> UiConnectionProfile:
    return UiConnectionProfile(
        endpoint=HttpsEndpoint.from_url_text(url),
        credential=UiCredential(
            grant_id="grant-001",
            namespace="openhcs",
            expires_at=expires_at,
            issued=RecordedIssue(issued_at=1_900_000_000.0),
            token=BearerSecret("secret_token_ABC123._~+/-="),
        ),
        route=ResolvedRoute(),
    )


def test_thin_client_imports_do_not_load_numpy_pydantic_or_aiohttp() -> None:
    code = (
        "import sys; "
        "import zmqruntime, zmqruntime.viewer_protocol; "
        "import zmqruntime.transfer, zmqruntime.remote_access; "
        " _ = zmqruntime.TransferPayload, zmqruntime.remote_access.ObservationService; "
        "loaded = [m for m in ('numpy', 'pydantic', 'aiohttp') if m in sys.modules]; "
        "assert not loaded, f'Unexpected heavy imports: {loaded}'"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr


def test_rung5_diamond_endpoint_connection_targets() -> None:
    target = AuthenticatedEndpointTarget(
        host="127.0.0.1",
        port=6555,
        transport_mode=TransportMode.TCP,
        persistent=False,
        auth_token="tok-xyz",
        bridge_instance_id="bridge-1",
        timeout_ms=2500,
    )
    assert target.timeout_seconds == 2.5
    assert target.transport_mode_value() == "tcp"
    endpoint = target.resolve_endpoint()
    assert endpoint == TransportEndpoint(
        host="127.0.0.1", port=6555, transport_mode=TransportMode.TCP
    )

    public_only = target.public_target()
    assert public_only == EndpointConnectionTarget(
        host="127.0.0.1",
        port=6555,
        transport_mode=TransportMode.TCP,
        persistent=False,
        timeout_ms=2500,
    )
    creds = target.client_credentials()
    assert creds == BridgeClientCredentials(
        auth_token="tok-xyz",
        bridge_instance_id="bridge-1",
        timeout_ms=2500,
    )

    encoded = FieldCodec.encode(target, AuthenticatedEndpointTarget)
    decoded = FieldCodec.decode(AuthenticatedEndpointTarget, encoded)
    assert decoded == target

    missing_port = EndpointConnectionTarget(host="localhost")
    with pytest.raises(ValueError, match="requires an explicit port"):
        missing_port.require_port()


@pytest.mark.skipif(not _HAS_ARRAY, reason="Requires optional array extra (numpy + arraybridge)")
def test_transfer_payload_local_shm_and_remote_roi_roundtrip() -> None:
    import numpy as np
    from arraybridge.wire_frame import ArrayAxisSlice, ArrayRoiSelection

    source = np.arange(24, dtype=np.uint16).reshape((4, 6))

    local_ep = TransportEndpoint(host="127.0.0.1", port=5555, transport_mode=TransportMode.TCP)
    local_payload, shm = local_ep.create_transfer_payload(source)
    assert shm is not None
    assert isinstance(local_payload, LocalSharedMemoryTransferPayload)
    assert local_payload.shape_tuple() == (4, 6)
    assert local_payload.dtype_str() == "uint16"
    wire_item = local_payload.to_item_wire(path="/well/A01.tif")
    materialized_batch = TransferredImageItem.materialize_batch([wire_item])
    assert len(materialized_batch) == 1
    assert materialized_batch[0]["path"] == "/well/A01.tif"
    np.testing.assert_array_equal(materialized_batch[0]["data"], source)
    shm.close()

    roi = ArrayRoiSelection((ArrayAxisSlice(start=1, stop=3), ArrayAxisSlice()))
    remote_payload = RemoteStreamTransferPayload.from_array(source, roi=roi)
    assert remote_payload.shape_tuple() == (2, 6)
    assert np.dtype(remote_payload.dtype_str()) == np.dtype("uint16")
    assert remote_payload.header_record().source_shape == (4, 6)

    encoded_union = FieldCodec.encode(remote_payload, TransferPayload)
    decoded_union = FieldCodec.decode(TransferPayload, encoded_union)
    assert isinstance(decoded_union, RemoteStreamTransferPayload)
    np.testing.assert_array_equal(decoded_union.materialize_numpy(), source[1:3, :])

    forced_remote, forced_shm = local_ep.create_transfer_payload(source, force_remote_stream=True)
    assert forced_shm is None
    assert isinstance(forced_remote, RemoteStreamTransferPayload)
    np.testing.assert_array_equal(forced_remote.materialize_numpy(), source)


def test_https_url_profiles_and_private_permissions(tmp_path: Path) -> None:
    url = HttpsUrl.parse("https://ts-gaming.tail553874.ts.net:10000/mcp")
    assert url.host == "ts-gaming.tail553874.ts.net"
    assert url.port == 10000
    assert url.path == DEFAULT_RPC_PATH
    assert str(url.with_path("/observe")) == "https://ts-gaming.tail553874.ts.net:10000/observe"

    for invalid in (
        "http://ts-gaming/mcp",
        "https://user:pass@ts-gaming/mcp",
        "https://ts-gaming/mcp?token=1",
        "https://ts-gaming/mcp#frag",
    ):
        with pytest.raises(MalformedRecord):
            HttpsUrl.parse(invalid)

    profile = _sample_profile(expires_at=1000.0)
    unrecorded = UiCredential(
        grant_id="g2",
        namespace="pm",
        expires_at=10_000.0,
        issued=UnrecordedIssue(),
        token=BearerSecret("tok_2"),
    )
    assert unrecorded.renewal_due(10_000.0)
    assert profile.credential.renewal_due(1_950_000_001.0)

    store = HeldUiProfiles(service_namespace="openhcs", state_root=tmp_path / "state")
    valid = _sample_profile(expires_at=5000.0)
    expired = _sample_profile("https://old.ts.net/mcp", expires_at=100.0)
    misdirected = _sample_profile("https://wrong.ts.net/other", expires_at=5000.0)

    valid_path = store.hold_profile(valid)
    store.hold_profile(expired)
    store.hold_profile(misdirected)
    bad_path = store.directory() / "corrupt.json"
    bad_path.write_text("{not-json", encoding="utf-8")

    if os.name == "posix":
        assert stat.S_IMODE(valid_path.stat().st_mode) == 0o600
        assert stat.S_IMODE(store.directory().stat().st_mode) == 0o700
        os.chmod(bad_path, 0o644)

    entries = store.held(now=1000.0)
    kinds = {type(entry) for entry in entries}
    assert kinds == {OpenableProfile, ExpiredProfile, MisdirectedProfile, UnreadableProfile}
    assert store.openable(now=1000.0) == (valid,)

    peer_held = store.hold_for_peer("ts-gaming", "100.64.0.9", valid)
    reloaded = UiConnectionProfile.read(peer_held)
    assert reloaded.route == ReachedRoute(address="100.64.0.9")
    assert reloaded.route.reaches("100.64.0.9")


def test_discovery_and_nominal_refusal_remediation_without_regex(tmp_path: Path) -> None:
    serve_json = {
        "AllowFunnel": {"public.ts.net:443": True},
        "Web": {
            "public.ts.net:443": {"Handlers": {"/mcp": {"Proxy": "http://127.0.0.1:8765"}}},
            "private.ts.net:10000": {"Handlers": {"/mcp": {"Proxy": "http://127.0.0.1:9000"}}},
        },
    }
    listed = ServedEndpoints.listed(serve_json)
    assert len(listed) == 2

    offered = ServedEndpoints.offer(listed, 9000)
    assert isinstance(offered, OfferedByTailnet)
    assert offered.refusal_reasons() == ()

    denied = ServedEndpoints.offer(listed, 8765)
    assert isinstance(denied, NothingTailnetOnly)
    reason = denied.refusal_reason()
    assert isinstance(reason, TailnetServeUnconfigured)
    assert reason.suggested_https_port == 11000

    # Round-trip all 4 PeerRefusalReason variants across FieldCodec wire format
    reasons: tuple[PeerRefusalReason, ...] = (
        reason,
        ServiceDaemonStopped(service_name="openhcs", start_command="openhcs serve"),
        GrantUnauthorized(grant_command="openhcs grant-ui", detail="funnel"),
        EndpointUnreachable(detail="Connection timed out"),
    )
    for item in reasons:
        wire = FieldCodec.encode(item, PeerRefusalReason)
        restored = FieldCodec.decode(PeerRefusalReason, wire)
        assert restored == item
        actions = restored.remediation_actions("ts-gaming")
        assert any(isinstance(act, PasteProfileRemediation) for act in actions)

    copy_action = reason.remediation_actions("ts-gaming")[0]
    assert isinstance(copy_action, CopyCommandRemediation)
    assert "tailscale serve --bg --https=11000 http://127.0.0.1:8765" in copy_action.command

    # Test SSH & Tailnet discovery decoding
    ssh_disc = SshTunnelPeerDiscovery.from_specs(["root@vast-host.example:22022"])
    (vast_peer,) = ssh_disc.peers()
    assert vast_peer.ssh_port == 22022
    assert vast_peer.ssh_destination() == "root@vast-host.example"
    assert "-L" in ssh_disc.local_forward_command(vast_peer, local_port=15555, remote_port=5555)

    found_active = ssh_disc.decode_probe_reply(vast_peer, 0, '{"count": 3}')
    assert isinstance(found_active, PeerHoldsService)
    assert found_active.unit_count == 3

    offline_peer = PeerNode(name="box-off", address="100.64.0.2", online=False)
    assert isinstance(ssh_disc.decode_probe_reply(offline_peer, 0, ""), PeerOffline)

    named = NamedPeerHost.typed("vast-host.example")
    assert named.resolve_allowed_peer((vast_peer,)) == vast_peer

    refused_wire = FieldCodec.compact(FieldCodec.encode(reason, PeerRefusalReason))
    asked_refused = ssh_disc.decode_profile_reply(found_active, 0, refused_wire)
    assert isinstance(asked_refused, PeerRefusedProfile)
    assert asked_refused.refusal_reasons() == (reason,)

    profile = _sample_profile()
    offered_wire = FieldCodec.compact(FieldCodec.encode(profile, UiConnectionProfile))
    asked_ok = ssh_disc.decode_profile_reply(found_active, 0, offered_wire)
    store = HeldUiProfiles(service_namespace="test", state_root=tmp_path / "disc_state")
    held = asked_ok.hold(store)
    assert isinstance(held, HoldingPeerProfile)
    assert held.path.is_file()

    ts_status = {
        "Self": {"DNSName": "laptop.tail.ts.net.", "UserID": 7},
        "User": {"7": {"LoginName": "tristan@example.com"}},
        "Peer": {
            "k1": {
                "HostName": "ts-gaming",
                "TailscaleIPs": ["100.64.1.2", "fd7a::2"],
                "Online": True,
            }
        },
    }
    assert TailnetSelf.from_status(ts_status) == TailnetSelf(
        "laptop.tail.ts.net", "tristan@example.com"
    )
    assert PeerNode.listed_from_tailscale(ts_status) == (
        PeerNode(name="ts-gaming", address="100.64.1.2", online=True),
    )
    assert TailnetPeerDiscovery.status_command() == ("tailscale", "status", "--json")


def test_unwritten_results_coalesces_only_matching_tail_revisions() -> None:
    queue = UnwrittenResults()
    queue.offer(RevisionObservedResult(view_key="hw", sequence=1, payload={"gpu": 40}))
    queue.offer(RevisionObservedResult(view_key="hw", sequence=2, payload={"gpu": 75}))
    queue.offer(StreamChunkObservedResult(stream_id="train", offset=0, chunk="step 1\n"))
    queue.offer(RevisionObservedResult(view_key="hw", sequence=3, payload={"gpu": 80}))
    queue.offer(ObservationReadAnswer(request_id=9, payload={"ok": True}))

    drained = []
    while queue.has_pending():
        drained.append(queue.take())

    assert drained == [
        RevisionObservedResult(view_key="hw", sequence=2, payload={"gpu": 75}),
        StreamChunkObservedResult(stream_id="train", offset=0, chunk="step 1\n"),
        RevisionObservedResult(view_key="hw", sequence=3, payload={"gpu": 80}),
        ObservationReadAnswer(request_id=9, payload={"ok": True}),
    ]


def test_memory_websocket_relay_and_child_observation_process() -> None:
    async def exercise_relay() -> None:
        ws_client, ws_server = MemoryWebSocketChannel.pair()
        sock_a, sock_b = socket.socketpair()
        viewer_conn = ViewerEnd(sock_a.detach())
        relay_conn = ServiceEnd(sock_b.detach())
        try:
            relay_task = asyncio.create_task(relay_frames(relay_conn, ws_client))
            req = ObserveViewsRequest(views=("metrics",))
            await asyncio.to_thread(viewer_conn.send, req)
            frame = await ws_server.receive_frame()
            await ws_server.send_bytes(
                ServiceEnd.encode(RevisionObservedResult("metrics", 1, {"loss": 0.25}))
            )
            received = await asyncio.to_thread(viewer_conn.recv)
            assert received == RevisionObservedResult("metrics", 1, {"loss": 0.25})
            await ws_server.close()
            ending = await relay_task
            assert isinstance(ending, PeerClosed)
            assert frame is not None
        finally:
            viewer_conn.close()
            relay_conn.close()

    asyncio.run(exercise_relay())

    # Spawned child-process ObservationProcess end-to-end test
    async def exercise_local_process() -> None:
        seen: list[object] = []
        got_events = asyncio.Event()

        async def on_observed(item: object) -> None:
            seen.append(item)
            if len(seen) >= 2:
                got_events.set()

        source = LocalObservationSource(_build_demo_backend)
        async with ObservationProcess(source) as proc:
            proc.start_receiving(on_observed)
            proc.request(ObserveViewsRequest(views=("status",)))
            proc.request(ObserveStreamRequest(stream_id="log", offset=0))
            proc.request(ObserveRetirementsRequest(tracked_keys=("run-1", "run-old")))
            await asyncio.wait_for(got_events.wait(), timeout=5.0)

            serial_val = await proc.read(SerialObservationRead(query_name="status"))
            assert serial_val == {"state": "ready"}
            concurrent_val = await proc.read(ConcurrentObservationRead(query_name="status"))
            assert concurrent_val == {"state": "ready"}

            # Cross-thread read via LocalServiceAccess
            local_access = LocalServiceAccess(
                lambda _req: ServiceCommandAck(accepted=True, detail="done"),
                observation=proc,
            )
            ack = await asyncio.to_thread(
                local_access.call,
                ServiceCommandRequest(command="noop"),
            )
            assert ack.require_accepted() == ServiceCommandAck(accepted=True, detail="done")

        assert any(isinstance(x, RevisionObservedResult) for x in seen)
        assert any(isinstance(x, StreamChunkObservedResult) for x in seen)
        assert any(isinstance(x, ViewsRetiredResult) for x in seen)

    asyncio.run(exercise_local_process())


def _build_demo_backend() -> InMemoryObservationBackend:
    backend = InMemoryObservationBackend({"status": {"state": "ready"}})
    backend.append_stream("log", "boot ok\n")
    backend.set_active_keys(("run-1",))
    return backend


def test_remote_service_access_retry_and_off_gil_read_process(tmp_path: Path) -> None:
    cert_path = tmp_path / "cert.pem"
    key_path = tmp_path / "key.pem"
    openssl_cmd = [
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-keyout",
        str(key_path),
        "-out",
        str(cert_path),
        "-days",
        "1",
        "-nodes",
        "-subj",
        "/CN=localhost",
    ]
    gen = subprocess.run(openssl_cmd, capture_output=True, text=True, check=False)
    if gen.returncode != 0:
        pytest.skip("openssl CLI unavailable for loopback TLS test")

    drop_next = {"read": True, "mutate": True}

    class _RpcHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: object) -> None:
            del fmt, args

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            doc = json.loads(raw.decode("utf-8"))
            method = doc.get("method")
            if method == "tools/list":
                reply = {
                    "jsonrpc": "2.0",
                    "id": doc["id"],
                    "result": {
                        "tools": [
                            {"name": ServiceHealthReadRequest.tool_name()},
                            {"name": ServiceCommandRequest.tool_name()},
                        ]
                    },
                }
            else:
                tool_name = doc["params"]["name"]
                if tool_name == ServiceHealthReadRequest.tool_name():
                    if drop_next["read"]:
                        drop_next["read"] = False
                        self.connection.close()
                        return
                    structured = {"service_namespace": "openhcs", "healthy": True, "detail": "ok"}
                elif tool_name == ServiceCommandRequest.tool_name():
                    if drop_next["mutate"]:
                        drop_next["mutate"] = False
                        self.connection.close()
                        return
                    structured = {"accepted": True, "detail": "applied"}
                else:
                    structured = {}
                reply = {
                    "jsonrpc": "2.0",
                    "id": doc["id"],
                    "result": {"content": [], "isError": False, "structuredContent": structured},
                }
            encoded = json.dumps(reply).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    server = HTTPServer(("127.0.0.1", 0), _RpcHandler)
    port = server.server_address[1]
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))
    server.socket = server_ctx.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    @dataclass(frozen=True)
    class _TrustedLocalAccess(RemoteServiceAccess):
        ca_file: str = ""

        @property
        def tls(self) -> ssl.SSLContext:  # type: ignore[override]
            return ssl.create_default_context(cafile=self.ca_file)

    try:
        profile = UiConnectionProfile(
            endpoint=HttpsEndpoint.from_url_text(f"https://localhost:{port}/mcp"),
            credential=_sample_profile().credential,
            route=ReachedRoute(address="127.0.0.1"),
        )
        access = _TrustedLocalAccess(
            endpoint=profile.endpoint,
            credential=profile.credential,
            route=profile.route,
            ca_file=str(cert_path),
        )
        assert access.serves(ServiceHealthReadRequest)

        # Idempotent ReadServiceRequest automatically retries once on ConnectionDroppedError!
        health = access.call(ServiceHealthReadRequest(include_detail=True))
        assert health == ServiceHealthResult(service_namespace="openhcs", healthy=True, detail="ok")

        # MutationServiceRequest NEVER replays automatically on ConnectionDroppedError!
        with pytest.raises(ConnectionDroppedError):
            access.call(ServiceCommandRequest(command="mutate-once"))
        # Subsequent call succeeds on fresh connection
        ack = access.call(ServiceCommandRequest(command="mutate-once"))
        assert ack == ServiceCommandAck(accepted=True, detail="applied")

        # Verify RemoteReadProcess reserves 1 push-decode worker slot & decodes via ProcessViewerEnd
        pool = RemoteReadProcess(profile, max_workers=2)
        try:
            assert pool.read_slot_capacity == 1
            s_parent, s_child = socket.socketpair()
            p_end = ProcessViewerEnd(s_parent.detach(), pool, ViewerEnd)
            c_end = ServiceEnd(s_child.detach())
            try:
                c_end.send(RevisionObservedResult("v", 7, {"k": "v"}))
                assert p_end.recv() == RevisionObservedResult("v", 7, {"k": "v"})
            finally:
                p_end.close()
                c_end.close()
        finally:
            pool.close()
    finally:
        server.shutdown()
        server.server_close()


def test_pack_transfer_channels_and_shared_memory_lease_roundtrip() -> None:
    import numpy as np
    from zmqruntime import SharedMemoryLease, TransportEndpoint, TransportMode

    local_ep = TransportEndpoint(host="127.0.0.1", port=5555, transport_mode=TransportMode.IPC)
    channels_in = {
        "grid_c": np.arange(24, dtype=np.float64).reshape(2, 3, 4),
        "poses_xyz": np.ones((3, 5, 3), dtype=np.float32),
    }
    packed_local, lease_local = local_ep.pack_transfer_channels(
        channels_in,
        shm_prefix="zmq_test_",
        unlink_on_read=True,
    )
    assert isinstance(lease_local, SharedMemoryLease)
    assert lease_local.segment_count == 2
    assert not lease_local.closed
    with lease_local:
        for key, expected in channels_in.items():
            np.testing.assert_array_equal(packed_local[key].materialize_numpy(), expected)
    assert lease_local.closed
    lease_local.close_handles(unlink=True)  # idempotent second close

    packed_remote, lease_remote = local_ep.pack_transfer_channels(
        channels_in,
        force_remote_stream=True,
    )
    assert lease_remote.segment_count == 0
    with lease_remote:
        for key, expected in channels_in.items():
            np.testing.assert_array_equal(packed_remote[key].materialize_numpy(), expected)
    assert lease_remote.closed



_ANDROID_BIONIC_BLOCKED_MODULES: frozenset[str] = frozenset(
    {"_posixshmem", "_multiprocessing", "zmq", "psutil", "portalocker", "numpy"}
)


class _AndroidBionicExtensionBlocker(importlib.abc.MetaPathFinder):
    def find_spec(
        self,
        fullname: str,
        path: object = None,
        target: object = None,
    ) -> None:
        del path, target
        top = fullname.split(".")[0]
        if fullname in _ANDROID_BIONIC_BLOCKED_MODULES or top in _ANDROID_BIONIC_BLOCKED_MODULES:
            raise ModuleNotFoundError(f"Blocked on Android Bionic: {fullname}")
        return None




def _raise_unpicklable_http_error() -> None:
    import email.message
    import urllib.error

    raise urllib.error.HTTPError(
        "https://100.64.0.1:8777/rpc",
        503,
        "Service Unavailable",
        email.message.Message(),
        None,
    )


def _run_android_bionic_sandbox_probe() -> int:
    for loaded in tuple(sys.modules):
        if loaded in _ANDROID_BIONIC_BLOCKED_MODULES or loaded.split(".")[0] in _ANDROID_BIONIC_BLOCKED_MODULES:
            del sys.modules[loaded]
    for _pre in tuple(sys.modules):
        if _pre in _ANDROID_BIONIC_BLOCKED_MODULES or _pre.split(".")[0] in _ANDROID_BIONIC_BLOCKED_MODULES:
            sys.modules.pop(_pre, None)
    sys.meta_path.insert(0, _AndroidBionicExtensionBlocker())

    for mod_name in (
        "zmqruntime",
        "zmqruntime.config",
        "zmqruntime.timeouts",
        "zmqruntime.messages",
        "zmqruntime.transfer",
        "zmqruntime.transport_modes",
        "zmqruntime.transport",
        "zmqruntime.execution",
        "zmqruntime.execution.config",
        "zmqruntime.viewer_protocol",
        "zmqruntime.remote_access",
        "zmqruntime.remote_access.profiles",
        "zmqruntime.remote_access.discovery",
        "zmqruntime.remote_access.observation_wire",
        "zmqruntime.remote_access.observation_service",
        "zmqruntime.remote_access.dispatch",
        "zmqruntime.remote_access.worker_pool",
        "zmqruntime.remote_access.process",
    ):
        importlib.import_module(mod_name)

    from arraybridge.wire_frame import ArrayWireFrame, ArrayWireHeader, ZlibArrayWireCompression
    from zmqruntime.config import TransportMode, ZMQConfig
    from zmqruntime.transfer import RemoteStreamTransferPayload, SharedMemoryLease
    from zmqruntime.transport import AuthenticatedEndpointTarget, TransportEndpoint

    ep = TransportEndpoint(host="127.0.0.1", port=7777, transport_mode=TransportMode.TCP)
    assert ep.control_port(ZMQConfig()) == 8777
    target = AuthenticatedEndpointTarget(host="100.64.0.1", port=7777, auth_token="tok")
    assert target.public_target().host == "100.64.0.1"

    hdr = ArrayWireHeader(
        shape=(2, 3),
        dtype="|u1",
        itemsize=1,
        compression=ZlibArrayWireCompression,
    )
    frame = ArrayWireFrame(
        header=hdr,
        payload=ZlibArrayWireCompression.encode_bytes(bytes(range(6))),
    )
    remote_payload = RemoteStreamTransferPayload.from_wire_frame(frame)
    assert remote_payload.shape_tuple() == (2, 3)
    assert remote_payload.dtype_str() == "|u1"
    assert remote_payload.raw_bytes() == bytes(range(6))
    with SharedMemoryLease() as lease:
        assert lease.segment_count == 0
    assert lease.closed

    from zmqruntime.remote_access.observation_service import (
        ObserveViewsRequest,
        RevisionObservedResult,
        ServiceEnd,
        ViewerEnd,
    )
    import os
    import socket
    from zmqruntime.remote_access.worker_pool import ForkedWorkerStart, WorkerStart

    s_a, s_b = socket.socketpair()
    with ViewerEnd(s_a.detach()) as v_end, ServiceEnd(s_b.detach()) as svc_end:
        assert not v_end.poll(0.0)
        v_end.send(ObserveViewsRequest(views=("android_view",)))
        assert svc_end.poll(0.5)
        req = svc_end.recv()
        assert isinstance(req, ObserveViewsRequest)
        assert req.views == ("android_view",)

    if hasattr(os, "fork") and hasattr(socket, "send_fds"):
        selected = WorkerStart.for_platform()
        assert isinstance(selected, ForkedWorkerStart)
        selected.prepare()
        workers = selected.workers(2)
        try:
            pkt = ServiceEnd.encode(RevisionObservedResult("android_view", 7, {"ok": True}))
            decoded = workers.submit(ViewerEnd.decode, pkt).result(timeout=5.0)
            assert isinstance(decoded, RevisionObservedResult)
            assert decoded == RevisionObservedResult("android_view", 7, {"ok": True})
            try:
                workers.submit(_raise_unpicklable_http_error).result(timeout=5.0)
                raise AssertionError("Expected carried OSError from HTTPError")
            except OSError as carried_err:
                assert "HTTPError" in str(carried_err) and "503" in str(carried_err)
        finally:
            workers.shutdown(wait=True)
            if ForkedTemplate_pool := getattr(
                importlib.import_module("zmqruntime.remote_access.worker_pool").ForkedTemplate,
                "_pool",
                [],
            ):
                for tmpl in list(ForkedTemplate_pool):
                    tmpl.close()
                ForkedTemplate_pool.clear()
    return 0


def test_declaration_and_remote_access_modules_import_under_android_bionic_blocker() -> None:
    """Thin-client Android Bionic environments omit _posixshmem/_multiprocessing/zmq/psutil/portalocker/numpy."""
    proc = subprocess.run(
        (sys.executable, "-B", __file__, "--android-bionic-probe"),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Android sandbox import failed:\n{proc.stderr or proc.stdout}"


if __name__ == "__main__" and "--android-bionic-probe" in sys.argv[1:]:
    raise SystemExit(_run_android_bionic_sandbox_probe())


def _sleep_forever(marker_path: str) -> None:
    Path(marker_path).write_text("started", encoding="utf-8")
    time.sleep(30.0)


def test_worker_pools_terminate_workers_mid_call(tmp_path: Path) -> None:
    from zmqruntime.remote_access import ForkedWorkers, LostHelperWorkerError, SpawnedWorkers

    marker = tmp_path / "forked.started"
    forked = ForkedWorkers(1)
    forked.start()
    fut = forked.submit(_sleep_forever, str(marker))
    deadline = time.monotonic() + 5.0
    while not marker.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert marker.exists()
    forked.terminate_workers()
    with pytest.raises(LostHelperWorkerError):
        fut.result(timeout=5.0)
    forked.shutdown(wait=True)

    spawn_marker = tmp_path / "spawned.started"
    spawned = SpawnedWorkers(1)
    spawned.start()
    sfut = spawned.submit(_sleep_forever, str(spawn_marker))
    deadline = time.monotonic() + 10.0
    while not spawn_marker.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert spawn_marker.exists()
    spawned.terminate_workers()
    with pytest.raises(Exception):
        sfut.result(timeout=5.0)
    spawned.shutdown(wait=False, cancel_futures=True)
