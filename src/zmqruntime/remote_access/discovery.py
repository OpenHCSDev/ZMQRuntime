"""Peer service discovery (Tailnet & SSH tunnel) and nominal refusal remediation.

Preserves nominal ``PeerRefusalReason`` identity across process and network
boundaries (TOSEM Paper 1 Prop. 3.1 / Thm. 3.2), eliminating regex scraping of
shell setup commands in Qt, Textual, and mobile host switchers.
"""

from __future__ import annotations

import json
import subprocess
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar
from urllib.parse import urlparse, urlsplit

from metaclass_registry.declared_family import DeclaredFamily
from python_introspect.nominal import (
    DeclaredRecord,
    FieldCodec,
    MalformedRecord,
    TaggedRecordMember,
    TaggedUnion,
)

from zmqruntime.config import NonBlankString, TcpPort
from zmqruntime.remote_access.profiles import (
    HeldUiProfiles,
    UiConnectionProfile,
)


class ProbedCommand:
    """External CLI probe returning ``(returncode, output_text)`` without raising on refusal."""

    timeout_seconds: ClassVar[float] = 10.0

    @classmethod
    def run(cls, command: Sequence[str]) -> tuple[int, str]:
        try:
            done = subprocess.run(
                tuple(command),
                capture_output=True,
                text=True,
                errors="replace",
                timeout=cls.timeout_seconds * 2.0,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            return 1, str(error)
        output = done.stdout if done.returncode == 0 else (done.stdout + done.stderr)
        return done.returncode, output


class HttpUrlScheme(DeclaredFamily, affix="Scheme"):
    """Nominal HTTP/HTTPS scheme metadata."""

    default_port: ClassVar[int]
    websocket_scheme: ClassVar[str]


class HttpScheme(HttpUrlScheme):
    default_port = 80
    websocket_scheme = "ws"


class HttpsScheme(HttpUrlScheme):
    default_port = 443
    websocket_scheme = "wss"


@dataclass(frozen=True, slots=True)
class ServedTarget(DeclaredRecord):
    """Served HTTPS URL and loopback proxy address reported by ``tailscale serve``."""

    url: str
    proxy: str

    @classmethod
    def at(cls, name: str, path: str, proxy: str) -> ServedTarget:
        host, _, port = name.rpartition(":")
        origin = f"https://{host or name}" if port == "443" else f"https://{name}"
        full_url = origin if path == "/" else f"{origin}{path}"
        return cls(url=full_url, proxy=proxy)

    def behind(self, port: int) -> bool:
        return self.proxy.rstrip("/").endswith(f":{port}")


@dataclass(frozen=True, slots=True)
class ServedEndpoint(ABC):
    """One endpoint served by Tailscale and its caller-authentication proof."""

    target: ServedTarget

    def profile_offer(self) -> tuple[ProfileOffer, ...]:
        return ()

    @abstractmethod
    def label(self) -> str:
        """Human-readable single-line endpoint description."""


@dataclass(frozen=True, slots=True)
class TailnetServed(ServedEndpoint):
    """Endpoint restricted to tailnet members."""

    def profile_offer(self) -> tuple[ProfileOffer, ...]:
        return (OfferedByTailnet(endpoint=self),)

    def label(self) -> str:
        return f"{self.target.url} · tailnet only"


@dataclass(frozen=True, slots=True)
class FunnelServed(ServedEndpoint):
    """Public internet endpoint exposed via Tailscale Funnel; requires explicit grant."""

    def label(self) -> str:
        return f"{self.target.url} · public (Funnel)"


class RemediationAction(TaggedUnion, affix="Remediation"):
    """Toolkit-neutral user remediation action derived nominally from a ``PeerRefusalReason``."""

    label: str
    description: str


@dataclass(frozen=True)
class CopyCommandRemediation(TaggedRecordMember, RemediationAction):
    """Offer copying an exact setup/start command to run on the remote host."""

    label: str
    description: str
    command: NonBlankString


@dataclass(frozen=True)
class PasteProfileRemediation(TaggedRecordMember, RemediationAction):
    """Offer pasting an out-of-band minted ``UiConnectionProfile`` JSON."""

    label: str
    description: str

    @classmethod
    def for_peer(cls, peer_name: str) -> PasteProfileRemediation:
        return cls(
            label="Paste a profile",
            description=f"Paste a minted profile JSON for {peer_name}.",
        )


class PeerRefusalReason(TaggedUnion, affix="Refusal"):
    """Nominal wire-preserved explanation of why a peer service cannot be opened yet."""

    @abstractmethod
    def summary(self, peer_name: str) -> str:
        """One-line status summary for host pickers."""

    @abstractmethod
    def remediation_actions(self, peer_name: str) -> tuple[RemediationAction, ...]:
        """Ordered toolkit-neutral remediation choices."""


@dataclass(frozen=True)
class TailnetServeUnconfigured(TaggedRecordMember, PeerRefusalReason):
    """Local daemon runs on ``local_port``, but no tailnet-only HTTPS endpoint fronts it."""

    local_port: TcpPort
    suggested_https_port: TcpPort = 10000
    served_labels: tuple[str, ...] = ()

    def setup_command(self) -> str:
        return (
            f"tailscale serve --bg --https={self.suggested_https_port} "
            f"http://127.0.0.1:{self.local_port}"
        )

    def summary(self, peer_name: str) -> str:
        return (
            f"{peer_name} is not serving port {self.local_port} to the tailnet yet — "
            "run tailscale serve there, or paste a profile."
        )

    def remediation_actions(self, peer_name: str) -> tuple[RemediationAction, ...]:
        cmd = self.setup_command()
        return (
            CopyCommandRemediation(
                label="Copy setup command",
                description=f"Copies `{cmd}` so you can run it on {peer_name}.",
                command=cmd,
            ),
            PasteProfileRemediation.for_peer(peer_name),
        )


@dataclass(frozen=True)
class ServiceDaemonStopped(TaggedRecordMember, PeerRefusalReason):
    """Peer host is reachable, but the target service daemon is not running."""

    service_name: NonBlankString
    start_command: str = ""

    def summary(self, peer_name: str) -> str:
        return f"{peer_name} is online, but {self.service_name} is not running."

    def remediation_actions(self, peer_name: str) -> tuple[RemediationAction, ...]:
        actions: list[RemediationAction] = []
        if self.start_command.strip():
            cmd = self.start_command.strip()
            actions.append(
                CopyCommandRemediation(
                    label="Copy start command",
                    description=(
                        f"Copies `{cmd}` so you can start {self.service_name} on {peer_name}."
                    ),
                    command=cmd,
                )
            )
        actions.append(PasteProfileRemediation.for_peer(peer_name))
        return tuple(actions)


@dataclass(frozen=True)
class GrantUnauthorized(TaggedRecordMember, PeerRefusalReason):
    """Peer refused automatic grant offer; explicit owner minting is required."""

    grant_command: str = ""
    detail: str = ""

    def summary(self, peer_name: str) -> str:
        suffix = f" ({self.detail})" if self.detail else ""
        return f"{peer_name} requires an explicitly minted UI profile{suffix}."

    def remediation_actions(self, peer_name: str) -> tuple[RemediationAction, ...]:
        actions: list[RemediationAction] = []
        if self.grant_command.strip():
            cmd = self.grant_command.strip()
            actions.append(
                CopyCommandRemediation(
                    label="Copy grant command",
                    description=f"Copies `{cmd}` to mint a profile on {peer_name}.",
                    command=cmd,
                )
            )
        actions.append(PasteProfileRemediation.for_peer(peer_name))
        return tuple(actions)


@dataclass(frozen=True)
class EndpointUnreachable(TaggedRecordMember, PeerRefusalReason):
    """SSH or HTTPS discovery transport could not reach the peer."""

    detail: str = ""

    def summary(self, peer_name: str) -> str:
        suffix = f": {self.detail}" if self.detail else "."
        return f"{peer_name} could not be reached{suffix}"

    def remediation_actions(self, peer_name: str) -> tuple[RemediationAction, ...]:
        return (PasteProfileRemediation.for_peer(peer_name),)


class ProfileOffer(ABC):
    """Server-side decision on whether an automated caller may receive a UI profile."""

    @abstractmethod
    def refusal_reasons(self) -> tuple[PeerRefusalReason, ...]:
        """Structured nominal refusal tuple (empty when profile offer is permitted)."""

    @abstractmethod
    def apply_offer(self, emit: Callable[[ServedEndpoint], int]) -> int | PeerRefusalReason:
        """Emit profile for ``endpoint`` or return the nominal ``PeerRefusalReason``."""


@dataclass(frozen=True, slots=True)
class OfferedByTailnet(ProfileOffer):
    """A tailnet-only endpoint fronts the requested port."""

    endpoint: ServedEndpoint

    def refusal_reasons(self) -> tuple[PeerRefusalReason, ...]:
        return ()

    def apply_offer(self, emit: Callable[[ServedEndpoint], int]) -> int | PeerRefusalReason:
        return emit(self.endpoint)


@dataclass(frozen=True, slots=True)
class NothingTailnetOnly(ProfileOffer):
    """No tailnet-only endpoint fronts ``port``; emits ``TailnetServeUnconfigured``."""

    port: TcpPort
    served: tuple[ServedEndpoint, ...] = ()
    all_served: tuple[ServedEndpoint, ...] = ()
    default_serve_port: ClassVar[int] = 10000

    def _free_suggest_port(self) -> int:
        taken: set[int] = set()
        for endpoint in self.all_served or self.served:
            parsed = urlparse(endpoint.target.url)
            if parsed.port:
                taken.add(parsed.port)
            else:
                scheme_cls = HttpUrlScheme.member_named(parsed.scheme)
                taken.add(scheme_cls.default_port)
        candidate = self.default_serve_port
        while candidate in taken:
            candidate += 1000
        return candidate

    def refusal_reason(self) -> TailnetServeUnconfigured:
        return TailnetServeUnconfigured(
            local_port=self.port,
            suggested_https_port=self._free_suggest_port(),
            served_labels=tuple(item.label() for item in self.served),
        )

    def refusal_reasons(self) -> tuple[PeerRefusalReason, ...]:
        return (self.refusal_reason(),)

    def apply_offer(self, emit: Callable[[ServedEndpoint], int]) -> int | PeerRefusalReason:
        del emit
        return self.refusal_reason()


class ServedEndpoints(ProbedCommand):
    """Tailscale serve topology inspector."""

    @classmethod
    def status_command(cls) -> tuple[str, ...]:
        return ("tailscale", "serve", "status", "--json")

    @classmethod
    def listed(
        cls,
        status: Mapping[str, Mapping[str, Mapping[str, Mapping[str, Mapping[str, object]]]]],
    ) -> tuple[ServedEndpoint, ...]:
        allow_funnel: Mapping[str, object] = status.get("AllowFunnel") or {}
        funnelled = {str(name) for name, allowed in allow_funnel.items() if bool(allowed)}
        web_entries = status.get("Web") or {}
        return tuple(
            (FunnelServed if str(name) in funnelled else TailnetServed)(
                target=ServedTarget.at(
                    str(name),
                    str(path),
                    str((handler or {}).get("Proxy") or ""),
                )
            )
            for name, web in sorted(web_entries.items())
            for path, handler in sorted(((web or {}).get("Handlers") or {}).items())
        )

    @classmethod
    def behind(cls, served: Sequence[ServedEndpoint], port: int) -> tuple[ServedEndpoint, ...]:
        matching = (endpoint for endpoint in served if endpoint.target.behind(port))
        return tuple(sorted(matching, key=lambda endpoint: not endpoint.profile_offer()))

    @classmethod
    def served(cls) -> tuple[ServedEndpoint, ...]:
        code, output = cls.run(cls.status_command())
        if code != 0:
            return ()
        try:
            return cls.listed(json.loads(output))
        except ValueError:
            return ()

    @classmethod
    def offer(cls, served: Sequence[ServedEndpoint], port: int) -> ProfileOffer:
        behind = cls.behind(served, port)
        return next(
            (candidate for endpoint in behind for candidate in endpoint.profile_offer()),
            NothingTailnetOnly(port=port, served=behind, all_served=tuple(served)),
        )


@dataclass(frozen=True, slots=True)
class PeerNode(DeclaredRecord):
    """One discoverable machine over Tailnet or SSH."""

    name: str
    address: str
    online: bool = True
    ssh_port: TcpPort = 22
    ssh_user: str = ""

    def can_probe(self) -> bool:
        return self.online and bool(self.address)

    def ssh_destination(self) -> str:
        return f"{self.ssh_user}@{self.address}" if self.ssh_user else self.address

    @classmethod
    def from_ssh_spec(cls, spec: str, *, name: str = "") -> PeerNode:
        """Parse ``[ssh://][user@]host[:port]`` into a ``PeerNode`` (Vast.ai, Colab, lab SSH)."""
        cleaned = spec.strip()
        raw_url = cleaned if "://" in cleaned else f"ssh://{cleaned}"
        parsed = urlsplit(raw_url)
        host = parsed.hostname or cleaned
        port = parsed.port or 22
        user = parsed.username or ""
        resolved_name = name.strip() if name.strip() else host
        return cls(
            name=resolved_name,
            address=host,
            online=True,
            ssh_port=port,
            ssh_user=user,
        )

    @staticmethod
    def _reached_ipv4(peer_entry: Mapping[str, Sequence[str]]) -> str:
        addresses = peer_entry.get("TailscaleIPs") or ()
        return next((str(addr) for addr in addresses if ":" not in str(addr)), "")

    @classmethod
    def listed_from_tailscale(
        cls,
        status: Mapping[str, Mapping[str, Mapping[str, object]]],
    ) -> tuple[PeerNode, ...]:
        peers = status.get("Peer") or {}
        return tuple(
            sorted(
                (
                    cls(
                        name=str(entry.get("HostName") or ""),
                        address=cls._reached_ipv4(entry),  # type: ignore[arg-type]
                        online=bool(entry.get("Online")),
                    )
                    for entry in peers.values()
                ),
                key=lambda item: item.name,
            )
        )


@dataclass(frozen=True, slots=True)
class TailnetSelf(DeclaredRecord):
    """Local machine identity reported by ``tailscale status --json``."""

    dns_name: str
    owner_login: str

    @classmethod
    def from_status(
        cls,
        status: Mapping[str, Mapping[str, object]],
    ) -> TailnetSelf:
        try:
            self_node = status.get("Self") or {}
            users = status.get("User") or {}
            user_id = str(self_node.get("UserID") or "")
            user_entry = users.get(user_id) or {}
            dns = str(self_node.get("DNSName") or "").rstrip(".")
            login = str(user_entry.get("LoginName") or "")  # type: ignore[attr-defined]
        except (AttributeError, TypeError) as error:
            raise MalformedRecord("Tailscale status JSON lacks Self/User mappings.") from error
        if not dns or not login:
            raise MalformedRecord("Tailscale status JSON lacks DNSName or LoginName.")
        return cls(dns_name=dns, owner_login=login)


class DiscoveredPeer(DeclaredFamily, affix="Peer"):
    """Nominal outcome of probing one peer machine for a running service."""

    peer: PeerNode

    @abstractmethod
    def label(self) -> str:
        """One-line display label in a host picker."""

    def openable(self) -> tuple[DiscoveredPeer, ...]:
        return ()

    def resolve_allowed_peer(self, admitted_peers: Sequence[PeerNode]) -> PeerNode:
        if self.peer not in admitted_peers:
            raise ValueError(f"{self.peer.name} is no longer an admitted peer; discover again.")
        return self.peer


class OpensPeerService(DiscoveredPeer, declared_name=None):
    """Peer row that can be opened or asked for a UI connection profile."""

    def openable(self) -> tuple[DiscoveredPeer, ...]:
        return (self,)


@dataclass(frozen=True)
class PeerHoldsService(OpensPeerService):
    """Peer answered discovery with an active service daemon."""

    peer: PeerNode
    unit_count: int = 0
    unit_label: str = "sessions"

    def label(self) -> str:
        return f"{self.peer.name} · {self.unit_count} {self.unit_label}"


@dataclass(frozen=True)
class NamedPeerHost(OpensPeerService):
    """Peer entered manually by hostname, IP, or SSH endpoint."""

    peer: PeerNode

    def label(self) -> str:
        return self.peer.name

    def resolve_allowed_peer(self, admitted_peers: Sequence[PeerNode]) -> PeerNode:
        typed = self.peer.name
        for candidate in admitted_peers:
            if typed in (candidate.name, candidate.address):
                return candidate
        raise ValueError(f"{typed} is not an admitted peer; check the name or address.")

    @classmethod
    def typed(cls, address: str) -> NamedPeerHost:
        return cls(peer=PeerNode.from_ssh_spec(address))


@dataclass(frozen=True)
class PeerWithoutService(DiscoveredPeer):
    """Peer host is reachable, but its service daemon did not answer discovery."""

    peer: PeerNode
    reason: PeerRefusalReason

    def label(self) -> str:
        return f"{self.peer.name} · service unavailable"


@dataclass(frozen=True)
class PeerUnreachable(DiscoveredPeer):
    """Peer is listed online, but SSH/probe transport failed."""

    peer: PeerNode
    reason: EndpointUnreachable

    def label(self) -> str:
        return f"{self.peer.name} · unreachable"


@dataclass(frozen=True)
class PeerOffline(DiscoveredPeer):
    """Peer is reported offline; no network probe was attempted."""

    peer: PeerNode

    def label(self) -> str:
        return f"{self.peer.name} · offline"


@dataclass(frozen=True)
class AskedPeerProfile(DeclaredFamily, affix="PeerProfile"):
    """Nominal outcome of asking a peer to offer a ``UiConnectionProfile``."""

    found: DiscoveredPeer

    def hold(self, store: HeldUiProfiles) -> AskedPeerProfile:
        del store
        return self

    def hold_and_revoke(
        self,
        discovery: PeerServiceDiscovery,
        store: HeldUiProfiles,
        previous_grants: tuple[str, ...],
    ) -> AskedPeerProfile:
        del discovery, store, previous_grants
        return self

    @abstractmethod
    def refusal_summary(self) -> str:
        """One-line explanation when no profile was opened, or empty string on success."""

    @abstractmethod
    def refusal_reasons(self) -> tuple[PeerRefusalReason, ...]:
        """Structured nominal refusal tuple (empty when profile offer succeeded)."""


class AvailablePeerProfile(AskedPeerProfile, declared_name=None):
    """Peer supplied a valid ``UiConnectionProfile``."""

    def refusal_summary(self) -> str:
        return ""

    def refusal_reasons(self) -> tuple[PeerRefusalReason, ...]:
        return ()


@dataclass(frozen=True)
class HoldingPeerProfile(AvailablePeerProfile):
    """Profile was persisted locally and is ready to open."""

    path: Path


@dataclass(frozen=True)
class OfferedPeerProfile(AvailablePeerProfile):
    """Profile was decoded from the peer and can be persisted into ``HeldUiProfiles``."""

    profile: UiConnectionProfile

    def hold(self, store: HeldUiProfiles) -> HoldingPeerProfile:
        held_path = store.hold_for_peer(
            self.found.peer.name,
            self.found.peer.address,
            self.profile,
        )
        return HoldingPeerProfile(found=self.found, path=held_path)

    def hold_and_revoke(
        self,
        discovery: PeerServiceDiscovery,
        store: HeldUiProfiles,
        previous_grants: tuple[str, ...],
    ) -> HoldingPeerProfile:
        held = self.hold(store)
        for old_grant in previous_grants:
            discovery.run(discovery.revoke_grant_command(self.found.peer, old_grant))
        return held


@dataclass(frozen=True)
class UnavailablePeerProfile(AskedPeerProfile, declared_name=None):
    """Base outcome when a peer profile could not be obtained."""

    reason: PeerRefusalReason

    def refusal_summary(self) -> str:
        return self.reason.summary(self.found.peer.name)

    def refusal_reasons(self) -> tuple[PeerRefusalReason, ...]:
        return (self.reason,)


@dataclass(frozen=True)
class PeerRefusedProfile(UnavailablePeerProfile):
    """Peer answered with a nominal ``PeerRefusalReason``."""


@dataclass(frozen=True)
class PeerAnsweredNothing(UnavailablePeerProfile):
    """Transport failed or peer output could not be decoded."""


@dataclass(frozen=True)
class _ServiceUnitCountProbe(DeclaredRecord):
    """Nominal status probe schema with an explicit integer ``count``."""

    count: int


@dataclass(frozen=True)
class _ServiceThreadsProbe(DeclaredRecord):
    """Nominal status probe schema carrying a ``threads`` collection."""

    threads: tuple[object, ...]


class PeerServiceDiscovery(ProbedCommand, ABC):
    """Generic concurrent peer service discovery and profile exchange."""

    timeout_seconds: ClassVar[float] = 4.0

    def __init__(
        self,
        *,
        service_namespace: str = "zmqruntime",
        remote_cli: str = "zmqruntime-service",
        connector_cli: str = "",
        unit_label: str = "sessions",
    ) -> None:
        self.service_namespace = service_namespace
        self.remote_cli = remote_cli
        self.connector_cli = connector_cli or f"{remote_cli}-connector"
        self.unit_label = unit_label

    @abstractmethod
    def peers(self) -> tuple[PeerNode, ...]:
        """Return candidate peer nodes to probe."""

    def ssh_base_argv(self, peer: PeerNode) -> tuple[str, ...]:
        return (
            "ssh",
            "-p",
            str(peer.ssh_port),
            "-o",
            "BatchMode=yes",
            "-o",
            f"ConnectTimeout={int(self.timeout_seconds)}",
            "-o",
            "StrictHostKeyChecking=accept-new",
            peer.ssh_destination(),
        )

    def probe_command(self, peer: PeerNode) -> tuple[str, ...]:
        return (*self.ssh_base_argv(peer), f"{self.remote_cli} status --json")

    def offer_profile_command(self, peer: PeerNode) -> tuple[str, ...]:
        return (*self.ssh_base_argv(peer), f"{self.connector_cli} offer-ui")

    def revoke_grant_command(self, peer: PeerNode, grant_id: str) -> tuple[str, ...]:
        return (*self.ssh_base_argv(peer), f"{self.connector_cli} revoke-ui --grant {grant_id}")

    def decode_probe_reply(self, peer: PeerNode, status: int, output: str) -> DiscoveredPeer:
        if not peer.can_probe():
            return PeerOffline(peer=peer)
        stripped = output.strip()
        if status != 0:
            last_line = stripped.splitlines()[-1] if stripped else ""
            return PeerUnreachable(peer=peer, reason=EndpointUnreachable(detail=last_line))
        try:
            parsed = FieldCodec.parse(stripped.encode("utf-8"))
        except (MalformedRecord, ValueError):
            return PeerWithoutService(
                peer=peer,
                reason=ServiceDaemonStopped(service_name=self.service_namespace),
            )
        try:
            counted = FieldCodec.decode(_ServiceUnitCountProbe, parsed)
            return PeerHoldsService(
                peer=peer,
                unit_count=counted.count,
                unit_label=self.unit_label,
            )
        except (MalformedRecord, ValueError):
            try:
                threaded = FieldCodec.decode(_ServiceThreadsProbe, parsed)
                return PeerHoldsService(
                    peer=peer,
                    unit_count=len(threaded.threads),
                    unit_label=self.unit_label,
                )
            except (MalformedRecord, ValueError):
                return PeerWithoutService(
                    peer=peer,
                    reason=ServiceDaemonStopped(service_name=self.service_namespace),
                )

    def decode_profile_reply(
        self,
        found: DiscoveredPeer,
        status: int,
        output: str,
    ) -> AskedPeerProfile:
        text = output.strip()
        if status != 0:
            detail = text.splitlines()[-1] if text else ""
            return PeerAnsweredNothing(found=found, reason=EndpointUnreachable(detail=detail))
        try:
            parsed = FieldCodec.parse(text.encode("utf-8"))
        except (MalformedRecord, ValueError):
            if text:
                return PeerRefusedProfile(
                    found=found,
                    reason=GrantUnauthorized(detail=text),
                )
            return PeerAnsweredNothing(
                found=found,
                reason=EndpointUnreachable(detail="Empty profile reply."),
            )
        try:
            profile = FieldCodec.decode(UiConnectionProfile, parsed)
            return OfferedPeerProfile(found=found, profile=profile)
        except (MalformedRecord, ValueError):
            try:
                reason = FieldCodec.decode(PeerRefusalReason, parsed)
                return PeerRefusedProfile(found=found, reason=reason)
            except (MalformedRecord, ValueError) as decode_err:
                return PeerAnsweredNothing(
                    found=found,
                    reason=EndpointUnreachable(detail=str(decode_err)),
                )

    def probe_one(self, peer: PeerNode) -> DiscoveredPeer:
        if not peer.can_probe():
            return PeerOffline(peer=peer)
        code, output = self.run(self.probe_command(peer))
        return self.decode_probe_reply(peer, code, output)

    def discover(self) -> tuple[DiscoveredPeer, ...]:
        candidates = self.peers()
        if not candidates:
            return ()
        with ThreadPoolExecutor(max_workers=min(16, len(candidates))) as pool:
            return tuple(pool.map(self.probe_one, candidates))

    def ask_and_hold(
        self,
        found: DiscoveredPeer,
        store: HeldUiProfiles,
    ) -> AskedPeerProfile:
        previous_path = store.peer_path_for(found.peer.name)
        previous_grants = store.entry(previous_path, time.time()).replacement_grants()
        code, output = self.run(self.offer_profile_command(found.peer))
        outcome = self.decode_profile_reply(found, code, output)
        return outcome.hold_and_revoke(self, store, previous_grants)


class TailnetPeerDiscovery(PeerServiceDiscovery):
    """Peer discovery backed by ``tailscale status --json``."""

    @staticmethod
    def status_command() -> tuple[str, ...]:
        return ("tailscale", "status", "--json")

    def _read_status(self) -> dict[str, dict[str, dict[str, object]]]:
        code, output = self.run(self.status_command())
        if code != 0:
            raise RuntimeError(output.strip() or "Tailscale status did not answer.")
        loaded: dict[str, dict[str, dict[str, object]]] = json.loads(output)
        return loaded

    def this_machine(self) -> TailnetSelf:
        return TailnetSelf.from_status(self._read_status())

    def peers(self) -> tuple[PeerNode, ...]:
        return PeerNode.listed_from_tailscale(self._read_status())


class SshTunnelPeerDiscovery(PeerServiceDiscovery):
    """Peer discovery over explicit static or dynamic SSH endpoints (Vast.ai, Colab, lab SSH)."""

    def __init__(
        self,
        peers: Sequence[PeerNode] = (),
        *,
        service_namespace: str = "zmqruntime",
        remote_cli: str = "zmqruntime-service",
        connector_cli: str = "",
        unit_label: str = "sessions",
    ) -> None:
        super().__init__(
            service_namespace=service_namespace,
            remote_cli=remote_cli,
            connector_cli=connector_cli,
            unit_label=unit_label,
        )
        self._peers = tuple(peers)

    @classmethod
    def from_specs(
        cls,
        specs: Sequence[str],
        *,
        service_namespace: str = "zmqruntime",
        remote_cli: str = "zmqruntime-service",
        connector_cli: str = "",
        unit_label: str = "sessions",
    ) -> SshTunnelPeerDiscovery:
        return cls(
            tuple(PeerNode.from_ssh_spec(spec) for spec in specs),
            service_namespace=service_namespace,
            remote_cli=remote_cli,
            connector_cli=connector_cli,
            unit_label=unit_label,
        )

    def peers(self) -> tuple[PeerNode, ...]:
        return self._peers

    def local_forward_command(
        self,
        peer: PeerNode,
        *,
        local_port: int,
        remote_port: int,
    ) -> tuple[str, ...]:
        """Build a non-interactive SSH local port-forward tunnel command."""
        return (
            "ssh",
            "-N",
            "-L",
            f"127.0.0.1:{local_port}:127.0.0.1:{remote_port}",
            "-p",
            str(peer.ssh_port),
            "-o",
            "BatchMode=yes",
            "-o",
            "ExitOnForwardFailure=yes",
            "-o",
            f"ConnectTimeout={int(self.timeout_seconds)}",
            peer.ssh_destination(),
        )
