"""Location-transparent HTTPS UI connection profiles, bearer credentials, and routes.

Hoisted from ``agent-comms`` at TOSEM Rung 5 with pure-stdlib ``HttpsUrl`` parsing
so thin UI clients, CLI tools, and mobile harnesses manage credentials and keepalive
HTTPS connections without importing server stores, NumPy, or Pydantic.
"""

from __future__ import annotations

import http.client
import os
import re
import socket
import ssl
import stat
import sys
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, ClassVar
from urllib.parse import SplitResult, urlsplit, urlunsplit

from metaclass_registry.declared_family import DeclaredFamily
from python_introspect.nominal import (
    BoundedText,
    DeclaredRecord,
    FieldCodec,
    MalformedRecord,
    NominalSpelling,
    NominalText,
    NullMember,
    PathText,
    SingleFieldValue,
    TaggedRecordMember,
    TaggedUnion,
    TextRepresentation,
)
from typing_extensions import Self

from zmqruntime.config import NonBlankString

DEFAULT_RPC_PATH = "/mcp"
DEFAULT_SHORT_RPC_PATH = "/mcp/short"
DEFAULT_OBSERVE_PATH = "/observe"
UI_GRANT_SECONDS = 7 * 24 * 3600


class ServiceNamespace(BoundedText):
    """Nonempty service or workspace namespace bounded to safe identifier length."""

    max_length: ClassVar[int] = 256


class UiGrantId(BoundedText):
    """Opaque revocable UI grant identifier."""

    max_length: ClassVar[int] = 128


class BearerSecret(NominalText):
    """Opaque HTTP bearer credential, never passed on a command line."""


class BearerSecretText(NominalSpelling[BearerSecret]):
    """RFC 6750 bearer-token character set validation."""

    spelling = re.compile(r"[A-Za-z0-9._~+/-]+=*")


class SocketKeepalivePlatform(DeclaredFamily, affix="SocketKeepalivePlatform"):
    """OS-declared client TCP socket keepalive and low-latency configuration."""

    @classmethod
    def current(cls) -> type[SocketKeepalivePlatform]:
        return cls.selection_for_platform(sys.platform)

    @classmethod
    def selection_for_platform(cls, platform_name: str) -> type[SocketKeepalivePlatform]:
        if platform_name.startswith("linux") or platform_name == "android":
            return LinuxSocketKeepalivePlatform
        return DefaultSocketKeepalivePlatform

    @classmethod
    def configure_client_socket(cls, raw_socket: socket.socket) -> None:
        raw_socket.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        raw_socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


class DefaultSocketKeepalivePlatform(SocketKeepalivePlatform):
    """Portable TCP keepalive + TCP_NODELAY configuration."""


class LinuxSocketKeepalivePlatform(SocketKeepalivePlatform):
    """Linux/Android aggressive half-open switch detection on client sockets."""

    keepalive_idle_seconds: ClassVar[int] = 10
    keepalive_interval_seconds: ClassVar[int] = 3
    keepalive_count: ClassVar[int] = 2
    tcp_user_timeout_ms: ClassVar[int] = 5000

    @classmethod
    def configure_client_socket(cls, raw_socket: socket.socket) -> None:
        super().configure_client_socket(raw_socket)
        if hasattr(socket, "TCP_KEEPIDLE"):
            raw_socket.setsockopt(
                socket.IPPROTO_TCP,
                socket.TCP_KEEPIDLE,
                cls.keepalive_idle_seconds,
            )
        if hasattr(socket, "TCP_KEEPINTVL"):
            raw_socket.setsockopt(
                socket.IPPROTO_TCP,
                socket.TCP_KEEPINTVL,
                cls.keepalive_interval_seconds,
            )
        if hasattr(socket, "TCP_KEEPCNT"):
            raw_socket.setsockopt(
                socket.IPPROTO_TCP,
                socket.TCP_KEEPCNT,
                cls.keepalive_count,
            )
        if hasattr(socket, "TCP_USER_TIMEOUT"):
            raw_socket.setsockopt(
                socket.IPPROTO_TCP,
                socket.TCP_USER_TIMEOUT,
                cls.tcp_user_timeout_ms,
            )


@dataclass(frozen=True, slots=True)
class HttpsUrl:
    """Validated HTTPS URL without userinfo, query parameters, or fragments."""

    host: str
    port: int | None
    path: str

    @staticmethod
    def _has_forbidden_components(parsed: SplitResult) -> bool:
        if parsed.username or parsed.password:
            return True
        return bool(parsed.query or parsed.fragment)

    @classmethod
    def parse(cls, raw: str) -> HttpsUrl:
        refusal = "Remote service endpoint requires HTTPS and no userinfo, query, or fragment."
        parsed: SplitResult = urlsplit(raw)
        try:
            parsed_port = parsed.port
        except ValueError as error:
            raise MalformedRecord(refusal) from error
        host = parsed.hostname
        if parsed.scheme != "https" or not host:
            raise MalformedRecord(refusal)
        if cls._has_forbidden_components(parsed):
            raise MalformedRecord(refusal)
        normalized_path = parsed.path if parsed.path else "/"
        if not normalized_path.startswith("/"):
            raise MalformedRecord(refusal)
        return cls(host=host, port=parsed_port, path=normalized_path)

    @property
    def raw_path_qs(self) -> str:
        return self.path if self.path else "/"

    def netloc(self) -> str:
        formatted_host = f"[{self.host}]" if ":" in self.host else self.host
        if self.port and self.port != 443:
            return f"{formatted_host}:{self.port}"
        return formatted_host

    def with_path(self, new_path: str) -> HttpsUrl:
        normalized = new_path if new_path.startswith("/") else f"/{new_path}"
        return HttpsUrl(host=self.host, port=self.port, path=normalized)

    def matches_path(self, expected_path: str) -> bool:
        return self.path == expected_path

    def __str__(self) -> str:
        rendered_path = "" if self.path == "/" else self.path
        return urlunsplit(("https", self.netloc(), rendered_path, "", ""))


class HttpsUrlText(TextRepresentation[HttpsUrl]):
    """Nominal wire text encoding for ``HttpsUrl``."""

    @classmethod
    def from_text(cls, value: str) -> HttpsUrl:
        return HttpsUrl.parse(value)

    @classmethod
    def encode(cls, value: object) -> str:
        if not isinstance(value, HttpsUrl):
            raise MalformedRecord("Expected an HttpsUrl instance.")
        return str(value)


class ClientHttpsConnection(http.client.HTTPSConnection):
    """HTTPS client connection configuring aggressive TCP keepalive and ``TCP_NODELAY``."""

    def __init__(
        self,
        host: str,
        port: int | None = None,
        *,
        context: ssl.SSLContext,
        timeout: float,
        source_address: tuple[str, int] | None = None,
    ) -> None:
        super().__init__(
            host,
            port,
            context=context,
            timeout=timeout,
            source_address=source_address,
        )
        self._tls_context = context
        self._source_addr = source_address

    def connect_address(self) -> tuple[str, int]:
        return (self.host, self.port)

    def connect(self) -> None:
        raw = socket.create_connection(
            self.connect_address(),
            self.timeout,
            self._source_addr,
        )
        SocketKeepalivePlatform.current().configure_client_socket(raw)
        self.sock = self._tls_context.wrap_socket(raw, server_hostname=self.host)


class DialedConnection(ClientHttpsConnection):
    """Dials a direct peer IP address while verifying TLS against the endpoint hostname."""

    def __init__(
        self,
        host: str,
        address: str,
        port: int | None,
        *,
        context: ssl.SSLContext,
        timeout: float,
    ) -> None:
        super().__init__(host, port, context=context, timeout=timeout)
        self.address = address

    def connect_address(self) -> tuple[str, int]:
        return (self.address, self.port)


@dataclass(frozen=True)
class HttpsEndpoint(SingleFieldValue):
    """Authenticated HTTPS service endpoint; credentials never enter the URL."""

    url: Annotated[HttpsUrl, HttpsUrlText]

    @classmethod
    def from_url_text(cls, raw_url: str) -> HttpsEndpoint:
        return cls(url=HttpsUrl.parse(raw_url))

    @property
    def host(self) -> str:
        return self.url.host

    def matches_service_path(self, expected_path: str) -> bool:
        return self.url.matches_path(expected_path)

    def connection(
        self,
        context: ssl.SSLContext,
        timeout: float,
    ) -> http.client.HTTPSConnection:
        return ClientHttpsConnection(
            self.url.host,
            self.url.port,
            context=context,
            timeout=timeout,
        )


class EndpointRoute(TaggedUnion, affix="Route"):
    """Client-owned route reaching a declared ``HttpsEndpoint`` for both RPC and WebSockets."""

    @abstractmethod
    def connection(
        self,
        endpoint: HttpsEndpoint,
        context: ssl.SSLContext,
        timeout: float,
    ) -> http.client.HTTPSConnection:
        """Open an HTTPS connection to ``endpoint`` along this route."""

    def reaches(self, address: str) -> bool:
        del address
        return False

    def create_aiohttp_session(
        self,
        *,
        ssl_context: ssl.SSLContext,
        connect_timeout_seconds: float = 10.0,
        read_timeout_seconds: float | None = 10.0,
    ) -> object:
        """Build an ``aiohttp.ClientSession`` honoring this route's DNS/address pinning."""
        import aiohttp

        timeout = aiohttp.ClientTimeout(
            total=None,
            connect=connect_timeout_seconds,
            sock_connect=connect_timeout_seconds,
            sock_read=read_timeout_seconds,
        )
        connector = aiohttp.TCPConnector(ssl=ssl_context)
        return aiohttp.ClientSession(connector=connector, timeout=timeout)


@dataclass(frozen=True)
class ResolvedRoute(NullMember, EndpointRoute):
    """Resolve the endpoint's DNS hostname directly."""

    def connection(
        self,
        endpoint: HttpsEndpoint,
        context: ssl.SSLContext,
        timeout: float,
    ) -> http.client.HTTPSConnection:
        return endpoint.connection(context, timeout)


@dataclass(frozen=True)
class ReachedRoute(TaggedRecordMember, EndpointRoute):
    """Dial ``address`` directly while verifying TLS against ``endpoint``'s hostname."""

    address: NonBlankString

    def connection(
        self,
        endpoint: HttpsEndpoint,
        context: ssl.SSLContext,
        timeout: float,
    ) -> http.client.HTTPSConnection:
        return DialedConnection(
            endpoint.url.host,
            self.address,
            endpoint.url.port,
            context=context,
            timeout=timeout,
        )

    def reaches(self, address: str) -> bool:
        return self.address == address

    def create_aiohttp_session(
        self,
        *,
        ssl_context: ssl.SSLContext,
        connect_timeout_seconds: float = 10.0,
        read_timeout_seconds: float | None = 10.0,
    ) -> object:
        import aiohttp
        from aiohttp.abc import AbstractResolver, ResolveResult

        pinned_address = self.address

        class _PinnedAddressResolver(AbstractResolver):
            async def resolve(
                self,
                host: str,
                port: int = 0,
                family: socket.AddressFamily = socket.AF_INET,
            ) -> list[ResolveResult]:
                return [
                    ResolveResult(
                        hostname=host,
                        host=pinned_address,
                        port=port,
                        family=family,
                        proto=0,
                        flags=0,
                    )
                ]

            async def close(self) -> None:
                return None

        timeout = aiohttp.ClientTimeout(
            total=None,
            connect=connect_timeout_seconds,
            sock_connect=connect_timeout_seconds,
            sock_read=read_timeout_seconds,
        )
        connector = aiohttp.TCPConnector(resolver=_PinnedAddressResolver(), ssl=ssl_context)
        return aiohttp.ClientSession(connector=connector, timeout=timeout)


class IssueTime(TaggedUnion, affix="Issue"):
    """Issuance timestamp policy governing halfway credential renewal."""

    @abstractmethod
    def halfway(self, expires_at: float, offered_seconds: int) -> float:
        """Timestamp at or after which a grant expiring at ``expires_at`` is due for renewal."""


@dataclass(frozen=True)
class UnrecordedIssue(NullMember, IssueTime):
    """Legacy grant without recorded issuance timestamp; assumes ``offered_seconds`` lifetime."""

    def halfway(self, expires_at: float, offered_seconds: int) -> float:
        return expires_at - (offered_seconds / 2.0)


@dataclass(frozen=True)
class RecordedIssue(TaggedRecordMember, IssueTime):
    """Grant recording its exact issuance timestamp."""

    issued_at: float

    def halfway(self, expires_at: float, offered_seconds: int) -> float:
        del offered_seconds
        return self.issued_at + ((expires_at - self.issued_at) / 2.0)


@dataclass(frozen=True)
class UiGrant(DeclaredRecord):
    """Revocable UI grant scoped to one service namespace with halfway renewal policy."""

    grant_id: Annotated[str, UiGrantId]
    namespace: Annotated[str, ServiceNamespace]
    expires_at: float
    issued: IssueTime = field(default_factory=UnrecordedIssue, kw_only=True)
    offered_seconds: ClassVar[int] = UI_GRANT_SECONDS

    def is_expired_at(self, now: float) -> bool:
        return self.expires_at <= now

    def renewal_due(self, now: float) -> bool:
        return now >= self.issued.halfway(self.expires_at, self.offered_seconds)


@dataclass(frozen=True)
class UiCredential(UiGrant):
    """Client-held bearer token paired with immutable grant metadata."""

    token: Annotated[BearerSecret, BearerSecretText] = field(repr=False)


@dataclass(frozen=True)
class UiGrantSummary(UiGrant):
    """Redacted console/log summary omitting the secret bearer token."""

    profile: Annotated[Path, PathText]


def _ensure_private_directory(directory: Path) -> None:
    missing = [ancestor for ancestor in (directory, *directory.parents) if not ancestor.exists()]
    for ancestor in reversed(missing):
        ancestor.mkdir(mode=0o700, exist_ok=True)
        if os.name == "posix":
            os.chmod(ancestor, 0o700)
    if os.name == "posix":
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("UI profile parent path is not a directory.")
        if info.st_uid != os.geteuid() or (stat.S_IMODE(info.st_mode) & 0o077) != 0:
            raise ValueError("The UI profile requires an owner-only private directory (0o700).")


def _read_private_file_bytes(path: Path) -> bytes:
    expanded = path.expanduser()
    if os.name == "posix":
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(expanded, flags)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ValueError("The UI profile is not a single-link regular file.")
            if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
                raise ValueError("The UI profile is not an owner-only 0o600 credential file.")
            with os.fdopen(fd, "rb") as stream:
                fd = -1
                return stream.read()
        finally:
            if fd >= 0:
                os.close(fd)
    if not expanded.is_file():
        raise ValueError("The UI profile is not a regular file.")
    return expanded.read_bytes()


def _write_private_new_file(path: Path, content: str) -> Path:
    expanded = path.expanduser()
    target = expanded.parent.resolve() / expanded.name
    _ensure_private_directory(target.parent)
    if target.exists():
        raise FileExistsError(f"Refusing to overwrite existing credential profile: {target}")
    staging = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(staging, flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            fd = -1
            stream.write(content.encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())
        if os.name == "posix":
            os.link(staging, target)
            staging.unlink(missing_ok=True)
        else:
            staging.rename(target)
    except BaseException:
        if fd >= 0:
            os.close(fd)
        staging.unlink(missing_ok=True)
        raise
    return target


@dataclass(frozen=True)
class UiConnectionProfile(DeclaredRecord):
    """Client-side connection profile pairing an HTTPS endpoint, bearer credential, and route."""

    endpoint: HttpsEndpoint
    credential: UiCredential
    route: EndpointRoute = ResolvedRoute()

    def as_connection_profile(self) -> UiConnectionProfile:
        """Project base ``UiConnectionProfile`` fields for cross-process wire transfer."""
        return UiConnectionProfile(
            endpoint=self.endpoint,
            credential=self.credential,
            route=self.route,
        )

    def is_expired_at(self, now: float) -> bool:
        return self.credential.is_expired_at(now)

    def matches_service_path(self, expected_path: str = DEFAULT_RPC_PATH) -> bool:
        return self.endpoint.matches_service_path(expected_path)

    def connection(
        self,
        context: ssl.SSLContext,
        timeout: float,
    ) -> http.client.HTTPSConnection:
        return self.route.connection(self.endpoint, context, timeout)

    def write_new(self, path: Path) -> Path:
        """Atomically persist as a new ``0o600`` credential file in a ``0o700`` directory."""
        encoded = FieldCodec.compact(FieldCodec.encode(self, UiConnectionProfile), allow_nan=False)
        return _write_private_new_file(path, encoded)

    @classmethod
    def read(cls, path: Path) -> Self:
        """Decode from a verified ``0o600`` regular file without following leaf symlinks."""
        raw = _read_private_file_bytes(path)
        return FieldCodec.decode(cls, FieldCodec.parse(raw.decode("utf-8")))


@dataclass(frozen=True)
class HeldProfile(ABC):
    """One client-held profile entry surfaced in a UI host switcher."""

    path: Path

    def replacement_grants(self) -> tuple[str, ...]:
        return ()

    def openable_profiles(self) -> tuple[UiConnectionProfile, ...]:
        return ()

    @abstractmethod
    def label(self) -> str:
        """Human-readable single-line menu label."""


@dataclass(frozen=True)
class ReplaceableProfile(HeldProfile):
    """Decoded held profile whose grant ID is revoked when superseded."""

    profile: UiConnectionProfile

    def replacement_grants(self) -> tuple[str, ...]:
        return (self.profile.credential.grant_id,)


@dataclass(frozen=True)
class OpenableProfile(ReplaceableProfile):
    """Valid, unexpired profile targeting the expected service RPC path."""

    def openable_profiles(self) -> tuple[UiConnectionProfile, ...]:
        return (self.profile,)

    def label(self) -> str:
        return f"{self.profile.endpoint.host} · {self.profile.credential.namespace}"


@dataclass(frozen=True)
class ExpiredProfile(ReplaceableProfile):
    """Decoded profile whose grant timestamp has expired."""

    def label(self) -> str:
        return f"{self.profile.endpoint.host} · grant expired"


@dataclass(frozen=True)
class MisdirectedProfile(HeldProfile):
    """Decoded unexpired profile pointing at the wrong URL path."""

    profile: UiConnectionProfile
    expected_path: str = DEFAULT_RPC_PATH

    def label(self) -> str:
        actual = self.profile.endpoint.url.path or "/"
        return f"{self.profile.endpoint.host} · points at {actual}, not {self.expected_path}"


@dataclass(frozen=True)
class UnreadableProfile(HeldProfile):
    """File in the profile directory that failed privacy or nominal schema checks."""

    refusal: str

    def label(self) -> str:
        return f"{self.path.name} · {self.refusal}"


@dataclass(frozen=True)
class HeldUiProfiles:
    """Client-side profile store parameterized by ``service_namespace``."""

    service_namespace: str = "zmqruntime"
    expected_path: str = DEFAULT_RPC_PATH
    state_root: Path | None = None

    def state_directory(self) -> Path:
        if self.state_root:
            return self.state_root
        return Path.home() / ".local" / "state" / self.service_namespace / "connector"

    def directory(self) -> Path:
        return self.state_directory() / "profiles"

    def profile_path_for(self, profile: UiConnectionProfile) -> Path:
        return self.directory() / f"{profile.endpoint.host}-{profile.credential.grant_id}.json"

    def peer_path_for(self, peer_name: str) -> Path:
        return self.directory() / f"{peer_name}.json"

    def hold_profile(self, profile: UiConnectionProfile) -> Path:
        return profile.write_new(self.profile_path_for(profile))

    def hold_for_peer(self, peer_name: str, address: str, profile: UiConnectionProfile) -> Path:
        path = self.peer_path_for(peer_name)
        path.unlink(missing_ok=True)
        routed = UiConnectionProfile(
            endpoint=profile.endpoint,
            credential=profile.credential,
            route=ReachedRoute(address=address),
        )
        return routed.write_new(path)

    def release_grant(self, grant_id: str, now: float) -> None:
        for entry in self.held(now):
            if grant_id in entry.replacement_grants():
                entry.path.unlink(missing_ok=True)

    def held(self, now: float) -> tuple[HeldProfile, ...]:
        folder = self.directory()
        if not folder.is_dir():
            return ()
        return tuple(self.entry(path, now) for path in sorted(folder.iterdir()))

    def openable(self, now: float) -> tuple[UiConnectionProfile, ...]:
        return tuple(profile for entry in self.held(now) for profile in entry.openable_profiles())

    def entry(self, path: Path, now: float) -> HeldProfile:
        try:
            profile = UiConnectionProfile.read(path)
        except (OSError, ValueError) as refusal:
            return UnreadableProfile(path=path, refusal=str(refusal))
        if profile.is_expired_at(now):
            return ExpiredProfile(path=path, profile=profile)
        if not profile.matches_service_path(self.expected_path):
            return MisdirectedProfile(
                path=path,
                profile=profile,
                expected_path=self.expected_path,
            )
        return OpenableProfile(path=path, profile=profile)
