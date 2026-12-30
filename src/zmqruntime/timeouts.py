"""Monotonic operation deadlines shared by ZMQ lifecycle owners."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from math import ceil, isfinite
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import zmq


class OperationTimeoutError(TimeoutError):
    """Raised before an operation can enter its next side-effecting phase."""


class OperationCancellation(threading.Event):
    """One explicit, thread-safe cancellation authority for an operation."""

    def cancel(self) -> None:
        self.set()

    def requested(self) -> bool:
        return self.is_set()


class SocketTimeoutOwner:
    """Nominal provider for millisecond-bounded ZeroMQ request sockets."""

    __slots__ = ()
    timeout_ms: int

    def apply_socket_options(
        self,
        socket: zmq.Socket,
        *,
        immediate: bool = False,
    ) -> None:
        """Apply non-lingering send and receive bounds to ``socket``."""
        import zmq

        socket.setsockopt(zmq.LINGER, 0)
        if immediate:
            socket.setsockopt(zmq.IMMEDIATE, 1)
        socket.setsockopt(zmq.SNDTIMEO, self.timeout_ms)
        socket.setsockopt(zmq.RCVTIMEO, self.timeout_ms)


@dataclass(frozen=True, slots=True)
class OperationDeadline(SocketTimeoutOwner):
    """One monotonic timeout budget spanning a multi-phase operation."""

    operation: str
    timeout_ms: int
    expires_at: float

    @classmethod
    def after_milliseconds(
        cls,
        timeout_ms: int,
        *,
        operation: str,
    ) -> OperationDeadline:
        """Start one positive millisecond budget for ``operation``."""

        if isinstance(timeout_ms, bool) or not isinstance(timeout_ms, int):
            raise TypeError("Operation timeout must be an integer number of milliseconds.")
        if timeout_ms <= 0:
            raise ValueError("Operation timeout must be positive.")
        return cls(
            operation=operation,
            timeout_ms=timeout_ms,
            expires_at=time.monotonic() + timeout_ms / 1000.0,
        )

    def expired(self) -> bool:
        """Return whether this operation has exhausted its total budget."""

        return time.monotonic() >= self.expires_at

    @classmethod
    def from_remaining_seconds(cls, remaining: float, *, operation: str) -> OperationDeadline:
        """Admit an offered duration against this host's monotonic clock once.

        Transit time is unknown: this is a receiver observation bound, not a
        synchronized end-to-end expiry. The sender retains its original clock.
        ``timeout_ms`` describes the offer; ``expires_at`` keeps its precision.
        """
        if isinstance(remaining, bool) or not isinstance(remaining, (int, float)):
            raise TypeError("Remaining operation budget must be a number of seconds.")
        if not isfinite(remaining) or remaining <= 0:
            raise ValueError("Remaining operation budget must be finite and positive.")
        if not isinstance(operation, str) or not operation:
            raise ValueError("Operation name must be a non-empty string.")
        return cls(operation, max(1, ceil(remaining * 1000)), time.monotonic() + remaining)

    def remaining_seconds(self) -> float:
        """Return positive remaining seconds or raise the owned timeout."""

        remaining = self.remaining_seconds_or_zero()
        if remaining <= 0:
            raise self.timeout_error()
        return remaining

    def remaining_seconds_or_zero(self) -> float:
        """Return the non-negative budget without changing control flow."""

        return max(0.0, self.expires_at - time.monotonic())

    def remaining_milliseconds(self) -> int:
        """Return positive remaining milliseconds for a downstream boundary."""

        return max(1, int(self.remaining_seconds() * 1000))

    def remaining_milliseconds_or_zero(self) -> int:
        """Return non-negative remaining milliseconds without raising."""

        remaining = self.remaining_seconds_or_zero()
        if remaining <= 0:
            return 0
        return max(1, int(remaining * 1000))

    def cap_seconds(self, timeout: float) -> float:
        """Limit an inactivity timeout by this operation's remaining budget."""

        return min(timeout, self.remaining_seconds())

    def timeout_error(self) -> OperationTimeoutError:
        """Build the canonical exception for this deadline."""

        return OperationTimeoutError(
            f"Timed out waiting for {self.operation} after {self.timeout_ms}ms."
        )
