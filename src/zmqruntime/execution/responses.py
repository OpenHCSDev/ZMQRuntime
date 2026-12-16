"""Typed execution response views for ZMQ execution workflows."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Generic, Mapping, TypeAlias, TypeVar

from zmqruntime.messages import ExecutionRecord, ExecutionStatus, MessageFields, ResponseType

StatusT = TypeVar("StatusT", covariant=True)

WireValue: TypeAlias = (
    str
    | int
    | float
    | bool
    | None
    | list["WireValue"]
    | tuple["WireValue", ...]
    | dict[str, "WireValue"]
)
WireRequest: TypeAlias = dict[str, WireValue]
WireResponse: TypeAlias = Mapping[str, WireValue]


@dataclass(frozen=True, slots=True)
class ExecutionResponseDiagnostic:
    """Explicit message/error diagnostics parsed from a wire response."""

    message: str | None = None
    error: str | None = None

    @classmethod
    def from_wire(cls, response: WireResponse) -> ExecutionResponseDiagnostic:
        return cls(
            message=optional_wire_text(response, MessageFields.MESSAGE),
            error=optional_wire_text(response, MessageFields.ERROR),
        )

    @property
    def has_text(self) -> bool:
        return self.message is not None or self.error is not None

    def require_text(self, context: str) -> str:
        if self.message is not None and self.error is not None:
            return f"{self.message} ({self.error})"
        if self.message is not None:
            return self.message
        if self.error is not None:
            return self.error
        raise RuntimeError(f"{context} did not include message or error")

    def as_message_items(self) -> dict[str, str]:
        if not self.has_text:
            return {}
        return {MessageFields.MESSAGE: self.require_text("Execution response")}


@dataclass(frozen=True, slots=True)
class ExecutionResponseWireFields(Generic[StatusT]):
    """Shared parsed fields present on execution response envelopes."""

    status: StatusT
    execution_id: str | None
    diagnostic: ExecutionResponseDiagnostic

    @classmethod
    def from_wire(cls, response: WireResponse) -> ExecutionResponseWireFields[str | ResponseType]:
        return ExecutionResponseWireFields(
            status=str(response[MessageFields.STATUS]),
            execution_id=optional_wire_text(response, MessageFields.EXECUTION_ID),
            diagnostic=ExecutionResponseDiagnostic.from_wire(response),
        )


@dataclass(frozen=True, slots=True)
class ExecutionSubmissionResponse(ExecutionResponseWireFields[ResponseType]):
    """Typed view of an execution submission response."""

    @classmethod
    def from_wire(cls, response: WireResponse) -> ExecutionSubmissionResponse:
        fields = ExecutionResponseWireFields.from_wire(response)
        return cls(
            status=ResponseType(fields.status),
            execution_id=fields.execution_id,
            diagnostic=fields.diagnostic,
        )

    @property
    def accepted(self) -> bool:
        return self.status is ResponseType.ACCEPTED

    def require_execution_id(self, context: str) -> str:
        if not self.accepted:
            raise RuntimeError(
                f"{context} was not accepted; status={self.status.value!r}"
            )
        if self.execution_id is None:
            raise RuntimeError(f"{context} was accepted without execution_id")
        return self.execution_id

    def require_failure_text(self, context: str) -> str:
        if self.accepted:
            raise RuntimeError(f"{context} was accepted, not failed")
        return self.diagnostic.require_text(context)


@dataclass(frozen=True, slots=True)
class ExecutionWaitResult(ExecutionResponseWireFields[str]):
    """Typed view of an execution wait result."""

    execution: ExecutionRecord | None = None

    @classmethod
    def from_wire(cls, response: WireResponse) -> ExecutionWaitResult:
        wire_fields = ExecutionResponseWireFields.from_wire(response)
        execution = response.get(MessageFields.EXECUTION)
        return cls(
            status=str(wire_fields.status),
            execution_id=wire_fields.execution_id,
            diagnostic=wire_fields.diagnostic,
            execution=(
                ExecutionRecord.from_dict(dict(execution))
                if isinstance(execution, Mapping)
                else None
            ),
        )

    def require_completed_execution(
        self, context: str, *, expected_execution_id: str
    ) -> ExecutionRecord:
        """Return the terminal record observed by this successful wait."""
        self.require_complete(context)
        record = self.execution
        if (
            record is None
            or self.execution_id != expected_execution_id
            or record.execution_id != self.execution_id
            or not ExecutionStatus.is_complete_wire(record.status)
        ):
            raise RuntimeError(f"{context} has no matching completed execution record")
        return record

    @property
    def complete(self) -> bool:
        return ExecutionStatus.is_complete_wire(self.status)

    def require_complete(self, context: str) -> None:
        if self.complete:
            return
        diagnostic_text = self.diagnostic.require_text(context)
        raise RuntimeError(f"{context}: {diagnostic_text}")


def optional_wire_text(
    response: WireResponse,
    field: str,
) -> str | None:
    if field not in response:
        return None
    value = response[field]
    if value is None:
        return None
    return str(value)
