"""Generic progress registry + projection primitives."""

from zmqruntime.progress.projection import (
    GenericAxisProjection,
    GenericExecutionProjection,
    GenericSubjectProjection,
    ProgressProjectionAdapterABC,
    build_execution_projection,
)
from zmqruntime.progress.registry import (
    EventRegistryMutation,
    EventRegistryMutationKind,
    LatestEventRegistry,
)

__all__ = [
    "EventRegistryMutation",
    "EventRegistryMutationKind",
    "LatestEventRegistry",
    "GenericAxisProjection",
    "GenericSubjectProjection",
    "GenericExecutionProjection",
    "ProgressProjectionAdapterABC",
    "build_execution_projection",
]
