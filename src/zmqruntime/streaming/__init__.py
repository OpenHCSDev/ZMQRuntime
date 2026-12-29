"""Streaming pattern APIs."""

from __future__ import annotations

from python_introspect.public_api import lazy_exports

__all__ = (
    *lazy_exports(
        globals(),
        {
            ".process_manager": ("VisualizerProcessManager",),
            ".server": ("StreamingVisualizerServer",),
            "..transfer": (
                "LocalSharedMemoryTransferPayload",
                "RemoteStreamTransferPayload",
                "TransferPayload",
                "TransferredImageItem",
            ),
        },
    ),
)
