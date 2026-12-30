"""Execution pattern APIs.

Heavy ZeroMQ socket owners (``ExecutionClient``, ``ExecutionServer``,
``ProgressStreamSubscriber``) resolve lazily on first attribute access so pure
lifecycle/response/config consumers do not pay the ``zmq`` import cost.
"""

from __future__ import annotations

from python_introspect.public_api import lazy_exports

__all__ = (
    *lazy_exports(
        globals(),
        {
            ".batch_submit_wait": (
                "BatchSubmitWaitEngine",
                "CallbackBatchSubmitWaitPolicy",
            ),
            ".client": ("ExecutionClient",),
            ".lifecycle": (
                "ExecutionCancellationResult",
                "ExecutionLifecycleTransition",
                "InMemoryExecutionLifecycleEngine",
            ),
            ".logs": (
                "ExecutionWorkerLogIdentity",
                "ExecutionWorkerLogObservation",
            ),
            ".progress_stream": (
                "ExecutionProgressObservation",
                "ProgressStreamSubscriber",
            ),
            ".responses": (
                "ExecutionResponseDiagnostic",
                "ExecutionSubmissionResponse",
                "ExecutionWaitResult",
            ),
            ".server": ("ExecutionServer",),
            ".status_poller": (
                "CallbackExecutionStatusPollPolicy",
                "ExecutionStatusPoller",
            ),
            ".wait_policy": (
                "ExecutionWaiter",
                "WaitPolicy",
            ),
        },
    ),
)
