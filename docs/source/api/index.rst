API Reference
=============

.. toctree::
   :maxdepth: 1
   :caption: Protocol APIs

   endpoint_handshake
   viewer_protocol
   remote_access

zmqruntime exposes a small, focused surface area for ZMQ-based execution
and streaming. Key classes live in the public package namespace.

Core Types
----------

**Configuration**

.. code-block:: python

    from zmqruntime import ZMQConfig, TransportMode

**Execution**

.. code-block:: python

    from zmqruntime.execution import (
        ExecutionClient,
        ExecutionServer,
        ExecutionLifecycleEngineABC,
        InMemoryExecutionLifecycleEngine,
        BatchSubmitWaitEngine,
        CallbackBatchSubmitWaitPolicy,
        ExecutionStatusPoller,
        CallbackExecutionStatusPollPolicy,
        ProgressStreamSubscriber,
        ExecutionWaiter,
        WaitPolicy,
    )

**Streaming**

.. code-block:: python

    from zmqruntime.streaming import StreamingVisualizerServer, VisualizerProcessManager

**Viewer State Management**

.. code-block:: python

    from zmqruntime import (
        ViewerState,
        ViewerStateManager,
        ViewerInstance,
        get_or_create_viewer,
    )

**Low-level sockets**

.. code-block:: python

    from zmqruntime import ZMQClient, ZMQServer

**Generic progress primitives**

.. code-block:: python

    from zmqruntime.progress import (
        LatestEventRegistry,
        ProgressProjectionAdapterABC,
        build_execution_projection,
    )

**Typed execution status/messages**

.. code-block:: python

    from zmqruntime.messages import (
        ExecutionRecord,
        ExecutionStatusSnapshot,
        RunningExecutionInfo,
        QueuedExecutionInfo,
    )

Refer to the architecture docs for usage patterns and lifecycle details.
