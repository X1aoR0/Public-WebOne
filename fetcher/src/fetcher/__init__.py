"""WebOne 核心 Fetcher 包。"""

from fetcher.backends import register_builtin_backends

try:
    from fetcher.kafka_worker import FetchTask, KafkaFetcherWorker, WorkerProcessResult, WorkerProcessStatus
except ModuleNotFoundError:  # pragma: no cover - optional dependency guard
    FetchTask = None  # type: ignore[assignment]
    KafkaFetcherWorker = None  # type: ignore[assignment]
    WorkerProcessResult = None  # type: ignore[assignment]
    WorkerProcessStatus = None  # type: ignore[assignment]

__version__ = "0.1.0"

__all__ = [
    "FetchTask",
    "KafkaFetcherWorker",
    "WorkerProcessResult",
    "WorkerProcessStatus",
    "__version__",
    "register_builtin_backends",
]
