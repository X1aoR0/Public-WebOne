"""WebOne URL Frontier primitives."""

from frontier.models import (
    DispatchedTask,
    DomainWakeResult,
    CrawlResult,
    FrontierTask,
    NormalizeResult,
    PromotionResult,
    ResultHandling,
    ResultStatus,
    URLSubmitResult,
    URLSubmitStatus,
    URLTaskStatus,
)
from frontier.url import normalize_url, url_hash
from frontier.scheduler import FrontierScheduler
from frontier.store import FrontierStore, RedisFrontierStore

try:
    from frontier.kafka import (
        DispatchStatus,
        KafkaDispatchResult,
        KafkaResultHandler,
        KafkaResultHandling,
        KafkaResultStatus,
        KafkaTaskDispatcher,
    )
except ModuleNotFoundError:  # pragma: no cover - optional dependency guard
    DispatchStatus = None  # type: ignore[assignment]
    KafkaDispatchResult = None  # type: ignore[assignment]
    KafkaResultHandler = None  # type: ignore[assignment]
    KafkaResultHandling = None  # type: ignore[assignment]
    KafkaResultStatus = None  # type: ignore[assignment]
    KafkaTaskDispatcher = None  # type: ignore[assignment]

__version__ = "0.1.0"

__all__ = [
    "FrontierScheduler",
    "FrontierStore",
    "FrontierTask",
    "DispatchedTask",
    "DomainWakeResult",
    "CrawlResult",
    "DispatchStatus",
    "NormalizeResult",
    "PromotionResult",
    "KafkaDispatchResult",
    "KafkaResultHandler",
    "KafkaResultHandling",
    "KafkaResultStatus",
    "KafkaTaskDispatcher",
    "ResultHandling",
    "ResultStatus",
    "RedisFrontierStore",
    "URLSubmitResult",
    "URLSubmitStatus",
    "URLTaskStatus",
    "__version__",
    "normalize_url",
    "url_hash",
]
