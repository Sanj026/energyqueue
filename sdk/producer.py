import logging

from broker.queue_manager import Priority, QueueManager
from broker.redis_client import REDIS_URL, RedisClient

logger = logging.getLogger(__name__)


class EnergyQueue:
    """Clean public SDK for submitting jobs to EnergyQueue."""

    def __init__(self, redis_url: str = REDIS_URL, *, max_pending: int | None = None):
        self.redis_url = redis_url
        self._redis = RedisClient(redis_url)
        self._queue = None
        self.max_pending = max_pending

    async def connect(self) -> None:
        """Connect to Redis and initialise the queue manager."""
        await self._redis.connect()
        self._queue = QueueManager(self._redis, max_pending=self.max_pending)
        logger.info("EnergyQueue SDK connected")

    async def disconnect(self) -> None:
        """Cleanly close the Redis connection."""
        await self._redis.disconnect()

    async def submit(
        self,
        job_type: str,
        payload: dict,
        priority: str = "medium",
        *,
        deadline_at: float | None = None,
        estimated_seconds: float | None = None,
    ) -> str:
        """Submit a job. Optional deadline is Unix time in seconds. Returns the job ID.

        Usage:
            eq = EnergyQueue()
            await eq.connect()
            job_id = await eq.submit("ml_training", {"epochs": 5}, priority="high")
        """
        priority_map = {
            "high": Priority.HIGH,
            "medium": Priority.MEDIUM,
            "low": Priority.LOW,
        }
        p = priority_map.get(priority.lower(), Priority.MEDIUM)
        return await self._queue.enqueue(
            job_type=job_type,
            payload=payload,
            priority=p,
            deadline_at=deadline_at,
            estimated_seconds=estimated_seconds,
        )

    async def queue_depths(self) -> dict:
        """Return how many jobs are waiting in each priority lane."""
        return {
            "high": await self._queue.queue_length(Priority.HIGH),
            "medium": await self._queue.queue_length(Priority.MEDIUM),
            "low": await self._queue.queue_length(Priority.LOW),
        }

    async def __aenter__(self):
        """Allow usage as async context manager."""
        await self.connect()
        return self

    async def __aexit__(self, *args):
        await self.disconnect()
