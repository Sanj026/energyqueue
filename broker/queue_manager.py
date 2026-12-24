import json
import logging
import math
import os
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any
from uuid import uuid4

from broker.redis_client import RedisClient

logger = logging.getLogger(__name__)


class Priority(Enum):
    """Priority lane for queued jobs."""

    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"


class QueueKeys:
    """Redis list keys for each priority lane."""

    HIGH = "queue:high"
    MEDIUM = "queue:medium"
    LOW = "queue:low"


@dataclass(frozen=True)
class EnqueuedJob:
    """Normalized representation of a job enqueued into Redis."""

    id: str
    type: str
    payload: dict[str, Any]
    priority: str


class QueueFullError(RuntimeError):
    """Admission refused before enqueue. Producers can retry with backoff."""


# Account for all waiting lanes plus leased and delayed jobs. One script
# prevents concurrent producers from both reserving the last available slot.
_ADMIT = """
local count = redis.call('ZCARD', 'eq:due')
for _, lane in ipairs(KEYS) do count = count + redis.call('LLEN', lane) end
if count >= tonumber(ARGV[1]) then return 0 end
redis.call('LPUSH', ARGV[2], ARGV[3])
return 1
"""


class QueueManager:
    """Redis-backed priority queue with three lanes (HIGH/MEDIUM/LOW)."""

    def __init__(
        self, redis_client: RedisClient, *, max_pending: int | None = None
    ) -> None:
        """Initialize the manager with a shared Redis client wrapper."""
        self.redis = redis_client
        self.max_pending = (
            int(os.getenv("EQ_MAX_PENDING", "0"))
            if max_pending is None
            else max_pending
        )
        if type(self.max_pending) is not int or self.max_pending < 0:
            raise ValueError("max_pending must be a non-negative integer")

    async def enqueue(
        self,
        *,
        job_type: str,
        payload: dict[str, Any],
        priority: Priority = Priority.MEDIUM,
        deadline_at: float | None = None,
        estimated_seconds: float | None = None,
    ) -> str:
        """Enqueue a job and return its generated UUID."""
        job_id = str(uuid4())
        job: EnqueuedJob = EnqueuedJob(
            id=job_id,
            type=job_type,
            payload=payload,
            priority=priority.name,
        )

        key = self._key_for_priority(priority)
        client = await self.redis.get_client()
        data = vars(job).copy()
        if deadline_at is not None or estimated_seconds is not None:
            for value in (deadline_at, estimated_seconds):
                if (
                    type(value) not in (float, int)
                    or not math.isfinite(value)
                    or value <= 0
                ):
                    raise ValueError(
                        "Provide both deadline_at and estimated_seconds as positive finite numbers"
                    )
            data.update(
                submitted_at=time.time(),
                deadline_at=deadline_at,
                estimated_seconds=estimated_seconds,
            )
        raw = json.dumps(data)
        if self.max_pending:
            accepted = await client.eval(
                _ADMIT,
                3,
                QueueKeys.HIGH,
                QueueKeys.MEDIUM,
                QueueKeys.LOW,
                self.max_pending,
                key,
                raw,
            )
            if not accepted:
                raise QueueFullError(f"Pending job limit reached ({self.max_pending})")
        else:
            await client.lpush(key, raw)
        logger.info("Enqueued job %s (%s) into %s", job_id, job_type, key)
        return job_id

    async def dequeue(self, priority: Priority) -> dict[str, Any] | None:
        """Dequeue one job from a specific lane. Returns None if empty."""
        client = await self.redis.get_client()
        key = self._key_for_priority(priority)
        raw = await client.rpop(key)
        if not raw:
            return None
        return json.loads(raw)

    async def dequeue_any(self) -> dict[str, Any] | None:
        """Dequeue from the highest available priority lane."""
        job = await self.dequeue(Priority.HIGH)
        if job is not None:
            return job
        job = await self.dequeue(Priority.MEDIUM)
        if job is not None:
            return job
        return await self.dequeue(Priority.LOW)

    async def queue_length(self, priority: Priority) -> int:
        """Return the number of jobs waiting in the given lane."""
        client = await self.redis.get_client()
        key = self._key_for_priority(priority)
        length = await client.llen(key)
        return int(length)

    @staticmethod
    def _key_for_priority(priority: Priority) -> str:
        """Map priority to Redis list key."""
        if priority == Priority.HIGH:
            return QueueKeys.HIGH
        if priority == Priority.MEDIUM:
            return QueueKeys.MEDIUM
        return QueueKeys.LOW
