import asyncio
import logging
import os
from contextlib import suppress

from redis.exceptions import RedisError

from broker.delivery import Claim, Delivery
from broker.queue_manager import Priority, QueueManager
from jobs.inference_job import InferenceJob
from scheduler.carbon_client import CarbonClient
from scheduler.energy_budget import EnergyBudget
from scheduler.energy_model import EnergyModel
from scheduler.scheduler import RECHECK_SECONDS, Scheduler, SchedulingDecision
from worker.observability import client_or_none, duration, event, heartbeat, job_span

logger = logging.getLogger(__name__)
INFERENCE_ONLY = os.getenv("EQ_INFERENCE_ONLY") == "1"
JOB_REGISTRY = {"inference": InferenceJob}
if not INFERENCE_ONLY:
    from jobs.image_resize_job import ImageResizeJob
    from jobs.ml_training_job import MLTrainingJob

    JOB_REGISTRY.update(ml_training=MLTrainingJob, image_resize=ImageResizeJob)


class Worker:
    """Run one leased job at a time. A stopped worker finishes its current job."""

    def __init__(self, worker_id: str, queue: QueueManager, *, lease_ms: int = 30000):
        self.worker_id = worker_id
        self.queue = queue
        self.delivery = Delivery(
            queue, lease_ms=lease_ms, only_type="inference" if INFERENCE_ONLY else None
        )
        self.running = False

    async def start(self) -> None:
        self.running = True
        while self.running:
            try:
                client = await client_or_none(self.queue.redis)
                await heartbeat(client, self.worker_id)
                claim = await self.delivery.claim()
                if claim is None:
                    await asyncio.sleep(1)
                    continue
                await event(client, "claimed", worker_id=self.worker_id)
                await self._execute_job(claim)
            except RedisError:
                # A response may have been lost after commit. Let Redis decide
                # whether this claim needs recovery when its lease expires.
                logger.exception("Redis error in worker %s", self.worker_id)
                try:
                    await event(client, "redis_errors", worker_id=self.worker_id)
                except (NameError, RedisError):
                    pass
                await asyncio.sleep(1)

    async def stop(self) -> None:
        self.running = False

    async def _renew(self, claim: Claim) -> None:
        while True:
            await asyncio.sleep(self.delivery.lease_ms / 3000)
            if not await self.delivery.renew(claim):
                logger.warning("Lease expired for %s", claim.job["id"])
                return

    async def _execute_job(self, claim: Claim) -> None:
        renewal = asyncio.create_task(self._renew(claim))
        try:
            with job_span(self.worker_id, claim.job):
                accepted = await self._process(claim)
            if not accepted:
                logger.warning("Rejected stale transition for %s", claim.job["id"])
                client = await client_or_none(self.queue.redis)
                await event(client, "stale_transitions", worker_id=self.worker_id)
        except RedisError:
            raise
        except Exception as exc:
            logger.exception("Job %s raised an exception", claim.job["id"])
            client = await client_or_none(self.queue.redis)
            await event(client, "exceptions", worker_id=self.worker_id)
            await self.delivery.fail(claim, type(exc).__name__)
        finally:
            renewal.cancel()
            with suppress(asyncio.CancelledError):
                await renewal

    async def _process(self, claim: Claim) -> bool:
        data = claim.job
        job_type = data.get("type")
        job_class = JOB_REGISTRY.get(job_type)
        if job_class is None:
            logger.error("Unknown job type: %s", job_type)
            return await self.delivery.fail(claim, "Unknown job type", retry=False)

        redis = self.queue.redis
        scheduler = Scheduler(
            queue=self.queue,
            carbon_client=CarbonClient(redis_client=redis),
            energy_budget=EnergyBudget(redis_client=redis),
            energy_model=EnergyModel(redis_client=redis),
        )
        decision = await scheduler.decide(data, pending=claim.pending)
        priority = data.get("priority", Priority.MEDIUM.name)
        if decision != SchedulingDecision.RUN and not (
            decision == SchedulingDecision.THROTTLE
            and priority in {Priority.HIGH.name, Priority.MEDIUM.name}
        ):
            await event(
                await client_or_none(self.queue.redis),
                "deferred",
                worker_id=self.worker_id,
            )
            delay = (
                RECHECK_SECONDS
                if decision == SchedulingDecision.DEFER
                and (priority == "LOW" or "deadline_at" in data)
                else 1
            )
            return await self.delivery.delay(claim, delay)

        if not await self.delivery.renew(claim):
            return False
        job = job_class(job_id=data["id"], payload=data["payload"])
        result = await job.execute()
        if not result.success:
            logger.error("Job %s failed: %s", job.job_id, result.error)
            await event(await client_or_none(redis), "failed", worker_id=self.worker_id)
            return await self.delivery.fail(claim, result.error or "Job failed")

        accepted = await self.delivery.complete(claim, result)
        if accepted:
            client = await client_or_none(redis)
            await duration(client, result.duration_seconds)
            await event(client, "completed", worker_id=self.worker_id)
            logger.info(
                "Job %s completed in %.2fs", job.job_id, result.duration_seconds
            )
        return accepted
