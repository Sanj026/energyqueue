import logging
import os
import time

from broker.queue_manager import Priority, QueueManager
from scheduler.carbon_client import CarbonClient
from scheduler.energy_budget import EnergyBudget
from scheduler.energy_model import EnergyModel

logger = logging.getLogger(__name__)

CARBON_RUN_THRESHOLD = float(os.getenv("CARBON_RUN_THRESHOLD", "150"))
CARBON_THROTTLE_THRESHOLD = float(os.getenv("CARBON_THROTTLE_THRESHOLD", "250"))
GRID_ZONE = os.getenv("GRID_ZONE", "GB")


class SchedulingDecision:
    RUN = "RUN"
    DEFER = "DEFER"
    THROTTLE = "THROTTLE"
    STOP = "STOP"


RECHECK_SECONDS = 300
DEFER_DEADLINE_JOBS = os.getenv("EQ_DEFER_DEADLINE_JOBS", "1") == "1"


def deadline_delay(job: dict, intensity: float, now: float, pending: int) -> int:
    """Wait one carbon cache interval only if a full retry window fits."""
    if job["priority"] == Priority.HIGH.name or intensity < CARBON_RUN_THRESHOLD:
        return 0
    if pending >= 8 or now + RECHECK_SECONDS > job["submitted_at"] + 3600:
        return 0
    runtime = job["estimated_seconds"]
    slack = job["deadline_at"] - now - runtime
    # Leave room for a polling interval and some estimation error.
    return RECHECK_SECONDS if slack >= RECHECK_SECONDS + max(900, runtime * 0.2) else 0


class Scheduler:
    """The brain — decides whether to run, defer, or throttle jobs."""

    def __init__(
        self,
        queue: QueueManager,
        carbon_client: CarbonClient,
        energy_budget: EnergyBudget,
        energy_model: EnergyModel | None = None,
    ):
        self.queue = queue
        self.carbon = carbon_client
        self.budget = energy_budget
        self.energy_model = energy_model

    async def decide(self, job: dict, *, pending: int = 1) -> str:
        """Return a SchedulingDecision for the given job."""

        # Check 1 — is the budget exhausted?
        if await self.budget.is_exhausted():
            logger.warning("Energy budget exhausted — stopping queue")
            return SchedulingDecision.STOP

        if "deadline_at" in job and not DEFER_DEADLINE_JOBS:
            return SchedulingDecision.RUN

        # Check 2 — what is the current carbon intensity?
        intensity = await self.carbon.get_carbon_intensity(GRID_ZONE)

        if "deadline_at" in job:
            if deadline_delay(job, intensity, time.time(), pending):
                return SchedulingDecision.DEFER
            return SchedulingDecision.RUN

        # Check 3 — is it a high priority job?
        job_priority = job.get("priority", Priority.MEDIUM.name)

        if intensity >= CARBON_THROTTLE_THRESHOLD:
            # Grid is dirty — only run HIGH priority
            if job_priority == Priority.HIGH.name:
                logger.info(
                    "Grid dirty (%.0fg) but job is HIGH priority — running", intensity
                )
                return SchedulingDecision.RUN
            logger.info(
                "Grid dirty (%.0fg) — deferring %s job", intensity, job_priority
            )
            return SchedulingDecision.DEFER

        if intensity >= CARBON_RUN_THRESHOLD:
            # Grid is moderate — throttle; defer LOW
            if job_priority == Priority.LOW.name:
                logger.info(
                    "Grid moderate (%.0fg) — deferring LOW priority job", intensity
                )
                return SchedulingDecision.DEFER
            if self.energy_model:
                job_type = str(job.get("type", "unknown"))
                expensive_now = await self.energy_model.should_defer(
                    job_type,
                    intensity,
                )
                if expensive_now:
                    logger.info(
                        "Grid moderate (%.0fg) and %s history predicts high CO2 — deferring",
                        intensity,
                        job_type,
                    )
                    return SchedulingDecision.DEFER
            logger.info("Grid moderate (%.0fg) — throttling", intensity)
            return SchedulingDecision.THROTTLE

        # Grid is clean — run everything
        logger.info("Grid clean (%.0fg) — running job", intensity)
        return SchedulingDecision.RUN

    async def should_flush_deferred(self) -> bool:
        """Return True if conditions are good enough to run deferred jobs."""
        intensity = await self.carbon.get_carbon_intensity(GRID_ZONE)
        budget_ok = not await self.budget.is_exhausted()
        return intensity < CARBON_RUN_THRESHOLD and budget_ok
