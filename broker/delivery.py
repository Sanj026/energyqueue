"""Leased delivery for a single Redis primary. Preserve the original JSON bytes."""

import json
import random
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from broker.queue_manager import QueueKeys, QueueManager
from jobs.dead_letter import DEAD_LETTER_KEY, MAX_RETRIES
from scheduler.energy_budget import BUDGET_KEY
from scheduler.energy_model import HISTORY_PREFIX, MAX_HISTORY_SAMPLES

DEADLINE_WINDOW = 8

# Redis server time avoids clock skew between worker machines.
_LUA = Path(__file__).with_name("lua")
_CLOCK = (_LUA / "clock.lua").read_text()
_CLAIM = _CLOCK + (_LUA / "claim.lua").read_text()
_TRANSITION = _CLOCK + (_LUA / "transition.lua").read_text()


@dataclass(frozen=True)
class Claim:
    job: dict
    token: int
    pending: int = 1


class Delivery:
    def __init__(
        self,
        queue: QueueManager,
        lease_ms: int = 30000,
        *,
        only_type: str | None = None,
    ):
        if lease_ms <= 0:
            raise ValueError("Lease must be positive")
        self.queue = queue
        self.only_type = only_type
        self.lease_ms = lease_ms

    async def claim(self) -> Claim | None:
        client = await self.queue.redis.get_client()
        pair = await client.eval(
            _CLAIM,
            3,
            QueueKeys.HIGH,
            QueueKeys.MEDIUM,
            QueueKeys.LOW,
            self.lease_ms,
            DEAD_LETTER_KEY,
            DEADLINE_WINDOW,
            *([self.only_type] if self.only_type else []),
        )
        return Claim(json.loads(pair[0]), pair[1], pair[2]) if pair else None

    async def _apply(self, claim, action, *args, keys=()) -> bool:
        client = await self.queue.redis.get_client()
        return bool(
            await client.eval(
                _TRANSITION,
                len(keys),
                *keys,
                claim.job["id"],
                claim.token,
                action,
                *args,
            )
        )

    async def renew(self, claim: Claim) -> bool:
        return await self._apply(claim, "renew", self.lease_ms)

    async def delay(self, claim: Claim, seconds: int) -> bool:
        return await self._apply(claim, "delay", seconds * 1000)

    async def fail(self, claim: Claim, reason: str, *, retry: bool = True) -> bool:
        dead = dict(
            claim.job,
            status="dead",
            dead_letter_reason=reason,
            dead_letter_at=datetime.now(UTC).isoformat(),
        )
        return await self._apply(
            claim,
            "retry" if retry else "dead",
            json.dumps(dead),
            MAX_RETRIES,
            random.randint(750, 1250),
            keys=(DEAD_LETTER_KEY,),
        )

    async def complete(self, claim: Claim, result) -> bool:
        job = claim.job
        if not result.success or result.job_id != job["id"]:
            raise ValueError("Completion requires a successful matching result")
        grams = float(result.co2_grams or 0)
        kwh = float(result.energy_kwh or 0)
        energy = {"co2_grams": grams, "energy_kwh": kwh}
        history = {"kwh": kwh, "co2_grams": grams, "duration": result.duration_seconds}
        record = dict(
            energy, job_id=job["id"], type=job["type"], duration=result.duration_seconds
        )
        return await self._apply(
            claim,
            "complete",
            grams,
            json.dumps(history, allow_nan=False),
            MAX_HISTORY_SAMPLES,
            json.dumps(energy),
            json.dumps(record),
            keys=(BUDGET_KEY, HISTORY_PREFIX + job["type"]),
        )
