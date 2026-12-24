from unittest.mock import AsyncMock

import pytest

from broker.queue_manager import Priority
from scheduler.scheduler import Scheduler, SchedulingDecision


@pytest.mark.asyncio
async def test_returns_run_when_carbon_below_150() -> None:
    queue = AsyncMock()
    carbon = AsyncMock()
    budget = AsyncMock()

    budget.is_exhausted.return_value = False
    carbon.get_carbon_intensity.return_value = 149.0

    scheduler = Scheduler(queue=queue, carbon_client=carbon, energy_budget=budget)
    decision = await scheduler.decide({"priority": Priority.MEDIUM.name})

    assert decision == SchedulingDecision.RUN


@pytest.mark.asyncio
async def test_returns_throttle_when_carbon_between_150_and_250() -> None:
    queue = AsyncMock()
    carbon = AsyncMock()
    budget = AsyncMock()

    budget.is_exhausted.return_value = False
    carbon.get_carbon_intensity.return_value = 200.0

    scheduler = Scheduler(queue=queue, carbon_client=carbon, energy_budget=budget)
    decision = await scheduler.decide({"priority": Priority.MEDIUM.name})

    assert decision == SchedulingDecision.THROTTLE


@pytest.mark.asyncio
async def test_returns_defer_when_carbon_above_250() -> None:
    queue = AsyncMock()
    carbon = AsyncMock()
    budget = AsyncMock()

    budget.is_exhausted.return_value = False
    carbon.get_carbon_intensity.return_value = 251.0

    scheduler = Scheduler(queue=queue, carbon_client=carbon, energy_budget=budget)
    decision = await scheduler.decide({"priority": Priority.MEDIUM.name})

    assert decision == SchedulingDecision.DEFER


@pytest.mark.asyncio
async def test_returns_stop_when_budget_exhausted() -> None:
    queue = AsyncMock()
    carbon = AsyncMock()
    budget = AsyncMock()

    budget.is_exhausted.return_value = True
    carbon.get_carbon_intensity.return_value = 10.0

    scheduler = Scheduler(queue=queue, carbon_client=carbon, energy_budget=budget)
    decision = await scheduler.decide({"priority": Priority.MEDIUM.name})

    assert decision == SchedulingDecision.STOP
    carbon.get_carbon_intensity.assert_not_awaited()


@pytest.mark.asyncio
async def test_high_priority_runs_even_on_dirty_grid() -> None:
    queue = AsyncMock()
    carbon = AsyncMock()
    budget = AsyncMock()

    budget.is_exhausted.return_value = False
    carbon.get_carbon_intensity.return_value = 400.0

    scheduler = Scheduler(queue=queue, carbon_client=carbon, energy_budget=budget)
    decision = await scheduler.decide({"priority": Priority.HIGH.name})

    assert decision == SchedulingDecision.RUN


@pytest.mark.parametrize(
    "priority,intensity,pending,now,deadline,expected",
    [
        ("MEDIUM", 300, 1, 0, 3600, 300),
        ("MEDIUM", 300, 1, 0, 1259, 0),
        ("LOW", 300, 1, 3400, 8000, 0),
        ("HIGH", 300, 1, 0, 3600, 0),
        ("MEDIUM", 300, 8, 0, 3600, 0),
        ("LOW", 100, 1, 0, 3600, 0),
    ],
)
def test_deadline_delay(priority, intensity, pending, now, deadline, expected):
    from scheduler.scheduler import deadline_delay

    job = {
        "priority": priority,
        "estimated_seconds": 60,
        "submitted_at": 0,
        "deadline_at": deadline,
    }
    assert deadline_delay(job, intensity, now, pending) == expected


@pytest.mark.asyncio
async def test_deadline_only_mode_respects_hard_budget(monkeypatch):
    monkeypatch.setattr("scheduler.scheduler.DEFER_DEADLINE_JOBS", False)
    budget, carbon = AsyncMock(), AsyncMock()
    budget.is_exhausted.side_effect = [True, False]
    scheduler = Scheduler(AsyncMock(), carbon, budget)
    job = {"deadline_at": 1}
    assert await scheduler.decide(job) == SchedulingDecision.STOP
    assert await scheduler.decide(job) == SchedulingDecision.RUN
    carbon.get_carbon_intensity.assert_not_awaited()
