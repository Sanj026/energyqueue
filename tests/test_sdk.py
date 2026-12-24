import json
from unittest.mock import AsyncMock, patch
from uuid import UUID

import pytest

from sdk.producer import EnergyQueue


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("options", "lane"),
    [({}, "medium"), ({"priority": "HIGH"}, "high"), ({"priority": "low"}, "low")],
)
async def test_submit_routes_job_and_returns_stored_id(
    options: dict, lane: str
) -> None:
    redis = AsyncMock()
    with patch("sdk.producer.RedisClient", autospec=True) as client:
        client.return_value.get_client.return_value = redis
        async with EnergyQueue() as queue:
            job_id = await queue.submit("ml_training", {"epochs": 5}, **options)

    redis.lpush.assert_awaited_once()
    key, raw = redis.lpush.await_args.args
    assert key == f"queue:{lane}"
    assert UUID(job_id).version == 4
    assert json.loads(raw) == {
        "id": job_id,
        "type": "ml_training",
        "payload": {"epochs": 5},
        "priority": lane.upper(),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "deadline,runtime", [(1, None), (None, 1), (5, -1), (5, float("nan"))]
)
async def test_invalid_deadline_pair(deadline, runtime):
    with patch("sdk.producer.RedisClient", autospec=True):
        async with EnergyQueue() as queue:
            with pytest.raises(ValueError):
                await queue.submit(
                    "inference", {}, deadline_at=deadline, estimated_seconds=runtime
                )
