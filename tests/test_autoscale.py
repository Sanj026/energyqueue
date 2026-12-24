import json
from unittest.mock import MagicMock

import pytest

from benchmarks import autoscale


def test_offered_workload_is_paired_and_has_idle_tail():
    rate = [autoscale.arrivals(t) for t in range(autoscale.WINDOW)]
    assert sum(rate) == 488
    assert rate[5] == 80
    assert rate[20:40] == [18] * 20
    assert rate[45:] == [0] * 45


def test_latency_and_queue_accounting():
    db = MagicMock()
    db.llen.return_value = db.zcard.return_value = 0
    db.lrange.return_value = [
        json.dumps({"job_id": "b", "duration": 0.25}),
        json.dumps({"job_id": "a", "duration": 0.25}),
    ]
    pipe = db.pipeline.return_value.__enter__.return_value
    pipe.execute.return_value = [86400000 + 2500, 86400000 + 7000]
    assert autoscale.report(db, 0, {"a": 1000, "b": 2000}) == [2, 6, 5.75, 6, 1]
    db.lrange.return_value[1] = db.lrange.return_value[0]
    with pytest.raises(AssertionError):
        autoscale.report(db, 0, {"a": 1000, "b": 2000})


def test_percentile_uses_nearest_rank():
    assert autoscale.percentile(range(1, 101)) == 95
