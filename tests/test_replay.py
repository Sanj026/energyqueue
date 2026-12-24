import pytest

from benchmarks.replay import Job, replay


def test_capacity_counts_running_and_releases_on_completion():
    jobs = [Job(t, 5, 5, 50, 120) for t in (0, 1, 5)]
    result, waits = replay(jobs, [100], "fifo", 1)
    assert (result["completed"], result["rejected"], result["peak"]) == (2, 1, 1)
    assert waits == [0, 0]


def test_emissions_integrate_across_half_hour():
    result, _ = replay([Job(25, 10, 10, 35, 120)], [100, 300], "fifo", 0)
    assert result["kwh"] == pytest.approx(0.02)
    assert result["kg"] == pytest.approx(0.004)
    assert result["missed"] == 0


def test_flat_grid_does_not_create_savings():
    jobs = [Job(0, 5, 5, 120, 120)]
    baseline, _ = replay(jobs, [300] * 5, "fifo", 0)
    shifted, waits = replay(jobs, [300] * 5, "deadline", 0)
    assert shifted["kg"] == baseline["kg"]
    assert waits == [60]
