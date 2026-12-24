import asyncio
import logging
import os

import requests
from prometheus_client import Counter, Gauge, start_http_server

from broker.redis_client import RedisClient

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 15
PRIORITY_QUEUES = {
    "high": "queue:high",
    "medium": "queue:medium",
    "low": "queue:low",
}

QUEUE_DEPTH = Gauge(
    "queue_depth", "Current queue depth by priority", labelnames=["priority"]
)
JOBS_COMPLETED_TOTAL = Gauge(
    "jobs_completed_total", "Total completed jobs (LLEN jobs:completed)"
)
CO2_CONSUMED_GRAMS = Gauge("co2_consumed_grams", "Total CO2 consumed in grams")
CARBON_INTENSITY_GCO2_KWH = Gauge(
    "carbon_intensity_gco2_kwh",
    "Cached carbon intensity (gCO2/kWh) for GB",
)
WORKERS_ACTIVE = Gauge(
    "energyqueue_workers_active", "Workers with a live heartbeat", ["language"]
)
WORKER_EVENTS_TOTAL = Counter(
    "energyqueue_worker_events_total", "Worker lifecycle events", ["language", "event"]
)
JOB_DURATION_SECONDS = Gauge(
    "energyqueue_job_duration_seconds", "Mean completed job duration", ["language"]
)
JOBS_IN_FLIGHT = Gauge("energyqueue_jobs_in_flight", "Jobs currently leased or delayed")
TELEMETRY_UP = Gauge(
    "energyqueue_telemetry_up", "Whether Redis telemetry polling succeeded"
)


def _safe_float(raw: str | None) -> float:
    """Convert a Redis string value to float safely."""
    if raw is None:
        return 0.0
    try:
        return float(raw)
    except (TypeError, ValueError):
        return 0.0


async def _update_metrics(redis_client: RedisClient) -> None:
    """Fetch latest values from Redis and set Prometheus metrics."""
    client = await redis_client.get_client()

    for priority, key in PRIORITY_QUEUES.items():
        depth = await client.llen(key)
        QUEUE_DEPTH.labels(priority=priority).set(depth)

    completed = await client.llen("jobs:completed")
    JOBS_COMPLETED_TOTAL.set(completed)

    consumed_raw = await client.get("energy:budget:consumed")
    CO2_CONSUMED_GRAMS.set(_safe_float(consumed_raw))

    intensity_raw = await client.get("cache:carbon_intensity:GB")
    intensity = _safe_float(intensity_raw)

    if intensity == 0.0:
        try:
            url = "https://api.electricitymap.org/v3/carbon-intensity/latest?zone=GB"
            headers = {"auth-token": os.getenv("ELECTRICITY_MAPS_API_KEY", "")}
            response = requests.get(  # noqa: ASYNC210 - exporter fallback is infrequent
                url, headers=headers, timeout=5
            )
            response.raise_for_status()
            intensity = float(response.json()["carbonIntensity"])
            await client.set("cache:carbon_intensity:GB", str(intensity), ex=300)
            logger.info("Fetched carbon intensity from API: %.2f gCO2/kWh", intensity)
        except Exception:
            logger.exception(
                "Failed to fetch carbon intensity from Electricity Maps API"
            )

    CARBON_INTENSITY_GCO2_KWH.set(intensity)

    JOBS_IN_FLIGHT.set(await client.zcard("eq:due"))
    events = await client.hgetall("observability:events")
    for key, value in events.items():
        language, event_name = key.split(":", 1)
        # Counters are exported from Redis snapshots. Setting the internal
        # value keeps restarts and multiple exporter instances deterministic.
        WORKER_EVENTS_TOTAL.labels(language=language, event=event_name)._value.set(
            float(value)
        )
    workers = {"python": 0, "go": 0}
    async for key in client.scan_iter(match="observability:worker:*"):
        language = await client.hget(key, "language")
        if language in workers:
            workers[language] += 1
    for language, count in workers.items():
        WORKERS_ACTIVE.labels(language=language).set(count)
        duration_key = f"observability:duration:{language}"
        count_raw = await client.hget(duration_key, "count")
        sum_raw = await client.hget(duration_key, "sum_seconds")
        JOB_DURATION_SECONDS.labels(language=language).set(
            _safe_float(sum_raw) / max(1, _safe_float(count_raw))
        )
    TELEMETRY_UP.set(1)


async def main() -> None:
    """Run an HTTP Prometheus exporter and periodically refresh metrics."""
    logging.basicConfig(level=logging.INFO)
    start_http_server(8000)
    logger.info("Prometheus metrics server started on :8000")

    redis_client = RedisClient()
    await redis_client.connect()

    try:
        while True:
            try:
                await _update_metrics(redis_client)
            except Exception:
                TELEMETRY_UP.set(0)
                logger.exception("Failed to update metrics from Redis")
            await asyncio.sleep(POLL_INTERVAL_SECONDS)
    finally:
        await redis_client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
