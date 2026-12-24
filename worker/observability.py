"""Small, dependency-tolerant observability hooks for queue workers.

Worker processes publish aggregates to Redis so the metrics exporter can expose
one stable Prometheus target even when workers scale or restart. OpenTelemetry
is enabled only when an OTLP endpoint is configured.
"""

from __future__ import annotations

import inspect
import os
import time
from contextlib import contextmanager
from typing import Any

try:
    from opentelemetry import trace
    from opentelemetry.trace import Span
except ImportError:  # local workers can run without the optional SDK installed
    trace = None
    Span = Any  # type: ignore[misc,assignment]


TELEMETRY_PREFIX = "observability:"
HEARTBEAT_TTL_SECONDS = 30


async def client_or_none(redis_wrapper):
    """Return a Redis client, tolerating lightweight unit-test doubles."""
    result = redis_wrapper.get_client()
    if not inspect.isawaitable(result):
        return None
    return await result


def _tracer():
    if trace is None or not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return None
    return trace.get_tracer("energyqueue.worker")


def configure_tracing() -> None:
    """Install an OTLP exporter only when the endpoint is explicitly set."""
    if trace is None or not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(
        resource=Resource.create(
            {"service.name": os.getenv("OTEL_SERVICE_NAME", "energyqueue-worker")}
        )
    )
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)


@contextmanager
def job_span(worker_id: str, job: dict[str, Any]):
    """Create a span when OTEL is configured, otherwise a no-op context."""
    tracer = _tracer()
    if tracer is None:
        yield None
        return
    with tracer.start_as_current_span("energyqueue.job") as span:
        span.set_attribute("energyqueue.job_id", str(job.get("id", "unknown")))
        span.set_attribute("energyqueue.job_type", str(job.get("type", "unknown")))
        span.set_attribute("energyqueue.priority", str(job.get("priority", "unknown")))
        span.set_attribute("energyqueue.worker_id", worker_id)
        yield span


async def heartbeat(client, worker_id: str, language: str = "python") -> None:
    """Refresh a worker liveness key and its language label."""
    if client is None:
        return
    key = f"{TELEMETRY_PREFIX}worker:{worker_id}"
    await client.hset(key, mapping={"language": language, "last_seen": time.time()})
    await client.expire(key, HEARTBEAT_TTL_SECONDS)


async def event(
    client, name: str, *, worker_id: str | None = None, language: str = "python"
) -> None:
    """Increment a process-safe aggregate counter."""
    if client is None:
        return
    await client.hincrby(f"{TELEMETRY_PREFIX}events", f"{language}:{name}", 1)
    if worker_id:
        await heartbeat(client, worker_id, language)


async def duration(client, seconds: float, *, language: str = "python") -> None:
    """Record count and sum for a job-duration summary."""
    if client is None:
        return
    key = f"{TELEMETRY_PREFIX}duration:{language}"
    await client.hincrby(key, "count", 1)
    await client.hincrbyfloat(key, "sum_seconds", seconds)
