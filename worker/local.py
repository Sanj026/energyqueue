"""One consumer per container for replica-level scaling."""

import asyncio
import signal
import socket
import os

from broker.queue_manager import QueueManager
from broker.redis_client import RedisClient
from worker.worker import Worker
from worker.observability import configure_tracing


async def main():
    configure_tracing()
    client = RedisClient()
    await client.connect()
    worker = Worker(
        socket.gethostname(),
        QueueManager(client),
        lease_ms=int(os.getenv("EQ_LEASE_MS", "30000")),
    )
    loop = asyncio.get_running_loop()

    def stop():
        loop.create_task(worker.stop())

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop)
    try:
        await worker.start()
    finally:
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
