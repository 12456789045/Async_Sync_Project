"""Async network, task orchestration, queue, semaphore, lock and reporting."""

import asyncio
import time
from collections import Counter
from typing import Any

import httpx

from .sync_utils import normalize_record, save_report_sync

BASE_URL = "https://jsonplaceholder.typicode.com"
ENDPOINTS = {
    "users": "/users",
    "posts": "/posts",
    "comments": "/comments",
}


class AsyncDataHub:
    def __init__(self, concurrency: int = 3, timeout: float = 12.0):
        self.semaphore = asyncio.Semaphore(concurrency)
        self.timeout = timeout
        self.stats_lock = asyncio.Lock()
        self.stats = Counter()

    async def fetch_endpoint(
        self, client: httpx.AsyncClient, kind: str, path: str
    ) -> tuple[str, list[dict[str, Any]]]:
        """Fetch one endpoint with bounded concurrency and basic error handling."""
        async with self.semaphore:
            for attempt in range(1, 4):
                try:
                    response = await client.get(path)
                    response.raise_for_status()
                    data = response.json()
                    async with self.stats_lock:
                        self.stats["successful_requests"] += 1
                    return kind, data
                except (httpx.HTTPError, ValueError) as exc:
                    if attempt == 3:
                        async with self.stats_lock:
                            self.stats["failed_requests"] += 1
                        print(f"[ERROR] {kind}: {exc}")
                        return kind, []
                    # Non-blocking retry backoff.
                    await asyncio.sleep(0.5 * attempt)

    async def producer(self, client: httpx.AsyncClient, queue: asyncio.Queue):
        """Fetch endpoints concurrently and put each result into the queue."""
        tasks = [
            asyncio.create_task(
                self.fetch_endpoint(client, kind, path), name=f"fetch-{kind}"
            )
            for kind, path in ENDPOINTS.items()
        ]

        # as_completed: consume endpoint results in completion order.
        for completed in asyncio.as_completed(tasks):
            kind, records = await completed
            await queue.put((kind, records))
            print(f"[FETCHED] {kind}: {len(records)} records")

        # Demonstrate wait with a completed task collection.
        done, pending = await asyncio.wait(tasks, timeout=0)
        print(f"[TASK STATUS] done={len(done)}, pending={len(pending)}")

        await queue.put(None)  # sentinel tells the consumer to stop

    async def consumer(self, queue: asyncio.Queue) -> list[dict[str, Any]]:
        """Consume queue items; offload synchronous transformations to a thread."""
        normalized: list[dict[str, Any]] = []
        while True:
            item = await queue.get()
            try:
                if item is None:
                    break
                kind, records = item
                # This transformation is synchronous; to_thread keeps the event loop free.
                batch = await asyncio.to_thread(
                    lambda: [normalize_record(kind, record) for record in records]
                )
                normalized.extend(batch)
                async with self.stats_lock:
                    self.stats[f"{kind}_processed"] += len(batch)
            finally:
                queue.task_done()
        return normalized

    async def run(self, output_path: str = "output/report.json") -> dict[str, Any]:
        started = time.perf_counter()
        queue: asyncio.Queue = asyncio.Queue(maxsize=3)
        timeout = httpx.Timeout(self.timeout)

        async with httpx.AsyncClient(base_url=BASE_URL, timeout=timeout) as client:
            # TaskGroup gives structured lifecycle management for producer/consumer.
            async with asyncio.TaskGroup() as group:
                producer_task = group.create_task(self.producer(client, queue))
                consumer_task = group.create_task(self.consumer(queue))

            records = consumer_task.result()

        report = {
            "project": "Async Sync Data Hub",
            "source": BASE_URL,
            "record_count": len(records),
            "stats": dict(self.stats),
            "records": records,
            "elapsed_seconds": round(time.perf_counter() - started, 3),
        }

        # gather is useful when independent async post-processing steps are needed.
        # Here we run two small async report checks concurrently.
        checks = await asyncio.gather(
            self.validate_report(report),
            self.summarize_report(report),
        )
        report["validation"] = checks[0]
        report["summary"] = checks[1]

        # Blocking file output is delegated to a worker thread.
        saved_to = await asyncio.to_thread(save_report_sync, report, output_path)
        report["saved_to"] = saved_to
        return report

    async def validate_report(self, report: dict[str, Any]) -> dict[str, Any]:
        await asyncio.sleep(0)  # cooperative yield point
        return {
            "has_records": report["record_count"] > 0,
            "has_stats": bool(report["stats"]),
        }

    async def summarize_report(self, report: dict[str, Any]) -> dict[str, Any]:
        await asyncio.sleep(0)
        counts = Counter(row["type"] for row in report["records"])
        return dict(counts)
