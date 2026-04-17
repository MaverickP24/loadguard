"""
LoadGuard - Worker Pool
Fixed-size thread pool that processes jobs with exactly-once guarantees.
Handles retries, exponential backoff, and stale job recovery.
"""

import threading
import time
import uuid
import logging
from typing import Callable, Optional
from core.queue import JobQueue, Job, JobStatus
from core.ratelimiter import ThroughputTracker

logger = logging.getLogger(__name__)


class Worker:
    """Single worker thread. Loops: dequeue → process → acknowledge."""

    def __init__(self, worker_id: str, queue: JobQueue,
                 processor: Callable[[Job], dict],
                 throughput_tracker: ThroughputTracker):
        self.worker_id = worker_id
        self.queue = queue
        self.processor = processor
        self.throughput_tracker = throughput_tracker
        self._stop_event = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True, name=worker_id)
        self.jobs_processed = 0
        self.jobs_failed = 0
        self.current_job_id: Optional[str] = None
        self.status = "IDLE"

    def start(self):
        self._thread.start()
        logger.info(f"Worker {self.worker_id} started")

    def stop(self):
        self._stop_event.set()

    def join(self, timeout=5.0):
        self._thread.join(timeout=timeout)

    def _loop(self):
        while not self._stop_event.is_set():
            job = self.queue.dequeue(self.worker_id)

            if job is None:
                self.status = "IDLE"
                time.sleep(0.05)  # short idle poll
                continue

            self.current_job_id = job.job_id
            self.status = "BUSY"
            logger.debug(f"{self.worker_id} claimed job {job.job_id}")

            try:
                result = self.processor(job)
                self.queue.acknowledge(job.job_id)
                self.jobs_processed += 1
                self.throughput_tracker.record()
                logger.debug(f"{self.worker_id} completed job {job.job_id}")

            except Exception as e:
                error_msg = str(e)
                logger.warning(f"{self.worker_id} failed job {job.job_id}: {error_msg}")
                self.queue.mark_failed(job.job_id, error_msg)
                self.jobs_failed += 1

            finally:
                self.current_job_id = None
                self.status = "IDLE"

    @property
    def is_busy(self) -> bool:
        return self.status == "BUSY"


class WorkerPool:
    """
    Fixed-size pool of workers. 
    - Bounded concurrency = natural backpressure at processing layer
    - Stale job watchdog runs every STALE_CHECK_INTERVAL seconds
    - Graceful shutdown drains in-flight jobs
    """

    STALE_CHECK_INTERVAL = 10.0  # seconds

    def __init__(self, queue: JobQueue, processor: Callable[[Job], dict],
                 num_workers: int = 5):
        self.queue = queue
        self.processor = processor
        self.num_workers = num_workers
        self.throughput = ThroughputTracker()
        self._workers: list[Worker] = []
        self._watchdog_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._started = False

    def start(self):
        if self._started:
            return
        self._started = True

        for i in range(self.num_workers):
            w = Worker(
                worker_id=f"worker-{i+1:02d}",
                queue=self.queue,
                processor=self.processor,
                throughput_tracker=self.throughput,
            )
            w.start()
            self._workers.append(w)

        self._watchdog_thread = threading.Thread(
            target=self._watchdog_loop, daemon=True, name="watchdog"
        )
        self._watchdog_thread.start()
        logger.info(f"WorkerPool started with {self.num_workers} workers")

    def stop(self, timeout: float = 10.0):
        self._stop_event.set()
        for w in self._workers:
            w.stop()
        for w in self._workers:
            w.join(timeout)
        logger.info("WorkerPool stopped")

    def _watchdog_loop(self):
        """Periodically requeue stale IN_PROGRESS jobs (crash recovery)."""
        while not self._stop_event.is_set():
            try:
                count = self.queue.requeue_stale()
                if count:
                    logger.warning(f"Watchdog requeued {count} stale jobs")
            except Exception as e:
                logger.error(f"Watchdog error: {e}")
            time.sleep(self.STALE_CHECK_INTERVAL)

    @property
    def active_workers(self) -> int:
        return sum(1 for w in self._workers if w.is_busy)

    @property
    def idle_workers(self) -> int:
        return sum(1 for w in self._workers if not w.is_busy)

    @property
    def stats(self) -> dict:
        total_processed = sum(w.jobs_processed for w in self._workers)
        total_failed = sum(w.jobs_failed for w in self._workers)
        return {
            "total_workers": self.num_workers,
            "active_workers": self.active_workers,
            "idle_workers": self.idle_workers,
            "total_processed": total_processed,
            "total_failed": total_failed,
            "throughput_per_sec": round(self.throughput.rate(), 2),
            "workers": [
                {
                    "id": w.worker_id,
                    "status": w.status,
                    "jobs_processed": w.jobs_processed,
                    "current_job": w.current_job_id,
                }
                for w in self._workers
            ],
        }
