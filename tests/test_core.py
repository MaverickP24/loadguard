"""
LoadGuard - Test Suite
Unit tests for core components. Run with: pytest tests/
"""

import pytest
import threading
import time
import uuid
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.queue import JobQueue, JobStatus
from core.ratelimiter import TokenBucket, BackpressureController, ThroughputTracker


# ─────────────────────────────────────────────────────────────────────────────
# JobQueue Tests
# ─────────────────────────────────────────────────────────────────────────────

@pytest.fixture
def queue(tmp_path):
    db = str(tmp_path / "test.db")
    return JobQueue(db_path=db)


class TestJobQueue:
    def test_enqueue_and_dequeue(self, queue):
        ok, job_id = queue.enqueue({"type": "test"})
        assert ok
        job = queue.dequeue("worker-1")
        assert job is not None
        assert job.job_id == job_id
        assert job.status == JobStatus.IN_PROGRESS

    def test_idempotent_enqueue(self, queue):
        job_id = str(uuid.uuid4())
        ok1, id1 = queue.enqueue({"x": 1}, job_id=job_id)
        ok2, id2 = queue.enqueue({"x": 1}, job_id=job_id)
        assert ok1 is True
        assert ok2 is False  # duplicate rejected
        assert id1 == id2

    def test_acknowledge_removes_from_active(self, queue):
        queue.enqueue({"x": 1})
        job = queue.dequeue("worker-1")
        queue.acknowledge(job.job_id)
        done_job = queue.get_job(job.job_id)
        assert done_job.status == JobStatus.DONE

    def test_mark_failed_retries(self, queue):
        queue.enqueue({"x": 1}, max_retries=3)
        job = queue.dequeue("worker-1")
        queue.mark_failed(job.job_id, "transient error")
        updated = queue.get_job(job.job_id)
        assert updated.status == JobStatus.PENDING
        assert updated.retry_count == 1

    def test_mark_failed_dead_letters_after_max_retries(self, queue):
        queue.enqueue({"x": 1}, max_retries=2)
        for attempt in range(2):
            job = queue.dequeue("worker-1")
            queue.mark_failed(job.job_id, "persistent error")
            # Reset next_retry so it can be dequeued again in test
            conn = queue._conn()
            conn.execute("UPDATE jobs SET next_retry_at = NULL WHERE job_id = ?", (job.job_id,))
        final = queue.get_job(job.job_id)
        assert final.status == JobStatus.DEAD

    def test_concurrent_dequeue_no_duplicates(self, queue):
        """Key test: 10 workers competing for 5 jobs — no job claimed twice."""
        for i in range(5):
            queue.enqueue({"i": i})

        claimed = []
        lock = threading.Lock()

        def worker(wid):
            job = queue.dequeue(wid)
            if job:
                with lock:
                    claimed.append(job.job_id)

        threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(10)]
        for t in threads: t.start()
        for t in threads: t.join()

        # No duplicates
        assert len(claimed) == len(set(claimed)), "Duplicate job claims detected!"
        assert len(claimed) == 5

    def test_stale_job_requeue(self, queue):
        queue.enqueue({"x": 1})
        job = queue.dequeue("worker-1")
        assert job.status == JobStatus.IN_PROGRESS

        # Manually age the claimed_at timestamp
        conn = queue._conn()
        conn.execute("UPDATE jobs SET claimed_at = ? WHERE job_id = ?",
                     (time.time() - 999, job.job_id))

        count = queue.requeue_stale()
        assert count == 1
        requeued = queue.get_job(job.job_id)
        assert requeued.status == JobStatus.PENDING

    def test_dead_letter_manual_retry(self, queue):
        queue.enqueue({"x": 1}, max_retries=1)
        job = queue.dequeue("w1")
        queue.mark_failed(job.job_id, "error")
        dlq_job = queue.get_job(job.job_id)
        assert dlq_job.status == JobStatus.DEAD

        success = queue.retry_dead_letter(job.job_id)
        assert success
        retried = queue.get_job(job.job_id)
        assert retried.status == JobStatus.PENDING
        assert retried.retry_count == 0

    def test_queue_size(self, queue):
        for i in range(5):
            queue.enqueue({"i": i})
        assert queue.size() == 5

    def test_stats(self, queue):
        queue.enqueue({"x": 1})
        queue.enqueue({"x": 2})
        job = queue.dequeue("w1")
        queue.acknowledge(job.job_id)
        stats = queue.stats()
        assert stats.get("DONE", 0) >= 1
        assert stats.get("PENDING", 0) >= 1


# ─────────────────────────────────────────────────────────────────────────────
# Rate Limiter Tests
# ─────────────────────────────────────────────────────────────────────────────

class TestTokenBucket:
    def test_allows_within_burst(self):
        bucket = TokenBucket(rate=10, burst=5)
        allowed = sum(1 for _ in range(5) if bucket.allow())
        assert allowed == 5

    def test_rejects_over_burst(self):
        bucket = TokenBucket(rate=0.01, burst=3)  # very slow refill
        results = [bucket.allow() for _ in range(10)]
        assert results[:3] == [True, True, True]
        assert any(r is False for r in results[3:])

    def test_refills_over_time(self):
        bucket = TokenBucket(rate=10, burst=10)
        for _ in range(10): bucket.allow()  # drain
        time.sleep(0.5)
        assert bucket.allow()  # should have ~5 tokens now


class TestThroughputTracker:
    def test_tracks_rate(self):
        tracker = ThroughputTracker(window_seconds=5.0)
        for _ in range(10):
            tracker.record()
        rate = tracker.rate()
        assert rate > 0

    def test_window_expires(self):
        tracker = ThroughputTracker(window_seconds=0.2)
        for _ in range(10):
            tracker.record()
        time.sleep(0.3)
        assert tracker.rate() == 0.0
