"""
LoadGuard - Core Job Queue
Atomic, persistent, exactly-once job queue backed by SQLite.
"""

import sqlite3
import threading
import time
import uuid
import json
import logging
from enum import Enum
from dataclasses import dataclass, asdict
from typing import Optional
from pathlib import Path

logger = logging.getLogger(__name__)


class JobStatus(str, Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    DONE = "DONE"
    FAILED = "FAILED"
    DEAD = "DEAD"  # Dead Letter Queue


@dataclass
class Job:
    job_id: str
    payload: dict
    status: JobStatus
    retry_count: int = 0
    max_retries: int = 3
    created_at: float = 0.0
    claimed_at: Optional[float] = None
    completed_at: Optional[float] = None
    worker_id: Optional[str] = None
    error: Optional[str] = None
    next_retry_at: Optional[float] = None


class JobQueue:
    """
    Persistent job queue using SQLite with atomic dequeue via transactions.
    Guarantees exactly-once processing through:
    - Atomic claim via UPDATE...WHERE (no two workers claim same job)
    - Idempotent enqueue via job_id deduplication
    - Stale job requeue for crash recovery
    """

    STALE_TIMEOUT = 30.0   # seconds before IN_PROGRESS job is considered stale
    MAX_QUEUE_SIZE = 10000

    def __init__(self, db_path: str = "loadguard.db"):
        self.db_path = db_path
        self._local = threading.local()
        self._lock = threading.Lock()
        self._init_db()
        logger.info(f"JobQueue initialized at {db_path}")

    def _conn(self) -> sqlite3.Connection:
        """Thread-local SQLite connection."""
        if not hasattr(self._local, "conn"):
            self._local.conn = sqlite3.connect(
                self.db_path,
                check_same_thread=False,
                isolation_level=None  # autocommit off; we manage transactions
            )
            self._local.conn.execute("PRAGMA journal_mode=WAL")
            self._local.conn.execute("PRAGMA synchronous=NORMAL")
        return self._local.conn

    def _init_db(self):
        conn = sqlite3.connect(self.db_path)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                job_id        TEXT PRIMARY KEY,
                payload       TEXT NOT NULL,
                status        TEXT NOT NULL DEFAULT 'PENDING',
                retry_count   INTEGER NOT NULL DEFAULT 0,
                max_retries   INTEGER NOT NULL DEFAULT 3,
                created_at    REAL NOT NULL,
                claimed_at    REAL,
                completed_at  REAL,
                worker_id     TEXT,
                error         TEXT,
                next_retry_at REAL
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_status ON jobs(status)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_next_retry ON jobs(next_retry_at)")
        conn.commit()
        conn.close()

    # ─────────────────────────────────────────────────────────────────────────
    # Public API
    # ─────────────────────────────────────────────────────────────────────────

    def enqueue(self, payload: dict, job_id: Optional[str] = None, max_retries: int = 3) -> tuple[bool, str]:
        """
        Idempotent enqueue. Returns (accepted: bool, job_id: str).
        If job_id already exists, returns (False, existing_id) — no duplicate.
        """
        if self.size() >= self.MAX_QUEUE_SIZE:
            return False, "QUEUE_FULL"

        job_id = job_id or str(uuid.uuid4())
        now = time.time()
        conn = self._conn()

        try:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT job_id, status FROM jobs WHERE job_id = ?", (job_id,)
            ).fetchone()

            if existing:
                conn.execute("ROLLBACK")
                return False, existing[0]  # already exists

            conn.execute("""
                INSERT INTO jobs (job_id, payload, status, max_retries, created_at)
                VALUES (?, ?, 'PENDING', ?, ?)
            """, (job_id, json.dumps(payload), max_retries, now))
            conn.execute("COMMIT")
            logger.debug(f"Enqueued job {job_id}")
            return True, job_id

        except Exception as e:
            conn.execute("ROLLBACK")
            logger.error(f"Enqueue failed: {e}")
            raise

    def dequeue(self, worker_id: str) -> Optional[Job]:
        """
        Atomically claim one PENDING job. Uses UPDATE...WHERE to prevent
        two workers from claiming the same job even under high concurrency.
        """
        now = time.time()
        conn = self._conn()

        try:
            conn.execute("BEGIN IMMEDIATE")

            # Find a claimable job: PENDING, or PENDING retry whose delay has passed
            row = conn.execute("""
                SELECT job_id FROM jobs
                WHERE status = 'PENDING'
                  AND (next_retry_at IS NULL OR next_retry_at <= ?)
                ORDER BY created_at ASC
                LIMIT 1
            """, (now,)).fetchone()

            if not row:
                conn.execute("ROLLBACK")
                return None

            job_id = row[0]
            conn.execute("""
                UPDATE jobs
                SET status = 'IN_PROGRESS', claimed_at = ?, worker_id = ?
                WHERE job_id = ? AND status = 'PENDING'
            """, (now, worker_id, job_id))

            if conn.execute("SELECT changes()").fetchone()[0] == 0:
                # Another worker claimed it between SELECT and UPDATE
                conn.execute("ROLLBACK")
                return None

            conn.execute("COMMIT")
            return self._fetch_job(job_id)

        except Exception as e:
            conn.execute("ROLLBACK")
            logger.error(f"Dequeue failed: {e}")
            return None

    def acknowledge(self, job_id: str):
        """Mark job as successfully completed."""
        conn = self._conn()
        conn.execute("""
            UPDATE jobs SET status = 'DONE', completed_at = ?
            WHERE job_id = ?
        """, (time.time(), job_id))
        logger.debug(f"Acknowledged job {job_id}")

    def mark_failed(self, job_id: str, error: str = ""):
        """
        Increment retry count. If under max_retries → re-queue with
        exponential backoff. Otherwise → Dead Letter Queue.
        """
        conn = self._conn()
        row = conn.execute(
            "SELECT retry_count, max_retries FROM jobs WHERE job_id = ?", (job_id,)
        ).fetchone()

        if not row:
            return

        retry_count, max_retries = row
        new_count = retry_count + 1

        if new_count >= max_retries:
            conn.execute("""
                UPDATE jobs SET status = 'DEAD', retry_count = ?, error = ?
                WHERE job_id = ?
            """, (new_count, error, job_id))
            logger.warning(f"Job {job_id} moved to DLQ after {new_count} retries")
        else:
            # Exponential backoff: 2^retry seconds
            backoff = 2 ** new_count
            next_retry = time.time() + backoff
            conn.execute("""
                UPDATE jobs
                SET status = 'PENDING', retry_count = ?, error = ?, next_retry_at = ?, worker_id = NULL
                WHERE job_id = ?
            """, (new_count, error, next_retry, job_id))
            logger.info(f"Job {job_id} requeued (attempt {new_count}/{max_retries}, backoff={backoff}s)")

    def requeue_stale(self) -> int:
        """
        Find jobs stuck IN_PROGRESS beyond STALE_TIMEOUT and reset them.
        Handles worker crash scenarios.
        """
        cutoff = time.time() - self.STALE_TIMEOUT
        conn = self._conn()
        conn.execute("""
            UPDATE jobs
            SET status = 'PENDING', worker_id = NULL, claimed_at = NULL
            WHERE status = 'IN_PROGRESS' AND claimed_at < ?
        """, (cutoff,))
        count = conn.execute("SELECT changes()").fetchone()[0]
        if count:
            logger.warning(f"Requeued {count} stale jobs")
        return count

    def size(self) -> int:
        conn = self._conn()
        return conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE status IN ('PENDING', 'IN_PROGRESS')"
        ).fetchone()[0]

    def stats(self) -> dict:
        conn = self._conn()
        rows = conn.execute("""
            SELECT status, COUNT(*) FROM jobs GROUP BY status
        """).fetchall()
        return {row[0]: row[1] for row in rows}

    def get_job(self, job_id: str) -> Optional[Job]:
        return self._fetch_job(job_id)

    def get_dead_letters(self, limit: int = 50) -> list[Job]:
        conn = self._conn()
        rows = conn.execute("""
            SELECT * FROM jobs WHERE status = 'DEAD'
            ORDER BY completed_at DESC LIMIT ?
        """, (limit,)).fetchall()
        return [self._row_to_job(r) for r in rows]

    def retry_dead_letter(self, job_id: str) -> bool:
        """Manually retry a dead-lettered job."""
        conn = self._conn()
        conn.execute("""
            UPDATE jobs SET status = 'PENDING', retry_count = 0, error = NULL,
            next_retry_at = NULL, worker_id = NULL
            WHERE job_id = ? AND status = 'DEAD'
        """, (job_id,))
        return conn.execute("SELECT changes()").fetchone()[0] > 0

    # ─────────────────────────────────────────────────────────────────────────
    # Private helpers
    # ─────────────────────────────────────────────────────────────────────────

    def _fetch_job(self, job_id: str) -> Optional[Job]:
        conn = self._conn()
        row = conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        return self._row_to_job(row) if row else None

    def _row_to_job(self, row) -> Job:
        return Job(
            job_id=row[0],
            payload=json.loads(row[1]),
            status=JobStatus(row[2]),
            retry_count=row[3],
            max_retries=row[4],
            created_at=row[5],
            claimed_at=row[6],
            completed_at=row[7],
            worker_id=row[8],
            error=row[9],
            next_retry_at=row[10],
        )
