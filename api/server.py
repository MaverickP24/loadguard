"""
LoadGuard - API Server
FastAPI intake layer with rate limiting, backpressure, and full observability.
"""

import time
import uuid
import logging
import sys
import os
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, HTMLResponse
from pydantic import BaseModel

# Ensure project root is in path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.queue import JobQueue
from core.ratelimiter import BackpressureController, ThroughputTracker
from workers.pool import WorkerPool
from workers.processor import job_processor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────────────
# Global singletons
# ─────────────────────────────────────────────────────────────────────────────

queue = JobQueue(db_path="loadguard.db")
backpressure = BackpressureController(queue, base_rate=100.0, burst=200)
worker_pool = WorkerPool(queue, processor=job_processor, num_workers=5)
intake_tracker = ThroughputTracker()
total_received = 0
total_rejected = 0

# ─────────────────────────────────────────────────────────────────────────────
# App lifecycle
# ─────────────────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting LoadGuard...")
    worker_pool.start()
    yield
    logger.info("Shutting down LoadGuard...")
    worker_pool.stop()


app = FastAPI(
    title="LoadGuard",
    description="Load spike handler with exactly-once job processing",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─────────────────────────────────────────────────────────────────────────────
# Request/Response Models
# ─────────────────────────────────────────────────────────────────────────────

class JobRequest(BaseModel):
    payload: dict
    job_id: Optional[str] = None  # client-provided for idempotency
    max_retries: int = 3


class JobResponse(BaseModel):
    job_id: str
    status: str
    message: str
    queued_at: float


# ─────────────────────────────────────────────────────────────────────────────
# Endpoints
# ─────────────────────────────────────────────────────────────────────────────

@app.post("/jobs", response_model=JobResponse, status_code=202)
async def submit_job(req: JobRequest, request: Request):
    """
    Submit a job for processing.
    - Returns 202 Accepted if queued
    - Returns 409 Conflict if job_id already exists (idempotent)
    - Returns 429 Too Many Requests if rate-limited or backpressure active
    - Returns 503 Service Unavailable if queue is full
    """
    global total_received, total_rejected

    total_received += 1
    intake_tracker.record()

    # Backpressure check (token bucket + queue depth)
    allowed, level = backpressure.check()

    if not allowed:
        total_rejected += 1
        status_code = 503 if level == "BLACK" else 429
        return JSONResponse(
            status_code=status_code,
            content={
                "error": "rate_limited" if level != "BLACK" else "queue_full",
                "backpressure_level": level,
                "message": f"System under load (level={level}). Retry later.",
                "retry_after": 1,
            },
            headers={"Retry-After": "1"},
        )

    # Enqueue (idempotent)
    job_id = req.job_id or str(uuid.uuid4())
    accepted, result_id = queue.enqueue(
        payload=req.payload,
        job_id=job_id,
        max_retries=req.max_retries,
    )

    if result_id == "QUEUE_FULL":
        total_rejected += 1
        return JSONResponse(status_code=503, content={"error": "queue_full"})

    if not accepted:
        # Already exists — idempotent response
        return JSONResponse(
            status_code=409,
            content={
                "job_id": result_id,
                "status": "already_queued",
                "message": "Job with this ID already exists",
                "queued_at": time.time(),
            },
        )

    return JobResponse(
        job_id=result_id,
        status="PENDING",
        message="Job accepted",
        queued_at=time.time(),
    )


@app.get("/jobs/{job_id}")
async def get_job(job_id: str):
    """Get current status of a job."""
    job = queue.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {
        "job_id": job.job_id,
        "status": job.status,
        "retry_count": job.retry_count,
        "created_at": job.created_at,
        "claimed_at": job.claimed_at,
        "completed_at": job.completed_at,
        "worker_id": job.worker_id,
        "error": job.error,
        "payload": job.payload,
    }


@app.get("/stats")
async def get_stats():
    """Full system stats — queue, workers, throughput, backpressure."""
    queue_stats = queue.stats()
    worker_stats = worker_pool.stats
    bp_stats = backpressure.stats

    return {
        "timestamp": time.time(),
        "intake": {
            "total_received": total_received,
            "total_rejected": total_rejected,
            "acceptance_rate": f"{(total_received - total_rejected) / max(total_received, 1):.1%}",
            "intake_throughput_per_sec": round(intake_tracker.rate(), 2),
        },
        "queue": queue_stats,
        "workers": worker_stats,
        "backpressure": bp_stats,
    }


@app.get("/dead-letters")
async def get_dead_letters():
    """List jobs in the Dead Letter Queue."""
    jobs = queue.get_dead_letters(limit=100)
    return {
        "count": len(jobs),
        "jobs": [
            {
                "job_id": j.job_id,
                "error": j.error,
                "retry_count": j.retry_count,
                "created_at": j.created_at,
                "payload": j.payload,
            }
            for j in jobs
        ],
    }


@app.post("/dead-letters/{job_id}/retry")
async def retry_dead_letter(job_id: str):
    """Manually retry a dead-lettered job."""
    success = queue.retry_dead_letter(job_id)
    if not success:
        raise HTTPException(status_code=404, detail="Job not found in DLQ")
    return {"job_id": job_id, "status": "requeued"}


@app.get("/health")
async def health():
    """Health check endpoint."""
    q_stats = queue.stats()
    return {
        "status": "ok",
        "backpressure_level": backpressure.level,
        "queue_depth": queue.size(),
        "workers_active": worker_pool.active_workers,
        "workers_total": worker_pool.num_workers,
    }


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    """Serve the live dashboard."""
    dashboard_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dashboard", "index.html")
    with open(dashboard_path) as f:
        return f.read()
