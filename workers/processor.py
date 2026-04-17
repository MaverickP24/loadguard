"""
LoadGuard - Job Processor
Simulates real work. Configurable processing time and failure rate.
Replace process_job() with your actual business logic.
"""

import time
import random
import logging
from core.queue import Job

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────────────
# Processor configuration
# ─────────────────────────────────────────────────────────────────────────────

PROCESSING_TIME_MIN = 0.1   # seconds
PROCESSING_TIME_MAX = 0.5   # seconds
FAILURE_RATE = 0.05          # 5% of jobs fail (to demo retry logic)


def job_processor(job: Job) -> dict:
    """
    Process a single job. This is the function workers call.
    
    Replace the body of this function with real logic:
    - Call an external service
    - Transform data
    - Write to a database
    - Etc.
    
    Raises an exception to trigger retry logic.
    """
    payload = job.payload
    job_type = payload.get("type", "default")

    logger.debug(f"Processing job {job.job_id} (type={job_type})")

    # Simulate variable processing time
    duration = random.uniform(PROCESSING_TIME_MIN, PROCESSING_TIME_MAX)
    time.sleep(duration)

    # Simulate occasional failures (demonstrates retry logic)
    if random.random() < FAILURE_RATE:
        raise RuntimeError(f"Simulated transient failure for job {job.job_id}")

    # Simulate different job types
    result = _handle_job_type(job_type, payload)

    logger.debug(f"Job {job.job_id} completed in {duration:.3f}s")
    return result


def _handle_job_type(job_type: str, payload: dict) -> dict:
    """Route to specific handlers based on job type."""
    handlers = {
        "email":     _handle_email,
        "report":    _handle_report,
        "webhook":   _handle_webhook,
        "transform": _handle_transform,
        "default":   _handle_default,
    }
    handler = handlers.get(job_type, _handle_default)
    return handler(payload)


def _handle_email(payload: dict) -> dict:
    return {"sent_to": payload.get("to", "unknown"), "status": "delivered"}


def _handle_report(payload: dict) -> dict:
    return {"report_id": payload.get("report_id"), "rows": random.randint(100, 10000)}


def _handle_webhook(payload: dict) -> dict:
    return {"url": payload.get("url"), "response_code": 200}


def _handle_transform(payload: dict) -> dict:
    return {"input_size": len(str(payload)), "output_size": len(str(payload)) * 2}


def _handle_default(payload: dict) -> dict:
    return {"processed": True, "payload_keys": list(payload.keys())}
