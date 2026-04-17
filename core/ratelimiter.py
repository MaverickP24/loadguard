"""
LoadGuard - Rate Limiter & Backpressure
Token bucket algorithm for smooth rate limiting.
Also provides queue-depth-aware backpressure signals.
"""

import threading
import time
import logging
from dataclasses import dataclass, field
from collections import deque

logger = logging.getLogger(__name__)


class TokenBucket:
    """
    Token bucket rate limiter.
    - Tokens refill at a fixed rate (tokens/sec)
    - Each request consumes one token
    - Burst capacity = bucket size
    - Thread-safe
    """

    def __init__(self, rate: float, burst: int):
        """
        Args:
            rate: Tokens added per second
            burst: Maximum tokens (allows short bursts above rate)
        """
        self.rate = rate
        self.burst = burst
        self._tokens = float(burst)
        self._last_refill = time.monotonic()
        self._lock = threading.Lock()
        self._rejected = 0
        self._accepted = 0

    def allow(self) -> bool:
        """Returns True if request is allowed, False if rate-limited."""
        with self._lock:
            self._refill()
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                self._accepted += 1
                return True
            self._rejected += 1
            return False

    def _refill(self):
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(self.burst, self._tokens + elapsed * self.rate)
        self._last_refill = now

    @property
    def stats(self) -> dict:
        return {
            "accepted": self._accepted,
            "rejected": self._rejected,
            "current_tokens": round(self._tokens, 2),
            "rate_per_sec": self.rate,
            "burst_capacity": self.burst,
        }


class BackpressureController:
    """
    Multi-level backpressure based on queue depth.
    
    Levels:
        GREEN  (0–60%): Full rate allowed
        YELLOW (60–80%): Rate reduced to 50%
        RED    (80–95%): Rate reduced to 10%
        BLACK  (95%+):   Reject all (shed load)
    """

    LEVELS = [
        (0.0,  0.60, "GREEN",  1.00),
        (0.60, 0.80, "YELLOW", 0.50),
        (0.80, 0.95, "RED",    0.10),
        (0.95, 1.01, "BLACK",  0.00),
    ]

    def __init__(self, queue, base_rate: float = 100.0, burst: int = 200):
        self.queue = queue
        self.base_rate = base_rate
        self.burst = burst
        self._bucket = TokenBucket(base_rate, burst)
        self._current_level = "GREEN"

    def check(self) -> tuple[bool, str]:
        """
        Returns (allowed: bool, level: str).
        Dynamically adjusts rate based on current queue depth.
        """
        depth_ratio = self.queue.size() / max(self.queue.MAX_QUEUE_SIZE, 1)
        level, multiplier = self._get_level(depth_ratio)

        if level != self._current_level:
            logger.warning(f"Backpressure level: {self._current_level} → {level} (queue={depth_ratio:.1%})")
            self._current_level = level
            # Adjust token bucket rate
            new_rate = self.base_rate * multiplier
            self._bucket.rate = new_rate

        if multiplier == 0.0:
            return False, level

        return self._bucket.allow(), level

    def _get_level(self, ratio: float) -> tuple[str, float]:
        for lo, hi, name, mult in self.LEVELS:
            if lo <= ratio < hi:
                return name, mult
        return "BLACK", 0.0

    @property
    def level(self) -> str:
        return self._current_level

    @property
    def stats(self) -> dict:
        return {
            "level": self._current_level,
            "queue_depth": self.queue.size(),
            "queue_max": self.queue.MAX_QUEUE_SIZE,
            "queue_utilization": f"{self.queue.size() / self.queue.MAX_QUEUE_SIZE:.1%}",
            **self._bucket.stats,
        }


@dataclass
class ThroughputTracker:
    """Tracks rolling throughput over a sliding window."""
    window_seconds: float = 10.0
    _events: deque = field(default_factory=deque)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def record(self):
        now = time.monotonic()
        with self._lock:
            self._events.append(now)
            self._prune(now)

    def rate(self) -> float:
        """Jobs per second over the last window_seconds."""
        now = time.monotonic()
        with self._lock:
            self._prune(now)
            return len(self._events) / self.window_seconds

    def _prune(self, now: float):
        cutoff = now - self.window_seconds
        while self._events and self._events[0] < cutoff:
            self._events.popleft()
