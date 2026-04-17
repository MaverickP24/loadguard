# LOADGUARD 🛡️
### High-Performance Load Balancing & System Resilience Engine

LoadGuard is a robust task processing and rate-limiting system designed to handle high-volume traffic spikes without losing progress or duplicating work. It combines atomic transaction semantics with multi-level backpressure control to ensure system stability even under extreme stress.

---

## 🚀 Quick Start

### 1. Setup Environment
```bash
# Create and activate virtual environment
python3 -m venv .venv
source .venv/bin/activate  # macOS/Linux
# .venv\Scripts\activate   # Windows

# Install dependencies
pip install -r requirements.txt
```

### 2. Launch the Engine
```bash
python run.py
```
Visit the **Live Dashboard** at [http://localhost:8000](http://localhost:8000)

---

## 🏗️ Core Architecture

LoadGuard operates as a layered pipeline:

1.  **Intake Layer (FastAPI)**: Validates incoming requests, checks for duplicate `job_id`s, and enforces token-bucket rate limits.
2.  **Persistence Layer (SQLite WAL)**: Uses atomic `BEGIN IMMEDIATE` transactions to ensure jobs are durably enqueued before acknowledgment.
3.  **Backpressure Controller**: Monitors queue depth in real-time and dynamically throttles the Intake Layer to prevent memory exhaustion.
4.  **Worker Pool**: A multi-threaded execution engine that claims jobs using atomic `UPDATE...WHERE` locks, ensuring **exactly-once** processing.
5.  **Watchdog & DLQ**: Automatically recovers jobs from crashed workers and moves persistently failing jobs to the Dead Letter Queue (DLQ).

---

## 🛠️ Guarantees

-   **Exactly-Once Execution**: Atomic row-level locking ensures no two workers ever process the same job.
-   **Zero Dropped Jobs**: Every job accepted with a `202` response is guaranteed to be persisted and eventually processed.
-   **Intelligent Throttling**: The system shifts through four health levels (Green → Yellow → Red → Black) as load increases, gracefully shedding load when necessary.
-   **Idempotent Intake**: Clients can safely retry submissions using the same `job_id` without creating duplicates.

---

## 📊 Live Monitoring

The built-in dashboard provides a flight-deck view of the system:
- **Throughput over Time**: Real-time line graph of jobs/second.
- **Worker Heatmap**: Visual activity bars for every thread in the pool.
- **Backpressure Banner**: Immediate visual feedback on system health and throttling state.
- **Atomic Event Log**: Real-time stream of system events (re-queue, DLQ moves, rate-limiting hits).

---

## 🧪 Testing & Verification

### Generate Load
Simulate high-traffic spikes to see the backpressure in action:
```bash
python scripts/load_gen.py
```

### Run Unit Tests
```bash
pytest tests/
```

---

## 🐚 Troubleshooting

### Python 3.14+ Compatibility
If you encounter build errors for `pydantic-core` on early-access Python versions:
```bash
export PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1
pip install -r requirements.txt
```

### Port Conflicts
If port `8000` is already in use:
```bash
lsof -ti:8000 | xargs kill -9
```

---

*LoadGuard — Built for resilience.*
