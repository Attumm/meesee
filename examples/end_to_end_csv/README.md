# End-to-End CSV Pipeline (`Scheduler` -> `Workers` -> `Collector`)

This example demonstrates a complete distributed Meesee pipeline split across three independent node scripts that can run in separate terminals, containers, or machines sharing a Redis/Valkey instance:

```text
  tasks.csv
      │
      ▼
┌────────────────┐   RPUSH csv_pipeline:tasks   ┌─────────────────┐
│  scheduler.py  │ ───────────────────────────▶ │                 │
└────────────────┘                              │  Redis / Valkey │
                                                │                 │
┌────────────────┐   BLPOP csv_pipeline:tasks   │                 │
│   workers.py   │ ◀─────────────────────────── │                 │
│  (N processes) │ ───────────────────────────▶ │                 │
└────────────────┘  RPUSH csv_pipeline:results  │                 │
                                                │                 │
┌────────────────┐  BLPOP csv_pipeline:results  │                 │
│  collector.py  │ ◀─────────────────────────── └─────────────────┘
└────────────────┘
      │
      ▼
  output/results_batch_001.csv
  output/results_batch_002.csv
  output/results_batch_003.csv
```

## Components

1. **[`scheduler.py`](./scheduler.py) (`@box.produce`)**: Streams rows from [`tasks.csv`](./tasks.csv) lazily using `csv.DictReader` (`yield row` -> constant memory even on very large CSV files) and pushes each row as a JSON task into `csv_pipeline:tasks`.
2. **[`workers.py`](./workers.py) (`@box.worker_producer`)**: Runs long-lived multiprocessing workers consuming `csv_pipeline:tasks`, computing `amount_cents` and a SHA-256 `checksum` per row, tagging the `worker_id` that processed it, and forwarding results to `csv_pipeline:results`.
3. **[`collector.py`](./collector.py) (`@box.collector`)**: Continuously collects processed items from `csv_pipeline:results` up to `--batch-size` items (or `--wait` seconds for partial batches) and writes numbered CSV files (`output/results_batch_001.csv`, `output/results_batch_002.csv`, ...).

---

## Running Locally (3 Terminals — Continuous Streaming Mode)

Start Redis if not already running:
```bash
docker run --name some-redis -p 6379:6379 -d redis
```

**Terminal 1 — Start the Worker Node (4 worker processes, runs continuously):**
```bash
python examples/end_to_end_csv/workers.py --workers 4
```

**Terminal 2 — Start the Collector Node (writes up to 5 rows per CSV batch file):**
```bash
python examples/end_to_end_csv/collector.py --batch-size 5 --wait 3
```

**Terminal 3 — Run the Scheduler Node to feed `tasks.csv` (run once or repeatedly):**
```bash
python examples/end_to_end_csv/scheduler.py --input examples/end_to_end_csv/tasks.csv
```

Inspect the generated batch files in `examples/end_to_end_csv/output/`:
```bash
ls -la examples/end_to_end_csv/output/
cat examples/end_to_end_csv/output/results_batch_001.csv
```

*(Press `Ctrl+C` in Terminal 1 and Terminal 2 to stop the long-lived worker and collector nodes gracefully.)*

---

## Running Across Multiple Machines

Point each node to your shared Redis/Valkey host via `REDIS_HOST` and `REDIS_PORT`:

```bash
# On Worker Machine(s):
REDIS_HOST=10.0.0.10 REDIS_PORT=6379 python workers.py --workers 8

# On Collector Machine:
REDIS_HOST=10.0.0.10 REDIS_PORT=6379 python collector.py --output-dir /data/results --batch-size 100

# On Scheduler Machine:
REDIS_HOST=10.0.0.10 REDIS_PORT=6379 python scheduler.py --input /data/incoming/jobs.csv
```

---

## Finite Batch Mode (Auto-Stop When Queue Is Idle)

Pass `--wait <seconds>` to `workers.py` and `--stop-when-idle` to `collector.py` when running as a finite cron/CI batch job rather than continuous daemons:

```bash
python examples/end_to_end_csv/scheduler.py
python examples/end_to_end_csv/workers.py --workers 4 --wait 1
python examples/end_to_end_csv/collector.py --batch-size 5 --wait 1 --stop-when-idle
```
