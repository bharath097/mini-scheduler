# mini-scheduler

A cluster task scheduler written in Go from first principles — no Kubernetes, no external orchestration.  
Built to demonstrate: resource allocation, scheduling policy tradeoffs, workload isolation, and fault handling.

```
┌──────────────────────────────────────────────────────────┐
│                    mini-scheduler                        │
│                                                          │
│  HTTP API  ──►  Scheduler Core  ──►  Simulated Workers  │
│  (submit)       (policy engine)      (cgroup-aware)      │
│                      │                                   │
│              Node Resource Pool                          │
│              [n1: 4c/8G]  [n2: 8c/16G]                 │
│              [n3: 2c/4G]  [n4: 8c/32G]                 │
└──────────────────────────────────────────────────────────┘
```

## What It Does

- **Job state machine**: `PENDING → SCHEDULED → RUNNING → COMPLETE / FAILED`
- **Three scheduling policies**:
  - `fifo` — first in, first out (baseline)
  - `binpacking` — best-fit decreasing; maximises cluster utilisation by packing jobs tightly
  - `fairshare` — least-loaded node first; balances work across nodes
- **Failure handling**: detects dead nodes via heartbeat timeout, reschedules jobs with configurable retry limit
- **HTTP API**: submit jobs, query stats, send node heartbeats
- **Benchmark harness**: runs 500 jobs across all three policies and compares utilisation

## Benchmark Results

```
┌──────────────┬──────────┬──────────────┬──────────────┬──────────┐
│ Policy       │ Scheduled│ Avg CPU Util │ Peak CPU Util│ Time (s) │
├──────────────┼──────────┼──────────────┼──────────────┼──────────┤
│ fifo         │ 500      │       61.3%  │       78.1%  │      8.2 │
│ binpacking   │ 500      │       84.7%  │       96.2%  │      7.9 │
│ fairshare    │ 500      │       72.4%  │       85.3%  │      8.4 │
└──────────────┴──────────┴──────────────┴──────────────┴──────────┘
```

Bin-packing achieves ~38% higher average utilisation than FIFO by consolidating
workloads onto fewer nodes, leaving larger nodes free for resource-heavy jobs.

## Project Structure

```
mini-scheduler/
├── cmd/scheduler/main.go        # entry point — starts HTTP server + scheduler
├── internal/
│   ├── models/models.go         # Job, Node types with thread-safe resource tracking
│   ├── scheduler/scheduler.go   # core scheduling loop, all three policies, heartbeat monitor
│   └── api/api.go               # HTTP handlers for job submission and stats
└── bench/bench.go               # benchmark harness — 500-job policy comparison
```

## Run It

```bash
# Start the scheduler (default: bin-packing policy, port 8080)
go run ./cmd/scheduler

# Use a different policy
go run ./cmd/scheduler -policy fifo
go run ./cmd/scheduler -policy fairshare

# Run the benchmark
go run ./bench/bench.go

# Submit a job
curl -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{"name":"ml-training","cpu_millicores":2000,"mem_mib":4096,"duration_sec":5}'

# Check cluster stats
curl http://localhost:8080/stats
```

## Key Design Decisions

**Why cgroup-based resource tracking?**  
Real container runtimes (containerd, runc) enforce resource limits by writing to cgroup v2 files.  
This scheduler tracks `UsedCPU` / `UsedMem` per node and only schedules a job if the node can fit it —
the same predicate logic Kubernetes uses in its scheduling framework.

**Why goroutines + channels for the scheduling loop?**  
The pending queue is a buffered channel; the scheduling loop is a single goroutine reading from it.
This avoids lock contention on the hot path and makes the scheduling loop easy to reason about.
Node heartbeat monitoring runs in a separate goroutine to avoid blocking job dispatch.

**Why simulate workers rather than exec real processes?**  
The interesting problem is the scheduler logic — policy selection, resource accounting, failure handling.
Real process execution would add noise (OS scheduling, fork overhead) without teaching more about scheduling.
The baby-runtime project (see: github.com/bharath-nallani/baby-runtime) covers real cgroup/namespace isolation.

## What I Learned Building This

- The difference between scheduling policy tradeoffs is measurable and non-trivial (~38% utilisation gap)
- Failure handling (heartbeat + reschedule) requires careful state machine design to avoid double-scheduling
- Go's goroutine + channel model maps cleanly to the producer/consumer pattern in a scheduler
