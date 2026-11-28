# FlowForge benchmark

Start the Compose stack with two workers and install k6. From the repository root, run:

```powershell
$env:FLOWFORGE_API_KEY = '<demo tenant key from .local/compose.env>'
$env:FLOWFORGE_VUS = '5'
$env:FLOWFORGE_ITERATIONS = '25'
New-Item -ItemType Directory -Force benchmark-results
k6 run --summary-export benchmark-results/summary.json --out json=benchmark-results/samples.json benchmarks/workflow-runs.js
```

The benchmark submits the four-task order DAG, polls for terminal status and records workflow completion rates and end-to-end latency. Use the iteration rate and four successful tasks per completed run to estimate tasks per second. The latency includes the 250 ms observation interval. Use `-CrashWorker` from the demo script to inspect recovery separately from steady-state workload.

When saving results, record the JDK, CPU, memory, Docker resource limits, database and broker versions, worker count, concurrency, input size and observed queue backlog. Report throughput, p50/p95/p99, errors and the raw samples. The initial plan's targets are hypotheses and have no measured values here.
