# Loopback performance

Each cell below is the median successful jobs per second over three runs on Windows x64, CPython 3.12.7, using the pinned HTTPX/aiohttp environment. Each run submitted 120 jobs. A point in the plot represents one seed (7, 23 or 41). The black line is the median. Every logical job finished successfully across the 30 runs. No run produced an unknown outcome.

| Strategy | Changing capacity | Mixed short JSON and long SSE |
|---|---:|---:|
| Serial | 17.3 | 11.1 |
| Fixed 4 | 57.7 | 40.2 |
| Fixed 16 | 67.4 | 56.0 |
| Fixed 16 with backoff | 65.1 | 56.9 |
| CwndKit batch | 54.9 | 48.0 |

On the changing-capacity workload, batch reached about 95% of fixed-4 median throughput and incurred 29 retries across the three runs, compared with 81 for fixed 4. On the mixed workload, batch surpassed fixed 4 by about 19%. Fixed 16 finished faster at the median in both workloads. All three mixed-workload adaptive trials had zero 429s, even when the controller explored windows above 16. A window represents permission to send; the runtime can bottleneck before the mock server sees that many concurrent handlers.

![Individual seed throughput and adaptive model window trajectories](results/summary.png)

## Reproduce

The figure records the v0.1.0 measurements. To regenerate raw.json, raw.csv and a new figure with the current checkout, run:

```sh
cwndkit benchmark --count 120 --out benchmark-results
python -m pip install matplotlib==3.9.2
python benchmarks/plot.py benchmark-results
```

The simulator uses an ephemeral loopback socket with a fresh server, client and in-memory SQLite ledger per trial. The timed interval runs from batch submission through final job completion and excludes client construction. It measures transport plus scheduling/ledger overhead in memory. File-backed WAL durability, external network latency and real provider queues change performance.

All policies receive the same ordered requests for each seed and the same 480-attempt / 360-retry budgets. Serial, fixed 4 and fixed 16 retry eligible errors immediately. The backoff and adaptive policies allow four attempts with full jitter, base 80 ms and cap 500 ms. Adaptive starts at four slots and uses a 120 ms evaluation interval and cooldown for this compressed timeline. Seeded delays and jitter are repeatable; OS scheduling and wall-clock timings vary. Policy order is fixed and measurements do not correct for order effects.

Changing capacity follows 16 slots at first arrival, 3 from 450 ms, and 12 from 1 s. Mixed capacity stays at 16. All jobs receive uniformly distributed 25–55 ms pre-header delays. One quarter of mixed-workload jobs additionally waits 120 ms between SSE fragments. Each new handler above capacity receives 429.

The locally generated raw.csv contains elapsed seconds, successful throughput, success rate, 429 fraction of attempts, retries, end-to-end P95 seconds, unknown results, charged attempts and reported tokens. The locally generated raw.json additionally retains each window history. All measurements and seed observations are included without smoothing, exclusions or imputation.
