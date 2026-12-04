# Window controller

A job enqueues in its group. The dispatcher rotates eligible groups after each admission and visits requests in arrival order within a group, skipping temporarily blocked resources. Every attempt acquires both endpoint/account and endpoint/account/model windows plus global pool capacity. Queued input has a configurable bound. Direct SDK calls over that bound receive queue_full and can resubmit the same ID. CLI manifest ingestion waits for earlier work to finish.

| Config | Default | Meaning |
|---|---:|---|
| strategy | batch | batch doubles, steady adds one, fixed holds its initial size |
| initial / interval / min_samples | 4 / 30 s / 2 | startup slots, evaluation period, completed healthy transfers |
| cooldown | 1 s | minimum adaptive probe delay after congestion |
| max_concurrency | null | optional user ceiling |
| pool / queue | 100 / 512 | shared transport pool and pending admissions |
| rpm / tpm | null | per-account rolling 60-second admission limits |
| deadline / queue_timeout | 180 / 60 s | logical lifetime and maximum single wait |
| headers_timeout / idle_timeout | 30 / 30 s | connect/header wait and network inactivity |
| max_bytes | 8388608 | per-event or buffered-response limit in bytes |
| retry.attempts / base / cap | 3 / 0.25 s / 15 s | per-job attempts and exponential jitter parameters |
| budget.attempts / retries | 10000 / 1000 | cumulative charged attempts and replacement attempts |
| budget.tokens | null | token reservation ceiling across the ledger |

A healthy response, including a business validation failure, updates the account and model controllers. With pending demand and enough completions after the interval, a batch window can double. Growth is capped by demand and effective pool capacity. Startup capacity uses the optional ceiling, configured pool, available physical memory estimate and POSIX file descriptor limit when available. Windows uses GlobalMemoryStatusEx. These are startup estimates. A process can encounter later memory pressure or per-user limits.

The controller records queue wait, recent completion count and successful transport throughput. It compares P95 durations within workload_class across evaluation periods. A tail increase above 50% alongside throughput growth of 5% or less, or more than one observed failure per four healthy completions, holds exploration for that evaluation. The thresholds are heuristics. Keep request lengths comparable within each class. Window-level samples accumulate across business stages. Status throughput counts successful business results over the trailing 60 seconds, with zero-filled startup time. Status latency percentiles cover attempts completed in that interval. Benchmark P95 measures full job latency including queue wait.

Explicit concurrency feedback halves the adaptive model window. The lease captures a generation number. Only the first congestion response from that generation can reduce it. Rate feedback cools the account, preserving its concurrency setting. A single probe resumes admission after cooldown. Network, truncated-stream and server faults can also open the adaptive model circuit. Fixed mode retains its configured window for baseline comparisons. Retry-After applies to eligible retries; rate cooloffs also affect sibling callers.

TPM reserves the user's token estimate per admission. Supply a provider-aware upper bound including expected output. A provider reporting more than reserved can push actual usage past budget. Actual usage replaces the reservation in ledger accounting. Missing usage stays in an unsettled estimate. Set budget.prices_per_million to a mapping from model alias to blended price per million tokens for estimates in the chosen currency. Pricing is user-supplied and excludes separate input/output rates, caching discounts and provider billing reconciliation.

Growth also requires the window to have been filled in the evaluation interval. Sparse arrivals or backlog behind another quota do not validate additional slots. After idle_decay seconds without in-flight work (default 300), the next admission reduces an enlarged adaptive window to its initial size and clears stale measurements. Fixed windows keep their configured size. Both Retry-After and retry-after-ms set cooldown floors; concurrent feedback retains the longest outstanding floor.
