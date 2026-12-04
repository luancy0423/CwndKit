---
name: cwndkit
description: Integrate CwndKit into async API batches or shared local workers, diagnose its SQLite ledger, and interpret adaptive windows, retry costs and crash recovery.
---

Trace one real task from producer to HTTP transport to validation and durable output. Search for AsyncClient, chat.completions, semaphore, gather, retry and stream. Identify which layer currently owns retries, deadlines and IDs. Inspect credential variable names without reading values.

Use one AdaptiveClient per event loop and ledger when the producer is a single process. Route independent workers to the same broker when they share quota. Adapt [the integration template](assets/integration.py) at the existing call site. Preserve the application's validator and task ID. Name endpoint, account and model with public aliases. Keep long and short work in separate workload_class values. Select a conservative token upper bound when TPM or token budgets are enabled.

Set inner SDK retries to zero. A managed request covers receipt and closure of the entire stream. For a wrapped coroutine confirm that returning or raising means its local work has ended. Keep POST replay_safe false unless the caller can justify every replay including an ambiguous delivery.

Exercise the existing pipeline against cwndkit mock. Run cwndkit status and cwndkit diagnose. Compare budget.attempts with source task count, then inspect changes, queue wait, latency and retry rate. For a blocked account, repair its credential or quota, then run resume-resource for that scope before admitting new work. For a crash, replay the original manifest with recover. Preserve unknown IDs and investigate upstream receipts before authorizing replacement work.

Check that two submissions of one ID consume one attempt and that cancellation closes a local stream. Report the tested path, remaining budget, any unresolved executions and observed throughput. Use the package controller for all admission decisions.
