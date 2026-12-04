# v0.1.0 release checkpoint

The public contract runs from Job and ResourceKey through AdaptiveClient.request to RequestResult. The embedded controller and loopback broker use the same admission and ledger code.

## Local verification

Windows x64 CPython 3.12.7. The regression suite exercises real listeners, a virtual controller clock, forced worker exits, late commit tokens, socket closure, callback settlement, shared budgets, fairness and CLI manifest replay. Each source distribution and wheel was installed into an independent virtual environment with the pinned runtime dependencies. An invocation outside the checkout imported the installed package. The wheel demo completed all 180 jobs and recorded growth, decrease, half-open probes and recovery. Independent Python and Node processes completed exactly two attempts with a shared peak concurrency of one. The crash example returned an unknown POST after restarting its worker; the upstream saw only one submission.

Three seeds, two workloads and five policies produced 30 observations. Raw observations, the plot and its interpretation are under benchmarks. Local tests, demos and benchmarks used loopback services. The paid smoke entry point is opt-in.

## Diagnosed issues

The first heartbeat/deadline regression surfaced CancelledError from transport cleanup after the logical timeout. Managed work now runs in its own task, which the owner cancels and joins before returning the slot. Deadline and caller cancellation have distinct ledger outcomes. A concurrency probe initially woke every queued waiter. The dispatcher now grants individual futures across eligible groups. A Windows sdist install hit a read-only global pip cache; a clean install with --no-cache-dir built successfully in the temporary cache.

## Release recovery

The preflight public lookups returned HTTP 404 for the target GitHub repository and PyPI project. Git authentication verified the intended GitHub account. The local MIT license names Chengyu Luan. The release commands and account recovery entry point are in docs/release.md. Use the release tag, asset checksums and GitHub Actions record for the published state. Package-index publication is a separate operation.
