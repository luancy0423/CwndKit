# Errors, streaming and durable outcomes

| Feedback | Ledger reason | Action |
|---|---|---|
| Known concurrency code with HTTP 429 | concurrency | model cooldown and adaptive window reduction |
| Known RPM/TPM code or ambiguous 429 | rate | account cooldown, explicit ambiguity in basis |
| 401/403, missing configured credential | credential_blocked | block account until explicit resume |
| 402 or recognized insufficient quota code | quota_blocked | block account until explicit resume |
| Connection loss, reset, header/idle timeout | network or incomplete | conservative unknown, retry only when replay-safe |
| 5xx | server | remote effects uncertain |
| 4xx parameter/context rejection | parameter | terminal failure |
| SSE error, premature EOF, oversized stream | incomplete | unknown, preserve partial-delivery evidence |
| Invalid response JSON or failed predicate | business | terminal business failure, healthy transfer |

Errors retain HTTP status, sanitized provider request ID when available, and a bounded classification basis. URLs, credential headers and provider error text are excluded from the ledger. A diagnostic export omits response bodies even when result retention is enabled. Use only public metadata for IDs, aliases and provider request IDs. JSONL manifests and stdout are application data. The default leaves original prompts and responses out of SQLite. Retain_results opts in to storing returned data. Request digests permit duplicate detection; hashes of predictable inputs are guessable.

Backoff draws uniformly between zero and min(cap, base × 2^(attempts−1)). A larger Retry-After value takes precedence. Both seconds and HTTP dates are supported. GET and HEAD are replayable by default. Other methods require replay_safe=true, including POSTs rejected by a transient error. The caller must arrange any provider-supported idempotency key or lookup inside its own integration. A logical ID alone provides local deduplication. Each charged attempt has its own token and history. Unknown attempts may incur duplicate charges even if a later attempt succeeds. The adapter records ambiguity for unclassified rate limits.

## Stream and cancellation

The managed client uses incremental UTF-8 decoding, accepts LF/CRLF/CR, skips heartbeat comments, joins multiline data with LF and requires the configured terminal event ([DONE] by default). Header arrival, first content-bearing data event (adapter-defined) and local close have separate timestamps or flags. An idle timeout watches network reads. Heartbeats can reset that timeout; the absolute deadline bounds the whole job, including admission and backoff. Delivery callbacks run inline, applying backpressure. After invoking a callback once, an interrupted attempt returns partial=true and suppresses automatic replay. Returning False from the callback closes the response. Task cancellation closes the managed transport before releasing the lease, records unknown if dispatch happened and re-raises cancellation. Repeat a lookup with the same job to read its metadata.

A returned custom coroutine must own all of its local work. During cancellation CwndKit retains an unresolved callback's lease until that coroutine finishes and records its eventual local close. Context shutdown waits for outstanding callbacks. Detached subprocesses, vendor threads and remote jobs require application-level completion evidence. Local closure can coexist with ongoing remote execution.

## Recovery boundary

One operating-system-backed exclusive SQLite lock on a sibling .owner database grants ledger ownership. An independent writer fails immediately. The owner records a UUID and periodic heartbeat. A fresh owner can reconcile after process exit, including when a long pause made the last heartbeat stale. Use local storage with reliable SQLite locking. Keep the database, WAL and owner file together while active.

| Last durable phase | Restart handling |
|---|---|
| queued | Original manifest supplies the payload again |
| reserved, before dispatch marker | Mark unused, refund the attempt and requeue |
| sent, including response received in memory | Mark unknown, leave charged, preserve the ID |
| received with durable receipt | Commit the stored result and persisted retry disposition |
| closed | Return cached outcome or resume a recorded queued retry |
| unresolved | Preserve remote uncertainty on owner exit |

Marking sent precedes actual socket transmission. A crash in between conservatively produces unknown. Lease tokens and phase guards reject stale commits. The account's rolling minute usage, attempt budget, retry count, token reservations and absolute deadline survive owner restart. Cooldowns and window sizes checkpoint to SQLite. Historical in-flight counts are last-owner snapshots until the new owner resets them during recovery; live broker status reports current process occupancy. All transactions finish before waiting on the network. Manifest replay after a crash requires the original inputs and ID. Retain unresolved and unknown outcomes for upstream reconciliation.

SDK and broker share these semantics. The broker centralizes transport across local processes. One ledger and one event loop define the scheduling domain. Distributed consensus, multi-host scheduling, provider billing guarantees, and automatic re-execution of crash-unknown work are outside v0.1.

## Broker lease expiry and timekeeping

A submitting process holds no upstream lease. The broker owns its HTTP task and enforces a finite deadline. An optional positive lease_ttl bounds each attempt from admission, including header and body waits. Expiry cancels and joins the local transport before releasing either slot. The receipt keeps remote execution unknown. The ledger records lease_expires in the owner's timeline. Cooperative custom SDK callbacks retain their separate unresolved-work contract.

Duration, backoff, idle decay and rolling limits use monotonic ticks. A persisted anchor keeps deadlines comparable across owners within the same Windows or Linux boot. A new boot resumes at the last recorded ledger observation, conservatively excluding unmeasurable downtime. Legacy ledgers use their last observation as the starting anchor on upgrade. HTTP-date headers require a single UTC conversion on receipt.
