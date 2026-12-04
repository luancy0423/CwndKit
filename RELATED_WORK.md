# Related work

TCP slow start and multiplicative decrease motivate the shape of the batch policy and generation-based handling of one congestion wave. CwndKit controls complete application requests with independent account and model constraints. Its signals include explicit provider errors and completed streams. [RFC 5681](https://www.rfc-editor.org/rfc/rfc5681)

HTTP 429 signals excessive request volume and can carry Retry-After. Providers vary in how they distinguish simultaneous work, minute limits and billing failures. Our adapter records the basis for its choice and preserves ambiguous classifications. [RFC 6585](https://www.rfc-editor.org/rfc/rfc6585)

Netflix concurrency-limits uses latency measurements to infer concurrency limits. CwndKit groups latency samples by work class and combines tail changes with completion throughput, explicit rejections and backlog. The included algorithm is a small independent implementation. [Netflix concurrency-limits](https://github.com/Netflix/concurrency-limits)

AWS SDK adaptive retry combines retry budgeting with client-side request rate control. Resource scope affects which requests share throttling. CwndKit also tracks stream leases, process ownership and durable ambiguous deliveries. Full jitter disperses concurrent retry attempts, while retry safety depends on the operation's side effects. [AWS SDK retry behavior](https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html) · [AWS Builders' Library](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/)

A semaphore is sufficient when service capacity is known and stable. A retry decorator can wrap a transient failure. Combining them requires choosing where permits end, who owns retries and what survives process exit. CwndKit packages those decisions for async batches and supplies a loopback test service for integration.

## Components

The runtime uses Python asyncio and sqlite3, HTTPX for managed client transport (BSD-3-Clause), and aiohttp for the local server (Apache-2.0 AND MIT in the validated distribution). Packages keep their upstream licenses and are installed as dependencies. Matplotlib is an optional development dependency for rendering the benchmark plot. The project includes its own MIT-licensed implementation, examples and documentation.
