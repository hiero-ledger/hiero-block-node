# API Throttling and Admission Control Design

## Table of Contents

1. [Purpose](#purpose)
2. [Goals](#goals)
3. [Terms](#terms)
4. [Entities](#entities)
5. [Design](#design)
6. [Diagram](#diagram)
7. [Configuration](#configuration)
8. [Metrics](#metrics)
9. [Exceptions](#exceptions)
10. [Acceptance Tests](#acceptance-tests)
11. [Acceptance Evidence](#acceptance-evidence)

## Purpose

The Block Node exposes several gRPC APIs with very different resource profiles: `publishBlockStream` (block ingest
from consensus nodes), `subscribeBlockStream` (long-lived streaming reads), `getBlock` (on-demand reads, cheap for
recent blocks and comparatively expensive for historical ones), and lightweight status and roster APIs
(`serverStatus`, `serverStatusDetail`, `getAddressBook`, `getTssData`).

Without admission control, a burst of read traffic (many concurrent subscribers, or a spike of `getBlock` requests
against historical blocks) can consume a disproportionate share of node resources (CPU, memory, disk I/O and
connection capacity) and delay the publish path. This document describes the admission-control layer: a node-wide
concurrency ceiling on each read API, plus a shared safeguard that protects the block-storage read path from
concurrent-read overload regardless of which API triggered the read.

![The problem: without admission control on the read APIs, contention can delay the publish path](../../assets/api/api-throttling-problem.svg)

## Goals

1. Cap the number of in-flight calls of each read API across the whole node, so no API can take more than its share of
   the node's capacity.
2. Protect the shared backend block-storage read path from concurrent-read overload, independent of and complementary
   to the per-API ceilings.
3. Fit on top of the Block Node's existing gRPC service layer (`ServiceInterface`), without coupling the mechanism to a
   specific web server (Helidon, Netty, etc.).
4. Favor a small number of simple, proven mechanisms over a complex adaptive system.
5. Be performant: admission control must not become a meaningful source of latency or resource use itself, and must
   not touch the publish path it exists to protect. See [Performance](#performance).

**Non-goals for this iteration:**

- **Throttling `publishBlockStream`.** This work exists to protect the ingest path from contention caused by other
  APIs, not to constrain it further. Protection against a misbehaving publisher is a separate concern.
- **Fairness between clients.** The node does not limit one client relative to another. See
  [Why not per-client limits](#why-not-per-client-limits) for the decision and the accepted trade-off.
- **Fully adaptive, self-tuning limits.** A closed-loop controller that discovers sustainable throughput is a possible
  future evolution if static limits prove insufficient, but it is materially more complex to build and operate. Load
  testing ([#3534](https://github.com/hiero-ledger/hiero-block-node/issues/3534)) sets the static defaults first.
  [Read ceilings that follow the ingest rate](api-throttling-ingest-rate.md) measures what each read costs as the
  ingest rate changes, and designs a subscription ceiling that follows it.
- **Priority-aware throttling.** Giving some clients precedence over others needs a trustworthy client identity, which
  the node does not have.

## Terms

- **Admission control**: deciding, at the point a call or stream is opened, whether to accept it now or reject it
  immediately.
- **Node-wide ceiling**: the maximum number of calls of one method in flight at once, across every client.
- **Concurrency permit**: a slot representing one in-flight call or session against a ceiling, acquired on admission
  and released when the call ends.
- **Permit hold limit**: the age after which a permit that was never released is force-released by the permit reaper.
  `0` means never.
- **Bulkhead**: a bounded pool of permits that caps how many callers can use a shared resource at once, independent of
  which API they came through.

## Entities

### `ConcurrencyLimit`

A record of one method's limits: `maxConcurrent` (the node-wide ceiling) and `maxPermitHoldSeconds` (the permit hold
limit). It refuses a ceiling below 1 or a negative hold limit.

### `ThrottleSpec`

Implemented by a plugin's `ServiceInterface` to opt that service into admission control. Its one method,
`concurrencyLimits()`, returns a `ConcurrencyLimit` per method name. A method with no entry is not throttled. An empty
map means the plugin's configuration turned throttling off (as `subscriber.throttleEnabled=false` does), and the
registration log says so.

### `ThrottleExempt`

A marker a plugin's `ServiceInterface` implements to declare that it is deliberately not throttled
(`publishBlockStream`). Registration logs every gRPC service as throttled, exempt, or neither; neither logs a WARNING,
since an admission-control gap is more likely an oversight than a choice.

### `GlobalConcurrencyGate`

The node-wide ceiling for one method. It reserves with a lock-free compare-and-swap loop, so concurrent callers can
never collectively overshoot the ceiling, and tracks every admitted permit until it is released, so the permit reaper
can find permits held past the hold limit. Releasing a permit is idempotent.

### `ThrottledServiceInterface`

The admission decorator: a wrapper around a plugin's `ServiceInterface` with one `GlobalConcurrencyGate` per limited
method. It admits or rejects each call in `open()` and releases the permit when the call ends.

### `PermitReapable` and the permit reaper

`ThrottledServiceInterface` implements `PermitReapable`, so the registration point can run one periodic reaper over
every throttled service. The reaper runs about twice per smallest non-zero hold limit across the registered services,
and never faster than once a second. It starts only when a registered service has a hold limit above 0.

### `BlockReadBulkhead`

A single, shared, bounded permit pool protecting the block-storage read path. It protects the resource itself,
independent of which API is reading from it.

### How the entities relate

![Class relationships for the admission-control types](../../assets/api/api-throttling-entities.svg)

A plugin reads its ceilings from the node-level `GlobalThrottleConfig` (`throttle.global`) and returns them through
`ThrottleSpec`. `ServiceBuilderImpl`, which already sees every service registration, wraps each `ThrottleSpec` service
in a `ThrottledServiceInterface` and registers the wrapper in place of the raw service.

## Design

![Overall approach: Component A admits or rejects at the API boundary; Component B protects the shared block-storage read path independent of which API triggered the read; publishBlockStream bypasses both](../../assets/api/api-throttling-architecture.svg)

### Where admission control attaches

Every gRPC service implemented by this project's plugins is a PBJ `ServiceInterface`, and every call to any of them
(unary or streaming) passes through exactly one method:

```java
Pipeline<? super Bytes> open(Method method, RequestOptions options, Pipeline<? super Bytes> responses)
```

The admission decorator wraps a plugin's `ServiceInterface` before it is registered with the server and decides
synchronously inside `open()`, before the plugin's own `open()` is called. The plugin's business logic never runs for a
rejected call. Because the decorator sits at the `ServiceInterface` level rather than inside a specific web server's
request-routing layer, the mechanism does not depend on which web server hosts the gRPC service.

### Component A: node-wide admission

![Component A's admission decision: a method with a ceiling is admitted only if its ceiling has room](../../assets/api/api-throttling-admission-decision.svg)

Each limited method has its own ceiling, its own share of the node's capacity: `serverStatus` filling up never affects
`getTssData`. For a call to a limited method, the decorator reserves a permit on that method's gate. If the ceiling is
already reached, the call is rejected with `RESOURCE_EXHAUSTED` (see [Exceptions](#exceptions)) and the plugin is never
invoked. Otherwise the call is admitted and holds its permit until it ends. A call to a method with no ceiling passes
straight through.

**Concurrency-permit lifecycle.** The decorator must release a call's permit exactly once, whenever the call ends,
and "the call ends" is not signaled the same way for every RPC shape. The permit is attached to the *outgoing*
`responses` pipeline (the pipeline passed into `open()`), not the pipeline `open()` returns. For a server-streaming call
such as `subscribeBlockStream`, the client sends one request and then half-closes its side almost immediately. That
does not mean the call is finished: the server may keep streaming responses for a long time. The `responses` pipeline's
`onComplete` and `onError` fire when the call actually ends, on normal completion, on a business-logic error or on a
deadline, for unary and streaming calls alike, **with one confirmed exception, below.** The release needs its own
single-fire guard regardless, since more than one of those signals can arrive for the same call. If the plugin's
`open()` throws, PBJ answers the call itself and never completes the pipeline handed in, so the decorator releases the
permit before rethrowing.

**Known gap: cancellation of an idle, half-closed streaming call is not detected promptly.** Once a server-streaming
call's client has half-closed and the call is otherwise idle, which is the common case for `subscribeBlockStream`
waiting on a not-yet-published block, a later client cancellation or disconnection does **not** trigger
`onComplete`/`onError` on the `responses` pipeline. This is a confirmed limitation of the underlying PBJ/Helidon
transport stack, verified with a minimal repro free of Block Node code, not a defect in the decorator. The permit is
then released reactively: when the plugin next writes to the dead pipeline and the write fails, when the subscriber's
idle session limit (`subscriber.idleSessionTimeoutSeconds`) closes the session, or, if neither happens, when the
connection's own `idleConnectionTimeoutMinutes` reaper closes the socket. The accounted total never exceeds the
ceiling, but a phantom permit reduces the capacity available to real clients while it is held. Tracked in
[#3825](https://github.com/hiero-ledger/hiero-block-node/issues/3825); the upstream issue is
[pbj#977](https://github.com/hashgraph/pbj/issues/977), with a fix proposed in
[pbj#1064](https://github.com/hashgraph/pbj/pull/1064).

How long a phantom permit is held depends on what the cancelled session was waiting for:

| The cancelled subscription was               | Its permit is released                                                                                  |
|:---------------------------------------------|:--------------------------------------------------------------------------------------------------------|
| live, at the newest block                    | at the next block, when the write fails: one block interval                                             |
| waiting for a future start block             | when that block arrives or the idle session limit ends it, whichever is first (at most the limit + 10%) |
| catching up while every read permit is taken | when it next gets a read permit and writes                                                              |
| on a node that receives no new blocks        | by the idle session limit, within the limit + 10%                                                       |

The bound end to end is tested (`cancelledIdleSubscriptionReleasedWithinIdleLimit`). The risk is lost capacity, not a
new attack: a client that wants to hold slots can already keep subscriptions open, and a phantom permit holds no read,
CPU or send buffer, only its slot. The levers are the idle session limit, `subscriber.maximumFutureRequest` (how far
ahead a subscription may wait) and connection limits at the edge.

**Reaping leaked unary permits.** A unary call whose completion signal never arrives (for example, its connection
dropped mid-request) would hold its permit forever. Unary methods therefore have a permit hold limit
(`throttle.global.unaryMaxPermitHoldSeconds`, default 60 s): the reaper force-releases any permit held longer. This only
corrects the throttle's accounting; the call itself is untouched, and a late real completion after a reap is a no-op.
A sustained non-zero `throttle_permits_reaped` rate means calls are abandoned without completing.

**When a subscription releases its permit.** Subscriptions have a hold limit of `0`: they have no fixed length, so
reaping would free the slots of live sessions. The permit is released when the call ends:

| The call ends by                                                | Release                                                                                                              |
|:----------------------------------------------------------------|:---------------------------------------------------------------------------------------------------------------------|
| normal completion, or an invalid request                        | the session completes the response                                                                                   |
| a failed send                                                   | PBJ fails the response                                                                                               |
| the client's deadline                                           | PBJ fails the call; the session ends too ([#4196](https://github.com/hiero-ledger/hiero-block-node/issues/4196))     |
| a client cancel or reset that reaches the node                  | PBJ completes the call; the session ends too ([#4196](https://github.com/hiero-ledger/hiero-block-node/issues/4196)) |
| the idle session limit (`subscriber.idleSessionTimeoutSeconds`) | the session closes with `SUCCESS`                                                                                    |
| the node stopping                                               | every session closes with `SUCCESS`                                                                                  |
| a cancel that never reaches the node                            | late: see the known gap above                                                                                        |

The subscriber logs a WARNING at startup if throttling is on and the idle session limit is off, since the idle limit is
what bounds the last row.

**One ceiling per method, whatever the request asks for.** `getBlock` and `subscribeBlockStream` each have one ceiling
for every call, live or historical. A subscription is admitted once, by its open, so one that starts 500,000 blocks back
takes one permit like one that starts at the tip.

**Accepted trade-off: a ceiling counts calls, not their cost.** Measured, a read is CPU-bound, not storage-bound: the
node decompresses the block, re-encodes it and, for most clients, gzip-compresses it, and the call keeps about one core
busy until it is sent. Component B bounds only the storage read. So the `getBlock` ceiling is sized as the number of
cores the node can spend on reads, and it bounds that work. A live subscription is cheap, about 2% of a half Tier 1
server's CPU at 10,000 TPS, but a subscription catching up streams stored blocks as fast as its client reads and keeps
about one core busy, and the subscription ceiling counts both the same. Many subscriptions catching up at once can
therefore slow ingest, up to one core per session catching up, never more sessions than the ceiling. The levers are a
lower subscription ceiling on nodes that serve many catch-up clients, and catch-up connection limits at the edge; see
[Tuning admission control](../../block-node/operations/tuning-admission-control.md#limits-and-their-bounds).

**Node-wide ceilings and HTTP/2 `maxConcurrentStreams`.** `server.http2.maxConcurrentStreams` (default 100) limits the
concurrent streams on one HTTP/2 connection, not on the node, so it is independent of the node-wide ceilings: the
throttle bounds calls across every connection, and the HTTP/2 limit bounds one connection. They are not validated
against each other. The server advertises the limit in its HTTP/2 settings, so a compliant gRPC client queues streams
past it on that connection instead of opening them. A client that ignores the setting has the whole connection closed
(GOAWAY) by the server, before the throttle sees those calls. A client that needs more concurrent calls than the limit
must spread them over several connections.

### Component B: shared backend block-read bulkhead

![Component B: getBlock and subscriber catch-up reads share one bounded permit pool guarding block storage](../../assets/api/api-throttling-bulkhead.svg)

Component A limits *admission*: how many calls of each method can be outstanding. It says nothing about whether the
node has spare capacity to serve them right now, and that capacity is shared across APIs: both `getBlock` and a
subscriber catching up on historical blocks read from the same block storage. A ceiling on `getBlock` alone would
leave that shared resource unprotected against combined load from both call paths.

Component B is a single, bounded pool of permits guarding every read against block storage
(`blockReadBulkhead.permits`, default 10):

- `getBlock` acquires a permit without waiting. If none is available, the call fails with `RESOURCE_EXHAUSTED`, since
  this is a single request-response exchange from the client's point of view.
- A `subscribeBlockStream` session catching up on historical blocks acquires a permit with a brief bounded wait
  instead. A session is a standing resource whose purpose is to keep running; ending it over one moment of saturation
  is worse than a short internal delay. The wait is a fixed 100 ms and is not configurable; a session that gets no
  permit in that time tries again on its next pass instead of failing. This wait is internal scheduling for
  already-admitted work and never affects Component A.

The `getBlock` ceiling (default 8) is deliberately below the bulkhead size (default 10), so `getBlock` alone can never
take every read permit away from subscriber catch-up. An operator who changes either value should keep that ordering.

The pool covers every read, including recent blocks: a `getBlock` call for a live block acquires and releases a permit
the same as a historical one. This is a simplicity choice, not a claim that live reads are free; if warm-path latency
proves sensitive, a separate bulkhead for recent reads is the [Extensibility](#extensibility) point to use.

### Configuration ownership

A ceiling represents an allocation of the node's total shared capacity (connections, heap, disk I/O) across every API,
a node-level view no single plugin can reason about on its own. The ceilings therefore live in one node-level
configuration record, `GlobalThrottleConfig` (`throttle.global`), one key per method. A plugin only maps its methods to
those values and returns them through `ThrottleSpec`; it chooses none of the numbers. Enforcement stays in one place,
the registration point that already sees every plugin's service.

A plugin can still turn its own throttling off: `subscriber.throttleEnabled=false` makes the subscriber return no
limits, so every subscription is admitted as before throttling. It is meant only for ruling throttling out while
diagnosing a problem.

### Performance

Admission control must not become a meaningful cost on the path it protects, and adds nothing to the one path exempt
from it (`publishBlockStream`):

- **No blocking, no locks.** Admission is one compare-and-swap loop on one counter per method, and release is one
  atomic decrement plus a removal from a concurrent set. Nothing acquires a lock or performs I/O.
- **No extra threads on the call path, no extra network hops.** The decorator runs synchronously, in-process, on the
  thread that would have handled the call anyway. The permit reaper is one scheduled virtual thread that scans only
  in-flight permits.
- **No per-client state.** Memory is bounded by the number of in-flight calls, never by the number of clients.
- **`publishBlockStream` carries zero added cost.** It is exempt, so no decorator, counter or allocation is added to
  the ingest path.
- **Measured.** An admitted call adds 107 ns and 80 bytes of allocation, a refused call 676 ns
  (`ThrottledServiceInterfaceBenchmark`, one thread). Each gate looks up its call counters once, at construction, so
  the call path builds no metric labels. Under contention from many threads, the one shared counter per method admits
  about 3.6 million calls per second, far above any rate the node serves.

### Extensibility

- **Additional bulkheads for other shared resources.** `BlockReadBulkhead` is one instance of a general pattern: a
  bounded permit pool guarding a specific resource against combined load from every call path that uses it. Another
  constrained backend resource could get its own, independently sized bulkhead without changing Component A.

### Why not per-client limits

An earlier iteration of this design also limited each client's rate and concurrency per method, keyed by the client's
network address. Those per-client limits shipped for the status and roster methods in releases 0.46.0 to 0.48.0. The
same iteration planned to split `getBlock` and `subscribeBlockStream` into live and historical classes with separate
limits, which never shipped. Both were dropped ([#4217](https://github.com/hiero-ledger/hiero-block-node/issues/4217)):

- **A network address is not a client.** NAT, corporate egress, cloud load balancers and proxies put many independent
  clients behind one address, so they shared one client's budget and throttled each other. IPv6 and cloud address
  pools let one client present many addresses, so a per-address limit did not bound it. The limit was unfair to
  legitimate clients and no barrier to a determined one.
- **It cost more than it bought.** It needed a rate limiter and a state table per client per method, background sweeps
  for stale clients, client-key extraction, request classification before admission and a configuration surface of
  several keys per method, while the node-wide ceilings and the read bulkhead were already the real protection against
  overload.

**Accepted trade-off: no fairness between clients at the node.** One greedy client can fill a method's ceiling, and
other clients of that method are then refused until it releases permits. Mitigations: ceilings are sized so a healthy
deployment does not reach them, the "Throttle near its node-wide ceiling" and "Subscriptions refused" alerts in
[metrics](../../block-node/metrics.md#alerting-recommendations) show it happening, and an operator who needs per-client
fairness can front the node with a rate-limiting proxy (see the
[configuration reference](../../block-node/configuration.md#fronting-the-node-with-a-rate-limiting-proxy)).

### Alternatives considered

- **Separate live and historical ceilings for `getBlock` and `subscribeBlockStream`.** Rejected: classifying a call
  needs its request bytes, so admission would have to move from `open()` to the first `onNext`, with a request scan and
  a second policy per method. The extra cost of a historical read is the storage read, which the bulkhead already
  bounds for every caller.
- **An interceptor in front of the service instead of a decorator around `ServiceInterface`.** Not chosen. The
  decorator needs no change to PBJ and sees every registered service at one point. Moving admission into an interceptor
  later would not change the policy model in this document, only where it is enforced.
- **Queueing or delaying a call briefly instead of rejecting it immediately.** Rejected for the client-facing decision:
  a queue is itself a resource that needs its own bound, timeout and monitoring. The one deliberate exception is
  internal to Component B: subscriber catch-up gets a brief bounded wait rather than being disconnected.
- **Ceilings owned by each plugin.** Rejected: a ceiling is an allocation of the node's total capacity across every
  API, which needs a node-level view no single plugin has.
- **A fully adaptive, self-tuning controller from the start.** Rejected for the initial delivery: it would need an
  independent controller per API cost profile and a clean backlog signal the node does not have today. Static limits
  are simpler to build, reason about and operate, and can be replaced later if evidence shows they fall short.

## Diagram

```mermaid
sequenceDiagram
    participant C as Client
    participant D as Admission Decorator
    participant P as Plugin Service

    C->>D: open(method, options, responses)
    alt method has no ceiling
        D->>P: open(method, options, responses)
    else ceiling reached
        D-->>C: RESOURCE_EXHAUSTED
    else admitted
        D->>P: open(method, options, wrapped responses)
        P-->>D: streams/returns response(s)
        D->>D: release permit on responses.onComplete/onError
        D-->>C: response(s)
    end
```

```mermaid
sequenceDiagram
    participant G as getBlock call
    participant S as Subscriber catch-up
    participant B as Block Read Bulkhead
    participant Store as Block Storage

    G->>B: tryAcquire()
    alt permit available
        B-->>G: acquired
        G->>Store: read block
        Store-->>G: block bytes
        G->>B: release
    else no permit
        B-->>G: rejected
    end

    S->>B: tryAcquire(timeout)
    alt permit becomes available in time
        B-->>S: acquired
        S->>Store: read block
        Store-->>S: block bytes
        S->>B: release
    else timeout
        B-->>S: retry on next poll
    end
```

## Configuration

The node-wide limits are in `throttle.global`; the configuration keys and environment variables are in the
[configuration reference](../../block-node/configuration.md#throttle-configuration). The read limits below are sized for
half a Tier 1 mainnet server (12 cores, 10 Gbps) at 10,000 TPS, from the benchmarks in
[Tuning admission control](../../block-node/operations/tuning-admission-control.md#benchmarks), which also shows how to
size them for other hardware.

| Method                 |    Ceiling | Hold limit | Sized for                                                                                                                                                                                                                                                                                                                                                           |
|:-----------------------|-----------:|-----------:|:--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `serverStatus`         |      1,000 |       60 s | Consensus node status polling. The call reads in-memory state, so the ceiling is a safety net rather than a capacity estimate.                                                                                                                                                                                                                                      |
| `serverStatusDetail`   |      1,000 |       60 s | Mirror Node and operator detail checks, on the same reasoning as `serverStatus`.                                                                                                                                                                                                                                                                                    |
| `getAddressBook`       |        100 |       60 s | Roster bootstrap. A client fetches the roster at startup or when it changes, and the data changes rarely.                                                                                                                                                                                                                                                           |
| `getTssData`           |        500 |       60 s | Roster bootstrap, as `getAddressBook`.                                                                                                                                                                                                                                                                                                                              |
| `getBlock`             |          8 |       60 s | Single-block lookups, live or historical. Measured: with 10K TPS blocks (8.9 MB), throughput stops growing at 8 concurrent calls (about 40 calls/s on half a Tier 1 server's CPU); more calls only wait longer. Below the 10 bulkhead permits, so `getBlock` alone cannot take the whole read pool.                                                                 |
| `subscribeBlockStream` |        200 |      never | Long-lived streams, one per Mirror Node importer or other consumer, plus short block node to block node backfill sessions. Not yet reduced: at 10K TPS a live subscriber costs about 2% of a half Tier 1 server's CPU, so it serves about 35 within 70% of its CPU. The default stays until it is compared with production subscriber counts; see the tuning guide. |
| Block read bulkhead    | 10 permits |        n/a | Shared by `getBlock` and subscriber catch-up: the `getBlock` ceiling plus 2 permits that catch-up always has.                                                                                                                                                                                                                                                       |

The unary methods share one hold limit, `throttle.global.unaryMaxPermitHoldSeconds`. `subscriber.throttleEnabled`
turns the subscriber's ceiling off (see [Configuration ownership](#configuration-ownership)). `publishBlockStream`
declares no throttle configuration and is not subject to any of the checks above.

## Metrics

Every call to a throttled method is recorded against one counter, `throttle_calls` (exported as
`throttle_calls_total`; the exporter appends that suffix to every counter), labeled by `service`, `method` and
`outcome`, rather than a separately named counter per outcome. A query for "total calls" or "rejection rate" then sums
one metric. A method with no ceiling passes straight to the plugin and records nothing.

Each ceiling is exported next to its in-flight count, with the same labels, and the bulkhead exports its pool size next
to its permits in use. Dashboards and alerts can then show utilization as a ratio, without copying configured limits
into queries that would drift when an operator changes them.

|           Metric           |                       Type                       |                                                       Meaning                                                       |
|----------------------------|--------------------------------------------------|---------------------------------------------------------------------------------------------------------------------|
| `throttle_calls`           | Counter, labeled by `service`/`method`/`outcome` | Every call to a throttled method, by outcome (`admitted`, `rejected_global_concurrency`)                            |
| `throttle_in_flight`       | Gauge, labeled by `service`/`method`             | Calls currently holding a node-wide concurrency permit                                                              |
| `throttle_in_flight_limit` | Gauge, labeled by `service`/`method`             | The node-wide ceiling `throttle_in_flight` is checked against                                                       |
| `throttle_permits_reaped`  | Counter, labeled by `service`/`method`           | Permits force-released after exceeding the hold limit; a non-zero rate means calls are abandoned without completing |
| `bulkhead_read_in_use`     | Gauge, labeled by `resource`                     | Permits currently held from a shared read bulkhead (`resource="block"` for block storage)                           |
| `bulkhead_read_permits`    | Gauge, labeled by `resource`                     | Size of the bulkhead's permit pool, the limit for `bulkhead_read_in_use`                                            |
| `bulkhead_read_requests`   | Counter, labeled by `resource`/`method`/`status` | Every bulkhead acquire attempt by caller (`get_block`, `subscriber_catch_up`) and outcome (`acquired`, `rejected`)  |

`getBlock` also counts a bulkhead rejection in its own `get_block_requests_rejected`. A throttle rejection never
reaches the plugin, so it appears only in `throttle_calls`.

## Exceptions

A call rejected at a node-wide ceiling fails immediately with a `RESOURCE_EXHAUSTED` gRPC status and the message
"node-wide concurrency limit reached for `<service>.<method>`"; the plugin's service method is never invoked, and no
partial response is produced. `publishBlockStream` is not subject to any admission check.

A `getBlock` call the read bulkhead rejects also fails with `RESOURCE_EXHAUSTED` ("block storage read capacity
exhausted"), after admission; it counts in `get_block_requests_rejected` and
`bulkhead_read_requests{status="rejected"}`. A catch-up read that gets no permit within its wait is not an error: the
session tries again and the client sees no status.

## Acceptance Tests

1. A method's node-wide ceiling rejects new calls with `RESOURCE_EXHAUSTED` once reached, whichever client they come
   from; calls below the ceiling are unaffected.
2. Each method's ceiling is independent: filling one method's ceiling does not affect another method of the same
   service.
3. Concurrent admissions never collectively overshoot a ceiling.
4. A historical `subscribeBlockStream` call counts against the same ceiling as a live one.
5. A concurrency permit is released exactly once for a call that completes normally, fails, is cancelled by the client
   or exceeds its deadline, for unary and streaming calls. For a streaming call cancelled while idle and half-closed
   (the normal shape for `subscribeBlockStream`), release is verified to happen reactively, per the known gap under
   [Component A](#component-a-node-wide-admission); a test must not assert immediate release for that case.
6. A unary permit held longer than the hold limit is reaped, a hold limit of `0` never reaps, and a late completion
   after a reap does not release a second permit.
7. Sustained subscribe and cancel churn does not leave in-flight counts or open sessions behind.
8. Concurrent `getBlock` and subscriber catch-up traffic together are capped by the bulkhead's permit count, however
   the load is split between the two call paths.
9. `publishBlockStream` traffic is unaffected by any of the above, at any load level.
10. A benchmark of per-call latency and allocation, with admission control on versus off on the same hardware, shows
    no meaningful regression on throttled APIs and zero measurable overhead on `publishBlockStream`.
11. A removed per-client setting that is still set, as a property or an environment variable, is reported in one
    WARNING at startup.

## Acceptance Evidence

Unit tests run in each module's `test` task; end-to-end tests (`*ApiTests`, `BlockNodeThrottleTests`) run a fully wired
node in `tools-and-tests/suites`. The benchmarks are in
[Tuning admission control](../../block-node/operations/tuning-admission-control.md#benchmarks), measured locally with
`tools-and-tests/scripts/throttle-bench`; repeating them on a deployed network after merge is tracked in
[#3534](https://github.com/hiero-ledger/hiero-block-node/issues/3534).

| Test | Evidence                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |                 Result                 |
|:----:|:---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|:--------------------------------------:|
|  1   | `GlobalConcurrencyGateTest.admitsUpToCeilingThenRejects`, `ThrottledServiceInterfaceTest.callOverCeilingIsRejectedWithResourceExhausted`; end to end, `SubscriberThrottleApiTests.nodeWideCeilingRefusesSecondSubscription` and `BlockAccessThrottleApiTests.secondCallRefusedWhileOneIsHeld`                                                                                                                                                                                                                                                                                                                        |                   ✅                    |
|  2   | `ThrottledServiceInterfaceTest.eachMethodHasItsOwnCeiling`, `ServerStatusServicePluginTest.ceilingsAreIndependentPerMethod`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |                   ✅                    |
|  3   | `ThrottledServiceInterfaceTest.concurrentAdmissionsNeverExceedCeiling`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |                   ✅                    |
|  4   | `SubscriberServicePluginThrottleTest.historicalSharesTheCeilingWithLive`; end to end, `SubscriberThrottleApiTests.historicalSharesTheCeilingWithLive`                                                                                                                                                                                                                                                                                                                                                                                                                                                                |                   ✅                    |
|  5   | Unary: `ThrottledServiceInterfaceTest` (completion, error released once, throwing `open()`), `BlockAccessServicePluginThrottleTest.bulkheadRejectionReleasesAdmissionPermit`; end to end, `BlockAccessThrottleApiTests.heldCallReleasesPermitOnCompletion` and `BlockNodeThrottleTests`. Streaming: `SubscriberServicePluginThrottleTest` (completion, deadline, client reset, failed send released once, idle close, stop); end to end, `SubscriberThrottleApiTests` (completion, deadline, cancel, and a cancelled idle subscription released within the bound in [Component A](#component-a-node-wide-admission)) |                   ✅                    |
|  6   | `GlobalConcurrencyGateTest.reapsOnlyPermitsPastHoldLimit`, `zeroHoldNeverReaps`, `completionAfterReapIsNoOp`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |                   ✅                    |
|  7   | `SubscriberServicePluginThrottleTest.churnReleasesEverything` (1,000 cycles); end to end, `SubscriberThrottleApiTests.churnReleasesEverything` (200)                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |                   ✅                    |
|  8   | `BlockReadBulkheadTest`, `BlockAccessServicePluginTest.getBlockRejectedWhenBulkheadExhausted`, `SubscriberServicePluginTest.testHistoricalReadRetriesWhenBulkheadExhausted`; benchmark: under the read storm a 2-permit bulkhead was never more than full and refused reads on both paths                                                                                                                                                                                                                                                                                                                            |                   ✅                    |
|  9   | `ServiceBuilderImplTest.registerGrpcService_throttleExempt_registersRawServiceWithoutWrapping` (publishing is never wrapped); benchmark: blocks kept arriving at the published rate with no stall and near-quiet ingest time under a `getBlock` storm at the defaults, and under the full read storm with ceilings sized for the machine. A storm of many subscriptions catching up at the default subscription ceiling slows ingest without stalling it: the trade-off in [Component A](#component-a-node-wide-admission)                                                                                           | ✅ with ceilings sized for the hardware |
|  10  | `ThrottledServiceInterfaceBenchmark`: 107 ns and 80 bytes per admitted call; publishing is exempt, so it carries no added code. Benchmark: admitted `getBlock` and `serverStatus` calls are faster under the storm with admission control on than off                                                                                                                                                                                                                                                                                                                                                                |                   ✅                    |
|  11  | `RemovedThrottleKeysTest.logsOneWarningWhenRemovedSettingIsSet`; benchmark: a node started with `THROTTLE_SERVERSTATUS_RATE_PER_SECOND=50` logs exactly one WARNING                                                                                                                                                                                                                                                                                                                                                                                                                                                  |                   ✅                    |
