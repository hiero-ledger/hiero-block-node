# Tuning admission control

The node protects its own capacity, and above all its ingest of new blocks, with a few limits on its read APIs. This
guide is for operators: which limit does what, values for common hardware, how to compute your own, and what to watch
afterwards. The design is in [API throttling](../../design/apis/api-throttling.md); every setting is in the
[configuration reference](../configuration.md#throttle-configuration).

## Table of Contents

1. [What each setting limits](#what-each-setting-limits)
2. [Pick your profile](#pick-your-profile)
3. [Compute your own](#compute-your-own)
4. [Tuning loop](#tuning-loop)
5. [Limits and their bounds](#limits-and-their-bounds)
6. [Benchmarks](#benchmarks)

## What each setting limits

Reading blocks costs CPU, not just disk: the node decompresses each block, re-encodes it and, for most clients,
gzip-compresses it before sending. A `getBlock` call or a subscriber catching up on old blocks keeps about one core
busy while it runs. The read limits keep that work from taking the cores that verify and store new blocks.

|                         Setting (environment variable)                         |  Default |                               What it limits                               |                        Raise it when                        |                            Lower it when                            |                                Watch                                 |
|--------------------------------------------------------------------------------|---------:|----------------------------------------------------------------------------|-------------------------------------------------------------|---------------------------------------------------------------------|----------------------------------------------------------------------|
| `THROTTLE_GLOBAL_GET_BLOCK_MAX_CONCURRENT`                                     |        8 | `getBlock` calls in flight, node-wide                                      | `getBlock` calls are refused and CPU has headroom           | ingest latency rises with `getBlock` load                           | `throttle_in_flight{method="getBlock"}`, CPU                         |
| `BLOCKREADBULKHEAD_PERMITS`                                                    |       10 | block storage reads in flight, `getBlock` and subscriber catch-up together | catch-up reads keep waiting and disk and CPU have headroom  | disk latency rises with read load                                   | `bulkhead_read_in_use`, `bulkhead_read_requests{status="rejected"}`  |
| `THROTTLE_GLOBAL_SUBSCRIBE_BLOCK_STREAM_MAX_CONCURRENT`                        |      200 | open subscriptions, live and catching up                                   | subscriptions are refused and CPU and network have headroom | CPU or egress approach their limits, see [below](#live-subscribers) | `throttle_in_flight{method="subscribeBlockStream"}`, CPU, NIC egress |
| `THROTTLE_GLOBAL_SERVER_STATUS_MAX_CONCURRENT`, `..._SERVER_STATUS_DETAIL_...` |    1,000 | status calls in flight; a safety net, the calls read memory                | rarely needed                                               | rarely needed                                                       | `throttle_calls{outcome!="admitted"}`                                |
| `THROTTLE_GLOBAL_GET_ADDRESS_BOOK_MAX_CONCURRENT`, `..._GET_TSS_DATA_...`      | 100, 500 | roster bootstrap calls in flight                                           | many clients bootstrap at once and are refused              | rarely needed                                                       | `throttle_calls{outcome!="admitted"}`                                |
| `THROTTLE_GLOBAL_UNARY_MAX_PERMIT_HOLD_SECONDS`                                |       60 | how long a unary call's slot can stay held if its completion never arrives | calls legitimately run longer than this                     | never needed for capacity                                           | `throttle_permits_reaped`                                            |
| `SUBSCRIBER_IDLE_SESSION_TIMEOUT_SECONDS`                                      |    1,800 | how long a subscription may send nothing before it ends                    | consumers reconnect too often during quiet periods          | slots stay held by clients that went away                           | `subscriber_idle_sessions_closed`                                    |
| `SUBSCRIBER_MAXIMUM_FUTURE_REQUEST`                                            |    4,000 | how far ahead of the newest block a subscription may start                 | consumers start far ahead on purpose                        | slots are held by subscriptions waiting for far-off blocks          | `subscriber_open_connections`                                        |
| `SERVER_HTTP2_MAX_CONCURRENT_STREAMS`                                          |      100 | streams on one connection (one client), not on the node                    | one client legitimately needs more parallel calls           | one client opens too many streams                                   | client errors                                                        |
| `SERVER_MAX_TCP_CONNECTIONS`                                                   |    1,000 | TCP connections to the node                                                | many distinct clients are refused at connect                | connection floods                                                   | open connections                                                     |

Keep `getBlock` below the bulkhead, so `getBlock` alone can never take every read permit from subscribers catching
up. The node does not limit one client against another; for per-client limits, front the node with a rate-limiting
proxy (see [configuration](../configuration.md#fronting-the-node-with-a-rate-limiting-proxy)).

## Pick your profile

The defaults are sized for half a [Tier 1 mainnet server](./block-node-hardware-specifications.md) (12 cores, 128 GB,
10 Gbps) at 10,000 TPS. For other hardware, start from the closest column. The Helm override
`values-overrides/lfh-values.yaml` already sets the Tier 1 values.

|                          Setting                          | Testnet VM (8 cores, e.g. `e2-standard-16`) | Default: half Tier 1 (12 cores) | Tier 1 LFH (24 cores) |
|-----------------------------------------------------------|--------------------------------------------:|--------------------------------:|----------------------:|
| `THROTTLE_GLOBAL_GET_BLOCK_MAX_CONCURRENT`                |                                           5 |                               8 |                    16 |
| `BLOCKREADBULKHEAD_PERMITS`                               |                                           7 |                              10 |                    20 |
| `THROTTLE_GLOBAL_SUBSCRIBE_BLOCK_STREAM_MAX_CONCURRENT`   |                                         200 |                             200 |                   200 |
| Live subscribers the CPU serves at 10,000 TPS (see below) |                                         n/a |                              35 |                    70 |

A Remote Full History (RFH) node needs none of these: it archives blocks to remote storage and loads neither the block
access nor the subscriber plugin, so it serves no `getBlock` calls or subscriptions. Only the status and roster
ceilings apply to it, and their defaults suit it.

The subscription ceiling stays at 200 until it is compared with production subscriber counts. A subscriber's cost
grows with TPS, so at today's TPS it is far cheaper than at 10,000. As TPS grows towards 10,000, lower the ceiling to
the last row, or to your own number from [Live subscribers](#live-subscribers).

## Compute your own

### getBlock and the read bulkhead

A `getBlock` call is CPU-bound: it keeps one core busy until its response is sent. Throughput stops growing once the
calls in flight reach the number of cores free for reads; past that, more calls only wait longer. Leave about a third of
the cores for ingest, subscribers and garbage collection:

- `THROTTLE_GLOBAL_GET_BLOCK_MAX_CONCURRENT` = 2/3 × physical cores, rounded down.
- `BLOCKREADBULKHEAD_PERMITS` = `getBlock` ceiling ÷ 0.8, rounded up, so catch-up always has some permits.

Cores slower than Geekbench 6 single-core 1,500 serve fewer calls per second, but the number of calls in flight that
fills them is the same, so the formula holds. On hard disks (bulk storage, about 2,000 IOPS), historic reads are still
CPU-bound at 10,000 TPS block sizes: 0.5 GB/s of disk is about 120 blocks per second, more than the CPU serves.

### Live subscribers

A live subscriber costs network and CPU in proportion to the stream's bytes, which grow with TPS.

**Network.** Each subscriber receives its own copy of the stream. Keep egress under 70% of the NIC:

|    TPS | Stream per subscriber (uncompressed) | Subscribers per 10 Gbps at 70% |
|-------:|-------------------------------------:|-------------------------------:|
|  2,000 |                1.58 MB/s (12.6 Mbps) |                            555 |
| 10,000 |                8.86 MB/s (70.9 Mbps) |                             98 |
| 20,000 |              17.96 MB/s (143.7 Mbps) |                             48 |

Sizes are from the [hardware specification](./block-node-hardware-specifications.md#block-size-by-tps). Clients that
accept gzip (grpc-java and grpc-go clients do by default) receive about half of this, so the network bound for them is
about twice as high.

**CPU.** The node compresses each message separately for every gzip client, so CPU, not the network, usually binds
first. Measured: at 10,000 TPS a gzip subscriber costs about 2% of a half Tier 1 server's CPU, so about 35 of them use
70% and leave the rest for ingest. Scale by cores, core speed and TPS:

```text
live subscribers (CPU) ≈ 35 × (physical cores ÷ 12) × (Geekbench 6 single-core ÷ 1,500) × (10,000 ÷ TPS)
```

**Ceiling** = the smaller of the two bounds, and above the number of subscribers you actually serve, with room for
reconnects.

**Worked example.** Half a Tier 1 server at 10,000 TPS: network 98 (or about 200 for gzip clients), CPU 35. Ceiling 35.
The same server at 2,000 TPS: network 555, CPU 175. Ceiling 175.

### Catching up

A subscription that starts in the past streams stored blocks as fast as its client reads them, and keeps about one core
busy while it catches up, like a `getBlock` call. The subscription ceiling counts it like any other subscription, and
the bulkhead limits only its storage reads, not the work of sending. If many clients catch up at once, for example
after an outage, see [Limits](#limits-and-their-bounds).

## Tuning loop

Change one value at a time, then watch for a day of normal traffic. The alerts are in
[metrics](../metrics.md#alerting-recommendations).

|                                          You see                                           |                                                                             Then                                                                              |
|--------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Subscriptions refused                                                                      | If CPU and NIC egress are below 70%, raise the subscription ceiling. Otherwise the node is full: add capacity or move consumers.                              |
| Throttle near its node-wide ceiling for `getBlock`                                         | If CPU is below 70%, raise `getBlock` and the bulkhead together (keep `getBlock` = 0.8 × bulkhead). Otherwise the refusals are protecting ingest; leave them. |
| Read bulkhead saturated                                                                    | If disk and CPU have headroom, raise the bulkhead. If `getBlock` holds most permits, lower `getBlock`.                                                        |
| Subscriber catch-up stalled                                                                | `getBlock` is taking the read permits: lower `getBlock` or raise the bulkhead.                                                                                |
| Permits reaped                                                                             | Clients abandon calls without completing them. Look at the clients and any proxy; it is not a sizing problem.                                                 |
| `verification_block_time` or `publisher_receive_latency_ns` rising together with read load | Reads are taking CPU from ingest: lower the read ceilings until ingest latency returns to its quiet level.                                                    |

The node does not export its own CPU use; use the host's metrics (node_exporter, or the container's metrics in
Kubernetes).

## Limits and their bounds

- **Catch-up storms.** Each subscription catching up keeps about one core busy, and the subscription ceiling counts
  sessions, not their cost. Many simultaneous catch-ups can therefore use more CPU than the ceiling suggests and slow
  ingest. Until the node bounds catch-up work itself, lower the subscription ceiling on nodes that serve many catch-up
  clients, or limit catch-up connections at a proxy.
- **Compression costs CPU per client.** Every gzip client gets its own compressed copy of every block. This makes
  subscribers several times more expensive than the network alone would; it is why the CPU bound above is lower than
  the network bound.
- **A cancelled idle subscription can hold its slot for a while.** When a client cancels a subscription that is waiting
  for its next block, the cancel may not reach the node ([#3825](https://github.com/hiero-ledger/hiero-block-node/issues/3825)).
  The slot is freed when the node next writes to the dead stream, or by the idle session limit:
  - a live subscription: at the next block, one block interval;
  - a subscription waiting for a future start block: when that block arrives or the idle limit ends it, whichever is
    first (at most `SUBSCRIBER_IDLE_SESSION_TIMEOUT_SECONDS`, plus up to 10%);
  - a subscription catching up while reads are refused: when it next gets a read permit;
  - any subscription on a node that receives no blocks: within the idle limit, plus up to 10%.
- **Memory follows reads in flight.** Each large read holds a few copies of its block (decompressed, re-encoded and
  compressed) until it is sent, more while a slow client reads it. Lower read ceilings also bound this memory.
- **No per-client fairness.** One client can fill a method's ceiling. Use a proxy for per-client limits.

## Benchmarks

The defaults come from local benchmarks with the harness in
[`tools-and-tests/scripts/throttle-bench`](../../../tools-and-tests/scripts/throttle-bench/run.sh), which can also run
against a remote node. Its `capacity` mode measures the `getBlock` and live subscriber tables below; the default
`local` mode runs the read storms.

**Setup.** One Apple M1 Max (8 performance cores at Geekbench 6 single-core about 2,400, plus 2 efficiency cores):
about the CPU of half a Tier 1 server (12 cores at 1,500 or more). Crafted blocks of 10,000 transactions, 8.88 MB
uncompressed and 4.14 MB on disk, one per second; a real 10,000 TPS block is 8.86 MB and 3.82 MB. The load generator
(k6) runs on the same machine at lower priority, so the measured capacity is a lower bound.

**Cost of admission control itself** (JMH, `ThrottledServiceInterfaceBenchmark`): an admitted call adds 107 ns and 80
bytes, a refused call 676 ns. With 8 threads calling one method without pause, the shared counter limits admissions
to about 3.6 million per second, far above any call rate the node serves.

**getBlock capacity** (calls in flight held constant, every ceiling out of reach):

| Calls in flight | Recent blocks: calls/s, p99 | Historic blocks: calls/s, p99 | Node CPU |
|----------------:|----------------------------:|------------------------------:|---------:|
|               1 |                 5.6, 197 ms |                   5.2, 248 ms |      70% |
|               4 |                21.4, 219 ms |                  19.4, 364 ms |     290% |
|               8 |                39.9, 253 ms |                  33.3, 403 ms |     570% |
|              16 |                41.8, 640 ms |                  36.5, 776 ms |     630% |
|              64 |              31.7, 5,661 ms |                36.8, 4,890 ms |     450% |

Throughput stops growing at 8 calls in flight: the `getBlock` default.

**Live subscribers** (simulator consumers, grpc-java clients that accept gzip like the Mirror Node importer): each
received 4.14 MB/s, so responses were compressed. 16 subscribers used 342% CPU over an idle node's 7%: about 0.2 cores
each. k6 cannot measure this: its grpc-go streams end with `INTERNAL` on blocks this large
([#4193](https://github.com/hiero-ledger/hiero-block-node/issues/4193)).

**Read storms** while blocks are published, one per second. The full storm is 40 subscriptions catching up on old
blocks plus 100 `getBlock` calls per second; the `getBlock` storm keeps the calls and has 1 subscription. A new block
normally arrives every second, so a longest wait of about 1 s means publishing never stalled.

|  Storm   |                                                     Ceilings                                                     | Longest wait for a new block | Verification time per block | `getBlock` p99 |
|----------|------------------------------------------------------------------------------------------------------------------|-----------------------------:|----------------------------:|---------------:|
| full     | none (every ceiling out of reach)                                                                                |                       26.3 s |            26 ms → 1,049 ms |           42 s |
| full     | previous defaults (`getBlock` 40, bulkhead 50, subscribe 200)                                                    |                        9.0 s |            27 ms → 1,370 ms |           22 s |
| full     | defaults (`getBlock` 8, bulkhead 10, subscribe 200)                                                              |                        1.8 s |              28 ms → 989 ms |           32 s |
| full     | sized for the test machine, which shares its CPU with the load generator (`getBlock` 3, bulkhead 4, subscribe 4) |                        1.0 s |               25 ms → 34 ms |         403 ms |
| getBlock | defaults (`getBlock` 8, bulkhead 10)                                                                             |                        1.1 s |               26 ms → 63 ms |         748 ms |

With the defaults, `getBlock` load alone leaves publishing untouched, even on a machine that also runs the load
generator; the calls past the ceiling are refused. Many subscriptions catching up at once still slow ingest, because the
subscription ceiling of 200 counts them but does not limit their work (see [Catch-up storms](#limits-and-their-bounds)):
there, a subscription ceiling sized for the machine is what keeps publishing untouched.
