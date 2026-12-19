# Read Ceilings That Follow the Ingest Rate

## Table of Contents

1. [Purpose](#purpose)
2. [Goals](#goals)
3. [Terms](#terms)
4. [Cost Model](#cost-model)
5. [Design](#design)
6. [Bursts and Overload](#bursts-and-overload)
7. [Open Questions](#open-questions)
8. [Reproducing the Measurements](#reproducing-the-measurements)

## Purpose

[API throttling](api-throttling.md) gives each read API a fixed node-wide ceiling, sized for 10,000 TPS. A live
subscriber's cost grows with the ingest rate, so one fixed subscription ceiling is too low when the network is quiet and
too high at its peak. This document records the measurements of
[#4241](https://github.com/hiero-ledger/hiero-block-node/issues/4241): a cost model for every read API from 1,000 to
20,000 TPS, a formula for a live subscriber ceiling that follows the ingest rate, and how ingest and admitted
subscribers behave in TPS bursts, including bursts that push a node past its CPU. The implementation is tracked in
[#4247](https://github.com/hiero-ledger/hiero-block-node/issues/4247).

## Goals

1. A cost model for each read API, as a function of the ingest rate, from measurements.
2. A formula for the live subscriber ceiling from the ingest rate and the node's cores.
3. Know how publishing and admitted subscribers behave in a TPS burst, and when a node does not recover.

**Non-goals:** the implementation, and a policy for closing admitted sessions. Both depend on the open questions below.

## Terms

- **Ingest rate (r)**: uncompressed block bytes received per second, block MB × blocks per second.
- **Cost per MB (c)**: CPU-seconds the node spends to serve one uncompressed MB to a reader.
- **Read budget (R)**: cores the node may spend on reads. The
  [tuning guide](../../block-node/operations/tuning-admission-control.md) leaves a third of the cores for ingest,
  verification and garbage collection, so R = 2/3 of the physical cores.
- **Live budget (L)**: cores for live subscribers, half of R. `getBlock` and catching-up subscribers share the other
  half, as they share the read bulkhead.
- **Burst factor (F)**: the peak ingest rate during a burst ÷ the rate the subscribers were admitted at.
- **Headroom (H)**: how much higher than the current rate the ceiling is sized for.

## Cost Model

**Setup.**
- **Machine and build:** one Apple M1 Max (8 performance cores at Geekbench 6 single-core about 2,400, plus 2
efficiency cores). A fresh node per TPS level, run with Gradle, built from #4225 with #4093 merged locally.
- **Blocks:** simulator CRAFT blocks of 100 transactions per event, about 0.89 MB uncompressed per 1,000 TPS, at one
block per second.
- **Readers:**
- live subscribers are simulator consumers (grpc-java, which accepts gzip like the Mirror Node importer);
- `getBlock` and catching-up subscribers come from k6 (`bn-capacity.js`).
- **Method:**
- every load level runs for 30 s;
- CPU comes from the node's cumulative CPU time;
- the cost of one more reader is the slope of node cores against the number of readers, with R² in brackets.

|    TPS | Block MB | Live subscriber, cores | Live subscriber, MB/s sent | `getBlock`, CPU-s per call | `getBlock` calls/s at 16 in flight | Catching-up session, cores |
|-------:|---------:|-----------------------:|---------------------------:|---------------------------:|-----------------------------------:|---------------------------:|
|  1,000 |     0.90 |           0.014 (1.00) |                       0.44 |                      0.015 |                                330 |                       0.44 |
|  2,000 |     1.79 |           0.028 (1.00) |                       0.87 |                      0.029 |                                171 |                       0.46 |
|  5,000 |     4.45 |           0.063 (1.00) |                       2.07 |                      0.071 |                                 71 |                       0.66 |
| 10,000 |     8.88 |           0.132 (1.00) |                       4.08 |                      0.142 |                                 36 |                       0.72 |
| 15,000 |    13.32 |           0.196 (1.00) |                       6.08 |                      0.215 |                                 24 |                       0.74 |
| 20,000 |    17.76 |           0.262 (1.00) |                       8.11 |                      0.280 |                                 18 |                       0.79 |

- **One constant covers both read paths.**
  - Live subscriber cores = 0.0004 + 0.0147 × block MB at one block per second, R² 1.000.
  - `getBlock` CPU-seconds per call = 0.0009 + 0.0158 × block MB, R² 1.000.
  - Serving costs about 15 ms of CPU per uncompressed MB, whichever API serves it, and there is no fixed cost per
    session left.
- **`getBlock` throughput levels off at the same concurrency at every rate.** 8 calls in flight reach 92–97% of the
  peak and 16 reach 98–100%, from 1,000 to 20,000 TPS. Calls per second follow 1 ÷ block MB by themselves. A fixed
  concurrency ceiling, sized by cores, is right at every rate.
- **A catching-up session costs about a core whatever the rate.** It streams as fast as its client reads. It costs 0.44
  to 0.79 cores per session; the lower figures at small blocks are likely k6's limit. Count it in sessions, not bytes.
- **[#4093](https://github.com/hiero-ledger/hiero-block-node/pull/4093) removes a fixed cost per live session.** Without
  it, a live subscriber costs 0.067 cores at 1,000 TPS and 0.194 at 10,000. The busy-wait in `awaitNewLiveEntries()`
  adds about 0.05–0.06 cores per session whatever the traffic. The model above assumes #4093.
- **c depends on the platform.** In a Docker Desktop Linux VM on the same machine, a subscriber costs 0.043 cores at
  2,000 TPS and 0.183 at 10,000: c ≈ 0.020, 1.3 to 1.5 times the macOS JVM's.

## Design

### The live subscriber ceiling

```text
effective rate = max(H × r over the last 10 s, the highest one-minute r over the last W)
live ceiling   = clamp(floor(L ÷ (c × effective rate)), minimum, maximum)
```

- **The rate is ingest bytes per second.** TPS counts don't work, because transaction sizes differ. A rate tracker sums
  the size of each verified block.
- **The ceiling tightens within about 10 s of a rise,** and relaxes only as the peak ages out of W, so it never flaps.
- **`minimum`** keeps a few slots at any rate, for mirror nodes and peers.
- **`maximum`** is the smaller of two bounds:
  - today's static `subscribeBlockStreamMaxConcurrent`;
  - the network bound: 70% of the NIC ÷ each subscriber's egress, which is about 0.46 × r for gzip clients and r for
    identity.
- **It gates new subscriptions only.** It counts every open subscription, as the ceiling does today; a catching-up
  subscription becomes a live one.

**Worked example.** Half a Tier 1 server: 12 cores, Geekbench 6 single-core 1,500, so c ≈ 0.015 × 2,400 ÷ 1,500 =
0.024. Then R = 8 cores and L = 4. The blocks are the simulator's.

|    TPS | r (MB/s) | Cores per subscriber (c × r) | Ceiling, H = 1 | Ceiling, H = 2 |
|-------:|---------:|-----------------------------:|---------------:|---------------:|
|  1,000 |     0.90 |                        0.022 |            185 |             92 |
|  2,000 |     1.79 |                        0.043 |             93 |             46 |
|  5,000 |     4.45 |                        0.107 |             37 |             18 |
| 10,000 |     8.88 |                        0.213 |             18 |              9 |
| 20,000 |    17.76 |                        0.426 |              9 |              4 |

The CPU binds before the network at every rate: the network bound for gzip clients on 10 Gbps is 214 subscribers at
10,000 TPS. A Tier 1 LFH server (24 cores) gets twice these numbers. The static default of 200 is too high from about
1,000 TPS up.

### `getBlock`: no change

`getBlockMaxConcurrent` stays a fixed number of calls in flight, sized by cores, since throughput levels off at the
same concurrency at every rate. With the read budget split, `getBlock` and catching-up subscribers share R ÷ 2. At
about 0.6 cores per call in flight, that lowers today's `getBlock` and bulkhead defaults. They are sized in the
implementation.

### Catching up: a session limit

At most K = catch-up cores ÷ 0.8 sessions read history at once. The others wait their turn: they fall further behind,
but add no CPU. This is independent of the rate.

One finding first: **live sessions take catch-up permits for nothing.** When a live session's queue runs dry partway
through a block:
- `BlockStreamSubscriberSession.isHistoryPermitted()` returns true, because `nextBatchIsLive()` is false on an empty
queue;
- so the session takes a bulkhead permit and looks for the block in storage;
- the block is not stored yet, so the session finds nothing and waits for the next batch.

That happens about once per block per consumer. It costs little today. But a catch-up limit would count these lookups,
and live sessions would compete for its permits. The session should first be changed to wait for the rest of a block
whose start it already sent live.

### Headroom follows the burst factor

The overload runs below show the condition for recovering from a burst: the admitted subscribers' demand during the
burst must stay within the node. With live at a third of the cores, a burst factor F needs H ≥ F × L ÷ (P − ingest
cores), where P is the physical cores: about F ÷ 3. A 5× burst needs H ≈ 2. So H follows the burst profile we
expect.

## Bursts and Overload

### Bursts with the node inside its budget

8 live simulator consumers were attached from before the first burst. Ingest ran at 2,000 TPS (1.79 MB blocks) with
bursts to 10,000 (5×). The node used its default settings, on the same machine as the cost model.

|     Burst      |  Ack ms p50 / p99, before → during  | Delivery s p50 / p99, during | Node CPU % median / max, during | Back to normal |
|----------------|-------------------------------------|------------------------------|---------------------------------|----------------|
| 10 blocks, ×2  | 61–76 / 79–98 → 123–128 / 166–167   | 0.32–0.34 / 0.37             | 117 / 125                       | at once        |
| 30 blocks, ×2  | 81–93 / 142–144 → 119–134 / 222–270 | 0.37–0.47 / 0.43–0.90        | 114 / 130                       | at once        |
| 120 blocks, ×2 | 66–76 / 94–117 → 112–123 / 224–248  | 0.35–0.56 / 0.74–1.38        | 112–114 / 132–137               | at once        |
| 600 blocks     | 87 / 201 → 95 / 231                 | 0.55 / 11.1                  | 112 / 206                       | at once        |

- **Ack** runs from the start of sending a block to its acknowledgement.
- **Delivery** runs from the start of sending a block to a consumer having all of it.

Publishing kept pace: acknowledgements took 40–60 ms longer at p50, with no pushback, behind or stall messages.
Subscribers lagged and recovered as the burst ended. No session fell behind into storage reads. In the 600-block burst,
all consumers lagged together for about a minute while the node's CPU fell. That points at the consumers running short
of CPU on the shared machine, not the node.

### Overload: a node held to 2 cores

**Setup:**
- **Node:** in a Docker container with `--cpus 2`, the same mechanism as a Kubernetes CPU limit, with node defaults.
- **Subscribers:** light consumers, one JVM holding every subscription. Each subscription has its own grpc-java
connection and accepts gzip, but counts bytes instead of parsing blocks.
- **Load:** a burst from 2,000 to 10,000 TPS for 120 blocks, then 180 blocks after it.
- **The formula on 2 cores:** with the container's c (0.043 cores per subscriber at 2,000 TPS), L = 0.67 cores, so 15
subscribers at H = 1.

| Subscribers (effective H) | Burst demand ÷ node | Ack p50 / max, during | Delivery p50 / max, during |             After the burst             |
|---------------------------|--------------------:|-----------------------|----------------------------|-----------------------------------------|
| 12 (≈ 1.3)                |                1.1× | 0.78 / 1.67 s         | 2.5 / 18 s                 | Back to normal in 4 s                   |
| 24 (≈ 0.65)               |                2.2× | 1.24 / 2.27 s         | 64 / 173 s                 | Not recovered in 180 s; 4 of 24 current |
| 48 (≈ 0.32)               |                4.4× | 2.26 / 3.99 s         | 115 / 239 s                | Not recovered; none current             |

- **Publishing is never cut off, but it slows.** Every block was acknowledged, with no pushback, behind or stall
  messages, but acknowledgements took up to 4 s.
- **Lagging sessions stay on the live path.** None fell behind into storage reads; the backlog stayed in node memory,
  which grew from about 1 GB to 4.3–4.9 GB. After the burst, sending that backlog kept the node at its limit, so
  ingest stayed slow long after the burst ended.
- **A hard CPU limit taxes verification before the average CPU is full.** With 24 subscribers, before the burst, the
  node averaged 77% of its 2 cores. Yet the cgroup was throttling it, and acknowledgements took twice as long as with
  12 subscribers.
- **The ceiling can't undo over-admission.** It only gates new subscriptions. Protecting publishing on a node that has
  already admitted more than it can serve takes a publish-latency brake, or closing sessions.

## Open Questions

1. **The mainnet burst profile:** how large a burst over the base load, and how long. It sets H.
2. **Mainnet TPS at the cutover:** it sets the static subscription default until the ceiling follows the rate.
3. **The consensus node's tolerance:** how long an acknowledgement may take before a consensus node treats a Block Node
   as unhealthy. The overload runs reached 1 to 4 s.
4. **c on real blocks and real hardware:** compressing is most of c, and simulator blocks may not compress like real
   ones. Calibrate on recorded network blocks and on the Tier 1 CPU, or let the node measure c itself: subscriber CPU
   time ÷ bytes sent.
5. **The backlog's memory bound:** the messaging buffer × block size at 15,000 to 20,000 TPS, against a pod's memory
   limit.
6. **A lag longer than the messaging buffer:** it would switch sessions to storage reads, which these runs did not
   reach.

## Reproducing the Measurements

[`tools-and-tests/scripts/throttle-bench/run.sh`](../../../tools-and-tests/scripts/throttle-bench/run.sh) runs every
measurement above. Its header documents every setting.

```bash
# Cost model at one TPS level: TPS = EVENTS_PER_BLOCK × 100
EVENTS_PER_BLOCK=100 CAPACITY_SWEEPS="get_block:recent subscribers catchup" \
    tools-and-tests/scripts/throttle-bench/run.sh capacity

# Bursts: 2,000 TPS with two 30-block bursts to 10,000, 8 live subscribers
EVENTS_PER_BLOCK=20 BURST_EVENTS_PER_BLOCK=100 BURST_LENGTH_BLOCKS=30 BURST_COUNT=2 BURST_PERIOD_BLOCKS=210 \
    SCRAPE_INTERVAL_SECONDS=1 tools-and-tests/scripts/throttle-bench/run.sh burst

# Overload: the node in a container held to 2 cores, 24 light subscribers
NODE_IMAGE=block-node-server-full:0.49.0-SNAPSHOT NODE_CPUS=2 CONSUMER_KIND=light BURST_SUBSCRIBERS=24 \
    EVENTS_PER_BLOCK=20 BURST_EVENTS_PER_BLOCK=100 BURST_LENGTH_BLOCKS=120 BURST_TAIL_BLOCKS=180 \
    SCRAPE_INTERVAL_SECONDS=1 tools-and-tests/scripts/throttle-bench/run.sh burst
```

Build the image for `NODE_IMAGE` from the same checkout with `./gradlew :app:createDockerImage`. Each run writes
`summary.md`, with a section per burst, into its `OUT_DIR`.
