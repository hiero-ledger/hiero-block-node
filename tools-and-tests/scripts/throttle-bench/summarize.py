# SPDX-License-Identifier: Apache-2.0
"""Summarizes a throttle-bench results directory into summary.md, one verdict per acceptance test.

Usage: python3 summarize.py OUT_DIR

OUT_DIR holds one subdirectory per configuration (run.sh writes "on", "off", "bulkhead" and, if
configured, "sized" locally), each with metrics.log, k6-samples.csv and, locally, process.log and
block-size.txt; "removed-setting" with the node log for acceptance test 11; and, in capacity mode,
"capacity" with the getBlock and catch-up sweeps' k6 CSVs and the subscriber sweep's
subscriber-levels.log; in burst mode, "burst" with the publisher, consumer and node logs.
Exits non-zero if any verdict fails.
"""

import csv
import re
import statistics
import sys
from datetime import datetime
from pathlib import Path

PHASES = ("baseline", "storm", "recovery")
METRIC_LINE = re.compile(r"^(\d+) ([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})? (\S+)$")
LABEL = re.compile(r'(\w+)="([^"]*)"')
REMOVED_SETTING_WARNING = "Ignoring removed per-client throttle settings"

# Acceptance test 9: the storm may not slow ingest beyond what a shared developer machine shows
# between quiet intervals. Generous on purpose: the check is for a regression, not for noise. A stage
# may grow by the factor or by the absolute amount, whichever is larger: a few milliseconds against a
# one second block interval is noise, not a slower publisher.
MAX_BLOCK_RATE_DROP = 0.10
MAX_INGEST_LATENCY_GROWTH = 1.5
MAX_INGEST_LATENCY_EXTRA_MILLIS = 50
MAX_EXTRA_STALL_MILLIS = 2_000
# Acceptance test 10: on versus off. The median is stable; the p99 rests on the slowest one percent of
# calls and moves more between runs, so it gets a wider allowance.
MAX_MEDIAN_GROWTH_ON_VERSUS_OFF = 1.2
MAX_P99_GROWTH_ON_VERSUS_OFF = 1.5
LATENCY_NOISE_FLOOR_MILLIS = 1.0
# Acceptance test 8: the configuration run with a small bulkhead, so the cap is reached.
SMALL_BULKHEAD_CONFIG = "bulkhead"
# Acceptance test 9 holds for ceilings sized for the machine. The first of these configurations present
# carries the verdict; "off" and the others are shown for comparison.
AT9_VERDICT_CONFIGS = ("sized", "on", "remote")

# Burst mode. Simulator and node log lines start with a local timestamp and may carry colour codes; the body of a
# logged response continues on the following lines without one.
ANSI_CODE = re.compile(r"\x1b\[[0-9;]*m")
LOG_TIMESTAMP = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}[-+]\d{4}) ")
BLOCK_SENT = re.compile(r"Streaming block (\d+) took:? ([\d,]+)ms")
PUBLISHER_RESPONSE = re.compile(r"Received Response: (\w+)")
ACKNOWLEDGED_BLOCK_NUMBER = re.compile(r"^\s*block_number: (\d+)")
BLOCK_CONSUMED = re.compile(r"Received block proof number (\d+)\.")
BURST_STARTS = re.compile(r"Burst starts at block (\d+)")
BURST_ENDED = re.compile(r"Burst ended: block (\d+)")
SIMULATOR_SETTING = re.compile(r"((?:generator|blockStream)\.\w+)=(\S+)")
FALLEN_BEHIND = "has fallen behind"
# Blocks before a burst that show the steady state it is compared with.
BLOCKS_BEFORE_BURST = 30
# A burst is over for the consumers once every one of them receives this many blocks in a row within the larger of
# these of its p99 delivery time before the burst.
RECOVERED_BLOCKS = 5
RECOVERED_FACTOR = 2
RECOVERED_EXTRA_MILLIS = 1_000
# A consumer still streaming at the end received one of the last few blocks.
STREAMING_AT_END_BLOCKS = 10

# Ingest stages: (label, latency counter, count counter, latency unit in nanoseconds).
INGEST_STAGES = (
    ("receive (header to proof)", "blocknode_publisher_receive_latency_ns_total",
     "blocknode_publisher_blocks_closed_complete_total", 1),
    ("hashing", "blocknode_hashing_block_time_total", "blocknode_verification_blocks_verified_total", 1),
    ("verification", "blocknode_verification_block_time_total",
     "blocknode_verification_blocks_verified_total", 1),
    ("persistence", "blocknode_files_recent_persistence_time_latency_ns_total",
     "blocknode_files_recent_blocks_written_total", 1),
)


class Run:
    """One configuration's raw results."""

    def __init__(self, directory: Path):
        self.label = directory.name
        self.directory = directory
        self.series = read_metrics(directory / "metrics.log")
        self.samples = read_k6_samples(directory / "k6-samples.csv")
        self.phases = phase_windows(self.samples)
        self.process = read_process(directory / "process.log")
        block_size = directory / "block-size.txt"
        self.block_size = block_size.read_text().strip() if block_size.exists() else None


def read_metrics(path: Path) -> dict:
    """Returns {(name, labels): [(epochMillis, value)]} from run.sh's scrape log."""
    series = {}
    if not path.exists():
        return series
    for line in path.read_text().splitlines():
        match = METRIC_LINE.match(line)
        if not match:
            continue
        millis, name, labels, value = match.groups()
        key = (name, tuple(sorted(LABEL.findall(labels or ""))))
        series.setdefault(key, []).append((int(millis), float(value)))
    return series


def read_k6_samples(path: Path) -> list:
    if not path.exists():
        return []
    with path.open(newline="") as file:
        rows = list(csv.DictReader(file))
    for row in rows:
        row["millis"] = int(row["timestamp"])
        row["tags"] = dict(
            pair.split("=", 1) for pair in (row.get("extra_tags") or "").split("&") if "=" in pair)
    return rows


def read_process(path: Path) -> list:
    """Returns [(epochMillis, cpuPercent, rssKb, bytesIn, bytesOut)]; traffic is None if not recorded. A sixth
    column, container_sampler.py's throttled %, is left out."""
    if not path.exists():
        return []
    rows = []
    for line in path.read_text().splitlines():
        fields = line.split()
        if len(fields) >= 5:
            rows.append((int(fields[0]), float(fields[1]), int(fields[2]), int(fields[3]), int(fields[4])))
        elif len(fields) == 3:
            rows.append((int(fields[0]), float(fields[1]), int(fields[2]), None, None))
    return rows


def phase_windows(samples: list) -> dict:
    """The k6 monitor tags every sample with its phase, so each phase spans its tagged samples."""
    windows = {}
    for row in samples:
        phase = row["tags"].get("phase")
        if row["metric_name"] == "monitor_samples" and phase in PHASES:
            start, end = windows.get(phase, (row["millis"], row["millis"]))
            windows[phase] = (min(start, row["millis"]), max(end, row["millis"]))
    return windows


def phase_of(run: Run, millis: int):
    for phase, (start, end) in run.phases.items():
        if start <= millis <= end:
            return phase
    return None


def values(run: Run, name: str, **labels) -> list:
    """Every sample of the series matching the name and labels, summed across other labels."""
    return series_values(run.series, name, **labels)


def series_values(series: dict, name: str, **labels) -> list:
    """Every sample of the series matching the name and labels, summed across other labels."""
    totals = {}
    for (series_name, series_labels), points in series.items():
        label_map = dict(series_labels)
        if series_name != name or any(label_map.get(key) != value for key, value in labels.items()):
            continue
        for millis, value in points:
            totals[millis] = totals.get(millis, 0.0) + value
    return sorted(totals.items())


def increase(run: Run, name: str, phase: str, **labels) -> float:
    points = [value for millis, value in values(run, name, **labels) if phase_of(run, millis) == phase]
    return points[-1] - points[0] if len(points) > 1 else 0.0


def interval_ratios(run: Run, numerator: str, denominator: str) -> dict:
    """Per scrape interval, the numerator's increase over the denominator's, grouped by phase."""
    top = dict(values(run, numerator))
    bottom = dict(values(run, denominator))
    times = sorted(set(top) & set(bottom))
    by_phase = {}
    for previous, current in zip(times, times[1:]):
        count = bottom[current] - bottom[previous]
        phase = phase_of(run, current)
        if count > 0 and phase:
            by_phase.setdefault(phase, []).append((top[current] - top[previous]) / count)
    return by_phase


def block_rates(run: Run) -> dict:
    points = values(run, "blocknode_files_recent_blocks_written_total")
    by_phase = {}
    for (previous, before), (current, after) in zip(points, points[1:]):
        phase = phase_of(run, current)
        if phase and current > previous:
            by_phase.setdefault(phase, []).append((after - before) * 1000 / (current - previous))
    return by_phase


def percentile(data: list, fraction: float):
    if not data:
        return None
    ordered = sorted(data)
    return ordered[min(len(ordered) - 1, int(round(fraction * (len(ordered) - 1))))]


def durations(run: Run, name: str, phase: str = None, status: str = None) -> list:
    return [
        float(row["metric_value"]) for row in run.samples
        if row["metric_name"] == "grpc_req_duration" and row.get("name") == name
        and (status is None or row.get("status") == status)
        and (phase is None or phase_of(run, row["millis"]) == phase)
    ]


def stalls(run: Run, phase: str) -> list:
    return [
        float(row["metric_value"]) for row in run.samples
        if row["metric_name"] == "time_since_block_advance_ms" and row["tags"].get("phase") == phase
    ]


def fmt(value, unit="", digits=1):
    return "n/a" if value is None else f"{value:,.{digits}f}{unit}"


def at8(runs: list, out: list) -> bool:
    out.append("## AT 8: getBlock and catch-up together are capped by the bulkhead\n")
    out.append("| Config | Permits | Max in use | get_block acquired / rejected | catch-up acquired / rejected | Verdict |")
    out.append("|---|---:|---:|---:|---:|---|")
    passed = True
    for run in runs:
        permits = max((value for _, value in values(run, "blocknode_bulkhead_read_permits")), default=None)
        in_use = max((value for _, value in values(run, "blocknode_bulkhead_read_in_use")), default=None)
        counts = {
            (method, status): increase(run, "blocknode_bulkhead_read_requests_total", "storm",
                                       method=method, status=status)
            for method in ("get_block", "subscriber_catch_up") for status in ("acquired", "rejected")
        }
        ok = permits is not None and in_use is not None and in_use <= permits
        if run.label == SMALL_BULKHEAD_CONFIG:
            # Under the cap is only evidence if the cap was reached, so calls must have been refused.
            ok &= counts[("get_block", "rejected")] + counts[("subscriber_catch_up", "rejected")] > 0
        passed &= ok
        out.append(
            f"| {run.label} | {fmt(permits, digits=0)} | {fmt(in_use, digits=0)} | "
            f"{counts[('get_block', 'acquired')]:,.0f} / {counts[('get_block', 'rejected')]:,.0f} | "
            f"{counts[('subscriber_catch_up', 'acquired')]:,.0f} / "
            f"{counts[('subscriber_catch_up', 'rejected')]:,.0f} | {'✅' if ok else '❌'} |")
    out.append(f"\nIn-use is sampled every scrape, so a short peak between scrapes is not seen. The "
               f"`{SMALL_BULKHEAD_CONFIG}` configuration has so few permits that the storm reaches the cap: it "
               "passes only if calls were refused at the cap and in-use never exceeded the permits. A catch-up "
               "read waits up to 100 ms for a permit before it counts as refused, so `getBlock`, which does not "
               "wait, is refused first.\n")
    return passed


def at9(runs: list, out: list) -> bool:
    out.append("## AT 9: publishing is unaffected by the storm\n")
    out.append("Per scrape interval: blocks persisted per second, and each ingest stage's mean time per block "
               "(median of the intervals in the phase). Time since the newest block advanced is from the k6 "
               "monitor.\n")
    out.append("| Config | Phase | Blocks/s | " + " | ".join(label for label, *_ in INGEST_STAGES)
               + " | Max time since advance |")
    out.append("|---|---|---:|" + "---:|" * len(INGEST_STAGES) + "---:|")
    passed = True
    verdict_config = next((label for label in AT9_VERDICT_CONFIGS if any(run.label == label for run in runs)), None)
    for run in runs:
        rates = block_rates(run)
        stages = {label: interval_ratios(run, top, bottom) for label, top, bottom, _ in INGEST_STAGES}
        for phase in PHASES:
            cells = [fmt(statistics.median(rates[phase]) if rates.get(phase) else None, digits=2)]
            for label, *_ in INGEST_STAGES:
                per_block = stages[label].get(phase)
                cells.append(fmt(statistics.median(per_block) / 1e6 if per_block else None, " ms", 2))
            cells.append(fmt(max(stalls(run, phase), default=None), " ms", 0))
            out.append(f"| {run.label} | {phase} | " + " | ".join(cells) + " |")
        verdict, reasons = at9_verdict(rates, stages, run)
        if run.label == verdict_config:
            passed &= verdict
            shown = "✅" if verdict else "❌ " + "; ".join(reasons)
        else:
            shown = "unaffected" if verdict else "affected: " + "; ".join(reasons)
        out.append(f"| {run.label} | **{'verdict' if run.label == verdict_config else 'for comparison'}** | {shown} |"
                   + " |" * (len(INGEST_STAGES) + 1))
    out.append(f"\nPass: storm blocks/s within {MAX_BLOCK_RATE_DROP:.0%} of baseline, each stage's storm median "
               f"at most {MAX_INGEST_LATENCY_GROWTH}x or {MAX_INGEST_LATENCY_EXTRA_MILLIS} ms more than baseline, "
               f"and the longest storm stall at most {MAX_EXTRA_STALL_MILLIS:,} ms longer than the baseline's. "
               f"The verdict is for `{verdict_config}`, the ceilings sized for the machine under test; the other "
               "configurations show what the same storm does without admission control or with ceilings sized "
               "for other hardware.\n")
    return passed


def at9_verdict(rates: dict, stages: dict, run: Run):
    reasons = []
    if rates.get("baseline") and rates.get("storm"):
        if statistics.median(rates["storm"]) < (1 - MAX_BLOCK_RATE_DROP) * statistics.median(rates["baseline"]):
            reasons.append("block rate dropped")
    else:
        reasons.append("no block rate samples")
    for label, per_phase in stages.items():
        if per_phase.get("baseline") and per_phase.get("storm"):
            baseline = statistics.median(per_phase["baseline"])
            allowed = max(MAX_INGEST_LATENCY_GROWTH * baseline, baseline + MAX_INGEST_LATENCY_EXTRA_MILLIS * 1e6)
            if statistics.median(per_phase["storm"]) > allowed:
                reasons.append(f"{label} slower")
    baseline_stall = max(stalls(run, "baseline"), default=0)
    storm_stall = max(stalls(run, "storm"), default=None)
    if storm_stall is None or storm_stall > baseline_stall + MAX_EXTRA_STALL_MILLIS:
        reasons.append("newest block stalled")
    return not reasons, reasons


def at10(runs: list, out: list) -> bool:
    out.append("## AT 10b: throttled API latency, admission control on versus off\n")
    out.append("Storm phase only; `getBlock` counts admitted calls (status OK), `serverStatus` is the k6 monitor.\n")
    out.append("| Config | getBlock p50 | getBlock p99 | getBlock OK / refused | serverStatus p50 | serverStatus p99 |")
    out.append("|---|---:|---:|---:|---:|---:|")
    stats = {}
    for run in runs:
        get_block = durations(run, "storm_get_block", status="0")
        refused = len(durations(run, "storm_get_block")) - len(get_block)
        status = durations(run, "monitor_server_status", phase="storm")
        stats[run.label] = {
            "getBlock p50": (percentile(get_block, 0.5), MAX_MEDIAN_GROWTH_ON_VERSUS_OFF),
            "getBlock p99": (percentile(get_block, 0.99), MAX_P99_GROWTH_ON_VERSUS_OFF),
            "serverStatus p50": (percentile(status, 0.5), MAX_MEDIAN_GROWTH_ON_VERSUS_OFF),
            "serverStatus p99": (percentile(status, 0.99), MAX_P99_GROWTH_ON_VERSUS_OFF),
        }
        out.append(f"| {run.label} | {fmt(percentile(get_block, 0.5), ' ms', 2)} | "
                   f"{fmt(percentile(get_block, 0.99), ' ms', 2)} | {len(get_block):,} / {refused:,} | "
                   f"{fmt(percentile(status, 0.5), ' ms', 2)} | {fmt(percentile(status, 0.99), ' ms', 2)} |")
    if "on" not in stats or "off" not in stats:
        out.append("\nNeeds both an `on` and an `off` run to compare.\n")
        return True
    slower = [
        name for name, (on, growth) in stats["on"].items()
        if on is None or stats["off"][name][0] is None
        or on > max(stats["off"][name][0] * growth, stats["off"][name][0] + LATENCY_NOISE_FLOOR_MILLIS)
    ]
    passed = not slower
    out.append(f"\nVerdict: {'✅' if passed else '❌ ' + ', '.join(slower)} (pass: with admission control on, each "
               f"median is at most {MAX_MEDIAN_GROWTH_ON_VERSUS_OFF}x and each p99 at most "
               f"{MAX_P99_GROWTH_ON_VERSUS_OFF}x the same value with it off, or {LATENCY_NOISE_FLOOR_MILLIS:.0f} ms "
               "more). The per-call cost in isolation is in the JMH benchmark.\n")
    return passed


def at11(directory: Path, out: list) -> bool:
    log = directory / "removed-setting" / "node.log"
    if not log.exists():
        return True
    count = sum(REMOVED_SETTING_WARNING in line for line in log.read_text().splitlines())
    passed = count == 1
    out.append("## AT 11: a removed per-client setting is reported once\n")
    out.append(f"Started with `THROTTLE_SERVERSTATUS_RATE_PER_SECOND=50`: {count} WARNING line(s) "
               f"\"{REMOVED_SETTING_WARNING}\". {'✅' if passed else '❌'}\n")
    return passed


def resources(runs: list, out: list):
    out.append("## Node resources\n")
    out.append("| Config | Block size | Phase | CPU % (median / max) | RSS MB (max) |")
    out.append("|---|---|---|---:|---:|")
    for run in runs:
        for phase in PHASES:
            rows = [(row[1], row[2]) for row in run.process if phase_of(run, row[0]) == phase]
            cpu = [row[0] for row in rows]
            out.append(f"| {run.label} | {run.block_size or 'n/a'} | {phase} | "
                       f"{fmt(statistics.median(cpu) if cpu else None, digits=0)} / "
                       f"{fmt(max(cpu, default=None), digits=0)} | "
                       f"{fmt(max((row[1] for row in rows), default=None) and max(row[1] for row in rows) / 1024, digits=0)} |")
    out.append("")


def capacity(directory: Path, out: list):
    """One row per load level of each capacity sweep, with the node's CPU and egress at that level."""
    run_dir = directory / "capacity"
    if not run_dir.exists():
        return
    process = read_process(run_dir / "process.log")
    block_size = run_dir / "block-size.txt"
    out.append("## Capacity calibration\n")
    if block_size.exists():
        out.append(f"Blocks: {block_size.read_text().strip()}. Every ceiling out of reach, read bulkhead 1,000.\n")
    for sweep in sorted(run_dir.glob("k6-get_block-*.csv")):
        get_block_sweep(sweep, process, out)
    subscriber_sweep(run_dir, process, out)


def window_usage(process: list, start: int, end: int):
    """The node's median CPU %, egress MB/s and maximum RSS in KB between two epoch millis; None if not sampled."""
    window = [row for row in process if start <= row[0] <= end]
    cpu = statistics.median(row[1] for row in window) if window else None
    traffic = [row for row in window if row[4] is not None]
    egress = ((traffic[-1][4] - traffic[0][4]) / ((traffic[-1][0] - traffic[0][0]) / 1000) / 1e6
              if len(traffic) > 1 and traffic[-1][0] > traffic[0][0] else None)
    rss = max((row[2] for row in window), default=None)
    return cpu, egress, rss


def get_block_sweep(sweep: Path, process: list, out: list):
    """One row per bn-capacity.js level: closed-loop getBlock throughput and latency."""
    by_level = {}
    for row in read_k6_samples(sweep):
        if row.get("scenario"):
            by_level.setdefault(row["scenario"], []).append(row)
    out.append(f"### {sweep.stem[3:]}\n")
    out.append("| VUs | Calls/s | p50 | p99 | Failed | Node CPU % (median) | Egress MB/s |")
    out.append("|---:|---:|---:|---:|---:|---:|---:|")
    for scenario, rows in sorted(by_level.items(), key=lambda item: int(item[0].rsplit("_", 1)[1])):
        level = int(scenario.rsplit("_", 1)[1])
        start = min(row["millis"] for row in rows)
        end = max(row["millis"] for row in rows)
        seconds = max((end - start) / 1000, 1)
        cpu, egress, _ = window_usage(process, start, end)
        calls = [float(row["metric_value"]) for row in rows
                 if row["metric_name"] == "grpc_req_duration" and row.get("status") == "0"]
        failed = sum(1 for row in rows if row["metric_name"] == "capacity_failed_calls")
        out.append(f"| {level} | {fmt(len(calls) / seconds, digits=1)} | "
                   f"{fmt(percentile(calls, 0.5), ' ms', 1)} | {fmt(percentile(calls, 0.99), ' ms', 1)} | "
                   f"{failed} | {fmt(cpu, digits=0)} | {fmt(egress, digits=1)} |")
    out.append("")


def level_windows(path: Path) -> list:
    """[(level, startMillis, endMillis)] from a run.sh levels log; empty if the sweep did not run."""
    if not path.exists():
        return []
    return [tuple(int(field) for field in line.split()) for line in path.read_text().splitlines() if line.strip()]


def scenario_windows(path: Path) -> list:
    """[(level, startMillis, endMillis)] per "<test>_<level>" scenario of a bn-capacity.js CSV."""
    if not path.exists():
        return []
    spans = {}
    for row in read_k6_samples(path):
        if row.get("scenario"):
            level = int(row["scenario"].rsplit("_", 1)[1])
            first, last = spans.get(level, (row["millis"], row["millis"]))
            spans[level] = (min(first, row["millis"]), max(last, row["millis"]))
    return [(level, first, last) for level, (first, last) in sorted(spans.items())]


def increase_between(series: dict, name: str, start: int, end: int) -> tuple:
    """How much a counter grew between two epoch millis, and over how many seconds of samples."""
    points = [(millis, value) for millis, value in series_values(series, name) if start <= millis <= end]
    if len(points) < 2:
        return 0.0, 0.0
    return points[-1][1] - points[0][1], (points[-1][0] - points[0][0]) / 1000


def ingest_at_rest(series: dict, process: list, window: tuple, out: list):
    """The node's cost with only the publisher: the subscriber sweep's level 0."""
    _, start, end = window
    cpu, _, _ = window_usage(process, start, end)
    blocks, block_seconds = increase_between(series, "blocknode_verification_blocks_verified_total", start, end)
    verification, _ = increase_between(series, "blocknode_verification_block_time_total", start, end)
    received, _ = increase_between(series, "blocknode_publisher_blocks_closed_complete_total", start, end)
    receive, _ = increase_between(series, "blocknode_publisher_receive_latency_ns_total", start, end)
    out.append("### ingest at rest (publisher only)\n")
    out.append("| Node CPU % (median) | Blocks/s | Verification ms per block | Receive ms per block |")
    out.append("|---:|---:|---:|---:|")
    out.append(f"| {fmt(cpu, digits=0)} | {fmt(blocks / block_seconds if block_seconds else None, digits=2)} | "
               f"{fmt(verification / blocks / 1e6 if blocks else None, digits=1)} | "
               f"{fmt(receive / received / 1e6 if received else None, digits=1)} |")
    out.append("")


def consumer_sweep(title: str, windows: list, series: dict, process: list, idle_cpu, out: list):
    """One row per consumer level, with each consumer's cost over the publisher-only node."""
    out.append(f"### {title}\n")
    out.append("| Consumers | Open subscriptions (median) | Node CPU % (median) | Cores per consumer over idle "
               "| Egress MB/s | Egress per consumer MB/s | CPU-s per MB served | RSS MB (max) |")
    out.append("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for level, start, end in windows:
        open_counts = [value for millis, value in series_values(series, "blocknode_subscriber_open_connections")
                       if start <= millis <= end]
        open_count = statistics.median(open_counts) if open_counts else None
        cpu, egress, rss = window_usage(process, start, end)
        extra_cores = (cpu - idle_cpu) / 100 if cpu is not None and idle_cpu is not None else None
        per_consumer = extra_cores / level if extra_cores is not None and level > 0 else None
        per_megabyte = extra_cores / egress if extra_cores is not None and egress else None
        out.append(f"| {level} | {fmt(open_count, digits=0)} | {fmt(cpu, digits=0)} | "
                   f"{fmt(per_consumer, digits=2)} | {fmt(egress, digits=1)} | "
                   f"{fmt(egress / level if egress is not None and level > 0 else None, digits=2)} | "
                   f"{fmt(per_megabyte if level > 0 else None, digits=4)} | "
                   f"{fmt(rss / 1024 if rss else None, digits=0)} |")
    out.append("\nOpen subscriptions below the level mean some consumers did not connect or their streams ended "
               "early; their row understates the cost per consumer.\n")


def subscriber_sweep(run_dir: Path, process: list, out: list):
    """The live and catching-up subscriber sweeps, plus the publisher-only baseline they are measured against."""
    live = level_windows(run_dir / "subscriber-levels.log")
    catchup = scenario_windows(run_dir / "k6-catchup.csv")
    if not live and not catchup:
        return
    series = read_metrics(run_dir / "metrics.log")
    idle = next((window for window in live if window[0] == 0), None)
    idle_cpu = window_usage(process, idle[1], idle[2])[0] if idle else None
    if idle:
        ingest_at_rest(series, process, idle, out)
    if live:
        consumer_sweep("live subscribers (simulator consumers, grpc-java)", live, series, process, idle_cpu, out)
    if catchup:
        consumer_sweep("catching-up subscribers (k6, the oldest blocks, repeated)", catchup, series, process,
                       idle_cpu, out)


def log_entries(path: Path) -> list:
    """[(epochMillis, text, starts an entry)] of a simulator or node log, colour codes removed. A line that
    continues an entry, e.g. the body of a logged response, carries the timestamp of the entry it continues."""
    entries, millis = [], None
    if not path.exists():
        return entries
    for raw in path.read_text(errors="replace").splitlines():
        line = ANSI_CODE.sub("", raw)
        match = LOG_TIMESTAMP.match(line)
        if match:
            millis = int(datetime.strptime(match.group(1), "%Y-%m-%d %H:%M:%S.%f%z").timestamp() * 1000)
        if millis is not None:
            entries.append((millis, line, match is not None))
    return entries


class PublisherTimeline:
    """What the publisher log says: per block, when sending started, how long it took and when the node
    acknowledged it; the node's other responses; the bursts as [(first block, first block after)]; the
    simulator settings."""

    def __init__(self, path: Path):
        self.sent, self.acknowledged, self.other_responses, self.bursts, self.settings = {}, {}, [], [], {}
        # An acknowledgement names its block on a following line, or not at all for block 0.
        acknowledgement_millis = None
        burst_start = None
        for millis, line, starts_entry in log_entries(path):
            if starts_entry and acknowledgement_millis is not None:
                self.acknowledged.setdefault(0, acknowledgement_millis)
                acknowledgement_millis = None
            if acknowledgement_millis is not None:
                number = ACKNOWLEDGED_BLOCK_NUMBER.match(line)
                if number:
                    self.acknowledged.setdefault(int(number.group(1)), acknowledgement_millis)
                    acknowledgement_millis = None
                continue
            sent = BLOCK_SENT.search(line)
            response = PUBLISHER_RESPONSE.search(line)
            started = BURST_STARTS.search(line)
            ended = BURST_ENDED.search(line)
            setting = SIMULATOR_SETTING.search(line)
            if sent:
                took = int(sent.group(2).replace(",", ""))
                self.sent[int(sent.group(1))] = (millis - took, took)
            elif response and response.group(1) == "acknowledgement":
                acknowledgement_millis = millis
            elif response:
                self.other_responses.append((millis, response.group(1)))
            elif started:
                burst_start = int(started.group(1))
            elif ended and burst_start is not None:
                self.bursts.append((burst_start, int(ended.group(1))))
                burst_start = None
            elif setting:
                self.settings[setting.group(1)] = setting.group(2)
        # A burst still open when the publisher stopped is the next period's, begun in the few blocks sent past the
        # run's last block. It has no after window, so it is left out.

    def setting(self, name: str, default: int) -> int:
        return int(self.settings.get(name, default).replace(",", ""))


def consumer_arrivals(run_dir: Path) -> dict:
    """{consumer: {block: epochMillis the consumer had all of it}} from the consumer logs."""
    arrivals = {}
    for path in sorted(run_dir.glob("consumer-*.log")):
        blocks = {}
        for millis, line, _ in log_entries(path):
            consumed = BLOCK_CONSUMED.search(line)
            if consumed:
                blocks.setdefault(int(consumed.group(1)), millis)
        arrivals[path.stem] = blocks
    return arrivals


def counter_increase(series: dict, name: str, start: int, end: int, **labels) -> float:
    points = [value for millis, value in series_values(series, name, **labels) if start <= millis <= end]
    return points[-1] - points[0] if len(points) > 1 else 0.0


def delivery_millis(timeline: PublisherTimeline, arrivals: dict, blocks: list) -> list:
    """Every consumer's time from the start of sending a block to having all of it, for the given blocks."""
    return [received[block] - timeline.sent[block][0]
            for received in arrivals.values() for block in blocks if block in received and block in timeline.sent]


def burst_window(label: str, blocks: list, timeline: PublisherTimeline, arrivals: dict, series: dict,
                 process: list, fallen_behind: list) -> str:
    """One row: the publisher, the consumers and the node over a range of blocks."""
    blocks = [block for block in blocks if block in timeline.sent]
    if not blocks:
        return f"| | {label} | 0 |" + " n/a |" * 8
    interval = timeline.setting("blockStream.millisecondsPerBlock", 1000)
    start = timeline.sent[blocks[0]][0]
    end = timeline.sent.get(blocks[-1] + 1, (timeline.sent[blocks[-1]][0] + interval,))[0]
    acknowledgement = [timeline.acknowledged[block] - timeline.sent[block][0]
                       for block in blocks if block in timeline.acknowledged]
    delivery = [millis / 1000 for millis in delivery_millis(timeline, arrivals, blocks)]
    cpu, egress, _ = window_usage(process, start, end)
    cpu_max = max((row[1] for row in process if start <= row[0] < end), default=None)
    history_reads = counter_increase(series, "blocknode_bulkhead_read_requests_total", start, end,
                                     method="subscriber_catch_up", status="acquired")
    pauses = sum(counter_increase(series, name, start, end) for name in (
        "blocknode_publisher_flow_control_aggregate_pauses_total",
        "blocknode_publisher_flow_control_individual_pauses_total",
        "blocknode_publisher_block_node_behind_sent_total",
        "blocknode_publisher_stall_timeouts_sent_total"))
    responses = sum(1 for millis, _ in timeline.other_responses if start <= millis < end)
    behind = sum(1 for millis in fallen_behind if start <= millis < end)

    def spread(values: list, unit: str, digits: int) -> str:
        if not values:
            return "n/a"
        return " / ".join(fmt(value, digits=digits) for value in
                          (percentile(values, 0.5), percentile(values, 0.99), max(values))) + unit

    return (f"| | {label} | {len(blocks)} | {spread(acknowledgement, ' ms', 0)} | "
            f"{fmt(max(timeline.sent[block][1] for block in blocks), ' ms', 0)} | {spread(delivery, ' s', 2)} | "
            f"{fmt(cpu, digits=0)} / {fmt(cpu_max, digits=0)} | {fmt(egress, digits=1)} | {behind} | "
            f"{history_reads:,.0f} | {responses} / {pauses:,.0f} |")


def recovery_seconds(timeline: PublisherTimeline, arrivals: dict, before: list, first_after: int, last: int):
    """Seconds from the end of a burst until every consumer attached before it got RECOVERED_BLOCKS blocks in a
    row back near its delivery time before it; None if that did not happen by the given last block."""
    attached = {name: received for name, received in arrivals.items() if any(block in received for block in before)}
    if not attached:
        return None
    thresholds = {}
    for name, received in attached.items():
        usual = percentile(delivery_millis(timeline, {name: received}, before), 0.99)
        thresholds[name] = max(RECOVERED_FACTOR * usual, usual + RECOVERED_EXTRA_MILLIS)
    blocks = sorted(block for block in timeline.sent if first_after <= block <= last)
    for index, block in enumerate(blocks):
        streak = blocks[index:index + RECOVERED_BLOCKS]
        if len(streak) == RECOVERED_BLOCKS and all(
                candidate in received and received[candidate] - timeline.sent[candidate][0] <= thresholds[name]
                for name, received in attached.items() for candidate in streak):
            return (timeline.sent[block][0] - timeline.sent[first_after][0]) / 1000
    return None


def burst(directory: Path, out: list):
    """Per burst, the publisher, the consumers and the node before, during and after it."""
    run_dir = directory / "burst"
    if not run_dir.exists():
        return
    timeline = PublisherTimeline(run_dir / "publisher.log")
    arrivals = consumer_arrivals(run_dir)
    series = read_metrics(run_dir / "metrics.log")
    process = read_process(run_dir / "process.log")
    fallen_behind = [millis for millis, line, _ in log_entries(run_dir / "node.log") if FALLEN_BEHIND in line]
    transactions = timeline.setting("generator.minTransactionsPerEvent", 1)
    blocks_per_second = 1000 / timeline.setting("blockStream.millisecondsPerBlock", 1000)
    base = timeline.setting("generator.minEventsPerBlock", 1)
    peak = timeline.setting("generator.burstEventsPerBlock", 0)
    block_size = run_dir / "block-size.txt"
    out.append("## Bursts\n")
    out.append(f"Base {base * transactions * blocks_per_second:,.0f} TPS ({base} events of {transactions} "
               f"transactions per block), bursts to {peak * transactions * blocks_per_second:,.0f} TPS, "
               f"{len(arrivals)} live consumers, node defaults. "
               f"Base blocks: {block_size.read_text().strip() if block_size.exists() else 'n/a'}.\n")
    if not timeline.sent or not timeline.bursts:
        out.append("No burst found in publisher.log.\n")
        return
    out.append("| Burst | Window | Blocks | Ack ms p50 / p99 / max | Send max | Delivery s p50 / p99 / max "
               "| Node CPU % median / max | Egress MB/s | Fell behind | Catch-up permits "
               "| Publisher responses / pauses |")
    out.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    last_block = max(timeline.sent)
    recoveries = []
    for index, (first, first_after) in enumerate(timeline.bursts):
        previous_end = timeline.bursts[index - 1][1] if index else 0
        next_start = timeline.bursts[index + 1][0] if index + 1 < len(timeline.bursts) else last_block + 1
        before = list(range(max(previous_end, first - BLOCKS_BEFORE_BURST), first))
        during = list(range(first, first_after))
        after = list(range(first_after, next_start))
        out.append(f"| {index + 1}: blocks {first:,} to {first_after - 1:,} |" + " |" * 10)
        for label, blocks in (("before", before), ("during", during), ("after", after)):
            out.append(burst_window(label, blocks, timeline, arrivals, series, process, fallen_behind))
        recoveries.append((index + 1, recovery_seconds(timeline, arrivals, before, first_after, next_start - 1)))
    streaming = sum(1 for received in arrivals.values()
                    if received and max(received) >= last_block - STREAMING_AT_END_BLOCKS)
    out.append("")
    for number, seconds in recoveries:
        out.append(f"- Burst {number}: consumers back to normal "
                   + (f"{seconds:,.0f} s after it ended." if seconds is not None else "not within the run."))
    out.append(f"- Consumers still streaming at the end: {streaming} of {len(arrivals)}.\n")
    out.append("Ack: from the start of sending a block to the node's acknowledgement, the publisher's view of ingest. "
               "Send max: the longest a block took to send, which grows if the node pushes back. Delivery: from the "
               "start of sending a block to a consumer having all of it, over every consumer. Fell behind: live "
               "sessions whose queue overflowed, so they read from storage. Catch-up permits: read permits subscriber "
               "sessions took to look for a block in storage. A live session also takes one when its queue runs "
               "dry partway through a block that is not stored yet, about one per block per consumer, so compare "
               "with the before window. Publisher responses / pauses: responses other than "
               "acknowledgements, and the node's flow control pauses, behind and stall messages. Back to normal: "
               f"every consumer attached before the burst gets {RECOVERED_BLOCKS} blocks in a row within "
               f"{RECOVERED_FACTOR}x, or {RECOVERED_EXTRA_MILLIS:,} ms more than, its p99 delivery before the burst. "
               "Metrics are scraped every SCRAPE_INTERVAL_SECONDS, so short windows hold few samples.\n")


def main() -> int:
    directory = Path(sys.argv[1])
    runs = [Run(path) for path in sorted(directory.iterdir())
            if path.is_dir() and (path / "k6-samples.csv").exists()]
    out = [f"# Throttle benchmark: {directory.name}\n"]
    passed = True
    if runs:
        passed &= at8(runs, out)
        passed &= at9(runs, out)
        passed &= at10(runs, out)
    passed &= at11(directory, out)
    if runs:
        resources(runs, out)
    capacity(directory, out)
    burst(directory, out)
    (directory / "summary.md").write_text("\n".join(out))
    print("\n".join(out))
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
