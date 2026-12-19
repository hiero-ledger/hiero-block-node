# SPDX-License-Identifier: Apache-2.0
"""Samples a Docker container's CPU, memory and network traffic for run.sh, one line per interval on stdout, in
process_sampler.py's format with one more column: epochMillis cpuPercent rssKb bytesIn bytesOut throttledPercent.

CPU comes from the change in the container's cgroup v2 usage_usec between samples, in % of one core. Throttled is
the change in throttled_usec, in % of the interval: time the container's --cpus limit held it back. Memory is
memory.current, and traffic is eth0's totals since the container started. Each sample reads them with one
docker exec.

Usage: python3 container_sampler.py CONTAINER INTERVAL_SECONDS
"""

import signal
import subprocess
import sys
import time

READ_COUNTERS = "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.current /proc/net/dev"
# docker exec fails while the container stops; give up after this many failures in a row.
FAILURES_BEFORE_EXIT = 5


def counters(container: str):
    """(usage µs, throttled µs, memory bytes, bytes in, bytes out), or None if they could not be read."""
    result = subprocess.run(["docker", "exec", container, "sh", "-c", READ_COUNTERS],
                            capture_output=True, text=True)
    if result.returncode != 0:
        return None
    cpu = {}
    memory = traffic = None
    for line in result.stdout.splitlines():
        fields = line.split()
        if len(fields) == 2 and fields[0] in ("usage_usec", "throttled_usec"):
            cpu[fields[0]] = int(fields[1])
        elif len(fields) == 1 and fields[0].isdigit():
            memory = int(fields[0])
        elif ":" in line and line.split(":", 1)[0].strip() == "eth0":
            # A large receive count runs into the colon ("eth0:123456789"), so split on it first.
            device = line.split(":", 1)[1].split()
            traffic = (int(device[0]), int(device[8]))
    if "usage_usec" not in cpu or memory is None or traffic is None:
        return None
    return cpu["usage_usec"], cpu.get("throttled_usec", 0), memory, traffic[0], traffic[1]


def main() -> int:
    container, interval = sys.argv[1], float(sys.argv[2])
    signal.signal(signal.SIGTERM, lambda signal_number, frame: sys.exit(0))
    previous = None
    failures = 0
    while failures < FAILURES_BEFORE_EXIT:
        started = time.time()
        sample = counters(container)
        now = (started + time.time()) / 2
        if sample is None:
            failures += 1
        else:
            failures = 0
            if previous is not None:
                elapsed_micros = (now - previous[0]) * 1_000_000
                cpu_percent = (sample[0] - previous[1][0]) / elapsed_micros * 100
                throttled_percent = (sample[1] - previous[1][1]) / elapsed_micros * 100
                print(f"{int(now * 1000)} {cpu_percent:.1f} {sample[2] // 1024} {sample[3]} {sample[4]} "
                      f"{throttled_percent:.1f}", flush=True)
            previous = (now, sample)
        time.sleep(interval)
    return 0


if __name__ == "__main__":
    sys.exit(main())
