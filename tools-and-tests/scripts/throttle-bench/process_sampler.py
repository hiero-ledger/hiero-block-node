# SPDX-License-Identifier: Apache-2.0
"""Samples one process's CPU, memory and network traffic for run.sh, one line per interval on stdout:
epochMillis cpuPercent rssKb bytesIn bytesOut (the byte counts are totals since the process started).

CPU comes from the change in the process's cumulative CPU time between samples, because macOS `ps %cpu` is a
decaying average over up to a minute, which smears load levels that last 30 s. Traffic comes from nettop, run
once in streaming mode, because each nettop start costs about 5 s, on a pseudo-terminal, because nettop
buffers its output when writing to a pipe. macOS only.

Usage: python3 process_sampler.py PID INTERVAL_SECONDS
"""

import os
import pty
import signal
import subprocess
import sys
import time


def cpu_time_seconds(text: str) -> float:
    """Parses ps cputime, [[dd-]hh:]mm:ss.ss, into seconds."""
    days = 0
    if "-" in text:
        day_text, text = text.split("-", 1)
        days = int(day_text)
    seconds = 0.0
    for part in text.split(":"):
        seconds = seconds * 60 + float(part)
    return days * 86_400 + seconds


def cpu_and_memory(pid: int):
    """(cumulative CPU seconds, RSS in KB), or None once the process is gone."""
    fields = subprocess.run(["ps", "-o", "cputime=,rss=", "-p", str(pid)],
                            capture_output=True, text=True).stdout.split()
    if len(fields) != 2:
        return None
    return cpu_time_seconds(fields[0]), int(fields[1])


def lines(terminal: int):
    """Yields nettop's output lines until it exits (the pseudo-terminal then reports an I/O error)."""
    with os.fdopen(terminal, "r", errors="replace") as reader:
        try:
            yield from reader
        except OSError:
            return


def main() -> int:
    pid = int(sys.argv[1])
    interval = sys.argv[2]
    terminal, nettop_side = pty.openpty()
    nettop = subprocess.Popen(
        ["nettop", "-P", "-p", str(pid), "-x", "-J", "bytes_in,bytes_out", "-s", interval, "-L", "0"],
        stdout=nettop_side, stderr=subprocess.DEVNULL, close_fds=True)
    os.close(nettop_side)

    def stop(signal_number, frame):
        nettop.terminate()
        sys.exit(0)

    signal.signal(signal.SIGTERM, stop)
    previous = None
    for line in lines(terminal):
        # Each sample is a header line ("time,,bytes_in,bytes_out,") and then one line for the process
        # ("00:47:47.550238,java.1234,1000,2000,").
        fields = line.strip().split(",")
        if len(fields) < 4 or fields[0] == "time" or not fields[2].isdigit() or not fields[3].isdigit():
            continue
        usage = cpu_and_memory(pid)
        if usage is None:
            break
        now = time.time()
        if previous is not None:
            cpu_percent = (usage[0] - previous[1]) / (now - previous[0]) * 100
            print(f"{int(now * 1000)} {cpu_percent:.1f} {usage[1]} {fields[2]} {fields[3]}", flush=True)
        previous = (now, usage[0])
    nettop.terminate()
    return 0


if __name__ == "__main__":
    sys.exit(main())
