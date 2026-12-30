#!/usr/bin/env python3
"""The runs for the table in the README: ./readme.py run <results.jsonl> [rounds] [rounds with losses], then ./readme.py table <results.jsonl>

The runs take about 40 minutes with 5 and 10 rounds. Leave the machine alone meanwhile."""
import collections
import json
import statistics
import sys

import bench
from harness import spread

NAMES = {"moqt-net": "MoQT.NET", "moq-dev": "moq-dev/moq", "moq-rs": "cloudflare/moq-rs", "go": "mengelbart/moqtransport"}
SMALL = {"size": 160, "group": 50, "window": 1_600_000}
SMALL_CLOSE = {**SMALL, "window": 400_000}
VIDEO = {"size": 20_000, "group": 60}
LOADS = {
    "small": SMALL,
    "small-close": SMALL_CLOSE,
    "video": VIDEO,
    "far-video": {**VIDEO, "link": (50, 0, 200, 100), "warm": 4, "seconds": 6},
    "small-25": {**SMALL, "subs": 25},
    "small-25-close": {**SMALL_CLOSE, "subs": 25},
    "video-25": {**VIDEO, "subs": 25},
    "audio-100": {"size": 160, "group": 1, "rate": 50, "subs": 100, "seconds": 6},
    "live-lossy": {**VIDEO, "rate": 60, "link": (20, 1, 50, 100), "warm": 3, "seconds": 12},
}
# How far the publisher may be ahead matters a lot with small objects, and each library is best with another value.
# So the table has the better one of these for each.
CLOSER = {"small": "small-close", "small-25": "small-25-close"}
WITH_BBR = ("far-video", "live-lossy")
ROWS = (
    ("small", "Small objects (160 bytes), objects/s", "objects", "{:,.0f}"),
    ("small-25", "The same to 25 subscribers, objects/s each", "objects", "{:,.0f}"),
    ("video", "Video (20 kB objects), Mbit/s", "mbit", "{:,.0f}"),
    ("video-25", "The same to 25 subscribers, Mbit/s each", "mbit", "{:,.0f}"),
    ("far-video", "Video over 200 Mbit/s with a 100 ms round trip, Mbit/s", "mbit", "{:,.0f}"),
    ("audio-100", "Live audio to 100 subscribers, delay in ms (p99)", "p99", "{:,.1f}"),
    ("live-lossy", "Live 10 Mbit/s video with 1% loss, delay in ms (p99)", "p99", "{:,.0f}"),
)


def measure(path, rounds, lossy_rounds):
    for number in range(max(rounds, lossy_rounds)):
        for load, options in LOADS.items():
            if number >= (lossy_rounds if load == "live-lossy" else rounds):
                continue
            # Go has no call for several subscribers, so those rows would measure the test program.
            entries = [(library, False) for library in NAMES if library != "go" or options.get("subs", 1) == 1]
            if load in WITH_BBR:
                entries.append(("moqt-net", True))
            first = number % len(entries)  # They take turns at being first.
            for library, bbr in entries[first:] + entries[:first]:
                try:
                    result = bench.run(library, seed=number + 1, bbr=bbr, **options)
                except (RuntimeError, OSError) as error:
                    result = {"error": str(error)}
                with open(path, "a") as file:
                    file.write(json.dumps({"load": load, "library": library, "bbr": bbr, **result}) + "\n")


def table(path):
    runs = collections.defaultdict(list)
    with open(path) as file:
        for line in file:
            run = json.loads(line)
            runs[run["load"], run["library"], run["bbr"]].append(run)

    def cell(load, library, key, form, bbr=False):
        everything = runs[load, library, bbr]
        good = [run for run in everything if "error" not in run and run["mbit"] > 0]
        check(load, library, everything, good)
        if load in CLOSER:
            closer = [run for run in runs[CLOSER[load], library, bbr] if "error" not in run]
            check(CLOSER[load], library, runs[CLOSER[load], library, bbr], closer)
            good = max(good, closer, key=lambda some: statistics.median(run[key] for run in some) if some else 0)
        return spread([run[key] for run in good], form) if good else "-"

    print("| | " + " | ".join(NAMES.values()) + " |")
    print("|---|" + "---:|" * len(NAMES))
    for load, name, key, form in ROWS:
        print(f"| {name} | " + " | ".join(cell(load, library, key, form) for library in NAMES) + " |")
    print("\nMoQT.NET with BBR:", cell("far-video", "moqt-net", "mbit", "{:,.0f}", True), "Mbit/s over the long line, and",
          cell("live-lossy", "moqt-net", "p99", "{:,.0f}", True), "ms with losses")
    print("\nMemory at its highest in MB, publisher / subscribers\n")
    for load in LOADS:
        for library in NAMES:
            peaks = [run["memory"] for run in runs[load, library, False] if "memory" in run]
            if peaks:
                print(f"{load:16}{library:10}" + " / ".join(f"{statistics.median(side):,.0f}" for side in zip(*peaks)))


def check(load, library, everything, good):
    """Points out what a median would hide."""
    if len(good) < len(everything):
        print(f"{load}, {library}: {len(everything) - len(good)} of {len(everything)} runs failed", file=sys.stderr)
    rate = LOADS[load].get("rate")
    if rate and good and min(run["objects"] for run in good) < 0.98 * rate:
        arrived = [run["objects"] for run in good]
        print(f"{load}, {library}: only {arrived} of {rate} objects a second arrived, so the delay looks better than it is", file=sys.stderr)
    if any(run["gaps"] for run in good):
        print(f"{load}, {library}: {[run['gaps'] for run in good]} gaps, see ./missing.py", file=sys.stderr)


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] not in ("run", "table"):
        sys.exit(__doc__)
    if sys.argv[1] == "run":
        counts = [int(value) for value in sys.argv[3:]]
        measure(sys.argv[2], *(counts + [5, 10][len(counts):]))
    else:
        table(sys.argv[2])
