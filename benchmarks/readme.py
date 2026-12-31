#!/usr/bin/env python3
"""The runs for most tables in docs/benchmarks.md: ./readme.py run <results.jsonl> [rounds] [rounds with losses], then ./readme.py tables <results.jsonl>

The runs take about 70 minutes with 5 and 10 rounds. Leave the machine alone meanwhile. After ./cpus.sh 0 2, run-one and tables-one do the
same with one processor for each side, which takes about 25 minutes. The runs start with ./check.py, which looks whether the
libraries really have the same settings."""
import collections
import json
import statistics
import sys

import bench
import check
from harness import processors, spread

NAMES = {"moqt-net": "MoQT.NET", "moq-dev": "moq-dev/moq", "moq-rs": "cloudflare/moq-rs", "go": "mengelbart/moqtransport"}
# Each library is next to MoQT.NET with the same draft.
PAIRS = {"moqt-net": "MoQT.NET, draft 23", "go": "mengelbart/moqtransport, draft 23", "moqt-net-22": "MoQT.NET, draft 22", "moq-dev": "moq-dev/moq, draft 22",
         "moqt-net-18": "MoQT.NET, draft 18", "moq-rs": "cloudflare/moq-rs, draft 18"}
SMALL = {"size": 160, "group": 50, "window": 1_600_000}
VIDEO = {"size": 20_000, "group": 60}
# How far the publisher may be ahead matters a lot with small objects, so they come with two limits.
LOADS = {
    "small": SMALL,
    "small-close": {**SMALL, "window": 400_000},
    "video": VIDEO,
    "far-video": {**VIDEO, "link": (50, 0, 200, 100), "warm": 4, "seconds": 6},
    "small-25": {**SMALL, "subs": 25},
    "small-25-close": {**SMALL, "window": 400_000, "subs": 25},
    "video-25": {**VIDEO, "subs": 25},
    "audio-100": {"size": 160, "group": 1, "rate": 50, "subs": 100, "seconds": 6},
    "live-lossy": {**VIDEO, "rate": 60, "link": (20, 1, 50, 100), "warm": 3, "seconds": 12},
}
ROWS = {
    "small": ("Small objects (160 bytes), up to 1.6 MB ahead, objects/s", "objects", "{:,.0f}"),
    "small-close": ("Small objects, up to 400 kB ahead, objects/s", "objects", "{:,.0f}"),
    "small-25": ("Small objects to 25 subscribers, up to 1.6 MB ahead, objects/s each", "objects", "{:,.0f}"),
    "small-25-close": ("Small objects to 25 subscribers, up to 400 kB ahead, objects/s each", "objects", "{:,.0f}"),
    "video": ("Video (20 kB objects), Mbit/s", "mbit", "{:,.0f}"),
    "video-25": ("Video to 25 subscribers, Mbit/s each", "mbit", "{:,.0f}"),
    "far-video": ("Video over 200 Mbit/s with a 100 ms round trip, Mbit/s", "mbit", "{:,.0f}"),
    "audio-100": ("Live audio to 100 subscribers, delay in ms (p99)", "p99", "{:,.1f}"),
    "live-lossy": ("Live 10 Mbit/s video with 1% loss, delay in ms (p99)", "p99", "{:,.0f}"),
}
# settings: (title, loads, libraries). Go only has Reno. With 1% loss and this round trip, CUBIC and Reno only reach about 4 Mbit/s with most of
# the libraries, which is too little for the live video, so that's only there with BBR and with the defaults.
TABLES = {
    "equal": ("The same settings, with CUBIC (Reno in Go)", [load for load in ROWS if load != "live-lossy"], PAIRS),
    "bbr": ("The same settings, with each library's BBR", ["far-video", "live-lossy"], {name: NAMES[name] for name in NAMES if name != "go"}),
    "defaults": ("Each library's defaults", ["small", "video", "video-25", "live-lossy"], NAMES),
}

ONE_PROCESSOR = {"equal": ("The same settings, with one processor for each side", TABLES["equal"][1], NAMES)}


def has_run(load, library):
    """Go has no call for several subscribers, so those rows would measure the test program."""
    return library != "go" or LOADS[load].get("subs", 1) == 1


def measure(path, chosen, rounds, lossy_rounds):
    for number in range(max(rounds, lossy_rounds)):
        for settings, (_, loads, libraries) in chosen.items():
            for load in loads:
                if number >= (lossy_rounds if load == "live-lossy" else rounds):
                    continue
                entries = [library for library in libraries if has_run(load, library)]
                first = number % len(entries)  # They take turns at being first.
                for library in entries[first:] + entries[:first]:
                    try:
                        result = bench.run(library, seed=number + 1, settings=settings, **LOADS[load])
                    except (RuntimeError, OSError) as error:
                        result = {"error": str(error)}
                    with open(path, "a") as file:
                        file.write(json.dumps({"load": load, "library": library, "settings": settings, **result}) + "\n")


def tables(path, chosen):
    runs = collections.defaultdict(list)
    with open(path) as file:
        for line in file:
            run = json.loads(line)
            runs[run["settings"], run["load"], run["library"]].append(run)

    def cell(settings, load, library):
        everything = runs[settings, load, library]
        good = [run for run in everything if "error" not in run and run["mbit"] > 0]
        warn(f"{settings}, {load}, {library}", LOADS[load].get("rate"), everything, good)
        _, key, form = ROWS[load]
        return spread([run[key] for run in good], form) if good else "-"

    for settings, (title, loads, libraries) in chosen.items():
        print(f"\n{title}\n\n| | " + " | ".join(libraries.values()) + " |")
        print("|---|" + "---:|" * len(libraries))
        for load in loads:
            print(f"| {ROWS[load][0]} | " + " | ".join(cell(settings, load, library) for library in libraries) + " |")
        if settings == "defaults":
            print("\nMsQuic's CUBIC has [a bug](https://github.com/microsoft/msquic/issues/6640) that makes it too fast after a loss, so MoQT.NET's delay with 1% loss is better than it should be.")
    print("\nMemory at its highest in MB, publisher / subscribers\n")
    for (settings, load, library), some in runs.items():
        peaks = [run["memory"] for run in some if "memory" in run]
        if peaks:
            print(f"{settings:10}{load:16}{library:13}" + " / ".join(f"{statistics.median(side):,.0f}" for side in zip(*peaks)))


def warn(name, rate, everything, good):
    """Points out what a median would hide."""
    if len(good) < len(everything):
        print(f"{name}: {len(everything) - len(good)} of {len(everything)} runs failed", file=sys.stderr)
    if rate and good and min(run["objects"] for run in good) < 0.98 * rate:
        arrived = [run["objects"] for run in good]
        print(f"{name}: only {arrived} of {rate} objects a second arrived, so the delay looks better than it is", file=sys.stderr)
    if rate and good and max(run["late"][1] for run in good) > 5:
        print(f"{name}: the publisher was up to {[run['late'][1] for run in good]} ms late, which is part of the delay", file=sys.stderr)
    if any(run["gaps"] for run in good):
        print(f"{name}: {[run['gaps'] for run in good]} gaps, see ./missing.py", file=sys.stderr)


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] not in ("run", "tables", "run-one", "tables-one"):
        sys.exit(__doc__)
    wanted = ONE_PROCESSOR if sys.argv[1].endswith("-one") else TABLES
    if sys.argv[1].startswith("run"):
        if wanted is ONE_PROCESSOR and any(not processors(side).isdigit() for side in ("publisher", "subscriber")):
            sys.exit("Each side needs one processor: sudo ./cpus.sh 0 2")
        counts = [int(value) for value in sys.argv[3:]]
        check.stop_if_different()
        measure(sys.argv[2], wanted, *(counts + [5, 10][len(counts):]))
    else:
        tables(sys.argv[2], wanted)
