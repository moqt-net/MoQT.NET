#!/usr/bin/env python3
"""WebTransport against plain QUIC, and datagrams against streams: ./transports.py run <results.jsonl> [rounds] [loads], then ./transports.py table <results.jsonl>

The runs take about 55 minutes with 5 rounds. Leave the machine alone meanwhile. The loads are names like small, and all of them if there are none."""
import collections
import json
import statistics
import sys

import bench
from harness import spread
from readme import CLOSER, LOADS, NAMES

FAST = {"size": 1000, "group": 1, "seconds": 5}
AUDIO_LOSSY = {"size": 160, "group": 1, "rate": 50, "link": (20, 2, 50, 100), "warm": 3, "seconds": 12}
# name: (what it is, which figure of bench.py counts, the options, the ways to send it)
QUIC, WEB = {}, {"transport": "webtransport"}
DATAGRAMS = {"datagrams": True}
RUNS = {
    "small": ("Small objects, thousands a second", "objects", LOADS["small"], (QUIC, WEB)),
    "small-25": ("The same to 25 subscribers, thousands a second each", "objects", LOADS["small-25"], (QUIC, WEB)),
    "video": ("Video, Mbit/s", "mbit", LOADS["video"], (QUIC, WEB)),
    "video-25": ("The same to 25 subscribers, Mbit/s each", "mbit", LOADS["video-25"], (QUIC, WEB)),
    "audio-100": ("Live audio to 100 subscribers, delay in ms (p99)", "p99", LOADS["audio-100"], (QUIC, WEB, DATAGRAMS)),
    "audio-lossy": ("Live audio with 2% loss, delay in ms (p99)", "p99", AUDIO_LOSSY, (QUIC, DATAGRAMS)),
    "fast-20k": ("20,000 objects of 1,000 bytes a second, delay in ms (p99)", "p99", {**FAST, "rate": 20_000}, (DATAGRAMS,)),
    "fast-60k": ("60,000 of them a second, delay in ms (p99)", "p99", {**FAST, "rate": 60_000}, (DATAGRAMS,)),
}


def name_of(way):
    return "webtransport" if way is WEB else "datagrams" if way is DATAGRAMS else "quic"


def loads(names):
    """The options and the ways of each load. Small objects come with both limits for how far the publisher may be ahead, like in readme.py."""
    for name in names or RUNS:
        _, _, options, ways = RUNS[name]
        yield name, options, ways
        if name in CLOSER:
            yield CLOSER[name], LOADS[CLOSER[name]], ways


def measure(path, rounds, names):
    for number in range(rounds):
        for load, options, ways in loads(names):
            # Go has no call for several subscribers, so those rows would measure the test program.
            entries = [(library, way) for library in NAMES if library != "go" or options.get("subs", 1) == 1 for way in ways]
            first = number * len(ways) % len(entries) + number % len(ways)  # They take turns at being first.
            for library, way in entries[first:] + entries[:first]:
                try:
                    result = bench.run(library, seed=number + 1, **options, **way)
                except (RuntimeError, OSError) as error:
                    result = {"error": str(error)}
                with open(path, "a") as file:
                    file.write(json.dumps({"load": load, "library": library, "way": name_of(way), **result}) + "\n")


def table(path):
    runs = collections.defaultdict(list)
    with open(path) as file:
        for line in file:
            run = json.loads(line)
            runs[run["load"], run["library"], run["way"]].append(run)

    def find_good(load, library, way):
        everything = runs[load, library, way]
        good = [run for run in everything if "error" not in run and run["mbit"] > 0]
        if len(good) < len(everything):
            print(f"{load}, {library}, {way}: {len(everything) - len(good)} of {len(everything)} runs failed", file=sys.stderr)
        return good

    def cell(load, library, way, key):
        good = find_good(load, library, way)
        if load in CLOSER:
            good = max(good, find_good(CLOSER[load], library, way), key=lambda some: statistics.median(run[key] for run in some) if some else 0)
        if not good:
            return "-"
        if key == "arrived":  # Objects under way at both ends of the measurement can make this a little more or less than it is.
            return spread([min(100, 100 * run["objects"] / run["written"]) for run in good], "{:.1f}")
        values = [run[key] / (1000 if key == "objects" else 1) for run in good]
        return spread(values, "{:,.0f}" if key == "mbit" else "{:,.1f}")

    print("| | | " + " | ".join(NAMES.values()) + " |")
    print("|---|---|" + "---:|" * len(NAMES))
    for load, (title, key, options, ways) in RUNS.items():
        for way in map(name_of, ways):
            print(f"| {title} | {way} | " + " | ".join(cell(load, library, way, key) for library in NAMES) + " |")
            if options.get("rate"):
                print(f"| Arrived, % | {way} | " + " | ".join(cell(load, library, way, "arrived") for library in NAMES) + " |")


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] not in ("run", "table"):
        sys.exit(__doc__)
    if sys.argv[1] == "run":
        measure(sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 5, sys.argv[4:])
    else:
        table(sys.argv[2])
