#!/usr/bin/env python3
"""Counts the objects that subscribers never got: ./missing.py <library> <small|small-25|video|video-25> [runs] [port]

bench.py only counts gaps, which is an object that isn't the one after the last. A changed order gives gaps too."""
import json
import sys
import time

from harness import DIFFERENT_OBJECTS, FIRST_OBJECT, GAPS, PAUSE, WRITTEN, Programs
from readme import LOADS


def run(library, load, port=5000, seconds=7):
    options = LOADS[load]
    subs = options.get("subs", 1)
    with Programs() as programs:
        shared = programs.shared(options.get("window", 4 << 20), wants_missing=True)
        settings = {"size": options["size"], "group": options["group"], "rate": 0, "subs": subs}
        programs.start(library, "pub", port, shared, **settings)
        time.sleep(0.7)
        programs.start(library, "sub", port, shared, **settings)
        programs.wait_until_sending([shared])
        time.sleep(seconds)
        shared[PAUSE] = 1

        # What is under way can still arrive, so this waits until nothing has for 2 seconds.
        last, quiet = None, 0
        while quiet < 20:
            time.sleep(0.1)
            now = [shared[WRITTEN], *shared.values(DIFFERENT_OBJECTS, subs)]
            quiet = quiet + 1 if now == last else 0
            last = now
        written = now[0]
        missing = [written - count for count in now[1:]]
        return {"library": library, "load": load, "written": written, "missing": missing,
                "before the first": shared.values(FIRST_OBJECT, subs), "percent": round(100 * sum(missing) / written / subs, 4), "gaps": shared[GAPS], "log": programs.log()}


if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    for _ in range(int(sys.argv[3]) if len(sys.argv) > 3 else 1):
        print(json.dumps(run(sys.argv[1], sys.argv[2], *map(int, sys.argv[4:5]))), flush=True)
