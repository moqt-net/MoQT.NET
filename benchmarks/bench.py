#!/usr/bin/env python3
"""One run of one library, on this machine or over a simulated line. Prints the result as a line of JSON.

  ./bench.py moqt-net --size 160 --group 50 --window 1600000 --settings defaults
  ./bench.py moq-rs --size 20000 --group 60 --rate 60 --link 20,1,50,100
"""
import argparse
import json
import time

from harness import (BYTES_READ, DELAY_COUNT, GAPS, LATE_MAX, LATE_SUM, LIBRARIES, OBJECTS_READ, SETTINGS, WRITTEN, Programs, cpu_seconds, peak_memory,
                     percentile)


def snapshot(shared, subs, processes):
    return {"time": time.monotonic(), "written": shared[WRITTEN], "delays": shared[DELAY_COUNT], "bytes": sum(shared.values(BYTES_READ, subs)),
            "objects": sum(shared.values(OBJECTS_READ, subs)), "late": shared[LATE_SUM], "cpu": [cpu_seconds(process) for process in processes]}


def run(library, size, group, rate=0, subs=1, window=4 << 20, warm=2, seconds=5, link=None, seed=0, port=5000, settings="equal", transport="quic", datagrams=False):
    """Everything is for each subscriber: "mbit" and "objects" per second, and with a rate the delays in ms, from when an object was due.

    "late" is the part of the delays from before the publisher could write an object: the mean and the most in ms."""
    with Programs() as programs:
        shared = programs.shared(window, wants_delays=rate > 0)
        subscriber_port = port
        if link:
            subscriber_port = port + 1
            programs.link(*link, [(subscriber_port, port)], seed)
        load = {"size": size, "group": group, "rate": rate, "subs": subs, "transport": transport, "datagrams": datagrams, "settings": SETTINGS[settings]}
        publisher = programs.start(library, "pub", port, shared, **load)
        time.sleep(0.7)
        subscriber = programs.start(library, "sub", subscriber_port, shared, **load)
        programs.wait_until_sending([shared])
        time.sleep(warm)

        processes = [publisher, subscriber]
        shared[LATE_MAX] = 0
        before = snapshot(shared, subs, processes)
        time.sleep(seconds)
        programs.check()
        after = snapshot(shared, subs, processes)
        if not link and not datagrams:
            time.sleep(0.5)
            waited = 0.5
            while sum(shared.values(BYTES_READ, subs)) == after["bytes"]:
                if waited >= 20:
                    raise RuntimeError(f"Nothing arrives any more. {programs.log()}")
                time.sleep(0.1)
                waited += 0.1
            if waited > 0.5:
                raise RuntimeError(f"Nothing arrived for {waited:.1f} seconds. {programs.log()}")
        took = after["time"] - before["time"]
        result = {
            "mbit": round((after["bytes"] - before["bytes"]) * 8 / took / 1e6 / subs, 2),
            "objects": round((after["objects"] - before["objects"]) / took / subs, 1),
            "written": round((after["written"] - before["written"]) / took, 1),
            "gaps": shared[GAPS],
            "cpu": [round((b - a) / took * 100) for a, b in zip(before["cpu"], after["cpu"])],
            "memory": [round(peak_memory(process)) for process in processes],
        }
        if rate:
            delays = shared.delays(before["delays"])
            result.update({f"p{share}": percentile(delays, share / 100) for share in (50, 90, 99)}, max=percentile(delays, 1))
            written = max(1, after["written"] - before["written"])
            result["late"] = [round((after["late"] - before["late"]) / written / 1e6, 2), round(shared[LATE_MAX] / 1e6, 2)]
        if programs.log():
            result["log"] = programs.log()
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("library", choices=LIBRARIES)
    parser.add_argument("--size", type=int, default=20000, help="bytes in an object")
    parser.add_argument("--group", type=int, default=60, help="objects in a group")
    parser.add_argument("--rate", type=float, default=0, help="objects a second, or 0 for as fast as possible")
    parser.add_argument("--subs", type=int, default=1, help="how many subscribers, each with a connection")
    parser.add_argument("--window", type=int, default=4 << 20, help="how many bytes the publisher may be ahead without a rate")
    parser.add_argument("--warm", type=float, default=2, help="seconds before the measurement")
    parser.add_argument("--seconds", type=float, default=5, help="seconds of the measurement")
    parser.add_argument("--link", type=lambda text: text.split(","), metavar="DELAY,LOSS,MBIT,BUFFER",
                        help="a simulated line: ms one way, %% lost, Mbit/s, and ms of buffer")
    parser.add_argument("--seed", type=int, default=0, help="for other losses")
    parser.add_argument("--transport", choices=("quic", "webtransport"), default="quic", help="how the subscribers connect")
    parser.add_argument("--datagrams", action="store_true", help="each object in a datagram, which needs a rate, because lost ones would hold up the publisher")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--settings", choices=SETTINGS, default="equal", help="the same for every library, the same with BBR, or each library's defaults")
    print(json.dumps(run(**vars(parser.parse_args()))))


if __name__ == "__main__":
    main()
