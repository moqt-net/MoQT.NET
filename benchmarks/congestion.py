#!/usr/bin/env python3
"""Several MoQT.NET connections over one simulated line, to compare CUBIC and BBR. Prints each run as a line of JSON.

  ./congestion.py --link 20,1,50,100 bbr:live              live video with 1% loss
  ./congestion.py --link 20,0,50,20 bbr:bulk               a buffer smaller than the round trip
  ./congestion.py --link 20,0,50,20 cubic:live bbr:bulk    live video beside a big transfer
  ./congestion.py --link 50,0,200,100 cubic:bulk:wide      a long line

A connection is cubic or bbr, then live (60 objects of 20 kB a second) or bulk (as fast as possible). With "wide", the limits
for unread data are larger, so that they don't hold the connection back.
"""
import argparse
import json
import time

from harness import BYTES_READ, DELAY_COUNT, GAPS, Programs, percentile

WIDE = {"stream-window": 2 << 20, "unread-per-stream": 2 << 20, "unread": 16 << 20}


def run(link, connections, warm, seconds, seed=0, port=5000):
    with Programs() as programs:
        kinds = [connection.split(":") for connection in connections]
        everything = [programs.shared(4 << 20, wants_delays="live" in kind) for kind in kinds]
        ports = [(port + 2 * i + 1, port + 2 * i) for i in range(len(kinds))]
        programs.link(*link, ports, seed)
        for role in ("pub", "sub"):
            for kind, shared, (listen, server) in zip(kinds, everything, ports):
                # The delays are from when an object was due, because a publisher that has to wait would hide them otherwise.
                options = {"bbr": int(kind[0] == "bbr"), "due": int("live" in kind), **(WIDE if "wide" in kind else {})}
                programs.start("moqt-net", role, server if role == "pub" else listen, shared, size=20_000, group=60,
                               rate=60 if "live" in kind else 0, options=options)
            time.sleep(0.8)
        programs.wait_until_sending(everything)
        time.sleep(warm)

        line = programs.link_counts()
        before = [(shared[BYTES_READ], shared[DELAY_COUNT]) for shared in everything]
        start = time.monotonic()
        time.sleep(seconds)
        took = time.monotonic() - start
        after = [shared[BYTES_READ] for shared in everything]
        time.sleep(1.05)  # The line writes its counts once a second.
        line_after = programs.link_counts()

        results = []
        for i, (connection, shared) in enumerate(zip(connections, everything)):
            counts = [b - a for a, b in zip(line.get(i, [0] * 5), line_after[i])]
            packets, lost, dropped, _, waits = counts
            result = {"connection": connection, "mbit": round((after[i] - before[i][0]) * 8 / took / 1e6, 2), "gaps": shared[GAPS],
                      "lost %": round(100 * lost / max(1, packets), 2), "dropped by the buffer %": round(100 * dropped / max(1, packets), 2),
                      "wait in the buffer": round(waits / max(1, packets - dropped), 1)}
            if "live" in connection:
                delays = shared.delays(before[i][1])
                result.update({f"p{share}": percentile(delays, share / 100) for share in (50, 90, 99)}, max=percentile(delays, 1))
            results.append(result)
        return {"link": link, "seed": seed, "connections": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("connections", nargs="+", metavar="CONNECTION")
    parser.add_argument("--link", type=lambda text: text.split(","), required=True, metavar="DELAY,LOSS,MBIT,BUFFER")
    parser.add_argument("--warm", type=float, default=5, help="seconds before the measurement")
    parser.add_argument("--seconds", type=float, default=20, help="seconds of the measurement")
    parser.add_argument("--runs", type=int, default=1, help="how many runs, each with other losses")
    parser.add_argument("--port", type=int, default=5000)
    args = parser.parse_args()
    for seed in range(1, args.runs + 1):
        print(json.dumps(run(args.link, args.connections, args.warm, args.seconds, seed, args.port)), flush=True)


if __name__ == "__main__":
    main()
