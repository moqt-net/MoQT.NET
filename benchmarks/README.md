# Benchmarks

These programs compare MoQT.NET with three other MoQT libraries. The figures will be in [docs/benchmarks.md](../docs/benchmarks.md).

| Folder | Library | Version | Draft |
|---|---|---|---|
| `dotnet` | MoQT.NET | the source in this repository | 23, also 18 and 22 |
| `moq-dev` | [moq-dev/moq](https://github.com/moq-dev/moq) | commit 26841d7 | 22 |
| `moq-rs` | [cloudflare/moq-rs](https://github.com/cloudflare/moq-rs) | commit f9d1880 | 18 |
| `go` | [mengelbart/moqtransport](https://github.com/mengelbart/moqtransport) | commit 8dcc8d5 | 23 |

Each program does the same: `pub` serves one track, and `sub` has one or more subscribers, each with a connection of its own. They use the libraries' default settings. The other libraries come from their own repositories when you build.

## Build

You need Linux on x64, Python 3.10, a C compiler, OpenSSL 3, the .NET 10 SDK, Rust 1.90 and Go 1.25, or newer ones. MsQuic also needs the package `libnuma1`. Then run:

```sh
./build.sh
```

This takes about 10 minutes, nearly all of it for the two Rust programs.

## Run

Nothing here needs root, apart from the optional `cpus.sh`.

| Script | What it does |
|---|---|
| `readme.py` | The runs behind the table in the README, and the table |
| `transports.py` | WebTransport against plain QUIC, and datagrams against streams |
| `bench.py` | One run of one library, with any load |
| `missing.py` | Counts the objects that subscribers never got |
| `congestion.py` | Compares CUBIC and BBR in MoQT.NET, also with several connections over one line |
| `cpus.sh` | Gives the publisher and the subscribers processors of their own |

For the whole table:

```sh
sudo ./cpus.sh 0-1 2-3
./readme.py run results.jsonl
./readme.py table results.jsonl
```

`cpus.sh` needs cgroup v1. Without it, everything shares all processors, and the figures are different.

For one load, like live video over a line with 20 ms one way, 1% of packets lost, 50 Mbit/s and a buffer of 100 ms:

```sh
./bench.py moqt-net --rate 60 --link 20,1,50,100
./bench.py moqt-net --rate 60 --link 20,1,50,100 --bbr
./congestion.py --link 20,1,50,100 --runs 8 cubic:live
```

With `--transport webtransport`, the subscribers connect like browsers do. With `--datagrams`, each object goes in a datagram:

```sh
./bench.py moqt-net --transport webtransport
./bench.py moqt-net --datagrams --size 160 --group 1 --rate 50
```

`--help` lists the rest.

## How it measures

- The programs count what the application gets, not packets. They share the counts through a file in `/dev/shm`, so nothing is printed or sent during a run.
- Without a rate, the publisher writes as fast as it can, but stays at most 4 MiB ahead of the slowest subscriber. With small objects, it's 400 kB in some runs and 1.6 MB in others, and the table has the better one for each library. With a rate, the delay is from writing an object to reading it.
- MoQT.NET accepts WebTransport but has no client for it, so `dotnet/WebTransportClient.cs` puts one together from the library's own parts. The other libraries bring theirs.
- Datagrams need a rate. The publisher would otherwise wait for lost ones.
- `net/link.c` simulates the line, because not every kernel can do it with `tc`. The same `--seed` gives the same pattern of losses.
- `net/ipv4.c` lets MsQuic and the Rust programs work without IPv6. It's used everywhere, so that every library runs over IPv4.

The shared file is an array of 64-bit numbers:

| Place | Content |
|---|---|
| 0 | How many subscribers are ready |
| 2 | How many objects the publisher has written |
| 4 | 1 ends the programs |
| 5 | How many delays there are |
| 6 | Gaps: objects that weren't the one after the last |
| 7 | 1 if the subscribers should store delays |
| 8 | How many bytes the publisher may be ahead |
| 9 | 1 pauses the publisher |
| 10 | 1 if the subscribers should count different objects |
| 16 + n | Bytes that subscriber n has read |
| 272 + n | Objects that subscriber n has read |
| 528 + n | Different objects that subscriber n has read |
| 784 + n | The number of the first object that subscriber n got |
| 1024 + n | Delay n in nanoseconds, the first 1,048,576 of them |
