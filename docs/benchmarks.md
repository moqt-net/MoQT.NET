# Benchmarks

These compare MoQT.NET with three other MoQT libraries on one machine. Every library gets the same settings, because their defaults differ a lot. [The programs and settings](../benchmarks/README.md) are in this repository, so you can run them yourself.

- **With two processors for each side, MoQT.NET is fastest with small objects:** about 2.5 to 3 times as many as the others for one subscriber, and about 2 to 2.5 times for 25.
- **It's also fastest with video for one subscriber,** but it uses more processor time for that.
- **With one processor for each side, cloudflare/moq-rs is fastest nearly everywhere.** MoQT.NET loses the most there.
- **With 25 subscribers or a long line, video is about as fast in all of them** with two processors.
- **cloudflare/moq-rs has the lowest delay for live audio,** and needs the least processor time for a steady stream.
- **For live video over a line that loses packets, choose `Bbr`.** MoQT.NET's default, `Cubic`, falls far behind there.

MoQT.NET is version 0.1.1 in the runs with one processor for each side. The other runs are from shortly before that version, which made no clear difference with two. The others are moq-dev/moq (commit 26841d7), cloudflare/moq-rs (f9d1880) and mengelbart/moqtransport (8dcc8d5).

## The same settings

This is with CUBIC. mengelbart/moqtransport only has Reno. Higher is better, except for delays.

| | MoQT.NET | moq-dev/moq | cloudflare/moq-rs | mengelbart/moqtransport |
|---|---:|---:|---:|---:|
| Small objects (160 bytes), up to 1.6 MB ahead, a second | **1,091,000** | 403,000 | 394,000 | 409,000 |
| Small objects, up to 400 kB ahead, a second | **1,076,000** | 423,000 | 346,000 | 401,000 |
| Small objects to 25 subscribers, up to 1.6 MB ahead, a second for each | **58,800** | 31,900 | 22,400 | - |
| Small objects to 25 subscribers, up to 400 kB ahead, a second for each | **61,600** | 26,300 | 24,300 | - |
| Video (20 kB objects), Mbit/s | **5,781** | 4,274 | 4,319 | 4,488 |
| Video to 25 subscribers, Mbit/s for each | 309 | 299 | 318 | - |
| Video over 200 Mbit/s with a 100 ms round trip, Mbit/s | 192 | 190 | 192 | 182 |
| Live audio to 100 subscribers, delay in ms (p99) | 6.4 | 7.2 | **3.3** | - |

"Ahead" is how much the publisher can have written that the slowest subscriber hasn't read. p99 means that 99 of 100 objects were at least that fast. mengelbart/moqtransport has no call for several subscribers, so those rows would measure the test program.

MoQT.NET and mengelbart/moqtransport use draft 23 here, moq-dev/moq draft 22 and cloudflare/moq-rs draft 18. MoQT.NET is about as fast with drafts 22 and 18:

| MoQT.NET | Draft 23 | Draft 22 | Draft 18 |
|---|---:|---:|---:|
| Small objects, up to 1.6 MB ahead, a second | 1,091,000 | 1,052,000 | 1,014,000 |
| Small objects to 25 subscribers, up to 1.6 MB ahead, a second for each | 58,800 | 63,000 | 60,800 |
| Video, Mbit/s | 5,781 | 6,130 | 6,108 |
| Video to 25 subscribers, Mbit/s for each | 309 | 290 | 284 |

## With one processor for each side

The settings are the same as above, but the publisher has one processor, and so have the subscribers.

| | MoQT.NET | moq-dev/moq | cloudflare/moq-rs | mengelbart/moqtransport |
|---|---:|---:|---:|---:|
| Small objects, up to 1.6 MB ahead, a second | 364,000 | 458,000 | **558,000** | 338,000 |
| Small objects, up to 400 kB ahead, a second | 370,000 | 427,000 | **520,000** | 336,000 |
| Small objects to 25 subscribers, up to 1.6 MB ahead, a second for each | 18,400 | 15,100 | 19,800 | - |
| Small objects to 25 subscribers, up to 400 kB ahead, a second for each | 19,400 | 15,300 | 20,500 | - |
| Video, Mbit/s | 4,352 | 4,009 | **7,195** | 4,685 |
| Video to 25 subscribers, Mbit/s for each | 130 | 138 | **179** | - |
| Video over 200 Mbit/s with a 100 ms round trip, Mbit/s | 192 | 190 | 192 | 182 |
| Live audio to 100 subscribers, delay in ms (p99) | 14.6 | 15.0 | **6.0** | - |

- MoQT.NET varied most with small objects: from 286,000 to 567,000 a second in the first row, and from 9,300 to 28,600 in the third. So the first four rows are medians of 15 runs.
- MoQT.NET often gets faster during the first 10 seconds. These figures are from seconds 2 to 7.
- In an earlier round, before version 0.1.1, one of MoQT.NET's video runs failed, because nothing arrived for half a second. It didn't happen again in more than 900 runs, so we don't know the reason.

## With BBR

The settings are the same, with each library's BBR in place of CUBIC. mengelbart/moqtransport has none.

| | MoQT.NET | moq-dev/moq | cloudflare/moq-rs |
|---|---:|---:|---:|
| Video over 200 Mbit/s with a 100 ms round trip, Mbit/s | 167 | **191** | 150 |
| Live 10 Mbit/s video with 1% loss, delay in ms (p99) | 89 | 79 | 78 |

The last row varied most for MoQT.NET: from 79 to 194 ms.

## Each library's defaults

| | MoQT.NET | moq-dev/moq | cloudflare/moq-rs | mengelbart/moqtransport |
|---|---:|---:|---:|---:|
| Small objects, up to 1.6 MB ahead, a second | **1,084,000** | 411,000 | 163,000 | 420,000 |
| Video, Mbit/s | **6,187** | 3,805 | 3,865 | 4,477 |
| Video to 25 subscribers, Mbit/s for each | 308 | 310 | 260 | - |
| Live 10 Mbit/s video with 1% loss, delay in ms (p99) | 5,197 | 79 | 78 | 7,518 |

In the last row, MoQT.NET and mengelbart/moqtransport couldn't keep up: about 46 and 29 of the 60 objects a second arrived. The other two use BBR by default. MsQuic's CUBIC also has [a bug](https://github.com/microsoft/msquic/issues/6640) that makes it too fast after a loss, so MoQT.NET's figure is even better than it should be.

## WebTransport

This is with the same settings again, in runs of their own, so the figures for QUIC differ a little from those above.

| | | MoQT.NET | moq-dev/moq | cloudflare/moq-rs | mengelbart/moqtransport |
|---|---|---:|---:|---:|---:|
| Small objects, up to 1.6 MB ahead, a second | QUIC | **1,072,000** | 412,000 | 314,000 | 399,000 |
| | WebTransport | **1,012,000** | 419,000 | 362,000 | 417,000 |
| Small objects to 25 subscribers, up to 1.6 MB ahead, a second for each | QUIC | **63,500** | 31,100 | 22,400 | - |
| | WebTransport | **53,800** | 34,200 | 21,100 | - |
| Video, Mbit/s | QUIC | **6,516** | 4,722 | 4,260 | 4,607 |
| | WebTransport | **6,137** | 4,515 | 4,434 | 4,338 |
| Video to 25 subscribers, Mbit/s for each | QUIC | 306 | 294 | 291 | - |
| | WebTransport | 306 | 299 | 305 | - |

## Datagrams

| Delay in ms (p99) | | MoQT.NET | moq-dev/moq | cloudflare/moq-rs | mengelbart/moqtransport |
|---|---|---:|---:|---:|---:|
| Live audio to 100 subscribers | streams | 7.7 | 7.8 | **3.7** | - |
| | datagrams | 3.1 | 4.2 | **2.1** | - |
| Live audio with 2% loss | streams | 82 | 84 | 81 | 82 |
| | datagrams | 21 | 21 | 21 | 22 |
| 20,000 objects of 1,000 bytes a second | datagrams | 0.2 | 0.2 | 0.1, but 50% arrived | 1.5 |
| 60,000 of them a second | datagrams | 0.4 | 0.3 | 0.1, but 20% arrived | 1.3 |

With 2% loss, about 98% of the datagrams arrived in every library, because nobody sends a lost one again. cloudflare/moq-rs keeps only the newest datagram, so it skips some when they come fast. The other libraries delivered at least 99.8% there.

## Processor time

This is for the publisher and the subscribers together, so lower is better.

| | MoQT.NET | moq-dev/moq | cloudflare/moq-rs | mengelbart/moqtransport |
|---|---:|---:|---:|---:|
| Seconds for a million small objects | **3.0** | 5.2 | 4.8 | 6.9 |
| Seconds for a gigabit of video | 0.61 | 0.60 | **0.54** | 0.56 |
| Video over 200 Mbit/s with a 100 ms round trip, share of one processor | 141% | 90% | **50%** | 110% |
| Live audio to 100 subscribers, share of one processor | 77% | 101% | **40%** | - |

For a steady stream, much of MoQT.NET's time is .NET's threads looking for more work before they sleep. That makes it faster when there's a lot to do. The [guide](guide.md#processor-time) says how to turn it off. In the third row, that brought it from 142% to 90%.

## When there isn't enough processor time

Here, one side of MoQT.NET suddenly got much less processor time than it needed, and then all of it again. Each of these is a single run.

| | It got | What happened |
|---|---|---|
| Publisher, live video to 25 subscribers | two thirds, for 8 seconds | The video was up to 0.7 seconds late. Everything arrived. |
| The same | a fifth, for 45 seconds | It fell 31 seconds behind. Everything arrived, and it had caught up 2 seconds after the limit ended. |
| Publisher, live audio to 100 subscribers | a tenth, for 37 seconds | It fell 38 seconds behind. Everything arrived, and it had caught up within 15 seconds. |
| 100 subscribers in one program, live audio | half, for 37 seconds | They fell 5 seconds behind. Everything arrived. |
| The same | a tenth, for 37 seconds | Nearly nothing arrived any more, and all 100 sessions ended, because MsQuic gives up when nothing is confirmed for 16 seconds. Reading the tracks threw a `MoqtException`. |

cloudflare/moq-rs kept its sessions in the last test. These tracks were complete, so nothing could be skipped. With `Delivery.Live`, a late publisher skips old groups.

## How it was measured

- The machine was a virtual one with 4 processors (Intel Xeon, 2.3 GHz) and 16 GB of memory, with Ubuntu 24.04 and .NET 10. The publisher had two processors, and the subscribers the other two, except where it says one.
- Everything ran on this one machine. The lines with a delay, a limit or losses were simulated.
- Each figure is the median of 5 runs, or of 10 for live video with loss, unless it says otherwise. With two processors for each side, nine out of ten runs were within 13% of their median, but a few were much further off, mostly small objects with 25 subscribers or with cloudflare/moq-rs. Don't read much into small differences.
- Some things can't be the same for all libraries. The [list](../benchmarks/README.md#settings) says which.
- Relays, Windows, browsers and real networks weren't measured.
