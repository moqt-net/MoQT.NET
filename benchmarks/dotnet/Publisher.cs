using System.Buffers.Binary;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET;

namespace Bench;

/// <summary>Serves one track, and writes its objects at a fixed rate or as fast as the subscribers read.</summary>
internal sealed class Publisher(Arguments args, SharedMemory memory, MoqtOptions options, PublishedTrack track)
{
    // Task.Delay can be late by this much on Linux, so short waits use Thread.Sleep, which takes about 1 ms like in the Rust and Go programs.
    private static readonly TimeSpan s_timerStep = TimeSpan.FromMilliseconds(5);

    private readonly ulong _size = (ulong)args.Number("size");
    private readonly int _subscribers = args.Number("subs");
    private int _accepted;
    private ulong _slowest;

    public async Task RunAsync()
    {
        using var certificate = X509Certificate2.CreateFromPemFile(args["cert"], args["key"]);
        await using var listener = new MoqtListener(args.Number("port"), certificate, options);
        _ = AcceptSessionsAsync(listener);
        while (Volatile.Read(ref _accepted) < _subscribers || memory[SharedMemory.Ready] < (ulong)_subscribers)
        {
            await Task.Delay(5);
        }

        await Task.Delay(500); // So that every subscription is running.
        await WriteAsync();
    }

    private async Task AcceptSessionsAsync(MoqtListener listener)
    {
        await foreach (MoqtSession session in listener)
        {
            _ = AcceptSubscriptionsAsync(session);
        }
    }

    private async Task AcceptSubscriptionsAsync(MoqtSession session)
    {
        await foreach (SubscribeRequest request in session.ReadRequestsAsync())
        {
            await request.AcceptAsync(track);
            Interlocked.Increment(ref _accepted);
        }
    }

    private async Task WriteAsync()
    {
        byte[] payload = RandomNumberGenerator.GetBytes((int)_size);
        ulong objectsInGroup = (ulong)args.Number("group");
        double rate = args.Rate;
        bool isFromDueTime = args.Number("due", 0) == 1;
        long start = Stopwatch.GetTimestamp();
        ulong startTime = SharedMemory.Now;
        GroupWriter? group = null;
        for (ulong number = 0; memory[SharedMemory.Stop] == 0; number++)
        {
            while (memory[SharedMemory.Pause] != 0 && memory[SharedMemory.Stop] == 0)
            {
                await Task.Delay(5);
            }

            if (rate > 0)
            {
                TimeSpan wait = TimeSpan.FromSeconds(number / rate) - Stopwatch.GetElapsedTime(start);
                if (wait > s_timerStep)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(Math.Ceiling(wait.TotalMilliseconds)));
                }
                else if (wait > TimeSpan.Zero)
                {
                    Thread.Sleep(1);
                }
            }
            else
            {
                WaitForSubscribers(number);
            }

            if (!args.UsesDatagrams && number % objectsInGroup == 0)
            {
                if (group is not null)
                {
                    await group.DisposeAsync();
                }

                group = track.StartGroup();
            }

            ulong time = isFromDueTime ? startTime + (ulong)(number / rate * 1e9) : SharedMemory.Now;
            BinaryPrimitives.WriteUInt64LittleEndian(payload, time);
            BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(8), number);
            if (args.UsesDatagrams)
            {
                track.TrySendDatagram(payload); // What it drops is missing at the subscribers, which count.
            }
            else
            {
                await group!.WriteAsync(payload);
            }

            memory[SharedMemory.Written] = number + 1;
        }
    }

    /// <summary>Lets the writer get only so many bytes ahead of the slowest subscriber.</summary>
    private void WaitForSubscribers(ulong number)
    {
        ulong needed = (number + 1) * _size;
        while (needed - _slowest > memory[SharedMemory.Window] && memory[SharedMemory.Stop] == 0)
        {
            _slowest = Enumerable.Range(SharedMemory.BytesRead, _subscribers).Min(place => memory[place]);
            if (needed - _slowest > memory[SharedMemory.Window])
            {
                Thread.Sleep(1);
            }
        }
    }
}
