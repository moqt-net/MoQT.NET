using System.Buffers.Binary;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using MoQT.NET;

namespace Bench;

/// <summary>Serves one track, and writes its objects at a fixed rate or as fast as the subscribers read.</summary>
internal sealed partial class Publisher(Arguments args, SharedMemory memory, MoqtOptions options, PublishedTrack track)
{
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
        await Task.Factory.StartNew(Write, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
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

    /// <summary>Has a thread of its own, so that waiting takes nothing from the library. The Rust and Go programs do the same.</summary>
    private void Write()
    {
        byte[] payload = RandomNumberGenerator.GetBytes((int)_size);
        ulong objectsInGroup = (ulong)args.Number("group");
        double rate = args.Rate;
        ulong start = SharedMemory.Now;
        GroupWriter? group = null;
        for (ulong number = 0; memory[SharedMemory.Stop] == 0; number++)
        {
            while (memory[SharedMemory.Pause] != 0 && memory[SharedMemory.Stop] == 0)
            {
                Thread.Sleep(5);
            }

            // The delays are from when the object was due, because a publisher that falls behind would hide them otherwise.
            ulong time;
            if (rate > 0)
            {
                time = start + (ulong)(number / rate * 1e9);
                SleepUntil(time);
                memory.AddLateness(time);
            }
            else
            {
                WaitForSubscribers(number);
                time = SharedMemory.Now;
            }

            if (!args.UsesDatagrams && number % objectsInGroup == 0)
            {
                if (group is not null)
                {
                    Wait(group.DisposeAsync());
                }

                group = track.StartGroup();
            }

            BinaryPrimitives.WriteUInt64LittleEndian(payload, time);
            BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(8), number);
            if (args.UsesDatagrams)
            {
                track.TrySendDatagram(payload); // What it drops is missing at the subscribers, which count.
            }
            else
            {
                Wait(group!.WriteAsync(payload));
            }

            memory[SharedMemory.Written] = number + 1;
        }
    }

    private static void Wait(ValueTask task)
    {
        if (task.IsCompletedSuccessfully)
        {
            task.GetAwaiter().GetResult();
        }
        else
        {
            task.AsTask().GetAwaiter().GetResult();
        }
    }

    /// <summary>Is more exact than Thread.Sleep, which only knows milliseconds.</summary>
    private static void SleepUntil(ulong time)
    {
        ulong now = SharedMemory.Now;
        if (now < time)
        {
            (ulong seconds, ulong nanoseconds) = Math.DivRem(time - now, 1_000_000_000);
            var wait = new TimeSpec((nint)seconds, (nint)nanoseconds);
            _ = Sleep(wait, 0);
        }
    }

    [LibraryImport("libc", EntryPoint = "nanosleep")]
    private static partial int Sleep(in TimeSpec wait, nint rest);

    private readonly record struct TimeSpec(nint Seconds, nint Nanoseconds);

    /// <summary>Lets the writer get only so many bytes ahead of the slowest subscriber, and only one object until all of them have that one.</summary>
    /// <remarks>cloudflare/moq-rs drops what is written before a subscription really runs, and that would count as unread until the end.</remarks>
    private void WaitForSubscribers(ulong number)
    {
        ulong needed = (number + 1) * _size;
        bool MustWait() => (_slowest == 0 && number > 0) || needed - _slowest > memory[SharedMemory.Window];
        while (MustWait() && memory[SharedMemory.Stop] == 0)
        {
            _slowest = Enumerable.Range(SharedMemory.BytesRead, _subscribers).Min(place => memory[place]);
            if (MustWait())
            {
                Thread.Sleep(1);
            }
        }
    }
}
