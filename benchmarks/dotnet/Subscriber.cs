using System.Buffers.Binary;
using MoQT.NET;

namespace Bench;

/// <summary>One of the subscribers, with a session of its own.</summary>
internal sealed class Subscriber(Arguments args, SharedMemory memory, MoqtOptions options, int index)
{
    private readonly HashSet<ulong> _numbers = [];

    public static TrackName TrackName { get; } = new(["bench"], "data");

    public async Task RunAsync()
    {
        await using MoqtSession session = args.IsWebTransport
            ? await WebTransportClient.ConnectAsync(args.Number("port"), options)
            : await MoqtSession.ConnectAsync(new($"moqt://localhost:{args["port"]}"), options);
        SubscribedTrack track = await session.SubscribeAsync(TrackName);
        memory.Add(SharedMemory.Ready, 1);

        int size = args.Number("size");
        bool wantsDelays = memory[SharedMemory.WantsDelays] == 1;
        bool wantsMissing = memory[SharedMemory.WantsMissing] == 1;
        ulong next = 0;
        ulong bytes = 0;
        ulong objects = 0;
        try
        {
            await foreach (MoqtObject received in track)
            {
                ReadOnlySpan<byte> payload = received.Payload.Span;
                if (wantsDelays)
                {
                    memory.AddDelaySince(BinaryPrimitives.ReadUInt64LittleEndian(payload));
                }

                ulong number = BinaryPrimitives.ReadUInt64LittleEndian(payload[8..]);
                if (number != next || payload.Length != size)
                {
                    memory.Add(SharedMemory.Gaps, 1);
                }

                if (wantsMissing)
                {
                    Remember(number);
                }

                next = number + 1;
                bytes += (ulong)payload.Length;
                memory[SharedMemory.BytesRead + index] = bytes;
                memory[SharedMemory.ObjectsRead + index] = ++objects;
            }
        }
        catch (MoqtException) when (memory[SharedMemory.Stop] != 0)
        {
            // The publisher has ended.
        }
    }

    private void Remember(ulong number)
    {
        if (_numbers.Count == 0)
        {
            memory[SharedMemory.FirstObject + index] = number;
        }

        if (_numbers.Add(number))
        {
            memory[SharedMemory.DifferentObjects + index] = (ulong)_numbers.Count;
        }
    }
}
