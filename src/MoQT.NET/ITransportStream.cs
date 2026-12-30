namespace MoQT.NET;

/// <summary>What a session needs of a stream, whichever transport carries it.</summary>
internal interface ITransportStream
{
    bool IsBidirectional { get; }

    /// <summary>Completes when nothing more can be written: the other side stopped reading, this side gave up, or the stream or its connection is over.</summary>
    Task WritingEnded { get; }

    /// <summary>Completes when nothing more arrives: the end is known, one of the sides gave up, or the connection is over. What has arrived may still wait to be read.</summary>
    Task ReadingEnded { get; }

    /// <summary>Waits for bytes and copies them into <paramref name="buffer"/>, which can't be empty. Returns 0 at the end of the stream.</summary>
    ValueTask<int> ReadAsync(Memory<byte> buffer);

    /// <summary>Sends <paramref name="bytes"/> and <paramref name="more"/> behind them, which can share packets. They have to stay as they are until this completes.</summary>
    ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream, ReadOnlyMemory<byte> more = default);

    /// <summary>Gives up on sending and tells the other side why. A waiting write fails.</summary>
    void Reset(ulong errorCode);

    /// <summary>Gives up on reading and tells the other side why. A waiting read fails.</summary>
    void StopReading(ulong errorCode);
}
