namespace MoQT.NET;

/// <summary>What a session needs of a stream, whichever transport carries it.</summary>
internal interface ITransportStream
{
    bool IsBidirectional { get; }

    /// <summary>Waits for bytes and copies them into <paramref name="buffer"/>, which can't be empty. Returns 0 at the end of the stream.</summary>
    ValueTask<int> ReadAsync(Memory<byte> buffer);

    /// <summary>Sends bytes, which have to stay as they are until this completes.</summary>
    ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream);
}
