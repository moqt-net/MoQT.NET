namespace MoQT.NET;

/// <summary>What a session needs of a stream, whichever transport carries it.</summary>
internal interface ITransportStream
{
    /// <summary>Waits for bytes and copies them into <paramref name="buffer"/>, which can't be empty. Returns 0 at the end of the stream.</summary>
    ValueTask<int> ReadAsync(Memory<byte> buffer);
}
