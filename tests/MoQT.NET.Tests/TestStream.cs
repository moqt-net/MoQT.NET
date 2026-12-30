namespace MoQT.NET.Tests;

/// <summary>Hands out its bytes a few at a time, then ends. What's written to it is lost.</summary>
/// <param name="bytes">What to read.</param>
/// <param name="atATime">How many of them each read gets.</param>
/// <param name="onWrite">Called with the length of each write.</param>
internal sealed class TestStream(byte[] bytes, int atATime, Action<int>? onWrite = null) : ITransportStream
{
    private int _position;

    public bool IsBidirectional => false;

    public Task WritingEnded => throw new NotSupportedException();

    public Task ReadingEnded => throw new NotSupportedException();

    public ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream, ReadOnlyMemory<byte> more = default)
    {
        onWrite?.Invoke(bytes.Length + more.Length);
        return ValueTask.CompletedTask;
    }

    public void Reset(ulong errorCode) => throw new NotSupportedException();

    public void StopReading(ulong errorCode) => throw new NotSupportedException();

    public ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        int count = Math.Min(Math.Min(atATime, buffer.Length), bytes.Length - _position);
        bytes.AsMemory(_position, count).CopyTo(buffer);
        _position += count;
        return ValueTask.FromResult(count);
    }
}
