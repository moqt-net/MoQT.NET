namespace MoQT.NET.Tests;

/// <summary>Hands out its bytes a few at a time, then ends. What's written to it is lost.</summary>
internal sealed class TestStream(byte[] bytes, int atATime) : ITransportStream
{
    private int _position;

    public bool IsBidirectional => false;

    public ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream) => ValueTask.CompletedTask;

    public ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        int count = Math.Min(Math.Min(atATime, buffer.Length), bytes.Length - _position);
        bytes.AsMemory(_position, count).CopyTo(buffer);
        _position += count;
        return ValueTask.FromResult(count);
    }
}
