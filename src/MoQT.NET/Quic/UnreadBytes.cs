using System.Buffers;

namespace MoQT.NET.Quic;

/// <summary>Copies of the bytes that wait to be read, in the order in which they came.</summary>
internal sealed class UnreadBytes
{
    private const int BlockSize = 4096;

    private readonly Queue<byte[]> _blocks = new();
    private byte[] _last = [];
    private int _start; // In the first block.
    private int _end = BlockSize; // In the last block.

    public int Length { get; private set; }

    public void Add(ReadOnlySpan<byte> bytes)
    {
        Length += bytes.Length;
        while (!bytes.IsEmpty)
        {
            if (_end == BlockSize)
            {
                _last = ArrayPool<byte>.Shared.Rent(BlockSize);
                _blocks.Enqueue(_last);
                _end = 0;
            }

            ReadOnlySpan<byte> part = bytes[..Math.Min(bytes.Length, BlockSize - _end)];
            part.CopyTo(_last.AsSpan(_end));
            _end += part.Length;
            bytes = bytes[part.Length..];
        }
    }

    /// <summary>Moves as many bytes as there are, or as fit, and returns how many that is.</summary>
    public int Take(Span<byte> buffer)
    {
        int taken = 0;
        while (Length > 0 && taken < buffer.Length)
        {
            ReadOnlySpan<byte> part = _blocks.Peek().AsSpan(_start, Math.Min(Math.Min(Length, BlockSize - _start), buffer.Length - taken));
            part.CopyTo(buffer[taken..]);
            taken += part.Length;
            _start += part.Length;
            Length -= part.Length;
            if (_start == BlockSize)
            {
                ArrayPool<byte>.Shared.Return(_blocks.Dequeue());
                _start = 0;
            }
        }

        if (Length == 0)
        {
            Clear();
        }

        return taken;
    }

    public void Clear()
    {
        while (_blocks.TryDequeue(out byte[]? block))
        {
            ArrayPool<byte>.Shared.Return(block);
        }

        (_last, _start, _end, Length) = ([], 0, BlockSize, 0);
    }
}
