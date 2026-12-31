using System.Buffers.Binary;
using System.Runtime.CompilerServices;

namespace MoQT.NET;

/// <summary>
/// Reads numbers and messages from a stream. Its buffer only grows to hold bytes that have arrived.
/// The methods with a pooled builder run for each object, and use their memory again even when they have to wait.
/// </summary>
internal sealed class TransportReader(ITransportStream stream, MoqtDraft? draft = null)
{
    private readonly bool _variableLength = draft?.HasVariableControlMessageLength ?? false;
    private byte[] _buffer = new byte[256];
    private int _start;
    private int _end;

    /// <inheritdoc cref="ITransportStream.ReadingEnded"/>
    public Task Ended => stream.ReadingEnded;

    /// <summary>Whether the rest of the stream is a subgroup, and not messages.</summary>
    public bool HasObjects { get; set; }

    /// <summary>Tells the other side to stop sending. A waiting read fails.</summary>
    public void Cancel() => stream.StopReading((ulong)StreamError.Cancelled);

    /// <summary>Reads the type of a stream or message, or another number. Returns null if the stream has ended.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<ulong?> ReadNumberAsync()
    {
        ulong value;
        int length;
        while (!VariableInteger.TryRead(_buffer.AsSpan(_start, _end - _start), out value, out length))
        {
            if (!await TryFillAsync().ConfigureAwait(false))
            {
                return _start == _end ? null : throw EndedEarly();
            }
        }

        _start += length;
        return value;
    }

    /// <summary>Waits for a number and leaves it there for the next read. Returns null if the stream has ended.</summary>
    public async ValueTask<ulong?> PeekNumberAsync()
    {
        ulong value;
        while (!VariableInteger.TryRead(_buffer.AsSpan(_start, _end - _start), out value, out _))
        {
            if (!await TryFillAsync().ConfigureAwait(false))
            {
                return _start == _end ? null : throw EndedEarly();
            }
        }

        return value;
    }

    /// <summary>
    /// Reads the rest of a message, after its type. The body can be used until the next read.
    /// The length is 16 bits in drafts 18 and 22, and a variable-length integer in draft 23 (sections "Control Messages").
    /// </summary>
    public async ValueTask<ReadOnlyMemory<byte>> ReadBodyAsync()
    {
        int length;
        if (_variableLength)
        {
            ulong value = await ReadFieldAsync().ConfigureAwait(false);
            if (value > ushort.MaxValue) // Longer than the default MAX_CONTROL_MESSAGE_SIZE of 65535.
            {
                throw new SessionException(SessionError.FieldLengthExceeded, "A control message is longer than the limit.");
            }

            length = (int)value;
        }
        else
        {
            length = BinaryPrimitives.ReadUInt16BigEndian((await ReadBytesAsync(sizeof(ushort)).ConfigureAwait(false)).Span);
        }

        return await ReadBytesAsync(length).ConfigureAwait(false);
    }

    /// <summary>Reads a number that has to be there.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<ulong> ReadFieldAsync() => await ReadNumberAsync().ConfigureAwait(false) ?? throw EndedEarly();

    /// <summary>Reads this many bytes, which can be used until the next read.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<ReadOnlyMemory<byte>> ReadBytesAsync(int count)
    {
        while (_end - _start < count)
        {
            if (!await TryFillAsync().ConfigureAwait(false))
            {
                throw EndedEarly();
            }
        }

        _start += count;
        return _buffer.AsMemory(_start - count, count);
    }

    /// <summary>Waits for some bytes, which go straight into <paramref name="buffer"/> unless some have been read ahead.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<int> ReadSomeAsync(Memory<byte> buffer)
    {
        int count = Math.Min(_end - _start, buffer.Length);
        if (count > 0)
        {
            _buffer.AsSpan(_start, count).CopyTo(buffer.Span);
            _start += count;
            return count;
        }

        count = await stream.ReadAsync(buffer).ConfigureAwait(false);
        return count > 0 ? count : throw EndedEarly();
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask SkipAsync(ulong count)
    {
        while (count > 0)
        {
            if (_start == _end && !await TryFillAsync().ConfigureAwait(false))
            {
                throw EndedEarly();
            }

            int skipped = (int)Math.Min((ulong)(_end - _start), count);
            _start += skipped;
            count -= (ulong)skipped;
        }
    }

    private SessionException EndedEarly() => new(HasObjects ? SessionError.TruncatedObject : SessionError.MalformedMessage, "A stream ends in the middle of a message.");

    /// <summary>Waits for more bytes. Returns false if the stream has ended.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> TryFillAsync()
    {
        if (_end == _buffer.Length)
        {
            byte[] old = _buffer;
            if (_start == 0)
            {
                _buffer = new byte[old.Length * 2];
            }

            old.AsSpan(_start.._end).CopyTo(_buffer);
            _end -= _start;
            _start = 0;
        }

        int count = await stream.ReadAsync(_buffer.AsMemory(_end)).ConfigureAwait(false);
        _end += count;
        return count > 0;
    }
}
