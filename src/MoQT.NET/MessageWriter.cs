using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Unicode;

namespace MoQT.NET;

/// <summary>Writes control messages one after another into a buffer that's used again after <see cref="Clear"/>. A longer one is only borrowed until then.</summary>
internal sealed class MessageWriter
{
    /// <summary>Drafts 18 and 22, section "Reason Phrase Structure".</summary>
    public const int MaxReasonLength = 1024;

    private readonly byte[] _own = new byte[256];
    private byte[] _buffer;
    private int _length;
    private int _bodyStart;
    private ulong _lastKey;

    public MessageWriter() => _buffer = _own;

    public ReadOnlySpan<byte> Written => _buffer.AsSpan(0, _length);

    public void Clear()
    {
        GiveBack();
        (_buffer, _length) = (_own, 0);
    }

    /// <summary>Sends what's written, then clears it.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask SendAsync(ITransportStream stream, bool endStream = false)
    {
        await stream.WriteAsync(_buffer.AsMemory(0, _length), endStream).ConfigureAwait(false);
        Clear();
    }

    /// <summary>Drafts 18 and 22, section "Control Messages": a type, the body's length in 16 bits, then the body.</summary>
    public void Begin(ulong type)
    {
        WriteNumber(type);
        Reserve(sizeof(ushort));
        _length += sizeof(ushort);
        _bodyStart = _length;
        _lastKey = 0;
    }

    /// <summary>Fills in the length. Fails if the body is longer than a message can hold.</summary>
    public void End() =>
        BinaryPrimitives.WriteUInt16BigEndian(_buffer.AsSpan(_bodyStart - sizeof(ushort)), checked((ushort)(_length - _bodyStart)));

    public void WriteNumber(ulong value) => _length += VariableInteger.Write(Reserve(VariableInteger.MaxLength), value);

    /// <summary>Writes the text as UTF-8, with its length in bytes before it.</summary>
    public void WriteString(string text)
    {
        int length = Encoding.UTF8.GetByteCount(text);
        WriteNumber((ulong)length);
        _length += Encoding.UTF8.GetBytes(text, Reserve(length));
    }

    public void WriteByte(byte value)
    {
        Reserve(1)[0] = value;
        _length++;
    }

    /// <summary>Writes the bytes, with their length before them.</summary>
    public void WriteBytes(ReadOnlySpan<byte> bytes)
    {
        WriteNumber((ulong)bytes.Length);
        WriteRaw(bytes);
    }

    public void WriteRaw(ReadOnlySpan<byte> bytes)
    {
        bytes.CopyTo(Reserve(bytes.Length));
        _length += bytes.Length;
    }

    /// <summary>Writes as much of the text as a reason can hold.</summary>
    public void WriteReason(string reason)
    {
        Span<byte> bytes = stackalloc byte[MaxReasonLength];
        Utf8.FromUtf16(reason, bytes, out _, out int length);
        WriteBytes(bytes[..length]);
    }

    /// <summary>Drafts 18 and 22, section "Key-Value-Pair Structure". Keys go in ascending order, each with its value after it.</summary>
    public void WriteKey(ulong key)
    {
        WriteNumber(checked(key - _lastKey));
        _lastKey = key;
    }

    private Span<byte> Reserve(int count)
    {
        if (_buffer.Length - _length < count)
        {
            byte[] longer = ArrayPool<byte>.Shared.Rent(Math.Max(_buffer.Length * 2, _length + count));
            Written.CopyTo(longer);
            GiveBack();
            _buffer = longer;
        }

        return _buffer.AsSpan(_length);
    }

    private void GiveBack()
    {
        if (_buffer != _own)
        {
            ArrayPool<byte>.Shared.Return(_buffer);
        }
    }
}
