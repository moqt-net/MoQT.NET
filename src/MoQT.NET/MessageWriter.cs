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

    /// <summary>Draft 23's variable-length integer holds a body of up to 65535 in this many bytes.</summary>
    private const int MaxLengthPrefix = 3;

    private readonly byte[] _own = new byte[256];
    private readonly bool _variableLength;
    private byte[] _buffer;
    private int _length;
    private int _bodyStart;
    private ulong _lastKey;

    /// <param name="draft">The draft whose framing to write, or null for the 16-bit length of drafts 18 and 22.</param>
    public MessageWriter(MoqtDraft? draft = null)
    {
        _buffer = _own;
        _variableLength = draft?.HasVariableControlMessageLength ?? false;
    }

    public ReadOnlySpan<byte> Written => _buffer.AsSpan(0, _length);

    public void Clear()
    {
        GiveBack();
        (_buffer, _length) = (_own, 0);
    }

    /// <summary>Sends what's written and <paramref name="more"/> behind it, then clears it.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask SendAsync(ITransportStream stream, bool endStream = false, ReadOnlyMemory<byte> more = default)
    {
        await stream.WriteAsync(_buffer.AsMemory(0, _length), endStream, more).ConfigureAwait(false);
        Clear();
    }

    /// <summary>
    /// A type, then room for the body's length, then the body. The length is 16 bits in drafts 18 and 22, and a variable-length integer in draft 23
    /// (sections "Control Messages").
    /// </summary>
    public void Begin(ulong type)
    {
        WriteNumber(type);
        int room = _variableLength ? MaxLengthPrefix : sizeof(ushort);
        Reserve(room);
        _length += room;
        _bodyStart = _length;
        _lastKey = 0;
    }

    /// <summary>Fills in the length. Fails if the body is longer than a message can hold.</summary>
    public void End()
    {
        int body = _length - _bodyStart;
        if (!_variableLength)
        {
            BinaryPrimitives.WriteUInt16BigEndian(_buffer.AsSpan(_bodyStart - sizeof(ushort)), checked((ushort)body));
            return;
        }

        if (body > ushort.MaxValue) // We keep to the default MAX_CONTROL_MESSAGE_SIZE of 65535.
        {
            throw new OverflowException("A control message is longer than 65535 bytes.");
        }

        int prefix = VariableInteger.GetLength((ulong)body);
        int at = _bodyStart - MaxLengthPrefix;
        VariableInteger.Write(_buffer.AsSpan(at), (ulong)body);
        if (prefix < MaxLengthPrefix) // The length took fewer bytes than the room, so close the gap before the body.
        {
            _buffer.AsSpan(_bodyStart, body).CopyTo(_buffer.AsSpan(at + prefix));
            _length -= MaxLengthPrefix - prefix;
        }
    }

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
