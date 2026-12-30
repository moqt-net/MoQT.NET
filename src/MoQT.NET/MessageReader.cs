using System.Text;

namespace MoQT.NET;

/// <summary>Reads the body of a message, or another part that ends where its bytes do.</summary>
/// <param name="body">The bytes.</param>
/// <param name="malformed">Why the session closes if they end too early or too late.</param>
internal ref struct MessageReader(ReadOnlySpan<byte> body, SessionError malformed = SessionError.MalformedMessage)
{
    // Section "Mandatory Track Properties"
    private const ulong FirstMandatoryProperty = 0x4000;
    private const ulong LastMandatoryProperty = 0x7FFF;

    private ReadOnlySpan<byte> _rest = body;
    private ulong _lastKey;

    public readonly bool IsAtEnd => _rest.IsEmpty;

    /// <summary>How many bytes are left.</summary>
    public readonly int Length => _rest.Length;

    public ulong ReadNumber()
    {
        if (!VariableInteger.TryRead(_rest, out ulong value, out int length))
        {
            throw new SessionException(malformed, "A message ends in the middle of a number.");
        }

        _rest = _rest[length..];
        return value;
    }

    /// <summary>Reads a single byte, which has to be in this range.</summary>
    public byte ReadByte(byte min, byte max)
    {
        if (_rest.IsEmpty || _rest[0] < min || _rest[0] > max)
        {
            throw new SessionException(_rest.IsEmpty ? malformed : SessionError.InvalidParameter, $"A field isn't from {min} to {max}.");
        }

        byte value = _rest[0];
        _rest = _rest[1..];
        return value;
    }

    /// <summary>Reads a length and that many bytes, without copying them.</summary>
    public ReadOnlySpan<byte> ReadBytes()
    {
        ulong length = ReadNumber();
        if (length > (ulong)_rest.Length)
        {
            throw new SessionException(malformed, "A field is longer than its message.");
        }

        ReadOnlySpan<byte> bytes = _rest[..(int)length];
        _rest = _rest[(int)length..];
        return bytes;
    }

    /// <summary>Drafts 18 and 22, section "Reason Phrase Structure".</summary>
    public string ReadReason()
    {
        ReadOnlySpan<byte> reason = ReadBytes();
        return reason.Length <= MessageWriter.MaxReasonLength
            ? Encoding.UTF8.GetString(reason)
            : throw new SessionException(SessionError.FieldLengthExceeded, "A reason is too long.");
    }

    /// <summary>A track's own properties take up the rest of the message.</summary>
    public byte[] ReadProperties()
    {
        byte[] properties = _rest.ToArray();
        SkipProperties();
        return properties;
    }

    /// <param name="error">Why the session closes if there is more, unless it's the usual reason.</param>
    public readonly void End(SessionError? error = null)
    {
        if (!IsAtEnd)
        {
            throw new SessionException(error ?? malformed, "A message is longer than its fields.");
        }
    }

    /// <summary>Drafts 18 and 22, section "Key-Value-Pair Structure": a key is stored as its difference from the last one.</summary>
    public ulong ReadKey()
    {
        ulong difference = ReadNumber();
        if (difference > ulong.MaxValue - _lastKey)
        {
            throw new SessionException(SessionError.DeltaEncodingOverflow, "A key is larger than 2^64 - 1.");
        }

        return _lastKey += difference;
    }

    /// <summary>Sets the last key for key deltas and returns the old one, so a nested set of parameters can start fresh and then restore it.</summary>
    public ulong SwapLastKey(ulong value)
    {
        ulong old = _lastKey;
        _lastKey = value;
        return old;
    }

    /// <summary>Passes over the value of a key that isn't known here: bytes for an odd key, a number for an even one.</summary>
    public void SkipValue(ulong key)
    {
        if (key % 2 == 1)
        {
            if (ReadBytes().Length > ushort.MaxValue)
            {
                throw new SessionException(SessionError.FieldLengthExceeded, "A value is longer than 2^16 - 1 bytes.");
            }
        }
        else
        {
            ReadNumber();
        }
    }

    /// <summary>Finds the value of a property that is a number. Returns null if it isn't there.</summary>
    public ulong? FindNumber(PropertyType wanted)
    {
        while (!IsAtEnd)
        {
            ulong key = ReadKey();
            if (key == (ulong)wanted)
            {
                return ReadNumber();
            }

            SkipValue(key);
        }

        return null;
    }

    /// <summary>
    /// Drafts 18 and 22, section "Track and Object Properties": keys and values up to the end.
    /// Throws if the track is malformed: a property this library knows is there twice, or a track-only
    /// one is on an object. Returns whether an unknown mandatory track property is there, which this
    /// library knows none of, so a track that has one can't be forwarded.
    /// </summary>
    /// <param name="onObject">Whether these are an object's properties, where a track-only property is malformed.</param>
    public bool SkipProperties(bool onObject = false)
    {
        bool hasMandatory = false;
        byte known = 0;
        _lastKey = 0;
        while (!IsAtEnd)
        {
            ulong key = ReadKey();
            if (KnownProperty(key) is { } bit)
            {
                if ((known & bit) != 0)
                {
                    throw new MalformedTrackException("A track has a property that this library knows twice."); // Section "Track and Object Properties"
                }

                known |= bit;
                if (onObject && key == (ulong)PropertyType.DefaultPublisherPriority) // The one property this library knows that only a track can have.
                {
                    throw new MalformedTrackException("An object has a property that only a track can have.");
                }
            }
            else if (key is >= FirstMandatoryProperty and <= LastMandatoryProperty && !IsGrease(key)) // Section "Mandatory Track Properties": grease values in the range don't count.
            {
                hasMandatory = true;
                if (onObject)
                {
                    throw new MalformedTrackException("An object has a property that only a track can have.");
                }
            }

            SkipValue(key);
        }

        return hasMandatory;
    }

    // Section "Grease": values follow 0x7f * N + 0x9d, and carry no meaning.
    private static bool IsGrease(ulong key) => key >= 0x9D && (key - 0x9D) % 0x7F == 0;

    // The three properties this library knows, each as its own bit, so a repeat can be caught.
    private static byte? KnownProperty(ulong key) => (PropertyType)key switch
    {
        PropertyType.ObjectDeliveryTimeout => 1,
        PropertyType.SubgroupDeliveryTimeout => 2,
        PropertyType.DefaultPublisherPriority => 4,
        _ => null,
    };
}
