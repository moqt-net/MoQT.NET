namespace MoQT.NET;

/// <summary>A copy of an object, which waits to be sent to one or more subscribers. Its memory is used again.</summary>
internal sealed class QueuedObject
{
    private byte[] _bytes = [];
    private int _uses;

    public ulong Id { get; private set; }

    public ReadOnlyMemory<byte> Payload { get; private set; }

    /// <summary>Keys and values as in a message.</summary>
    public ReadOnlyMemory<byte> Properties { get; private set; }

    public ObjectStatus Status { get; private set; }

    /// <summary>Whether it's the first object of its subgroup.</summary>
    public bool StartsSubgroup { get; private set; }

    /// <summary>When it started to wait, as a timestamp of <see cref="System.Diagnostics.Stopwatch"/>.</summary>
    public long Since { get; private set; }

    /// <summary>How much memory it keeps.</summary>
    public int Size => _bytes.Length;

    /// <param name="id">The object's number in its group.</param>
    /// <param name="payload">What to copy.</param>
    /// <param name="since">When it started to wait.</param>
    /// <param name="uses">How many times <see cref="Release"/> will be called.</param>
    /// <param name="startsSubgroup">Whether it's the first object of its subgroup.</param>
    /// <param name="status">What it says about its group.</param>
    /// <param name="properties">Its properties, which are copied too.</param>
    public void Fill(ulong id, ReadOnlySpan<byte> payload, long since, int uses, bool startsSubgroup = true, ObjectStatus status = ObjectStatus.Normal, ReadOnlySpan<byte> properties = default)
    {
        int length = payload.Length + properties.Length;
        if (_bytes.Length < length)
        {
            _bytes = new byte[length];
        }

        payload.CopyTo(_bytes);
        properties.CopyTo(_bytes.AsSpan(payload.Length));
        Properties = _bytes.AsMemory(payload.Length, properties.Length);
        (Id, Payload, Since, _uses, StartsSubgroup, Status) = (id, _bytes.AsMemory(0, payload.Length), since, uses, startsSubgroup, status);
    }

    /// <summary>Makes it necessary to call <see cref="Release"/> once more.</summary>
    public void Hold() => _uses++;

    /// <summary>Returns true if nobody needs it any more.</summary>
    public bool Release() => --_uses == 0;
}
