using System.Runtime.CompilerServices;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>
/// Reads objects of one group from their stream, straight into your own memory. A publisher can send a group in several of these, called subgroups.
/// Only one read can run at a time, and its result can be awaited once.
/// </summary>
/// <remarks>Drafts 18, 22 and 23, section "Subgroup Header".</remarks>
public sealed class SubgroupReader
{
    private readonly TransportReader _reader;
    private readonly FetchReader? _fetch;
    private readonly int _maxPropertiesSize;
    private readonly Func<Exception, Task>? _onViolation;
    private readonly CancellationTokenRegistration _cutOff;
    private readonly ReadGuard _guard = new();
    private readonly Func<Memory<byte>, ValueTask<int>> _readObject;
    private readonly Func<Memory<byte>, ValueTask<int>> _readAny;
    private readonly Func<Memory<byte>, ValueTask<int>> _readPayload;
    private byte[] _properties = [];
    private int _propertiesLength;
    private bool _isFirst = true;
    private ulong _payloadLeft;

    /// <param name="reader">The stream, after its header.</param>
    /// <param name="header">What the stream said about all its objects.</param>
    /// <param name="onViolation">Closes the session if the stream breaks a rule, or cancels the subscription if the track is malformed.</param>
    /// <param name="options">What the application chose.</param>
    /// <param name="fetch">Reads what the stream says about each object, if it's one of older objects. The header changes with each of them then.</param>
    /// <param name="dropped">Stops the stream when it's cancelled.</param>
    internal SubgroupReader(
        TransportReader reader, SubgroupHeader header, Func<Exception, Task>? onViolation = null, MoqtOptions? options = null, FetchReader? fetch = null, CancellationToken dropped = default)
    {
        options ??= new();
        _fetch = fetch;
        (_reader, Header, _onViolation, _maxPropertiesSize, Since) = (reader, header, onViolation, options.MaxObjectPropertiesSize, options.Time.GetTimestamp());
        _cutOff = dropped.UnsafeRegister(static reader => ((TransportReader)reader!).Cancel(), reader);
        _readObject = _ => CheckAsync(ReadNextAsync());
        _readAny = _ => CheckAsync(ReadObjectAsync());
        _readPayload = buffer => CheckAsync(ReadPartAsync(buffer));
    }

    /// <summary>The number of the group.</summary>
    public ulong Group => Header.GroupId;

    /// <summary>The number of the subgroup, which tells the parts of a group apart. It's 0 if the publisher doesn't split its groups.</summary>
    public ulong Subgroup => Header.SubgroupId ?? 0;

    /// <summary>The place of the current object in the group, from 0.</summary>
    public ulong ObjectId { get; private set; }

    /// <summary>How long the current object is. It's what the publisher claims, so check it before you make room for that much.</summary>
    public ulong PayloadLength { get; private set; }

    internal SubgroupHeader Header { get; private set; }

    /// <summary>When its header arrived.</summary>
    internal long Since { get; }

    /// <inheritdoc cref="ITransportStream.ReadingEnded"/>
    internal Task Ended => _reader.Ended;

    internal ObjectStatus Status { get; private set; }

    /// <summary>Keys and values as in a message. They can be used until the next object.</summary>
    internal ReadOnlyMemory<byte> Properties => _properties.AsMemory(0, _propertiesLength);

    /// <summary>Goes on to the next object, passing over what's left of the last one. Returns false at the end of the subgroup.</summary>
    /// <exception cref="MoqtException">The rest is missing, for example because the publisher has given it up.</exception>
    /// <exception cref="InvalidOperationException">The last read hasn't been awaited yet.</exception>
    public ValueTask<bool> ReadAsync() => _guard.StartAsync(_readObject);

    /// <summary>Does the same as <see cref="ReadAsync"/>, but also stops at objects that aren't data. Their <see cref="Status"/> says what they are.</summary>
    internal ValueTask<bool> ReadAnyAsync() => _guard.StartAsync(_readAny);

    /// <summary>Waits for a part of the current object and copies it into <paramref name="buffer"/>. Returns 0 at the end of the object.</summary>
    /// <param name="buffer">Room for at least a byte. It doesn't have to hold the whole object.</param>
    /// <exception cref="MoqtException">The rest is missing, for example because the publisher has given it up.</exception>
    /// <exception cref="InvalidOperationException">The last read hasn't been awaited yet.</exception>
    public ValueTask<int> ReadPayloadAsync(Memory<byte> buffer) => _guard.StartAsync(_readPayload, buffer);

    /// <summary>Tells the publisher that the rest isn't wanted. A read that waits fails.</summary>
    public void Cancel()
    {
        _reader.Cancel();
        _cutOff.Unregister();
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> CheckAsync(ValueTask<int> reading)
    {
        try
        {
            return await reading.ConfigureAwait(false);
        }
        catch (QuicException)
        {
            _cutOff.Unregister();
            throw;
        }
        catch (Exception e) when (_onViolation is not null && e is SessionException or MalformedTrackException)
        {
            await _onViolation(e).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>Section "Object Status": the other ones say something about the group or the track, and aren't data. Returns 0 at the end.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> ReadNextAsync()
    {
        while (await ReadObjectAsync().ConfigureAwait(false) > 0)
        {
            if (Status == ObjectStatus.Normal)
            {
                return 1;
            }
        }

        return 0;
    }

    /// <summary>Returns 0 at the end.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> ReadObjectAsync()
    {
        await _reader.SkipAsync(_payloadLeft).ConfigureAwait(false);
        _payloadLeft = 0;
        ulong? id;
        if (_fetch is null)
        {
            id = await _reader.ReadNumberAsync().ConfigureAwait(false) is { } delta ? AddToLast(delta) : null;
        }
        else
        {
            (Header, id) = await _fetch.ReadAsync().ConfigureAwait(false);
        }

        if (id is not { } next)
        {
            _cutOff.Unregister(); // The subscription can go on for long after this.
            return 0;
        }

        ObjectId = next;
        _isFirst = false;
        _propertiesLength = 0;
        if (Header.HasProperties)
        {
            await ReadPropertiesAsync().ConfigureAwait(false);
        }

        PayloadLength = _payloadLeft = await _reader.ReadFieldAsync().ConfigureAwait(false);
        Status = PayloadLength > 0 || _fetch is not null ? ObjectStatus.Normal : (ObjectStatus)await _reader.ReadFieldAsync().ConfigureAwait(false);
        if (Status is not (ObjectStatus.Normal or ObjectStatus.EndOfGroup or ObjectStatus.EndOfTrack)
            || (Status != ObjectStatus.Normal && _propertiesLength > 0))
        {
            throw new SessionException(SessionError.InvalidObjectStatus, $"An object has the status 0x{Status:x}, which it can't have.");
        }

        return 1;
    }

    private ulong AddToLast(ulong delta) =>
        _isFirst ? delta
        : ObjectId == ulong.MaxValue || delta > ulong.MaxValue - ObjectId - 1 ? throw new SessionException(SessionError.DeltaEncodingOverflow, "An object ID is over 2^64 - 1.")
        : ObjectId + 1 + delta;

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> ReadPartAsync(Memory<byte> buffer)
    {
        if (_payloadLeft == 0)
        {
            return 0;
        }

        ArgumentOutOfRangeException.ThrowIfZero(buffer.Length);
        int count = await _reader.ReadSomeAsync(buffer[..(int)Math.Min((ulong)buffer.Length, _payloadLeft)]).ConfigureAwait(false);
        _payloadLeft -= (ulong)count;
        return count;
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ReadPropertiesAsync()
    {
        ulong length = await _reader.ReadFieldAsync().ConfigureAwait(false);
        if (length > (ulong)_maxPropertiesSize)
        {
            throw new SessionException(SessionError.InternalError, $"An object has more than {_maxPropertiesSize} bytes of properties.");
        }

        _propertiesLength = (int)length;
        ReadOnlyMemory<byte> properties = await _reader.ReadBytesAsync(_propertiesLength).ConfigureAwait(false);
        new MessageReader(properties.Span, SessionError.MalformedObject).SkipProperties(onObject: true);

        if (_properties.Length < _propertiesLength)
        {
            _properties = new byte[_propertiesLength];
        }

        properties.CopyTo(_properties);
    }
}
