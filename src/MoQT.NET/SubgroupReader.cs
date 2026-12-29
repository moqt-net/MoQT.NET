using System.Diagnostics;
using System.Runtime.CompilerServices;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Reads the objects of a subgroup. Drafts 18 and 22, section "Subgroup Header".</summary>
/// <param name="reader">The stream, after its header.</param>
/// <param name="header">What the stream said about all its objects.</param>
/// <param name="onViolation">Closes the session if the stream breaks a rule, or cancels the subscription if the track is malformed.</param>
/// <param name="dropped">Stops the stream when it's cancelled.</param>
internal sealed class SubgroupReader(
    TransportReader reader, SubgroupHeader header, Func<Exception, Task>? onViolation = null, CancellationToken dropped = default)
{
    private const int MaxPropertiesLength = 65_536; // A limit of this library. The drafts have none.

    private readonly CancellationTokenRegistration _cutOff = dropped.UnsafeRegister(static reader => ((TransportReader)reader!).Cancel(), reader);
    private byte[] _properties = [];
    private int _propertiesLength;
    private bool _isFirst = true;
    private ulong _payloadLeft;

    public SubgroupHeader Header { get; } = header;

    /// <summary>When its header arrived.</summary>
    public long Since { get; } = Stopwatch.GetTimestamp();

    public ulong ObjectId { get; private set; }

    public ObjectStatus Status { get; private set; }

    /// <summary>Keys and values as in a message. They can be used until the next object.</summary>
    public ReadOnlyMemory<byte> Properties => _properties.AsMemory(0, _propertiesLength);

    /// <summary>What the object claims, so check it before making room for the payload.</summary>
    public ulong PayloadLength { get; private set; }

    /// <summary>Goes on to the next object, passing over what's left of the last payload. Returns false at the end of the subgroup.</summary>
    /// <remarks>Await the result once, because later reads use its memory again.</remarks>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<bool> ReadAsync() => await CheckAsync(ReadObjectAsync()).ConfigureAwait(false);

    /// <summary>Waits for a part of the payload and copies it into <paramref name="buffer"/>. Returns 0 at the end of the payload.</summary>
    /// <remarks>Await the result once, because later reads use its memory again.</remarks>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<int> ReadPayloadAsync(Memory<byte> buffer) => await CheckAsync(ReadPartAsync(buffer)).ConfigureAwait(false);

    /// <summary>Tells the other side that the rest isn't wanted.</summary>
    public void Cancel()
    {
        reader.Cancel();
        _cutOff.Unregister();
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<T> CheckAsync<T>(ValueTask<T> reading)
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
        catch (Exception e) when (onViolation is not null && e is SessionException or MalformedTrackException)
        {
            await onViolation(e).ConfigureAwait(false);
            throw;
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> ReadObjectAsync()
    {
        await reader.SkipAsync(_payloadLeft).ConfigureAwait(false);
        _payloadLeft = 0;
        if (await reader.ReadNumberAsync().ConfigureAwait(false) is not { } delta)
        {
            _cutOff.Unregister(); // The subscription can go on for long after this.
            return false;
        }

        if (!_isFirst && (ObjectId == ulong.MaxValue || delta > ulong.MaxValue - ObjectId - 1))
        {
            throw new SessionException(SessionError.ProtocolViolation, "An object ID is over 2^64 - 1.");
        }

        ObjectId = _isFirst ? delta : ObjectId + 1 + delta;
        _isFirst = false;
        if (Header.HasProperties)
        {
            await ReadPropertiesAsync().ConfigureAwait(false);
        }

        PayloadLength = _payloadLeft = await reader.ReadFieldAsync().ConfigureAwait(false);
        Status = PayloadLength > 0 ? ObjectStatus.Normal : (ObjectStatus)await reader.ReadFieldAsync().ConfigureAwait(false);
        if (Status is not (ObjectStatus.Normal or ObjectStatus.EndOfGroup or ObjectStatus.EndOfTrack)
            || (Status != ObjectStatus.Normal && _propertiesLength > 0))
        {
            throw new SessionException(SessionError.ProtocolViolation, $"An object has the status 0x{Status:x}, which it can't have.");
        }

        return true;
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> ReadPartAsync(Memory<byte> buffer)
    {
        if (_payloadLeft == 0)
        {
            return 0;
        }

        ArgumentOutOfRangeException.ThrowIfZero(buffer.Length);
        int count = await reader.ReadSomeAsync(buffer[..(int)Math.Min((ulong)buffer.Length, _payloadLeft)]).ConfigureAwait(false);
        _payloadLeft -= (ulong)count;
        return count;
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask ReadPropertiesAsync()
    {
        ulong length = await reader.ReadFieldAsync().ConfigureAwait(false);
        if (length > MaxPropertiesLength)
        {
            throw new SessionException(SessionError.InternalError, $"An object has more than {MaxPropertiesLength} bytes of properties.");
        }

        _propertiesLength = (int)length;
        ReadOnlyMemory<byte> properties = await reader.ReadBytesAsync(_propertiesLength).ConfigureAwait(false);
        if (new MessageReader(properties.Span).SkipProperties())
        {
            throw new MalformedTrackException("An object has a property that only a track can have."); // Section "Mandatory Track Properties"
        }

        if (_properties.Length < _propertiesLength)
        {
            _properties = new byte[_propertiesLength];
        }

        properties.CopyTo(_properties);
    }
}
