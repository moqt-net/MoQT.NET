using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Session initialization": each request has a two-way stream of its own.</summary>
internal sealed class RequestStream(ITransportStream stream, TransportReader? reader = null)
{
    public const ulong Cancelled = 0x1; // Section "Stream Reset Error Codes"
    public const ushort Priority = ushort.MaxValue - 1; // Section "Scheduling Algorithm": right after the control streams.

    private readonly TransportReader _reader = reader ?? new(stream);

    /// <summary>Completes when the other side cancels the request by no longer reading, or when the request is over.</summary>
    public Task Ended => stream.WritingEnded;

    /// <summary>Takes the messages that <see cref="SendAsync"/> sends.</summary>
    public MessageWriter Writer { get; } = new();

    public static MoqtException Unexpected(ulong? type) =>
        new(SessionError.ProtocolViolation, $"A request has a message of the type 0x{type:x}, which can't be there.");

    /// <summary>
    /// Section "Session initialization": a request's stream starts with one of seven types, the same in both drafts.
    /// These are SUBSCRIBE, PUBLISH_NAMESPACE, TRACK_STATUS, FETCH, PUBLISH, SUBSCRIBE_NAMESPACE and SUBSCRIBE_TRACKS.
    /// </summary>
    public static bool IsType(ulong type) => type is 0x3 or 0x6 or 0xD or 0x16 or 0x1D or 0x50 or 0x51;

    /// <summary>Sends what's written. It doesn't fail if the other side stopped reading, because that side can still say why.</summary>
    public async ValueTask SendAsync(bool endStream = false)
    {
        try
        {
            await Writer.SendAsync(stream, endStream).ConfigureAwait(false);
        }
        catch (QuicException)
        {
            // Reading brings the answer, or fails too.
        }
    }

    /// <summary>Turns the request down, which leaves nothing more to say.</summary>
    public ValueTask RejectAsync(RequestErrorMessage error)
    {
        error.Write(Writer);
        return SendAsync(endStream: true);
    }

    /// <summary>Waits for a message. Its type is null if the other side has nothing more to send.</summary>
    public async ValueTask<(ulong? Type, ReadOnlyMemory<byte> Body)> ReadAsync()
    {
        ulong? type = await _reader.ReadNumberAsync().ConfigureAwait(false);
        return (type, type is null ? default : await _reader.ReadBodyAsync().ConfigureAwait(false));
    }

    /// <summary>Section "Request Cancellation and Rejection": ends both directions at once.</summary>
    public void Cancel()
    {
        stream.Reset(Cancelled);
        stream.StopReading(Cancelled);
    }
}
