using System.Diagnostics.CodeAnalysis;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Session initialization": a request's stream starts with one of these.</summary>
internal enum RequestType : ulong
{
    Subscribe = 0x3,
    PublishNamespace = 0x6,
    TrackStatus = 0xD,
    Fetch = 0x16,
    Publish = 0x1D,
    SubscribeNamespace = 0x50,
    SubscribeTracks = 0x51,
}

/// <summary>Drafts 18 and 22, section "Session initialization": each request has a two-way stream of its own.</summary>
/// <param name="stream">The stream.</param>
/// <param name="isServer">Whether this side is the server, which can't be sent to another URI.</param>
/// <param name="reader">What has read the start of the stream, if anything has.</param>
[SuppressMessage("Design", "CA1001", Justification = "A semaphore without a wait handle has nothing to dispose of.")]
internal sealed class RequestStream(ITransportStream stream, bool isServer = false, TransportReader? reader = null)
{
    public const ulong Cancelled = 0x1; // Section "Stream Reset Error Codes"
    public const ulong InternalError = 0x0;
    public const ulong DeliveryTimeout = 0x2;
    public const ushort Priority = ushort.MaxValue - 1; // Section "Scheduling Algorithm": right after the control streams.

    private readonly MessageWriter _writer = new();
    private readonly SemaphoreSlim _sending = new(1);
    private readonly TransportReader _reader = reader ?? new(stream);
    private readonly TaskCompletionSource<GoawayMessage> _goaway = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool _hasEnded;

    public bool IsServer => isServer;

    /// <summary>Completes when the other side cancels the request by no longer reading, or when the request is over.</summary>
    public Task Ended => stream.WritingEnded;

    /// <summary>Completes if the other side asks for this request to be moved. Until then, it goes on as before.</summary>
    public Task<GoawayMessage> Goaway => _goaway.Task;

    public static MoqtException Unexpected(ulong? type) =>
        new(SessionError.ProtocolViolation, $"A request has a message of the type 0x{type:x}, which can't be there.");

    public static bool IsType(ulong type) => Enum.IsDefined((RequestType)type);

    /// <summary>Sends a message, the end of the stream, or both. It doesn't fail if the other side stopped reading, because that side can still say why.</summary>
    public async Task SendAsync(Action<MessageWriter>? write = null, bool endStream = false)
    {
        await _sending.WaitAsync().ConfigureAwait(false); // An answer and the end of a subscription can come from two threads.
        try
        {
            if (!_hasEnded)
            {
                _writer.Clear(); // A message that couldn't be written can have left a part.
                write?.Invoke(_writer);
                _hasEnded = endStream;
                await _writer.SendAsync(stream, endStream).ConfigureAwait(false);
            }
        }
        catch (QuicException)
        {
            // Reading brings the answer, or fails too.
        }
        finally
        {
            _sending.Release();
        }
    }

    /// <summary>Waits for a message other than a GOAWAY. Its type is null if the other side has nothing more to send.</summary>
    public async ValueTask<(ulong? Type, ReadOnlyMemory<byte> Body)> ReadAsync()
    {
        while (await _reader.ReadNumberAsync().ConfigureAwait(false) is { } type)
        {
            ReadOnlyMemory<byte> body = await _reader.ReadBodyAsync().ConfigureAwait(false);
            if (type != GoawayMessage.Type)
            {
                return (type, body);
            }

            if (!_goaway.TrySetResult(GoawayMessage.Read(body.Span, isServer)))
            {
                throw Unexpected(type);
            }
        }

        return (null, default);
    }

    /// <summary>Section "Request Cancellation and Rejection": ends both directions at once.</summary>
    public void Cancel()
    {
        stream.Reset(Cancelled);
        stream.StopReading(Cancelled);
    }
}
