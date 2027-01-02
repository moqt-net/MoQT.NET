using System.Diagnostics.CodeAnalysis;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "Session initialization": each request has a two-way stream of its own.</summary>
/// <param name="stream">The stream.</param>
/// <param name="draft">The draft whose framing to read and write.</param>
/// <param name="isServer">Whether this side is the server, which can't be sent to another URI.</param>
/// <param name="reader">What has read the start of the stream, if anything has.</param>
[SuppressMessage("Design", "CA1001", Justification = "A semaphore without a wait handle has nothing to dispose of.")]
internal sealed class RequestStream(ITransportStream stream, MoqtDraft draft, bool isServer = false, TransportReader? reader = null)
{
    public const ushort Priority = ushort.MaxValue - 1; // Section "Scheduling Algorithm": right after the control streams.

    /// <summary>Section "PUBLISH_STATE_NOTIFY": only a publisher can send it.</summary>
    public const ulong PublishStateNotify = 0x22;

    private readonly MessageWriter _writer = new(draft);
    private readonly SemaphoreSlim _sending = new(1);
    private readonly TransportReader _reader = reader ?? new(stream, draft);
    private readonly TaskCompletionSource<GoawayMessage> _goaway = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly bool _received = reader is not null; // The start is already read, so the peer opened the stream and this side received the request.
    private bool _hasEnded;

    public bool IsServer => isServer;

    /// <summary>Completes when the other side cancels the request by no longer reading, or when the request is over.</summary>
    public Task Ended => stream.WritingEnded;

    /// <summary>Completes if the other side asks for this request to be moved. Until then, it goes on as before.</summary>
    public Task<GoawayMessage> Goaway => _goaway.Task;

    /// <param name="type">The type of the message.</param>
    /// <param name="isPublisher">Whether this side sends the track that the request is about.</param>
    public static SessionException Unexpected(ulong? type, bool isPublisher = false) =>
        new(isPublisher && type == PublishStateNotify ? SessionError.RoleViolation : SessionError.UnexpectedMessage, $"A request has a message of the type 0x{type:x}, which can't be there.");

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

            if (_received && draft.ForbidsGoawayToRequestReceiver) // Draft 23, section "GOAWAY".
            {
                throw new SessionException(SessionError.ProtocolViolation, "Only the receiver of a request can send a GOAWAY on its request stream.");
            }

            if (!_goaway.TrySetResult(GoawayMessage.Read(body.Span, isServer)))
            {
                throw Unexpected(type);
            }
        }

        return (null, default);
    }

    /// <summary>Waits until a request about namespaces is cancelled, or says nothing more. It can't be changed, so an update ends it.</summary>
    /// <param name="checkRequestId">Checks the ID of an update.</param>
    /// <param name="isPublisher">Whether this side tells about the namespaces.</param>
    /// <returns>Whether the connection was lost.</returns>
    public async Task<bool> WaitForEndAsync(Action<ulong> checkRequestId, bool isPublisher)
    {
        try
        {
            if (await ReadAsync().ConfigureAwait(false) is ({ } type, var body))
            {
                checkRequestId(type == RequestUpdateMessage.Type ? new MessageReader(body.Span).ReadNumber() : throw Unexpected(type, isPublisher));

                // Section "REQUEST_UPDATE": after an update that fails, the stream has to be closed.
                await SendAsync(new RequestErrorMessage(RequestError.NotSupported, "Make a new request.").Write, endStream: true).ConfigureAwait(false);
            }
            else if (draft.EndCancelsNamespaceRequest)
            {
                Cancel();
            }

            return false;
        }
        catch (QuicException e)
        {
            Cancel();
            return e.IsConnectionLost;
        }
    }

    /// <summary>Section "Request Cancellation and Rejection": ends both directions at once.</summary>
    public void Cancel()
    {
        stream.Reset((ulong)StreamError.Cancelled);
        stream.StopReading((ulong)StreamError.Cancelled);
    }
}
