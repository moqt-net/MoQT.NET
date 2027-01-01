using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>A namespace that the other side knows about, because <see cref="MoqtSession.AnnounceAsync"/> has told it. Dispose of it to withdraw that.</summary>
public sealed class Announcement : IDisposable
{
    private readonly RequestStream _request;
    private readonly TrackName _name;

    internal Announcement(RequestStream request, TrackName name) => (_request, _name) = (request, name);

    /// <summary>The fields of the namespace, as in <see cref="TrackName"/>.</summary>
    public IReadOnlyList<string> Namespace => _name.Namespace;

    /// <summary>Completes when it's withdrawn, when the other side doesn't want the namespace any more, or when the session ends. It never fails.</summary>
    public Task Ended => _request.Ended;

    /// <summary>Withdraws it, so that no new requests for the tracks are wanted. The subscriptions that run go on.</summary>
    public void Dispose() => _request.Cancel();

    /// <summary>Waits for its end. Nothing else can come, or the session is closed.</summary>
    internal async Task RunAsync()
    {
        try
        {
            if (await _request.ReadAsync().ConfigureAwait(false) is ({ } type, _))
            {
                throw RequestStream.Unexpected(type, isPublisher: true);
            }
        }
        catch (QuicException)
        {
            // One of the sides has cancelled it, or the session has ended.
        }

        _request.Cancel();
    }
}
