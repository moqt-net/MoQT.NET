using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Sends the objects of a subgroup that the subscriber wants, and leaves out the others.</summary>
internal sealed class SubgroupSender(Publication publication, SubgroupHeader header)
{
    private ITransportStream? _stream;
    private SubgroupWriter? _writer;
    private CancellationTokenRegistration _cutOff;
    private bool _hasGap;
    private bool _isRefused;

    /// <summary>Sends an object, as <see cref="SubgroupWriter.WriteAsync"/> does. Nothing happens if the subscriber doesn't want it.</summary>
    public async ValueTask WriteAsync(
        ulong objectId, ReadOnlyMemory<byte> payload, ObjectStatus status = ObjectStatus.Normal, ReadOnlyMemory<byte> properties = default)
    {
        if (!publication.Includes(new(header.GroupId, objectId)) || _isRefused)
        {
            _hasGap = true;
            return;
        }

        try
        {
            if (_hasGap)
            {
                Cut();
                header = header with { StartsSubgroup = false };
                _hasGap = false;
            }

            if (_writer is null)
            {
                _stream = await publication.OpenStreamAsync(header.Priority!.Value).ConfigureAwait(false);
                _cutOff = publication.Over.UnsafeRegister(static stream => ((ITransportStream)stream!).Reset(RequestStream.Cancelled), _stream);
                _writer = new(_stream, header);
            }

            await _writer.WriteAsync(objectId, payload, status, properties).ConfigureAwait(false);
        }
        catch (Exception e) when (e is QuicException or OperationCanceledException)
        {
            _isRefused = true; // The subscriber stopped this stream, or everything.
        }
    }

    /// <summary>Tells the subscriber whether it has every object of the subgroup from the first one it wanted.</summary>
    public async ValueTask EndAsync()
    {
        if (_hasGap || _isRefused)
        {
            Cut();
        }

        try
        {
            if (_writer is not null)
            {
                await _writer.EndAsync().ConfigureAwait(false);
            }
        }
        catch (QuicException)
        {
            // It doesn't want them.
        }

        await _cutOff.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>Section "Closing Subgroup Streams": a stream that leaves out an object after its first one has to be reset.</summary>
    private void Cut()
    {
        _stream?.Reset(RequestStream.Cancelled);
        _cutOff.Unregister();
        (_stream, _writer) = (null, null);
    }
}
