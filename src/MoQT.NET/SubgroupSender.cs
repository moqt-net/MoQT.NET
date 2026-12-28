using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Sends the objects of a subgroup that the subscriber wants, and leaves out the others.</summary>
internal sealed class SubgroupSender(Publication publication, SubgroupHeader header)
{
    private readonly CancellationTokenSource _giveUp = CancellationTokenSource.CreateLinkedTokenSource(publication.Over);
    private ITransportStream? _stream;
    private SubgroupWriter? _writer;
    private CancellationTokenRegistration _cutOff;
    private ulong? _objectTimeout;
    private ulong? _subgroupTimeout;
    private bool _hasStarted;
    private bool _hasGap;
    private bool _isRefused;

    /// <summary>
    /// Sends an object, as <see cref="SubgroupWriter.WriteAsync"/> does. Nothing happens if the subscriber doesn't want it.
    /// If the track is live and the object waits too long, it's given up, and so is the rest of the subgroup.
    /// </summary>
    public async ValueTask WriteAsync(
        ulong objectId, ReadOnlyMemory<byte> payload, ObjectStatus status = ObjectStatus.Normal, ReadOnlyMemory<byte> properties = default)
    {
        if (!_hasStarted && publication.HasTimeoutsOnObjects)
        {
            // Whether or not the subscriber wants this object. On later ones, these properties are ignored.
            _objectTimeout = DeliveryTimeouts.FindForObject(properties.Span);
            _subgroupTimeout = DeliveryTimeouts.FindForSubgroup(properties.Span);
        }

        _hasStarted = true;
        if (!publication.Includes(new(header.GroupId, objectId)) || _isRefused)
        {
            _hasGap = true;
            return;
        }

        TimeSpan timeout = publication.Timeouts.ForObject(_objectTimeout);
        try
        {
            if (timeout != Timeout.InfiniteTimeSpan)
            {
                _giveUp.CancelAfter(timeout);
            }

            if (_hasGap)
            {
                Cut();
                header = header with { StartsSubgroup = false };
                _hasGap = false;
            }

            if (_writer is null)
            {
                _stream = await publication.OpenStreamAsync(header.Priority!.Value, _giveUp.Token).ConfigureAwait(false);
                _cutOff = _giveUp.Token.UnsafeRegister(static sender => ((SubgroupSender)sender!).GiveUp(), this);
                _writer = new(_stream, header);
            }

            await _writer.WriteAsync(objectId, payload, status, properties).ConfigureAwait(false);
        }
        catch (Exception e) when (e is QuicException or OperationCanceledException)
        {
            _isRefused = true; // The subscriber stopped this stream, or everything, or it took too long.
        }
        finally
        {
            if (timeout != Timeout.InfiniteTimeSpan)
            {
                _giveUp.CancelAfter(Timeout.InfiniteTimeSpan); // The time until the next object doesn't count.
            }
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
                _ = CutOffAsync(_stream!, publication.Timeouts.ForSubgroup(_subgroupTimeout));
                await _writer.EndAsync().ConfigureAwait(false);
            }
        }
        catch (QuicException)
        {
            // It doesn't want them.
        }

        await _cutOff.DisposeAsync().ConfigureAwait(false);
        _giveUp.Dispose();
    }

    /// <summary>
    /// Resets a stream if the other side doesn't acknowledge all of it in time, even if the subscription has ended by then.
    /// Section "PUBLISH_DONE" only wants the stream closed before that message, and it is: closing it is what starts the time.
    /// </summary>
    private static async Task CutOffAsync(ITransportStream stream, TimeSpan timeout)
    {
        try
        {
            await stream.WritingEnded.WaitAsync(timeout).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            stream.Reset((ulong)StreamError.DeliveryTimeout);
        }
    }

    private void GiveUp() =>
        _stream?.Reset((ulong)(publication.Over.IsCancellationRequested ? StreamError.Cancelled : StreamError.DeliveryTimeout));

    /// <summary>Section "Closing Subgroup Streams": a stream that leaves out an object after its first one has to be reset.</summary>
    private void Cut()
    {
        _stream?.Reset((ulong)StreamError.Cancelled);
        _cutOff.Unregister();
        (_stream, _writer) = (null, null);
    }
}
