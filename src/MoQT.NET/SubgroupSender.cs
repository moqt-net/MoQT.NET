using System.Runtime.CompilerServices;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>Sends the objects of a subgroup that the subscriber wants, and leaves out the others.</summary>
internal sealed class SubgroupSender(Publication publication, SubgroupHeader header, Action<int>? onPartSent = null)
{
    private readonly TaskCompletionSource _hasEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _giveUp = CancellationTokenSource.CreateLinkedTokenSource(publication.Over);
    private ITimer? _timer; // The source's own can't have another clock.
    private ITransportStream? _stream;
    private SubgroupStream? _writer;
    private CancellationTokenRegistration _cutOff;
    private ulong? _objectTimeout;
    private ulong? _subgroupTimeout;
    private bool _hasStarted;
    private bool _hasGap;
    private bool _isRefused;
    private Task? _ending;

    /// <summary>After the end, this completes when everything has arrived or was given up.</summary>
    public Task Arrived => _ending ?? Task.CompletedTask;

    /// <inheritdoc cref="SubgroupStream.HasUnsent"/>
    public bool HasUnsent => _writer?.HasUnsent == true;

    /// <summary>
    /// Sends an object, as <see cref="SubgroupStream.WriteAsync"/> does. Nothing happens if the subscriber doesn't want it.
    /// If the track is live and the object waits too long, it's given up, and so is the rest of the subgroup.
    /// Before this call, it can have <paramref name="waited"/> already. If it leaves together with the next one, the time goes on until then.
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask WriteAsync(
        ulong objectId, ReadOnlyMemory<byte> payload, ObjectStatus status = ObjectStatus.Normal, ReadOnlyMemory<byte> properties = default,
        TimeSpan waited = default, bool moreFollows = false)
    {
        if (!_hasStarted && header.StartsSubgroup && publication.HasTimeoutsOnObjects)
        {
            // Whether or not the subscriber wants this object. On later ones, these properties are ignored.
            _objectTimeout = DeliveryTimeouts.FindForObject(properties.Span);
            _subgroupTimeout = DeliveryTimeouts.FindForSubgroup(properties.Span);
        }

        _hasStarted = true;
        bool isWanted = publication.Includes(new(header.GroupId, objectId)) && !_isRefused;
        _hasGap |= !isWanted;
        if (_isRefused || (!isWanted && !HasUnsent))
        {
            return;
        }

        TimeSpan timeout = publication.Timeouts.ForObject(_objectTimeout);
        try
        {
            if (timeout != Timeout.InfiniteTimeSpan && !HasUnsent)
            {
                if (waited >= timeout)
                {
                    _giveUp.Cancel();
                }
                else
                {
                    _timer ??= publication.Time.CreateTimer(static sender => ((SubgroupSender)sender!).GiveUp(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                    _timer.Change(timeout - waited, Timeout.InfiniteTimeSpan);
                }
            }

            _giveUp.Token.ThrowIfCancellationRequested(); // Before it opens a stream for nothing.
            if (!isWanted)
            {
                await _writer!.FlushAsync().ConfigureAwait(false);
                return;
            }

            if (_hasGap)
            {
                Cut();
                header = header with { StartsSubgroup = false };
                _hasGap = false;
            }

            if (_writer is null)
            {
                await StartAsync().ConfigureAwait(false);
            }

            await _writer!.WriteAsync(objectId, payload, status, properties, moreFollows).ConfigureAwait(false);
        }
        catch (Exception e) when (e is QuicException or OperationCanceledException)
        {
            _isRefused = true; // The subscriber stopped this stream, or everything, or it took too long.
        }
        finally
        {
            if (!HasUnsent)
            {
                _timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan); // The time until the next object doesn't count.
            }
        }
    }

    /// <summary>Opens the stream without an object, if the subscriber wants the group to its end. With <see cref="EndAsync"/>, that only says that the group has ended.</summary>
    public async ValueTask OpenAsync()
    {
        if (!publication.WantsEnd(header.GroupId))
        {
            return;
        }

        try
        {
            await StartAsync().ConfigureAwait(false);
        }
        catch (Exception e) when (e is QuicException or OperationCanceledException)
        {
            _isRefused = true;
        }
    }

    /// <summary>
    /// Starts the subgroup's time, because the application has ended it. What still waits can be sent until that time is up.
    /// It can have <paramref name="waited"/> before this call.
    /// </summary>
    /// <remarks>
    /// Another thread than the one that writes can call this, but not at the same time as <see cref="EndAsync"/>.
    /// If the first object still waits then, a timeout in its own properties isn't known yet, and the track's counts.
    /// </remarks>
    public void StartEnding(TimeSpan waited = default) => _ending ??= CutOffAsync(waited);

    /// <summary>
    /// Doesn't send any more of the subgroup, as if it had waited for too long. Any thread can call this.
    /// If all of it is written and only has to be acknowledged, it isn't reset, because it can still arrive.
    /// </summary>
    public void GiveUp()
    {
        try
        {
            _ = _giveUp.CancelAsync(); // Otherwise, whatever waits for the token would go on right here, on the thread of the application that writes.
        }
        catch (ObjectDisposedException)
        {
            // Everything has arrived.
        }
    }

    /// <summary>Tells the subscriber whether it has every object of the subgroup from the first one it wanted.</summary>
    /// <param name="isComplete">Whether the subgroup has no objects besides those that were written.</param>
    public async ValueTask EndAsync(bool isComplete = true)
    {
        StartEnding();
        if (!isComplete || _hasGap || _isRefused || publication.Over.IsCancellationRequested)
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
        _hasEnded.SetResult();
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask StartAsync()
    {
        _stream = await publication.OpenStreamAsync(header.Priority!.Value, _giveUp.Token).ConfigureAwait(false);
        _cutOff = _giveUp.Token.UnsafeRegister(static sender => ((SubgroupSender)sender!).Reset(), this);
        _writer = new(_stream, header, onPartSent);
    }

    /// <summary>
    /// Resets the stream if the other side doesn't acknowledge all of it in time, even if the subscription has ended by then.
    /// Section "PUBLISH_DONE" only wants the stream closed before that message, and it is: closing it is what starts the time.
    /// </summary>
    private async Task CutOffAsync(TimeSpan waited)
    {
        TimeSpan timeout = publication.Timeouts.ForSubgroup(_subgroupTimeout);
        if (timeout != Timeout.InfiniteTimeSpan)
        {
            timeout = waited < timeout ? timeout - waited : TimeSpan.Zero;
        }

        try
        {
            await ArriveAsync().WaitAsync(timeout, publication.Time).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _giveUp.Cancel(); // What isn't written yet.
            _stream?.Reset((ulong)StreamError.DeliveryTimeout);
            await _hasEnded.Task.ConfigureAwait(false);
        }

        _timer?.Dispose();
        _giveUp.Dispose();
    }

    private async Task ArriveAsync()
    {
        await _hasEnded.Task.ConfigureAwait(false);
        await (_stream?.WritingEnded ?? Task.CompletedTask).ConfigureAwait(false);
    }

    private void Reset() => _stream?.Reset((ulong)(
        _giveUp.IsCancellationRequested && !publication.Over.IsCancellationRequested ? StreamError.DeliveryTimeout : StreamError.Cancelled));

    /// <summary>Section "Closing Subgroup Streams": a stream that leaves out an object after its first one has to be reset.</summary>
    private void Cut()
    {
        Reset();
        _cutOff.Unregister();
        (_stream, _writer) = (null, null);
    }
}
