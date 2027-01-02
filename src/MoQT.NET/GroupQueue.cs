using System.Threading.Channels;

namespace MoQT.NET;

/// <summary>The objects of one group that wait for one subscriber, or those of one of its subgroups.</summary>
/// <param name="time">What the track's limits are measured with.</param>
internal sealed class GroupQueue(TimeProvider time)
{
    private readonly Lock _lock = new();
    private readonly Channel<QueuedObject> _objects = Channel.CreateUnbounded<QueuedObject>(new() { SingleReader = true });
    private readonly TaskCompletionSource _givenUp = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private SubgroupSender? _sender;
    private long? _ended;
    private bool _isCutOff;

    /// <summary>Completes if the rest of the group doesn't have to be sent.</summary>
    public Task GivenUp => _givenUp.Task;

    /// <summary>Completes when the group has its stream or doesn't need one. The stream may still wait for room.</summary>
    public Task Started => _started.Task;

    /// <summary>What goes first has a lower one.</summary>
    public (byte Priority, long Group, ulong Subgroup) Order { get; set; }

    /// <summary>One that started later has a higher one. It counts if the <see cref="Order"/> is the same.</summary>
    public long Number { get; set; }

    /// <summary>Completes when the one that came before this has <see cref="Started"/>.</summary>
    public Task Earlier { get; set; } = Task.CompletedTask;

    /// <summary>Completes when it no longer waits for an earlier stream of someone else's track. Until then, it has no place among the others.</summary>
    public TaskCompletionSource Released { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>How much of the subscriber's room it takes. The track's lock protects this, and what follows.</summary>
    public long Cost { get; set; }

    /// <summary>How many objects it has that aren't sent.</summary>
    public int Waiting { get; set; }

    /// <summary>Whether it's one of those that take turns.</summary>
    public bool TakesTurns { get; set; }

    /// <summary>Completes when it's this group's turn to send.</summary>
    public TaskCompletionSource? Turn { get; set; }

    /// <summary>Queues an object. Nothing can be added after <see cref="End"/>.</summary>
    public void Add(QueuedObject item) => _objects.Writer.TryWrite(item);

    /// <summary>What waits is still sent, but on a live track its time starts now.</summary>
    /// <param name="isComplete">Whether these were all of its objects. Otherwise, its stream is reset once they have arrived.</param>
    public void End(bool isComplete = true)
    {
        lock (_lock)
        {
            if (_ended is null)
            {
                (_ended, _isCutOff) = (time.GetTimestamp(), !isComplete);
                _sender?.StartEnding();
                _objects.Writer.Complete(); // Last, because SendAsync ends the subgroup as soon as it sees this.
            }
        }
    }

    /// <summary>Drops what waits, and what still comes.</summary>
    public void GiveUp()
    {
        lock (_lock)
        {
            _givenUp.TrySetResult();
            _sender?.GiveUp();
        }
    }

    /// <summary>Sends the objects until the group has ended. The result completes when all have arrived or were given up.</summary>
    /// <param name="open">Opens the subgroup that starts with the first object, or returns null if there is no subscriber. Without any objects, it only says that the group has ended. Called once at most.</param>
    /// <param name="onSent">Called for each object that doesn't wait any more, even if it wasn't sent.</param>
    /// <param name="waitForTurn">Called before each write. It returns null if there can be one now.</param>
    /// <param name="onWriting">Called when an object takes its last write, which hasn't completed.</param>
    public async Task SendAsync(
        Func<QueuedObject?, SubgroupSender?> open, Action<QueuedObject> onSent, Func<Task?>? waitForTurn = null, Action? onWriting = null)
    {
        bool hasStarted = false;
        await foreach (QueuedObject item in _objects.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            ValueTask writing;
            try
            {
                if (!hasStarted)
                {
                    Start(open(item));
                    hasStarted = true;
                }

                if (_sender?.HasUnsent != true && waitForTurn?.Invoke() is { } turn)
                {
                    await turn.ConfigureAwait(false);
                }

                writing = _sender?.WriteAsync(item.Id, item.Payload, item.Status, item.Properties, waited: time.GetElapsedTime(item.Since), moreFollows: _objects.Reader.TryPeek(out _)) ?? ValueTask.CompletedTask;
            }
            finally
            {
                _started.TrySetResult(); // By now, the stream has its place among the others. If this failed, they don't have to wait either.
            }

            if (!writing.IsCompleted && item.Payload.Length <= SubgroupStream.MaxPartLength)
            {
                onWriting?.Invoke();
            }

            await writing.ConfigureAwait(false);
            onSent(item);
        }

        if (!hasStarted)
        {
            Start(open(null));
            ValueTask opening = _sender?.OpenAsync() ?? ValueTask.CompletedTask;
            _started.TrySetResult();
            await opening.ConfigureAwait(false);
        }

        if (_sender is not null)
        {
            await _sender.EndAsync(isComplete: !_isCutOff).ConfigureAwait(false);
            await _sender.Arrived.ConfigureAwait(false);
        }
    }

    private void Start(SubgroupSender? sender)
    {
        lock (_lock)
        {
            _sender = _givenUp.Task.IsCompleted ? null : sender;
            if (_ended is { } ended)
            {
                _sender?.StartEnding(time.GetElapsedTime(ended));
            }
        }
    }
}
