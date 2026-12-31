using System.Threading.Channels;

namespace MoQT.NET;

/// <summary>The objects of one group that wait for one subscriber.</summary>
/// <param name="time">What the track's limits are measured with.</param>
/// <param name="earlier">Completes when the stream of the group before this one has been started, so that this one gets a later stream.</param>
internal sealed class GroupQueue(TimeProvider time, Task? earlier = null)
{
    private readonly Lock _lock = new();
    private readonly Channel<QueuedObject> _objects = Channel.CreateUnbounded<QueuedObject>(new() { SingleReader = true });
    private readonly TaskCompletionSource _givenUp = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private SubgroupSender? _sender;
    private long? _ended;

    /// <summary>Completes if the rest of the group doesn't have to be sent.</summary>
    public Task GivenUp => _givenUp.Task;

    /// <summary>Completes when the group has its stream or doesn't need one. The stream may still wait for room.</summary>
    public Task Started => _started.Task;

    /// <summary>A group that started later has a higher one.</summary>
    public long Number { get; init; }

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
    public void End()
    {
        lock (_lock)
        {
            if (_ended is null)
            {
                _ended = time.GetTimestamp();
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
    /// <param name="open">Opens the subgroup that starts with the first object, or returns null if there is no subscriber. Called once at most.</param>
    /// <param name="onSent">Called for each object that doesn't wait any more, even if it wasn't sent.</param>
    /// <param name="waitForTurn">Called before each write. It returns null if there can be one now.</param>
    /// <param name="onWriting">Called when an object takes its last write, which hasn't completed.</param>
    public async Task SendAsync(
        Func<QueuedObject, SubgroupSender?> open, Action<QueuedObject> onSent, Func<Task?>? waitForTurn = null, Action? onWriting = null)
    {
        bool hasStarted = false;
        await foreach (QueuedObject item in _objects.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            ValueTask writing;
            bool isLastWrite;
            try
            {
                if (!hasStarted)
                {
                    Start(open(item));
                    hasStarted = true;
                    await (earlier ?? Task.CompletedTask).ConfigureAwait(false);
                }

                if (_sender?.HasUnsent != true && waitForTurn?.Invoke() is { } turn)
                {
                    await turn.ConfigureAwait(false);
                }

                isLastWrite = item.Payload.Length <= _sender?.Room;
                writing = _sender?.WriteAsync(item.Id, item.Payload, waited: time.GetElapsedTime(item.Since), moreFollows: _objects.Reader.TryPeek(out _)) ?? ValueTask.CompletedTask;
            }
            finally
            {
                _started.TrySetResult(); // By now, the stream has its place among the others. If this failed, they don't have to wait either.
            }

            if (!writing.IsCompleted && isLastWrite)
            {
                onWriting?.Invoke();
            }

            await writing.ConfigureAwait(false);
            onSent(item);
        }

        if (_sender is not null)
        {
            await _sender.EndAsync().ConfigureAwait(false);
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
