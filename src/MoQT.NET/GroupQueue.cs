using System.Diagnostics;
using System.Threading.Channels;

namespace MoQT.NET;

/// <summary>The objects of one group that wait for one subscriber.</summary>
internal sealed class GroupQueue
{
    private readonly Lock _lock = new();
    private readonly Channel<QueuedObject> _objects = Channel.CreateUnbounded<QueuedObject>(new() { SingleReader = true });
    private readonly TaskCompletionSource _givenUp = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private SubgroupSender? _sender;
    private long? _ended;

    /// <summary>Completes if the rest of the group doesn't have to be sent.</summary>
    public Task GivenUp => _givenUp.Task;

    /// <summary>How much of the subscriber's room it takes. The track's lock protects this.</summary>
    public long Cost { get; set; }

    /// <summary>Queues an object. Nothing can be added after <see cref="End"/>.</summary>
    public void Add(QueuedObject item) => _objects.Writer.TryWrite(item);

    /// <summary>What waits is still sent, but on a live track its time starts now.</summary>
    public void End()
    {
        lock (_lock)
        {
            if (_ended is null)
            {
                _ended = Stopwatch.GetTimestamp();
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
    public async Task SendAsync(Func<QueuedObject, SubgroupSender?> open, Action<QueuedObject> onSent)
    {
        bool hasStarted = false;
        await foreach (QueuedObject item in _objects.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            if (!hasStarted)
            {
                Start(open(item));
                hasStarted = true;
            }

            if (_sender is not null)
            {
                await _sender.WriteAsync(item.Id, item.Payload, waited: Stopwatch.GetElapsedTime(item.Since)).ConfigureAwait(false);
            }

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
                _sender?.StartEnding(Stopwatch.GetElapsedTime(ended));
            }
        }
    }
}
