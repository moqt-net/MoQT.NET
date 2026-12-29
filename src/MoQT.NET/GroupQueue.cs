using System.Diagnostics;
using System.Threading.Channels;

namespace MoQT.NET;

/// <summary>The objects of one group that wait for one subscriber.</summary>
internal sealed class GroupQueue
{
    private readonly Channel<QueuedObject> _objects = Channel.CreateUnbounded<QueuedObject>(new() { SingleReader = true });
    private SubgroupSender? _sender;
    private long? _ended;

    public void Add(QueuedObject item) => _objects.Writer.TryWrite(item);

    /// <summary>What waits is still sent, but on a live track its time starts now.</summary>
    public void End()
    {
        lock (_objects)
        {
            if (_objects.Writer.TryComplete())
            {
                _ended = Stopwatch.GetTimestamp();
                _sender?.StartEnding();
            }
        }
    }

    /// <summary>Sends the objects until the group has ended.</summary>
    /// <param name="open">Opens the subgroup that starts with this object, or returns null if there is no subscriber.</param>
    /// <param name="onSent">Called for each object that doesn't wait any more, even if it wasn't sent.</param>
    public async Task SendAsync(Func<QueuedObject, SubgroupSender?> open, Action<QueuedObject> onSent)
    {
        await foreach (QueuedObject item in _objects.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            if (_sender is null)
            {
                Start(open(item));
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
        }
    }

    private void Start(SubgroupSender? sender)
    {
        lock (_objects)
        {
            _sender = sender;
            if (_ended is { } ended)
            {
                _sender?.StartEnding(Stopwatch.GetElapsedTime(ended));
            }
        }
    }
}
