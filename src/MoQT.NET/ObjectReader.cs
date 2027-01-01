using System.Runtime.CompilerServices;

namespace MoQT.NET;

/// <summary>What a <see cref="SubscribedTrack"/> has for each subgroup number that it's reading: the stream, its next object, and memory for that.</summary>
internal sealed class ObjectReader
{
    /// <summary>With several of these, a larger buffer isn't kept for the next object. They could take up a lot of memory otherwise.</summary>
    private const int MaxKeptBuffer = 256 << 10;

    private readonly Action _onRead;
    private ConfiguredValueTaskAwaitable<ObjectProgress>.ConfiguredValueTaskAwaiter _reading;
    private bool _isRead;

    /// <param name="subgroup">The stream to start with.</param>
    /// <param name="onNews">Called when a read that had to wait is over.</param>
    public ObjectReader(SubgroupReader subgroup, Action onNews)
    {
        Subgroup = subgroup;
        _onRead = () =>
        {
            Volatile.Write(ref _isRead, true);
            onNews();
        };
    }

    public SubgroupReader Subgroup { get; set; }

    /// <summary>The subgroup number that it has in use, though a stream of older objects can have others too.</summary>
    public ulong Number { get; set; }

    public byte[] Buffer = [];

    /// <summary>How many bytes of <see cref="SubscribedTrack"/>'s memory the object has been given.</summary>
    public int Claimed { get; set; }

    /// <summary>The object, once <see cref="Progress"/> says that it's there.</summary>
    public MoqtObject Object { get; set; }

    /// <summary>How far the last read got. Null if there has been none since the last object was taken.</summary>
    public ObjectProgress? Progress { get; private set; }

    public bool IsReading { get; private set; }

    public void Start(ValueTask<ObjectProgress> reading)
    {
        _reading = reading.ConfigureAwait(false).GetAwaiter();
        IsReading = true;
        _isRead = _reading.IsCompleted; // It can't be asked again after this. A pooled read is still telling of its end then, and another one could already use its memory.
        if (!_isRead)
        {
            _reading.UnsafeOnCompleted(_onRead);
        }
    }

    /// <summary>Sets <see cref="Progress"/> if the read is over. Throws if it has failed.</summary>
    public void Finish()
    {
        if (IsReading && Volatile.Read(ref _isRead))
        {
            IsReading = false;
            Progress = _reading.GetResult();
        }
    }

    /// <summary>Makes it ready for the next object, because the last one isn't used any more.</summary>
    public void Reset(bool isOnlyOne)
    {
        (Progress, Claimed) = (null, 0);
        if (!isOnlyOne && Buffer.Length > MaxKeptBuffer)
        {
            Buffer = [];
        }
    }
}

internal enum ObjectProgress
{
    Read,

    /// <summary>There are no more.</summary>
    Ended,

    /// <summary>The next one has to wait until others have been taken, because they would need too much memory together.</summary>
    NoRoom,
}
