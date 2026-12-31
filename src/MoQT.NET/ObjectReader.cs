using System.Runtime.CompilerServices;

namespace MoQT.NET;

/// <summary>What a <see cref="SubscribedTrack"/> has for each subgroup number that it's reading: the stream, its next object, and memory for that.</summary>
internal sealed class ObjectReader(SubgroupReader subgroup)
{
    /// <summary>With several of these, a larger buffer isn't kept for the next object. They could take up a lot of memory otherwise.</summary>
    private const int MaxKeptBuffer = 256 << 10;

    private ConfiguredValueTaskAwaitable<ObjectProgress>.ConfiguredValueTaskAwaiter _reading;

    public SubgroupReader Subgroup { get; set; } = subgroup;

    public byte[] Buffer = [];

    /// <summary>How many bytes of <see cref="SubscribedTrack"/>'s memory the object has been given.</summary>
    public int Claimed { get; set; }

    /// <summary>The object, once <see cref="Progress"/> says that it's there.</summary>
    public MoqtObject Object { get; set; }

    /// <summary>How far the last read got. Null if there has been none since the last object was taken.</summary>
    public ObjectProgress? Progress { get; private set; }

    public bool IsReading { get; private set; }

    public void Start(ValueTask<ObjectProgress> reading, Action onRead)
    {
        _reading = reading.ConfigureAwait(false).GetAwaiter();
        IsReading = true;
        if (!_reading.IsCompleted)
        {
            _reading.UnsafeOnCompleted(onRead);
        }
    }

    /// <summary>Sets <see cref="Progress"/> if the read is over. Throws if it has failed.</summary>
    public void Finish()
    {
        if (IsReading && _reading.IsCompleted)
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
