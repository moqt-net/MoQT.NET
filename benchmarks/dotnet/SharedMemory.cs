using System.IO.MemoryMappedFiles;

namespace Bench;

/// <summary>The numbers that the programs and the script share. The places are listed in the README.</summary>
internal sealed unsafe class SharedMemory : IDisposable
{
    public const int Ready = 0;
    public const int Written = 2;
    public const int Stop = 4;
    public const int DelayCount = 5;
    public const int Gaps = 6;
    public const int WantsDelays = 7;
    public const int Window = 8;
    public const int Pause = 9;
    public const int WantsMissing = 10;
    public const int LateSum = 11;
    public const int LateMax = 12;
    public const int BytesRead = 16;
    public const int ObjectsRead = 272;
    public const int DifferentObjects = 528;
    public const int FirstObject = 784;
    public const int Delays = 1024;
    public const int MaxDelays = 1 << 20;

    private readonly MemoryMappedFile _file;
    private readonly MemoryMappedViewAccessor _view;
    private readonly ulong* _values;

    public SharedMemory(string path)
    {
        _file = MemoryMappedFile.CreateFromFile(path, FileMode.Open);
        _view = _file.CreateViewAccessor();
        byte* start = null;
        _view.SafeMemoryMappedViewHandle.AcquirePointer(ref start);
        _values = (ulong*)start;
    }

    public ulong this[int place]
    {
        get => Volatile.Read(ref _values[place]);
        set => Volatile.Write(ref _values[place], value);
    }

    /// <summary>Nanoseconds since 1970, the same clock in both programs.</summary>
    public static ulong Now => (ulong)(DateTime.UtcNow - DateTime.UnixEpoch).Ticks * 100;

    public ulong Add(int place, ulong value) => Interlocked.Add(ref _values[place], value);

    public void AddDelaySince(ulong time)
    {
        ulong delay = Now - time;
        ulong index = Add(DelayCount, 1) - 1;
        if (index < MaxDelays)
        {
            this[Delays + (int)index] = delay;
        }
    }

    /// <summary>Notes how long after its time the publisher writes an object. Only the publisher calls this.</summary>
    public void AddLateness(ulong due)
    {
        ulong now = Now;
        ulong late = now > due ? now - due : 0;
        this[LateSum] += late;
        this[LateMax] = Math.Max(this[LateMax], late);
    }

    public void Dispose()
    {
        _view.SafeMemoryMappedViewHandle.ReleasePointer();
        _view.Dispose();
        _file.Dispose();
    }
}
