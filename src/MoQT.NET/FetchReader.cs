using System.Runtime.CompilerServices;
using MoQT.NET.Quic;

namespace MoQT.NET;

/// <summary>
/// Reads what stands in front of each object on a stream of older ones, which <see cref="FetchStream"/> writes. Drafts 18, 22 and 23, section "Fetch Header".
/// Older groups have to come first, so don't ask for several groups in the other order.
/// </summary>
/// <param name="reader">The stream, after its type and its request ID.</param>
/// <param name="draft">The draft whose format to read.</param>
internal sealed class FetchReader(TransportReader reader, MoqtDraft draft)
{
    private const ulong SameSubgroup = 0x01; // As the last object.
    private const ulong NextSubgroup = 0x02;
    private const ulong FirstMarker = 0x80; // A lower number has a bit for each field of an object. From here on, it says something about the objects before it.
    private const ulong EndOfNonExistentRange = 0x8C;
    private const ulong EndOfTimedOutRange = 0x20C;
    private const ulong EndOfGoneRange = 0x40C;

    private Location? _last; // Of an object or a range.
    private SubgroupHeader _object; // What the last object had.

    /// <summary>Waits for the start of the stream. Returns false if it doesn't have the first object of its range.</summary>
    public async Task<bool> HasStartAsync() => await reader.PeekNumberAsync().ConfigureAwait(false) is < FirstMarker or EndOfNonExistentRange;

    /// <summary>
    /// Goes on to the next object. Returns its fields and its number, which is null at the end. If the other side can't tell about some objects, or doesn't
    /// have them any more, this fails as if it had cut off the stream, which it can do as well.
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<(SubgroupHeader Header, ulong? Id)> ReadAsync()
    {
        reader.HasObjects = true;
        while (await reader.ReadNumberAsync().ConfigureAwait(false) is { } type)
        {
            if (type < FirstMarker)
            {
                _last = await ReadObjectAsync(type).ConfigureAwait(false);
                return (_object, _last.Value.Object);
            }

            _last = type is FetchStream.EndOfGroup or FetchStream.EndOfTrack && draft.HasEndsInFetch
                ? new(Need(_last).Group, ulong.MaxValue)
                : await ReadRangeAsync(type).ConfigureAwait(false);
        }

        return (_object, null);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<Location> ReadObjectAsync(ulong flags)
    {
        ulong? groupDelta = (flags & FetchStream.GroupBit) != 0 ? await reader.ReadFieldAsync().ConfigureAwait(false) : null;
        ulong? subgroup = (flags & FetchStream.DatagramBit) != 0 ? null : (flags & FetchStream.SubgroupField) switch
        {
            0 => 0,
            SameSubgroup => Need(_object.SubgroupId),
            NextSubgroup => Add(Need(_object.SubgroupId), 1),
            _ => await reader.ReadFieldAsync().ConfigureAwait(false),
        };
        ulong? delta = (flags & FetchStream.ObjectBit) != 0 ? await reader.ReadFieldAsync().ConfigureAwait(false) : null;
        byte priority = (flags & FetchStream.PriorityBit) != 0 ? (await reader.ReadBytesAsync(1).ConfigureAwait(false)).Span[0] : Need(_object.Priority);

        ulong group = groupDelta is not { } groups ? Need(_last).Group : _last is { } earlier ? Add(earlier.Group, groups, 1) : groups;
        ulong id = groupDelta is not null && delta is { } absolute ? absolute
            : Add(Need(_last).Object, delta ?? 1, delta is not null && draft.HasEndsInFetch ? 2ul : 0);
        _object = new(0, group, subgroup, priority, (flags & FetchStream.PropertiesBit) != 0, EndsGroup: false, StartsSubgroup: false);
        return _last?.IsAtLeast(new(group, id)) == true ? throw GoesBack() : new(group, id);
    }

    /// <summary>Drafts 18 and 22 only say that both numbers "are present", and we read that as absolute ones, as <see cref="FetchStream.AddUnknown"/> does.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<Location> ReadRangeAsync(ulong type)
    {
        bool isKnown = type switch
        {
            EndOfNonExistentRange or FetchStream.EndOfUnknownRange => true,
            EndOfTimedOutRange => draft != MoqtDraft.Draft18,
            EndOfGoneRange => draft.HasEndsInFetch,
            _ => false,
        };
        if (!isKnown)
        {
            throw new SessionException(SessionError.MalformedObject, $"An object starts with the unknown type 0x{type:x}.");
        }

        if (type != EndOfNonExistentRange)
        {
            reader.Cancel();
            throw new QuicException("The other side doesn't have all of the older objects.", (ulong)StreamError.UnknownObjectStatus);
        }

        var end = new Location(await reader.ReadFieldAsync().ConfigureAwait(false), await reader.ReadFieldAsync().ConfigureAwait(false));
        if (_last is not { } last)
        {
            return end;
        }

        if (draft.HasEndsInFetch)
        {
            return end.Group == 0 ? last with { Object = Add(last.Object, end.Object, 1) } : end with { Group = Add(last.Group, end.Group) };
        }

        return end.IsAtLeast(last) ? end : throw GoesBack();
    }

    private static MalformedTrackException GoesBack() => new("An older object comes after a newer one, or comes twice.");

    private static T Need<T>(T? last)
        where T : struct => last ?? throw new SessionException(SessionError.MalformedObject, "An object refers to one before it that isn't there.");

    private static ulong Add(ulong last, ulong delta, ulong more = 0) => delta <= ulong.MaxValue - more && last <= ulong.MaxValue - more - delta
        ? last + delta + more
        : throw new SessionException(SessionError.DeltaEncodingOverflow, "A group, subgroup or object ID is over 2^64 - 1.");
}
