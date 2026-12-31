namespace MoQT.NET;

/// <summary>An object of a track.</summary>
/// <param name="Group">The number of its group. These go up over time, though not always one by one.</param>
/// <param name="Id">Its place in the group, from 0.</param>
/// <param name="Payload">Its bytes. They can be used until the next object is asked for, and have to be copied to keep them for longer.</param>
public readonly record struct MoqtObject(ulong Group, ulong Id, ReadOnlyMemory<byte> Payload)
{
    /// <summary>
    /// The part of the group that it's in. It's 0 if the publisher doesn't split its groups, and for an object that came in a datagram.
    /// </summary>
    public ulong Subgroup { get; init; }
}
