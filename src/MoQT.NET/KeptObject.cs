namespace MoQT.NET;

/// <summary>An object of a <see cref="KeptGroup"/>.</summary>
/// <param name="Item">Its number and its bytes. The memory can only be used again after the group has gone.</param>
/// <param name="SubgroupId">The part of the group that it belongs to. Null if it was sent in a datagram.</param>
/// <param name="Priority">How its publisher sent it.</param>
internal readonly record struct KeptObject(QueuedObject Item, ulong? SubgroupId, byte Priority);
