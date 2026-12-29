namespace MoQT.NET;

/// <summary>A copy of an object, which waits to be sent to one or more subscribers.</summary>
/// <param name="Id">The object's number in its group.</param>
/// <param name="Payload">Its bytes.</param>
/// <param name="Since">When it started to wait, as a timestamp of <see cref="System.Diagnostics.Stopwatch"/>.</param>
internal sealed record QueuedObject(ulong Id, ReadOnlyMemory<byte> Payload, long Since);
