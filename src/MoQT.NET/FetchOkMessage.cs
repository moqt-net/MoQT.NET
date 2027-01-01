namespace MoQT.NET;

/// <summary>Draft 18, section "FETCH_OK": the objects come on a stream of their own.</summary>
/// <param name="End">The last object of the range.</param>
/// <param name="Properties">The track's own properties, as they are in the message.</param>
internal sealed record FetchOkMessage(Location End, byte[] Properties)
{
    public const ulong Type = 0x18;

    public void Write(MessageWriter writer)
    {
        writer.Begin(Type);
        writer.WriteByte(0); // Whether the range has the last object of the track, which we don't say.
        writer.WriteNumber(End.Group);
        writer.WriteNumber(unchecked(End.Object + 1)); // "the last Object, plus 1; or 0 to indicate the entire Group"
        writer.WriteNumber(0); // It has no parameters.
        writer.WriteRaw(Properties);
        writer.End();
    }
}
