namespace MoQT.NET;

/// <summary>Section "PUBLISH": offers a track.</summary>
internal sealed record PublishMessage(ulong RequestId, TrackName Track, ulong TrackAlias, MessageParameters Parameters, byte[] Properties)
{
    public const ulong Type = (ulong)RequestType.Publish;

    public static PublishMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        return new(
            reader.ReadNumber(),
            TrackName.Read(ref reader, draft),
            reader.ReadNumber(),
            MessageParameters.Read(ref reader, draft, ParameterScope.Publish),
            reader.ReadProperties());
    }

    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        writer.Begin(Type);
        writer.WriteNumber(RequestId);
        Track.Write(writer);
        writer.WriteNumber(TrackAlias);
        Parameters.Write(writer, draft, ParameterScope.Publish);
        writer.WriteRaw(Properties);
        writer.End();
    }
}
