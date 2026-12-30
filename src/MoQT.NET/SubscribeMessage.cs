namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SUBSCRIBE": asks for a track.</summary>
internal sealed record SubscribeMessage(ulong RequestId, TrackName Track, MessageParameters Parameters)
{
    public const ulong Type = (ulong)RequestType.Subscribe;

    public static SubscribeMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        var message = new SubscribeMessage(
            reader.ReadNumber(), TrackName.Read(ref reader, draft), MessageParameters.Read(ref reader, draft, ParameterScope.Subscribe));
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        writer.Begin(Type);
        writer.WriteNumber(RequestId);
        Track.Write(writer);
        Parameters.Write(writer, draft, ParameterScope.Subscribe);
        writer.End();
    }
}
