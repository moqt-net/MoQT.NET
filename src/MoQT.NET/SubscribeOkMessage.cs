namespace MoQT.NET;

/// <summary>Section "SUBSCRIBE_OK": the publisher sends the track, whose objects name it by the alias.</summary>
/// <param name="TrackAlias">A number for the track in this session.</param>
/// <param name="Parameters">When the subscription expires, and where the track is.</param>
/// <param name="Properties">The track's own properties, as they are in the message.</param>
internal sealed record SubscribeOkMessage(ulong TrackAlias, MessageParameters Parameters, byte[] Properties)
{
    public const ulong Type = 0x4;

    public static SubscribeOkMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        return new(reader.ReadNumber(), MessageParameters.Read(ref reader, draft, ParameterScope.SubscribeOk), reader.ReadProperties());
    }

    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        writer.Begin(Type);
        writer.WriteNumber(TrackAlias);
        Parameters.Write(writer, draft, ParameterScope.SubscribeOk);
        writer.WriteRaw(Properties);
        writer.End();
    }
}
