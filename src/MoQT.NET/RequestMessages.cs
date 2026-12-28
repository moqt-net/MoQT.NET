namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SUBSCRIBE": asks for a track.</summary>
internal sealed record SubscribeMessage(ulong RequestId, TrackName Track, MessageParameters Parameters)
{
    public const ulong Type = 0x3;

    public static SubscribeMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        var message = new SubscribeMessage(
            reader.ReadNumber(), TrackName.Read(ref reader), MessageParameters.Read(ref reader, draft, ParameterScope.Subscribe));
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

/// <summary>Section "PUBLISH": offers a track.</summary>
internal sealed record PublishMessage(ulong RequestId, TrackName Track, ulong TrackAlias, MessageParameters Parameters, byte[] Properties)
{
    public const ulong Type = 0x1D;

    public static PublishMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        return new(
            reader.ReadNumber(),
            TrackName.Read(ref reader),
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

/// <summary>Section "REQUEST_OK", in answer to a PUBLISH, where it can't have properties.</summary>
internal sealed record PublishOkMessage(MessageParameters Parameters)
{
    public const ulong Type = 0x7;

    public static PublishOkMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        var message = new PublishOkMessage(MessageParameters.Read(ref reader, draft, ParameterScope.PublishOk));
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        writer.Begin(Type);
        Parameters.Write(writer, draft, ParameterScope.PublishOk);
        writer.End();
    }
}
