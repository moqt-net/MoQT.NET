namespace MoQT.NET;

/// <summary>Section "PUBLISH_DONE": the publisher won't open any more streams for a subscription.</summary>
internal sealed record PublishDoneMessage(ulong StatusCode, ulong StreamCount, string Reason)
{
    public const ulong Type = 0xB;

    public static PublishDoneMessage Read(ReadOnlySpan<byte> body)
    {
        var reader = new MessageReader(body);
        var message = new PublishDoneMessage(reader.ReadNumber(), reader.ReadNumber(), reader.ReadReason());
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer)
    {
        writer.Begin(Type);
        writer.WriteNumber(StatusCode);
        writer.WriteNumber(StreamCount);
        writer.WriteReason(Reason);
        writer.End();
    }
}
