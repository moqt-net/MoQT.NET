namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "PUBLISH_DONE": the publisher won't open any more streams for a subscription.</summary>
internal sealed record PublishDoneMessage(PublishDoneStatus Status, ulong StreamCount, string Reason)
{
    public const ulong Type = 0xB;

    public static PublishDoneMessage Read(ReadOnlySpan<byte> body)
    {
        var reader = new MessageReader(body);
        var message = new PublishDoneMessage((PublishDoneStatus)reader.ReadNumber(), reader.ReadNumber(), reader.ReadReason());
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer)
    {
        writer.Begin(Type);
        writer.WriteNumber((ulong)Status);
        writer.WriteNumber(StreamCount);
        writer.WriteReason(Reason);
        writer.End();
    }
}
