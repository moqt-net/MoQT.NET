namespace MoQT.NET;

/// <summary>Section "REQUEST_UPDATE": changes a subscription. What isn't in it stays as it was.</summary>
internal sealed record RequestUpdateMessage(ulong RequestId, MessageParameters Parameters)
{
    public const ulong Type = 0x2;

    public static RequestUpdateMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        var message = new RequestUpdateMessage(reader.ReadNumber(), MessageParameters.Read(ref reader, draft, ParameterScope.SubscriptionUpdate));
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        writer.Begin(Type);
        writer.WriteNumber(RequestId);
        Parameters.Write(writer, draft, ParameterScope.SubscriptionUpdate);
        writer.End();
    }
}
