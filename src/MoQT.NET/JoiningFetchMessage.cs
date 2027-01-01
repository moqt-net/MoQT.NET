namespace MoQT.NET;

/// <summary>Draft 18, section "Joining Fetches": asks for what a subscription has missed.</summary>
/// <param name="RequestId">Its own number, which the objects come back with.</param>
/// <param name="SubscriptionId">The request that started the subscription, from either side.</param>
/// <param name="IsRelative">Whether <paramref name="Start"/> counts groups back from where the subscription started.</param>
/// <param name="Start">The first group.</param>
/// <param name="Parameters">How to send the objects.</param>
internal sealed record JoiningFetchMessage(ulong RequestId, ulong SubscriptionId, bool IsRelative, ulong Start, MessageParameters Parameters)
{
    private const ulong Standalone = 0x1;
    private const ulong RelativeJoining = 0x2;
    private const ulong AbsoluteJoining = 0x3;

    /// <summary>Returns null for a fetch that doesn't belong to a subscription.</summary>
    public static JoiningFetchMessage? Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        ulong id = reader.ReadNumber(), type = reader.ReadNumber();
        if (type is not (RelativeJoining or AbsoluteJoining))
        {
            return type == Standalone ? null : throw new SessionException(SessionError.InvalidField, $"A FETCH has the unknown type {type}.");
        }

        var message = new JoiningFetchMessage(
            id, reader.ReadNumber(), type == RelativeJoining, reader.ReadNumber(), MessageParameters.Read(ref reader, draft, ParameterScope.Fetch));
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        writer.Begin((ulong)RequestType.Fetch);
        writer.WriteNumber(RequestId);
        writer.WriteNumber(IsRelative ? RelativeJoining : AbsoluteJoining);
        writer.WriteNumber(SubscriptionId);
        writer.WriteNumber(Start);
        Parameters.Write(writer, draft, ParameterScope.Fetch);
        writer.End();
    }
}
