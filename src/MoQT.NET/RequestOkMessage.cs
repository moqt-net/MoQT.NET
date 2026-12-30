namespace MoQT.NET;

/// <summary>Section "REQUEST_OK": the answer to a PUBLISH or a REQUEST_UPDATE, where it can't have properties.</summary>
internal sealed record RequestOkMessage(MessageParameters Parameters)
{
    public const ulong Type = 0x7;

    public static RequestOkMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft, ParameterScope scope)
    {
        var reader = new MessageReader(body);
        var message = new RequestOkMessage(MessageParameters.Read(ref reader, draft, scope));
        reader.End(SessionError.InvalidField);
        return message;
    }

    public void Write(MessageWriter writer, MoqtDraft draft, ParameterScope scope)
    {
        writer.Begin(Type);
        Parameters.Write(writer, draft, scope);
        writer.End();
    }
}
