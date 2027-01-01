namespace MoQT.NET;

/// <summary>Section "SUBSCRIBE_NAMESPACE": asks which namespaces there are, now and later.</summary>
/// <param name="Prefix">What they start with, as the name of a track without a name.</param>
internal sealed record SubscribeNamespaceMessage(TrackName Prefix)
{
    public const ulong Type = (ulong)RequestType.SubscribeNamespace;

    public static SubscribeNamespaceMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        reader.ReadNumber(); // The request's ID, which is checked by now.
        var message = new SubscribeNamespaceMessage(TrackName.ReadNamespace(ref reader));
        MessageParameters.Read(ref reader, draft, ParameterScope.SubscribeNamespace); // Only tokens, and the list is for everyone.
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer, ulong requestId)
    {
        writer.Begin(Type);
        writer.WriteNumber(requestId);
        Prefix.WriteNamespace(writer);
        writer.WriteNumber(0); // Parameters.
        writer.End();
    }
}
