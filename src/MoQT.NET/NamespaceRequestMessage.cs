namespace MoQT.NET;

/// <summary>
/// Section "SUBSCRIBE_NAMESPACE" asks which namespaces there are, now and later. Section "PUBLISH_NAMESPACE" says that there are tracks in one. Both look the same.
/// </summary>
/// <param name="Type">Which of them it is.</param>
/// <param name="Namespace">What the namespaces start with, as the name of a track without a name.</param>
internal sealed record NamespaceRequestMessage(RequestType Type, TrackName Namespace)
{
    public static NamespaceRequestMessage Read(RequestType type, ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        reader.ReadNumber(); // The request's ID, which is checked by now.
        var message = new NamespaceRequestMessage(type, TrackName.ReadNamespace(ref reader));
        MessageParameters.Read(ref reader, draft, ParameterScope.NamespaceRequest); // Only tokens, which nobody looks at yet.
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer, ulong requestId)
    {
        writer.Begin((ulong)Type);
        writer.WriteNumber(requestId);
        Namespace.WriteNamespace(writer);
        writer.WriteNumber(0); // Parameters.
        writer.End();
    }
}
