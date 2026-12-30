using System.Text;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "GOAWAY": asks the other side to move the session, or a single request, to a new one.</summary>
/// <param name="Uri">Where the new session is. If it's empty, that's where this one is.</param>
/// <param name="Timeout">After how many milliseconds the sender gives up on the old one, or 0 if it doesn't say.</param>
internal sealed record GoawayMessage(string Uri, ulong Timeout)
{
    public const ulong Type = 0x10;

    public const int MaxUriLength = 8192;

    /// <param name="body">The message, after its type and length.</param>
    /// <param name="isServer">Whether a server got it.</param>
    /// <param name="hasRequestId">Whether it also says which requests it's too late for. They're all turned down one by one, so only a wrong ID matters.</param>
    public static GoawayMessage Read(ReadOnlySpan<byte> body, bool isServer, bool hasRequestId = false)
    {
        var reader = new MessageReader(body);
        ReadOnlySpan<byte> uri = reader.ReadBytes();
        if (isServer && !uri.IsEmpty)
        {
            throw new SessionException(SessionError.RoleViolation, "A client can't send a server to another URI.");
        }

        if (uri.Length > MaxUriLength)
        {
            throw new SessionException(SessionError.FieldLengthExceeded, "A GOAWAY has a URI that is too long.");
        }

        var message = new GoawayMessage(Encoding.UTF8.GetString(uri), reader.ReadNumber());
        if (hasRequestId && reader.ReadNumber() % 2 != (isServer ? 1ul : 0))
        {
            throw new SessionException(SessionError.InvalidRequestId, "A GOAWAY has a request ID of the side that sent it.");
        }

        reader.End();
        return message;
    }

    public void Write(MessageWriter writer, ulong? requestId)
    {
        writer.Begin(Type);
        writer.WriteString(Uri);
        writer.WriteNumber(Timeout);
        if (requestId is { } id)
        {
            writer.WriteNumber(id);
        }

        writer.End();
    }
}
