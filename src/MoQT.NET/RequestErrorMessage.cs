using System.Text;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "REQUEST_ERROR": the answer to any request that failed.</summary>
/// <param name="ErrorCode">Why it failed.</param>
/// <param name="RetryInterval">After how many milliseconds to try again, plus one, or 0 for never.</param>
/// <param name="Reason">Why it failed, for people.</param>
/// <param name="Redirect">Only there if the error code is REDIRECT.</param>
internal sealed record RequestErrorMessage(RequestError ErrorCode, ulong RetryInterval, string Reason, Redirect? Redirect = null)
{
    public const ulong Type = 0x5;

    /// <param name="body">The message, after its type and length.</param>
    /// <param name="isServer">Whether a server got it, which can't be sent to another URI. Section "Redirect Structure".</param>
    public static RequestErrorMessage Read(ReadOnlySpan<byte> body, bool isServer)
    {
        var reader = new MessageReader(body);
        var message = new RequestErrorMessage((RequestError)reader.ReadNumber(), reader.ReadNumber(), reader.ReadReason());
        if (message.ErrorCode == RequestError.Redirect)
        {
            message = message with { Redirect = new(Encoding.UTF8.GetString(reader.ReadBytes()), TrackName.Read(ref reader)) };
            if (isServer && message.Redirect.Uri != "")
            {
                throw new MoqtException(SessionError.ProtocolViolation, "A client can't send a server to another URI.");
            }
        }

        reader.End();
        return message;
    }

    public void Write(MessageWriter writer)
    {
        writer.Begin(Type);
        writer.WriteNumber((ulong)ErrorCode);
        writer.WriteNumber(RetryInterval);
        writer.WriteReason(Reason);
        if (ErrorCode == RequestError.Redirect)
        {
            writer.WriteString(Redirect!.Uri);
            Redirect.Track.Write(writer);
        }

        writer.End();
    }
}
