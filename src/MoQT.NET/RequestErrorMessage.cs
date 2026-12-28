using System.Text;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "REQUEST_ERROR": the answer to any request that failed.</summary>
/// <param name="ErrorCode">Why it failed.</param>
/// <param name="Reason">Why it failed, for people.</param>
/// <param name="RetryInterval">How long to wait before trying again, or null for never.</param>
/// <param name="Redirect">Only there if the error code is REDIRECT.</param>
internal sealed record RequestErrorMessage(RequestError ErrorCode, string Reason, TimeSpan? RetryInterval = null, Redirect? Redirect = null)
{
    public const ulong Type = 0x5;

    /// <param name="body">The message, after its type and length.</param>
    /// <param name="isServer">Whether a server got it, which can't be sent to another URI. Section "Redirect Structure".</param>
    public static RequestErrorMessage Read(ReadOnlySpan<byte> body, bool isServer)
    {
        var reader = new MessageReader(body);
        var code = (RequestError)reader.ReadNumber();
        ulong interval = reader.ReadNumber(); // In milliseconds plus one, or 0 for never. It can be more than a TimeSpan holds.
        TimeSpan? retryInterval = interval == 0
            ? null
            : TimeSpan.FromMilliseconds((long)Math.Min(interval - 1, (ulong)TimeSpan.MaxValue.TotalMilliseconds));
        var message = new RequestErrorMessage(code, reader.ReadReason(), retryInterval);
        if (message.ErrorCode == RequestError.Redirect)
        {
            message = message with { Redirect = new(Encoding.UTF8.GetString(reader.ReadBytes()), TrackName.Read(ref reader)) };
            if (isServer && message.Redirect.Uri != "")
            {
                throw new SessionException(SessionError.ProtocolViolation, "A client can't send a server to another URI.");
            }
        }

        reader.End();
        return message;
    }

    public void Write(MessageWriter writer)
    {
        writer.Begin(Type);
        writer.WriteNumber((ulong)ErrorCode);
        writer.WriteNumber(RetryInterval is { } interval ? checked((ulong)interval.TotalMilliseconds + 1) : 0);
        writer.WriteReason(Reason);
        if (ErrorCode == RequestError.Redirect)
        {
            writer.WriteString(Redirect!.Uri);
            Redirect.Track.Write(writer);
        }

        writer.End();
    }
}
