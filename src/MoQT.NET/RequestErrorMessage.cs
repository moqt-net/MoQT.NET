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

    /// <summary>Draft 23, section "REDIRECT": the error detail that carries the redirect target.</summary>
    private const ulong RedirectDetail = 0x01;

    /// <param name="body">The message, after its type and length.</param>
    /// <param name="isServer">Whether a server got it, which can't be sent to another URI. Section "Redirect Structure".</param>
    /// <param name="draft">The draft whose framing to read.</param>
    public static RequestErrorMessage Read(ReadOnlySpan<byte> body, bool isServer, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        var code = (RequestError)reader.ReadNumber();
        ulong interval = reader.ReadNumber(); // In milliseconds plus one, or 0 for never. It can be more than a TimeSpan holds.
        TimeSpan? retryInterval = interval == 0
            ? null
            : TimeSpan.FromMilliseconds((long)Math.Min(interval - 1, (ulong)TimeSpan.MaxValue.TotalMilliseconds));
        var message = new RequestErrorMessage(code, reader.ReadReason(), retryInterval);
        Redirect? redirect = draft.HasErrorDetails ? ReadDetails(ref reader, code, isServer) : ReadRedirect(ref reader, code, isServer);

        reader.End();
        return message with { Redirect = redirect };
    }

    // Draft 23, section "Error Details": key-value pairs to the end, with unknown ones and ones that don't fit the code ignored.
    private static Redirect? ReadDetails(ref MessageReader reader, RequestError code, bool isServer)
    {
        Redirect? redirect = null;
        while (!reader.IsAtEnd)
        {
            ulong key = reader.ReadKey();
            if (key == RedirectDetail && code == RequestError.Redirect)
            {
                var detail = new MessageReader(reader.ReadBytes());
                redirect = ReadTarget(ref detail, isServer);
                detail.End();
            }
            else
            {
                reader.SkipValue(key);
            }
        }

        if (code == RequestError.Redirect && redirect is null)
        {
            throw new SessionException(SessionError.MalformedMessage, "A REDIRECT error has no redirect.");
        }

        return redirect;
    }

    // Drafts 18 and 22, section "Redirect Structure": the redirect follows the reason, with no key.
    private static Redirect? ReadRedirect(ref MessageReader reader, RequestError code, bool isServer) =>
        code == RequestError.Redirect ? ReadTarget(ref reader, isServer) : null;

    private static Redirect ReadTarget(ref MessageReader reader, bool isServer)
    {
        var redirect = new Redirect(Encoding.UTF8.GetString(reader.ReadBytes()), TrackName.Read(ref reader));
        if (isServer && redirect.Uri != "")
        {
            throw new SessionException(SessionError.RoleViolation, "A client can't send a server to another URI.");
        }

        return redirect;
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
