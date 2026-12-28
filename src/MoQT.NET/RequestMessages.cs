using System.Text;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SUBSCRIBE": asks for a track.</summary>
internal sealed record SubscribeMessage(ulong RequestId, TrackName Track, MessageParameters Parameters)
{
    public const ulong Type = (ulong)RequestType.Subscribe;

    public static SubscribeMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        var message = new SubscribeMessage(
            reader.ReadNumber(), TrackName.Read(ref reader), MessageParameters.Read(ref reader, draft, ParameterScope.Subscribe));
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        writer.Begin(Type);
        writer.WriteNumber(RequestId);
        Track.Write(writer);
        Parameters.Write(writer, draft, ParameterScope.Subscribe);
        writer.End();
    }
}

/// <summary>Section "SUBSCRIBE_OK": the publisher sends the track, whose objects name it by the alias.</summary>
/// <param name="TrackAlias">A number for the track in this session.</param>
/// <param name="Parameters">When the subscription expires, and where the track is.</param>
/// <param name="Properties">The track's own properties, as they are in the message.</param>
internal sealed record SubscribeOkMessage(ulong TrackAlias, MessageParameters Parameters, byte[] Properties)
{
    public const ulong Type = 0x4;

    public static SubscribeOkMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        return new(reader.ReadNumber(), MessageParameters.Read(ref reader, draft, ParameterScope.SubscribeOk), reader.ReadProperties());
    }

    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        writer.Begin(Type);
        writer.WriteNumber(TrackAlias);
        Parameters.Write(writer, draft, ParameterScope.SubscribeOk);
        writer.WriteRaw(Properties);
        writer.End();
    }
}

/// <summary>Section "PUBLISH": offers a track.</summary>
internal sealed record PublishMessage(ulong RequestId, TrackName Track, ulong TrackAlias, MessageParameters Parameters, byte[] Properties)
{
    public const ulong Type = (ulong)RequestType.Publish;

    public static PublishMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft)
    {
        var reader = new MessageReader(body);
        return new(
            reader.ReadNumber(),
            TrackName.Read(ref reader),
            reader.ReadNumber(),
            MessageParameters.Read(ref reader, draft, ParameterScope.Publish),
            reader.ReadProperties());
    }

    public void Write(MessageWriter writer, MoqtDraft draft)
    {
        writer.Begin(Type);
        writer.WriteNumber(RequestId);
        Track.Write(writer);
        writer.WriteNumber(TrackAlias);
        Parameters.Write(writer, draft, ParameterScope.Publish);
        writer.WriteRaw(Properties);
        writer.End();
    }
}

/// <summary>Section "REQUEST_OK": the answer to a PUBLISH or a REQUEST_UPDATE, where it can't have properties.</summary>
internal sealed record RequestOkMessage(MessageParameters Parameters)
{
    public const ulong Type = 0x7;

    public static RequestOkMessage Read(ReadOnlySpan<byte> body, MoqtDraft draft, ParameterScope scope)
    {
        var reader = new MessageReader(body);
        var message = new RequestOkMessage(MessageParameters.Read(ref reader, draft, scope));
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer, MoqtDraft draft, ParameterScope scope)
    {
        writer.Begin(Type);
        Parameters.Write(writer, draft, scope);
        writer.End();
    }
}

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

/// <summary>Section "GOAWAY": asks the other side to move the session, or a single request, to a new one.</summary>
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
        if (uri.Length > (isServer ? 0 : MaxUriLength))
        {
            throw new MoqtException(SessionError.ProtocolViolation, "A GOAWAY has a URI that is too long, or that only a client can get.");
        }

        var message = new GoawayMessage(Encoding.UTF8.GetString(uri), reader.ReadNumber());
        if (hasRequestId && reader.ReadNumber() % 2 != (isServer ? 1ul : 0))
        {
            throw new MoqtException(SessionError.InvalidRequestId, "A GOAWAY has a request ID of the side that sent it.");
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

/// <summary>Section "Redirect Structure": where to ask instead. An empty URI means the same session.</summary>
internal sealed record Redirect(string Uri, TrackName Track);

/// <summary>Section "REQUEST_ERROR": the answer to any request that failed.</summary>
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

/// <summary>Section "Request Error Codes": the ones that this library uses.</summary>
internal enum RequestError : ulong
{
    InternalError = 0x0,
    NotSupported = 0x3,
    GoingAway = 0x6,
    DoesNotExist = 0x10,
    Uninterested = 0x20,
    UnsupportedExtension = 0x33,
    Redirect = 0x34,
    InvalidFilter = 0x36,
}

/// <summary>A request failed, and the session goes on.</summary>
internal sealed class RequestException(RequestErrorMessage error)
    : Exception($"The request failed with the error 0x{(ulong)error.ErrorCode:x}: {error.Reason}")
{
    public RequestErrorMessage Error { get; } = error;
}

/// <summary>Section "PUBLISH_DONE": the publisher won't open any more streams for a subscription.</summary>
internal sealed record PublishDoneMessage(ulong StatusCode, ulong StreamCount, string Reason)
{
    public const ulong Type = 0xB;

    public static PublishDoneMessage Read(ReadOnlySpan<byte> body)
    {
        var reader = new MessageReader(body);
        var message = new PublishDoneMessage(reader.ReadNumber(), reader.ReadNumber(), reader.ReadReason());
        reader.End();
        return message;
    }

    public void Write(MessageWriter writer)
    {
        writer.Begin(Type);
        writer.WriteNumber(StatusCode);
        writer.WriteNumber(StreamCount);
        writer.WriteReason(Reason);
        writer.End();
    }
}
