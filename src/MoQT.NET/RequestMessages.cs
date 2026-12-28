using System.Text;

namespace MoQT.NET;

/// <summary>Drafts 18 and 22, section "SUBSCRIBE": asks for a track.</summary>
internal sealed record SubscribeMessage(ulong RequestId, TrackName Track, MessageParameters Parameters)
{
    public const ulong Type = 0x3;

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
    public const ulong Type = 0x1D;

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

    public static RequestErrorMessage Read(ReadOnlySpan<byte> body)
    {
        var reader = new MessageReader(body);
        var message = new RequestErrorMessage((RequestError)reader.ReadNumber(), reader.ReadNumber(), reader.ReadReason());
        if (message.ErrorCode == RequestError.Redirect)
        {
            message = message with { Redirect = new(Encoding.UTF8.GetString(reader.ReadBytes()), TrackName.Read(ref reader)) };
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
    DoesNotExist = 0x10,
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
