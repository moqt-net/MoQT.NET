using MoQT.NET;
using MoQT.NET.AspNetCore;

namespace Chat;

/// <summary>Lets clients follow the chat.</summary>
internal sealed class ChatHandler(PublishedTrack chat) : MoqtHandler
{
    public override async Task ServeAsync(MoqtSession session, CancellationToken stopping)
    {
        await foreach (SubscribeRequest request in session.ReadRequestsAsync(stopping))
        {
            await (request.Track == chat.Name ? request.AcceptAsync(chat) : request.RejectAsync(RequestError.DoesNotExist));
        }
    }
}
