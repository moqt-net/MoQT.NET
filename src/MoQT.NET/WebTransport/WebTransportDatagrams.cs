using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;

namespace MoQT.NET.WebTransport;

/// <summary>The datagrams of a session, without the ID in front that says which one they belong to.</summary>
/// <param name="datagrams">Those of the connection.</param>
/// <param name="pool">Where their memory comes from.</param>
/// <param name="sessionId">The session's ID. RFC 9297, section 2.1: it's sent as a quarter, because it can only be a multiple of 4.</param>
internal sealed class WebTransportDatagrams(ChannelReader<ReadOnlyMemory<byte>> datagrams, DatagramPool pool, ulong sessionId) : ChannelReader<ReadOnlyMemory<byte>>
{
    public override Task Completion => datagrams.Completion;

    public override ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken = default) => datagrams.WaitToReadAsync(cancellationToken);

    /// <summary>Any that belong to another session, or to none, are dropped.</summary>
    public override bool TryRead([MaybeNullWhen(false)] out ReadOnlyMemory<byte> item)
    {
        while (datagrams.TryRead(out item))
        {
            int length = item.IsEmpty ? int.MaxValue : HttpNumber.GetLength(item.Span[0]);
            if (length <= item.Length && HttpNumber.Read(item.Span[..length]) == sessionId / 4)
            {
                item = item[length..];
                return true;
            }

            pool.Return(item);
        }

        return false;
    }
}
