using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

/// <summary>One side of a connection that only lives in memory.</summary>
internal sealed class InMemoryConnection : ITransportConnection
{
    private readonly Channel<ITransportStream> _accepted = Channel.CreateUnbounded<ITransportStream>();
    private readonly Channel<ReadOnlyMemory<byte>> _datagrams = Channel.CreateUnbounded<ReadOnlyMemory<byte>>();
    private readonly TaskCompletionSource<QuicException> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _ended;
    private InMemoryConnection _peer = null!;

    private InMemoryConnection(CancellationTokenSource ended, MoqtDraft draft) => (_ended, Draft) = (ended, draft);

    public MoqtDraft Draft { get; }

    public int MaxDatagramSize => 1200;

    public ChannelReader<ReadOnlyMemory<byte>> Datagrams => _datagrams.Reader;

    public DatagramPool Pool { get; } = new(256);

    public Task<QuicException> Closed => _closed.Task;

    public InMemoryStream? LastOpened { get; private set; }

    public ushort LastPriority { get; private set; }

    /// <summary>Completes when the other side allows more streams.</summary>
    public Task Room { get; set; } = Task.CompletedTask;

    /// <summary>How many bytes the stream before each one had by the time that this one opened.</summary>
    public ConcurrentQueue<long> WrittenBefore { get; } = [];

    public static (InMemoryConnection Client, InMemoryConnection Server) CreatePair(int draft = 22)
    {
        var ended = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken); // If the test takes too long, nothing waits any more.
        var client = new InMemoryConnection(ended, Drafts.Get(draft));
        var server = new InMemoryConnection(ended, Drafts.Get(draft)) { _peer = client };
        client._peer = server;
        return (client, server);
    }

    public async Task<ITransportStream> OpenStreamAsync(bool bidirectional, ushort priority, CancellationToken cancellationToken)
    {
        await Room.WaitAsync(cancellationToken);
        var there = new Pipe();
        Pipe? back = bidirectional ? new Pipe() : null;
        TaskCompletionSource<QuicException?> thereEnded = new(TaskCreationOptions.RunContinuationsAsynchronously), backEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
        StrongBox<long> thereUnread = new(), backUnread = new();
        var stream = new InMemoryStream(back?.Reader, there.Writer, backEnded, thereEnded, backUnread, thereUnread, _ended.Token);
        WrittenBefore.Enqueue(LastOpened?.Written ?? 0);
        (LastOpened, LastPriority) = (stream, priority);
        return _peer._accepted.Writer.TryWrite(new InMemoryStream(there.Reader, back?.Writer, thereEnded, backEnded, thereUnread, backUnread, _ended.Token))
            ? stream
            : throw await Closed;
    }

    public MoqtStatistics GetStatistics() => new(TimeSpan.Zero, BytesSent: 0, BytesReceived: 0, PacketsSent: 0, PacketsLost: 0);

    public async Task<ITransportStream> AcceptStreamAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await _accepted.Reader.ReadAsync(cancellationToken);
        }
        catch (ChannelClosedException)
        {
            throw await Closed;
        }
    }

    public bool TrySendDatagram(ReadOnlySpan<byte> bytes, TimeSpan maxWait) =>
        bytes.Length <= MaxDatagramSize && _peer._datagrams.Writer.TryWrite(_peer.Pool.Copy(bytes));

    public Task<QuicException> CloseAsync(ulong errorCode) => EndAsync(new("Closed here.") { IsLocal = true }, new("Closed there.", errorCode));

    /// <summary>Ends it without a word to either side.</summary>
    public Task LoseAsync() => EndAsync(new("Lost."), new("Lost."));

    private Task<QuicException> EndAsync(QuicException here, QuicException there)
    {
        lock (_ended)
        {
            if (_closed.TrySetResult(here))
            {
                _peer._closed.TrySetResult(there);
                _ended.Cancel(); // First, so that nobody can react to the rest before it.
                _accepted.Writer.TryComplete();
                _peer._accepted.Writer.TryComplete();
                _datagrams.Writer.TryComplete();
                _peer._datagrams.Writer.TryComplete();
            }
        }

        return Closed;
    }
}
