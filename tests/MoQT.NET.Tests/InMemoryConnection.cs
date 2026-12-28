using System.Buffers;
using System.IO.Pipelines;
using System.Threading.Channels;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

/// <summary>One side of a connection that only lives in memory.</summary>
internal sealed class InMemoryConnection : ITransportConnection
{
    private readonly Channel<ITransportStream> _accepted = Channel.CreateUnbounded<ITransportStream>();
    private readonly TaskCompletionSource<QuicException> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _ended;
    private InMemoryConnection _peer = null!;

    private InMemoryConnection(CancellationTokenSource ended, MoqtDraft draft) => (_ended, Draft) = (ended, draft);

    public MoqtDraft Draft { get; }

    public Task<QuicException> Closed => _closed.Task;

    public InMemoryStream? LastOpened { get; private set; }

    public static (InMemoryConnection Client, InMemoryConnection Server) CreatePair(MoqtDraft? draft = null)
    {
        draft ??= MoqtDraft.Draft22;
        var ended = new CancellationTokenSource();
        var client = new InMemoryConnection(ended, draft);
        var server = new InMemoryConnection(ended, draft) { _peer = client };
        client._peer = server;
        return (client, server);
    }

    public Task<ITransportStream> OpenStreamAsync(bool bidirectional, ushort priority, CancellationToken cancellationToken)
    {
        var there = new Pipe();
        Pipe? back = bidirectional ? new Pipe() : null;
        TaskCompletionSource<QuicException?> thereEnded = new(TaskCreationOptions.RunContinuationsAsynchronously), backEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
        LastOpened = new InMemoryStream(back?.Reader, there.Writer, backEnded, thereEnded, _ended.Token);
        return _peer._accepted.Writer.TryWrite(new InMemoryStream(there.Reader, back?.Writer, thereEnded, backEnded, _ended.Token))
            ? Task.FromResult<ITransportStream>(LastOpened)
            : Task.FromException<ITransportStream>(Closed.Result);
    }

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

    public Task<QuicException> CloseAsync(ulong errorCode)
    {
        lock (_ended)
        {
            if (_closed.TrySetResult(new QuicException("Closed here.") { IsLocal = true }))
            {
                _peer._closed.TrySetResult(new QuicException("Closed there.", errorCode));
                _accepted.Writer.TryComplete();
                _peer._accepted.Writer.TryComplete();
                _ended.Cancel();
            }
        }

        return Closed;
    }
}

/// <param name="reader">What the other side writes.</param>
/// <param name="writer">What the other side reads.</param>
/// <param name="readingEnded">The other side's <paramref name="writingEnded"/>.</param>
/// <param name="writingEnded">Completes when nothing more can be written, with the reason if it's a reset.</param>
/// <param name="ended">Cancelled when the connection ends.</param>
internal sealed class InMemoryStream(
    PipeReader? reader,
    PipeWriter? writer,
    TaskCompletionSource<QuicException?> readingEnded,
    TaskCompletionSource<QuicException?> writingEnded,
    CancellationToken ended) : ITransportStream
{
    private volatile bool _hasStopped;

    /// <summary>What was written last, which the other side can't read after a reset.</summary>
    public byte[] LastWrite { get; private set; } = [];

    public bool IsBidirectional => reader is not null && writer is not null;

    public Task WritingEnded => Task.WhenAny(writingEnded.Task, Task.Delay(Timeout.Infinite, ended));

    public async ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        try
        {
            ReadResult result = _hasStopped ? throw Stopped : await reader!.ReadAsync(ended);
            if (result.IsCanceled)
            {
                throw Stopped;
            }

            if (readingEnded.Task is { IsCompleted: true, Result: { } reset })
            {
                throw reset; // Even if the end was written before.
            }

            int count = (int)Math.Min(result.Buffer.Length, buffer.Length);
            ReadOnlySequence<byte> bytes = result.Buffer.Slice(0, count);
            bytes.CopyTo(buffer.Span);
            reader.AdvanceTo(bytes.End); // From here on, the pipe can use them again.
            if (count == 0)
            {
                readingEnded.TrySetResult(null);
            }

            return count;
        }
        catch (OperationCanceledException)
        {
            throw new QuicException("The connection ended.");
        }
    }

    public async ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream)
    {
        LastWrite = bytes.ToArray();
        try
        {
            FlushResult result = await writer!.WriteAsync(bytes, ended);
            if (result.IsCompleted || result.IsCanceled)
            {
                throw new QuicException("The other side stopped reading, or this side reset the stream.");
            }
        }
        catch (OperationCanceledException)
        {
            throw new QuicException("The connection ended.");
        }

        if (endStream)
        {
            writer.Complete();
        }
    }

    private static QuicException Stopped => new("This side stopped reading.");

    public void Reset(ulong errorCode)
    {
        writer!.CancelPendingFlush();
        var reset = new QuicException("Reset there.", errorCode);
        writer.Complete(reset);
        writingEnded.TrySetResult(reset);
    }

    public void StopReading(ulong errorCode)
    {
        _hasStopped = true;
        reader!.CancelPendingRead();
        reader.Complete(); // The other side can't write any more.
        readingEnded.TrySetResult(null);
    }
}
