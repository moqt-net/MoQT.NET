using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

/// <param name="reader">What the other side writes.</param>
/// <param name="writer">What the other side reads.</param>
/// <param name="readingEnded">The other side's <paramref name="writingEnded"/>.</param>
/// <param name="writingEnded">Completes when nothing more can be written, with the reason if it's a reset.</param>
/// <param name="unreadHere">How many bytes this side hasn't read yet.</param>
/// <param name="unreadThere">How many bytes the other side hasn't read yet.</param>
/// <param name="ended">Cancelled when the connection ends.</param>
internal sealed class InMemoryStream(
    PipeReader? reader,
    PipeWriter? writer,
    TaskCompletionSource<QuicException?> readingEnded,
    TaskCompletionSource<QuicException?> writingEnded,
    StrongBox<long> unreadHere,
    StrongBox<long> unreadThere,
    CancellationToken ended) : ITransportStream
{
    private volatile bool _hasStopped;
    private bool _hasReadAll;

    /// <summary>What was written last, which the other side can't read after a reset.</summary>
    public byte[] LastWrite { get; private set; } = [];

    /// <summary>How many times something was written here.</summary>
    public int Writes { get; private set; }

    /// <summary>How many bytes were written here.</summary>
    public long Written { get; private set; }

    /// <summary>How many of the bytes that were written here the other side hasn't read yet.</summary>
    public long Unread => Interlocked.Read(ref unreadThere.Value);

    public bool IsBidirectional => reader is not null && writer is not null;

    public Task WritingEnded => Task.WhenAny(writingEnded.Task, Task.Delay(Timeout.Infinite, ended));

    public Task ReadingEnded => Task.WhenAny(readingEnded.Task, Task.Delay(Timeout.Infinite, ended));

    public async ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        if (_hasReadAll)
        {
            return 0; // Even if the connection has ended since, as on a real stream.
        }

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
            bool isLast = result.IsCompleted && count == result.Buffer.Length;
            Interlocked.Add(ref unreadHere.Value, -count);
            reader.AdvanceTo(bytes.End); // From here on, the pipe can use them again.
            if (isLast)
            {
                _hasReadAll = true;
                readingEnded.TrySetResult(null);
            }

            return count;
        }
        catch (OperationCanceledException)
        {
            throw Lost;
        }
    }

    /// <summary>If the stream has ended, this fails at once and not in its task, as on a real stream.</summary>
    public ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, bool endStream, ReadOnlyMemory<byte> more = default) =>
        writingEnded.Task.IsCompleted || ended.IsCancellationRequested ? throw new QuicException("The stream has ended.") : SendAsync(more.IsEmpty ? bytes : (byte[])[.. bytes.Span, .. more.Span], endStream);

    private async ValueTask SendAsync(ReadOnlyMemory<byte> bytes, bool endStream)
    {
        LastWrite = bytes.ToArray();
        Writes++;
        Written += bytes.Length;
        Interlocked.Add(ref unreadThere.Value, bytes.Length);
        try
        {
            if (endStream && !writingEnded.Task.IsCompleted)
            {
                writer!.Write(bytes.Span);
                writer!.Complete(); // At once, so that whoever reads the last bytes sees that they are.
                return;
            }

            FlushResult result = await writer!.WriteAsync(bytes, ended);
            if (result.IsCompleted || result.IsCanceled)
            {
                throw new QuicException("The other side stopped reading, or this side reset the stream.");
            }
        }
        catch (Exception e) when (e is OperationCanceledException or InvalidOperationException)
        {
            throw new QuicException("The connection ended, or this side reset the stream.");
        }
    }

    private static QuicException Stopped => new("This side stopped reading.");

    private static QuicException Lost => new("The connection ended.") { IsConnectionLost = true };

    public void Reset(ulong errorCode)
    {
        QuicException reset = ended.IsCancellationRequested ? Lost : new("Reset there.", errorCode); // Nothing gets there after the end of the connection.
        writingEnded.TrySetResult(reset); // Before a write that waits can go on, so that the other side can't read any more by then.
        writer!.CancelPendingFlush();
        writer.Complete(reset);
    }

    public void StopReading(ulong errorCode)
    {
        _hasStopped = true;
        reader!.CancelPendingRead();
        reader.Complete(); // The other side can't write any more.
        readingEnded.TrySetResult(null);
    }
}
