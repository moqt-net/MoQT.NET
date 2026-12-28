using System.Buffers;
using System.IO.Pipelines;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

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
            bool isLast = result.IsCompleted && count == result.Buffer.Length;
            reader.AdvanceTo(bytes.End); // From here on, the pipe can use them again.
            if (isLast)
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

    public void Reset(ulong errorCode)
    {
        var reset = new QuicException("Reset there.", errorCode);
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
