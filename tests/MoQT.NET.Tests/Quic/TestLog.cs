using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace MoQT.NET.Tests.Quic;

/// <summary>Hands out the level of each line that names the website of a <see cref="TestPage"/>.</summary>
internal sealed class TestLog : ILoggerProvider, ILogger
{
    private readonly Channel<LogLevel> _levels = Channel.CreateUnbounded<LogLevel>();

    public ChannelReader<LogLevel> Levels => _levels.Reader;

    public ILogger CreateLogger(string categoryName) => this;

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if ($"{formatter(state, exception)} {exception?.Message}".Contains(TestPage.Origin, StringComparison.Ordinal))
        {
            _levels.Writer.TryWrite(logLevel);
        }
    }

    public void Dispose()
    {
    }
}
