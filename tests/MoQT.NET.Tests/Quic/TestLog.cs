using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace MoQT.NET.Tests.Quic;

/// <summary>Hands out each line that has a text in it.</summary>
internal sealed class TestLog(string wanted) : ILoggerProvider, ILogger
{
    private readonly Channel<(LogLevel Level, string Text)> _lines = Channel.CreateUnbounded<(LogLevel, string)>();

    public ChannelReader<(LogLevel Level, string Text)> Lines => _lines.Reader;

    public ILogger CreateLogger(string categoryName) => this;

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        string text = $"{formatter(state, exception)} {exception?.Message}";
        if (text.Contains(wanted, StringComparison.Ordinal))
        {
            _lines.Writer.TryWrite((logLevel, text));
        }
    }

    public void Dispose()
    {
    }
}
