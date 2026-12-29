namespace MoQT.NET.AspNetCore;

/// <summary>What an application does with its clients. Each session gets a handler of its own, which can take services in its constructor.</summary>
public abstract class MoqtHandler
{
    /// <summary>Serves a client. When this completes or fails, its session is closed, and the server goes on.</summary>
    /// <param name="session">The client's session.</param>
    /// <param name="stopping">
    /// Cancelled when the application stops. It then waits for this method, up to its shutdown timeout.
    /// To let the client move to another server first, call <see cref="MoqtSession.GoAwayAsync"/> then.
    /// </param>
    public abstract Task ServeAsync(MoqtSession session, CancellationToken stopping);
}
