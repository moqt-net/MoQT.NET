namespace MoQT.NET.Relay;

/// <summary>Your application's rules for a relay: who gets in, and what they can do there.</summary>
public abstract class RelayRules
{
    /// <summary>Decides about a session, before it can do anything. If this fails, the session is refused.</summary>
    /// <param name="visitor">What is known about the client. All of it is only what the client says, so check its token.</param>
    /// <param name="cancellationToken">The one that <see cref="MoqtRelay.ServeAsync"/> got.</param>
    /// <returns>What the session can do, or null to refuse it.</returns>
    public abstract Task<RelayPass?> AdmitAsync(RelayVisitor visitor, CancellationToken cancellationToken);
}
