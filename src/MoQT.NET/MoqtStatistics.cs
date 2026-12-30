namespace MoQT.NET;

/// <summary>What the connection of a session has done so far.</summary>
/// <param name="RoundTripTime">How long it takes until an answer comes back, as a moving average.</param>
/// <param name="BytesSent">What went over the network, with everything that QUIC adds, and with what was sent again.</param>
/// <param name="BytesReceived">What came over the network, counted in the same way.</param>
/// <param name="PacketsSent">How many packets that were.</param>
/// <param name="PacketsLost">
/// How many of those are taken for lost, because nothing has confirmed them in time. If that comes late after all, the packet no longer counts. So this can go down.
/// </param>
public sealed record MoqtStatistics(TimeSpan RoundTripTime, long BytesSent, long BytesReceived, long PacketsSent, long PacketsLost);
