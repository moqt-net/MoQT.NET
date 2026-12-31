using Bench;
using MoQT.NET;

// Publishes a track or subscribes to it: pub|sub --port 5000 --subs 1 --size 160 --group 50 ... The README has all of them.
var arguments = new Arguments(args);
using var memory = new SharedMemory(arguments["shm"]);

// What isn't given stays at the library's default. The others only have one window for a stream, and this library has two parts of it.
var usual = new MoqtOptions();
var options = new MoqtOptions
{
    Drafts = usual.Drafts.Where(draft => draft.Number == arguments.Number("draft")).ToList(),
    TrustedCertificateFile = arguments.IsPublisher ? null : arguments["cert"],
    CongestionControl = arguments.Congestion(usual.CongestionControl),
    StreamWindow = arguments.Number("stream-window", usual.StreamWindow),
    MaxUnreadBytes = arguments.Number("connection-window", usual.MaxUnreadBytes),
    MaxUnreadBytesPerStream = arguments.Number("stream-window", usual.MaxUnreadBytesPerStream),
    MaxInboundUnidirectionalStreams = arguments.Number("streams", usual.MaxInboundUnidirectionalStreams),
};
if (arguments.IsPublisher)
{
    await using var track = new PublishedTrack(Subscriber.TrackName);
    await new Publisher(arguments, memory, options, track).RunAsync();
}
else
{
    await Task.WhenAll(Enumerable.Range(0, arguments.Number("subs")).Select(index => Task.Run(new Subscriber(arguments, memory, options, index).RunAsync)));
}
