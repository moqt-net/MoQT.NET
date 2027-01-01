using System.Security.Cryptography;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

/// <summary>What a session relies on. Every transport has to pass these, so tests in memory say something about the others.</summary>
public abstract class TransportTests
{
    private protected ITransportConnection Client { get; set; } = null!;

    private protected ITransportConnection Server { get; set; } = null!;

    protected static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // Drafts 18 and 22, section "Session initialization": control and object streams are one-way, requests two-way.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Bytes_reach_the_other_side_and_then_the_end(bool bidirectional)
    {
        ITransportStream sender = await Client.OpenStreamAsync(bidirectional, priority: 1, Cancel);
        await sender.WriteAsync(new byte[] { 1, 2, 3 }, endStream: true);

        ITransportStream receiver = await Server.AcceptStreamAsync(Cancel);

        Assert.Equal(bidirectional, sender.IsBidirectional);
        Assert.Equal(bidirectional, receiver.IsBidirectional);
        byte[] buffer = new byte[2];
        Assert.Equal(2, await receiver.ReadAsync(buffer));
        Assert.Equal([1, 2], buffer);
        Assert.Equal(1, await receiver.ReadAsync(buffer));
        Assert.Equal(3, buffer[0]);
        Assert.Equal(0, await receiver.ReadAsync(buffer));
        Assert.Equal(0, await receiver.ReadAsync(buffer));
    }

    [Fact]
    public async Task A_write_can_have_two_parts()
    {
        byte[] sent = RandomNumberGenerator.GetBytes(100_002);
        ITransportStream sender = await Client.OpenStreamAsync(bidirectional: false, priority: 1, Cancel);
        Task writing = WriteAsync();
        ITransportStream receiver = await Server.AcceptStreamAsync(Cancel);

        byte[] received = new byte[sent.Length + 1]; // One more, to see the end.
        int count, length = 0;
        while ((count = await receiver.ReadAsync(received.AsMemory(length))) > 0)
        {
            length += count;
        }

        await writing;
        Assert.Equal(sent, received[..length]);

        async Task WriteAsync()
        {
            await sender.WriteAsync(sent.AsMemory(..10), endStream: false, more: sent.AsMemory(10..50_000));
            await sender.WriteAsync(sent.AsMemory(50_000..50_001), endStream: false); // The part of the last write isn't sent again.
            await sender.WriteAsync(sent.AsMemory(50_001..50_002), endStream: true, more: sent.AsMemory(50_002..));
        }
    }

    // Section "Delivery Timeouts and Data Reliability": the end of a stream counts once all of it has arrived, and not when it's written.
    [Fact]
    public async Task A_stream_is_over_when_all_of_it_has_arrived()
    {
        ITransportStream sender = await Client.OpenStreamAsync(bidirectional: false, priority: 1, Cancel);
        Task writing = sender.WriteAsync(new byte[1_000_000], endStream: true).AsTask();
        ITransportStream receiver = await Server.AcceptStreamAsync(Cancel);
        Assert.InRange(await receiver.ReadAsync(new byte[100_000]), 1, 100_000);
        Assert.False(sender.WritingEnded.IsCompleted);

        while (await receiver.ReadAsync(new byte[100_000]) > 0)
        {
            // Which makes room for the rest.
        }

        await sender.WritingEnded.WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        await writing;
    }

    [Fact]
    public async Task Both_sides_can_send_on_a_two_way_stream()
    {
        ITransportStream client = await Client.OpenStreamAsync(bidirectional: true, priority: 1, Cancel);
        await client.WriteAsync(new byte[] { 1 }, endStream: false);
        ITransportStream server = await Server.AcceptStreamAsync(Cancel);
        await server.WriteAsync(new byte[] { 2 }, endStream: false);

        byte[] buffer = new byte[1];
        Assert.Equal(1, await client.ReadAsync(buffer));
        Assert.Equal(2, buffer[0]);
    }

    // Section "Request Cancellation and Rejection": both directions of a request's stream can be ended at once.
    [Fact]
    public async Task Cancelling_a_stream_stops_both_sides_and_not_the_connection()
    {
        ITransportStream client = await Client.OpenStreamAsync(bidirectional: true, priority: 1, Cancel);
        await client.WriteAsync(new byte[] { 1 }, endStream: false);
        ITransportStream server = await Server.AcceptStreamAsync(Cancel);
        Assert.Equal(1, await server.ReadAsync(new byte[2]));
        Task<int> clientReading = client.ReadAsync(new byte[1]).AsTask();
        Task<int> serverReading = server.ReadAsync(new byte[1]).AsTask();

        client.Reset(5);
        client.StopReading(5);

        await Assert.ThrowsAsync<QuicException>(() => clientReading.WaitAsync(Cancel));
        Assert.Equal(5ul, (await Assert.ThrowsAsync<QuicException>(() => serverReading.WaitAsync(Cancel))).ErrorCode);
        await Assert.ThrowsAsync<QuicException>(() => WriteForeverAsync(server).WaitAsync(Cancel));
        Assert.Equal(Client.Draft, Server.Draft);
        await Client.OpenStreamAsync(bidirectional: true, priority: 1, Cancel);
    }

    // Section "Delivery Timeouts and Data Reliability": a stream that takes too long is reset, whatever it's waiting for.
    [Fact]
    public async Task Resetting_a_stream_ends_a_write_that_waits()
    {
        ITransportStream sender = await Client.OpenStreamAsync(bidirectional: false, priority: 1, Cancel);
        Task writing = WriteTwiceAsync();
        await (await Server.AcceptStreamAsync(Cancel)).ReadAsync(new byte[1]);
        Assert.False(writing.IsCompleted); // There isn't enough room, because nobody reads the rest.

        sender.Reset(0x2);

        await Assert.ThrowsAsync<QuicException>(() => writing.WaitAsync(TimeSpan.FromSeconds(5), Cancel));

        async Task WriteTwiceAsync()
        {
            await sender.WriteAsync(new byte[10_000_000], endStream: false); // MsQuic can copy all of it at once, but then no more.
            await sender.WriteAsync(new byte[10_000_000], endStream: false);
        }
    }

    // Section "Request Cancellation and Rejection": a side that has ended its half can still cancel, by no longer reading.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_side_that_only_waits_hears_that_nobody_reads(bool isConnectionOpen)
    {
        ITransportStream client = await Client.OpenStreamAsync(bidirectional: true, priority: 1, Cancel);
        await client.WriteAsync(new byte[] { 1 }, endStream: true);
        ITransportStream server = await Server.AcceptStreamAsync(Cancel);
        Assert.Equal(1, await server.ReadAsync(new byte[2]));
        Assert.Equal(0, await server.ReadAsync(new byte[2]));
        await server.WriteAsync(new byte[] { 2 }, endStream: false);
        Assert.False(server.WritingEnded.IsCompleted);

        if (isConnectionOpen)
        {
            client.StopReading(5);
        }
        else
        {
            await Client.CloseAsync(0);
        }

        await server.WritingEnded.WaitAsync(Cancel);
        await Assert.ThrowsAsync<QuicException>(async () => await server.WriteAsync(new byte[] { 2 }, endStream: false));
    }

    [Fact]
    public async Task Closing_ends_everything_and_tells_each_side_who_did_it()
    {
        ITransportStream stream = await Client.OpenStreamAsync(bidirectional: true, priority: 1, Cancel);
        Task<int> reading = stream.ReadAsync(new byte[1]).AsTask();
        Task writing = WriteForeverAsync(stream);
        Task<ITransportStream> accepting = Client.AcceptStreamAsync(Cancel);

        QuicException local = await Client.CloseAsync(3);

        Assert.True(local.IsLocal);
        await Assert.ThrowsAsync<QuicException>(() => reading);
        await Assert.ThrowsAsync<QuicException>(() => writing.WaitAsync(Cancel));
        Assert.Same(local, await Assert.ThrowsAsync<QuicException>(() => accepting));
        QuicException remote = await Assert.ThrowsAsync<QuicException>(async () =>
        {
            while (true)
            {
                await Server.AcceptStreamAsync(Cancel);
            }
        });
        Assert.Equal(3ul, remote.ErrorCode);
        Assert.False(remote.IsLocal);
        Assert.Same(remote, await Server.CloseAsync(4));
        await Assert.ThrowsAsync<QuicException>(() => Server.OpenStreamAsync(bidirectional: true, priority: 1, Cancel));
    }

    // Sections "Datagrams" and "Session establishment".
    [Fact]
    public async Task Datagrams_reach_the_other_side_until_the_connection_ends()
    {
        byte[] largest = RandomNumberGenerator.GetBytes(Client.MaxDatagramSize);

        Assert.True(Client.TrySendDatagram(largest, Timeout.InfiniteTimeSpan));
        Assert.True(Server.TrySendDatagram("moqt"u8, Timeout.InfiniteTimeSpan));
        Assert.False(Client.TrySendDatagram(new byte[largest.Length + 1000], Timeout.InfiniteTimeSpan));

        Assert.Equal(largest, await Server.Datagrams.ReadAsync(Cancel));
        Assert.Equal("moqt"u8.ToArray(), await Client.Datagrams.ReadAsync(Cancel));
        await Client.CloseAsync(0);
        Assert.False(Client.TrySendDatagram("moqt"u8, Timeout.InfiniteTimeSpan));
        await Server.Datagrams.Completion.WaitAsync(Cancel);
    }

    [Fact]
    public async Task A_session_starts_and_ends()
    {
        var setup = new SetupMessage(Authority: "a.example", Path: "/live");

        Task<MoqtSession> connecting = MoqtSession.StartAsync(Client, isServer: false, setup, Cancel);
        MoqtSession server = await MoqtSession.StartAsync(Server, isServer: true, new(), Cancel);
        MoqtSession client = await connecting;

        Assert.Equal(setup, server.PeerSetup);
        Assert.Equal(new SetupMessage(), client.PeerSetup);
        Assert.False(client.Closed.IsCompleted);

        await client.CloseAsync();

        Assert.Equal((ulong)SessionError.NoError, Assert.IsType<QuicException>(await server.Closed.WaitAsync(Cancel)).ErrorCode);
        Assert.True(Assert.IsType<QuicException>(await client.Closed.WaitAsync(Cancel)).IsLocal);
    }

    [Fact]
    public async Task A_message_goes_from_a_publisher_to_a_subscriber()
    {
        Task<MoqtSession> connecting = MoqtSession.StartAsync(Client, isServer: false, new(), Cancel);
        MoqtSession server = await MoqtSession.StartAsync(Server, isServer: true, new(), Cancel);
        Task<Subscription> subscribing = (await connecting).RequestTrackAsync(new(["live"], "chat"), new(), Cancel);
        Publication publication = await (await server.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), properties: []);

        SubgroupSender sender = publication.OpenSubgroup(groupId: 0);
        await sender.WriteAsync(0, "hello"u8.ToArray());
        await sender.EndAsync();
        Assert.True(publication.TrySend(new(0, GroupId: 1, ObjectId: 0, Priority: null, "you"u8.ToArray())));
        await publication.EndAsync(PublishDoneStatus.TrackEnded, "");

        ObjectDatagram datagram = await (await subscribing).ReadDatagrams().ReadAllAsync(Cancel).FirstAsync(Cancel);
        Assert.Equal("you"u8.ToArray(), datagram.Payload);
        SubgroupReader reader = Assert.Single(await (await subscribing).ReadSubgroupsAsync(Cancel).ToArrayAsync(Cancel));
        Assert.True(await reader.ReadAsync());
        byte[] payload = new byte[reader.PayloadLength];
        Assert.Equal(5, await reader.ReadPayloadAsync(payload));
        Assert.Equal("hello"u8, payload);
        Assert.False(await reader.ReadAsync());
    }

    // Section "Graceful Request Stream Closure": a subscriber "MAY FIN immediately", and then cancels with STOP_SENDING.
    // Section "Subscription State Management": the publisher then "MUST reset any open streams".
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_subscriber_can_leave_after_its_last_message(bool isConnectionOpen)
    {
        ITransportStream control = await Client.OpenStreamAsync(bidirectional: false, priority: 1, Cancel);
        await control.WriteAsync(Convert.FromHexString("af000000"), endStream: false);
        MoqtSession session = await MoqtSession.StartAsync(Server, isServer: true, new(), Cancel);
        await Client.AcceptStreamAsync(Cancel); // The other control stream.
        ITransportStream request = await Client.OpenStreamAsync(bidirectional: true, priority: 1, Cancel);
        await request.WriteAsync(Convert.FromHexString("030007" + "00" + "010161" + "0162" + "00"), endStream: true);
        Publication publication = await (await session.ReadRequestsAsync(Cancel).FirstAsync(Cancel)).AcceptAsync(new(), properties: []);

        await publication.OpenSubgroup(groupId: 0).WriteAsync(0, new byte[] { 1 });
        ITransportStream objects = await Client.AcceptStreamAsync(Cancel);
        await new TransportReader(objects, MoqtDraft.Draft22).ReadBytesAsync(7); // All of the first object.
        Assert.False(publication.Over.IsCancellationRequested);
        if (isConnectionOpen)
        {
            request.StopReading((ulong)StreamError.Cancelled);
        }
        else
        {
            await Client.CloseAsync(0);
        }

        await Assert.ThrowsAsync<QuicException>(async () => await objects.ReadAsync(new byte[100]));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Task.Delay(TimeSpan.FromSeconds(5), publication.Over));
    }

    private static async Task WriteForeverAsync(ITransportStream stream)
    {
        while (true)
        {
            await stream.WriteAsync(new byte[100_000], endStream: false);
        }
    }
}
