namespace MoQT.NET.Tests;

// Drafts 18, 22 and 23, section "Subscribing to Namespaces", from the side that asks.
public class FindNamespacesTests
{
    private readonly PublishedNamespaces _namespaces = new();
    private InMemoryConnection _server = null!;
    private MoqtSession _session = null!;
    private MoqtDraft _draft = null!;

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    [InlineData(23)]
    public async Task Changes_come_after_what_is_there(int draft)
    {
        _namespaces.Add("cameras", "garden");
        _namespaces.Add("chat");
        MoqtSession server = await ConnectAsync(draft, new() { Namespaces = _namespaces });
        await using IAsyncEnumerator<string> cameras = Find("cameras");

        Assert.Equal("+cameras/garden", await NextAsync(cameras));
        _namespaces.Add("cameras");
        Assert.Equal("+cameras", await NextAsync(cameras));
        _namespaces.Remove("cameras", "garden");
        Assert.Equal("-cameras/garden", await NextAsync(cameras));

        await server.DisposeAsync();
        Assert.Equal("-cameras", await NextAsync(cameras)); // Section "Namespace Subscription State Management".
        Assert.Null(await NextAsync(cameras));
    }

    // Before draft 23, the same prefix can't be asked for twice, so the second search shows that the first one is over.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task It_can_be_stopped_and_started_again(bool byToken)
    {
        _namespaces.Add("a");
        await ConnectAsync(18, new() { Namespaces = _namespaces });
        using var stop = new CancellationTokenSource();
        IAsyncEnumerator<NamespaceChange> first = _session.FindNamespacesAsync([], stop.Token).GetAsyncEnumerator(Cancel);
        Assert.True(await first.MoveNextAsync());
        Assert.Equal(RequestError.PrefixOverlap, (await Assert.ThrowsAsync<RequestException>(() => NextAsync(Find("a")))).Error);

        if (byToken)
        {
            ValueTask<bool> next = first.MoveNextAsync();
            await stop.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await next);
        }

        await first.DisposeAsync();

        string? found = null;
        while (found is null)
        {
            try
            {
                found = await NextAsync(Find("a"));
            }
            catch (RequestException)
            {
                await Task.Delay(1, Cancel); // The cancellation is still on its way.
            }
        }

        Assert.Equal("+a", found);
    }

    [Fact]
    public async Task A_server_can_refuse()
    {
        await ConnectAsync(23, new());

        Assert.Equal(RequestError.NotSupported, (await Assert.ThrowsAsync<RequestException>(() => NextAsync(Find("a")))).Error);
        Assert.Throws<ArgumentException>(() => _session.FindNamespacesAsync([""], Cancel)); // Right away, not only in the loop.
    }

    [Fact]
    public async Task Too_many_namespaces_end_the_search_but_not_the_session()
    {
        await ConnectAsync(23, new() { Namespaces = _namespaces }, new() { MaxFoundNamespaces = 2 });
        await using IAsyncEnumerator<string> all = Find();
        foreach (string name in (string[])["a", "b"])
        {
            _namespaces.Add(name);
            Assert.Equal($"+{name}", await NextAsync(all));
        }

        _namespaces.Remove("a");
        Assert.Equal("-a", await NextAsync(all)); // So there is room again.
        _namespaces.Add("c");
        Assert.Equal("+c", await NextAsync(all));
        _namespaces.Add("d");

        Assert.Contains("MaxFoundNamespaces", (await Assert.ThrowsAsync<MoqtException>(() => NextAsync(all))).Message, StringComparison.Ordinal);
        Assert.False(_session.Closed.IsCompleted);
    }

    // Draft 23, section "NAMESPACE": "When Parameters of a NAMESPACE change, the NAMESPACE message is sent again".
    [Fact]
    public async Task A_namespace_that_comes_twice_is_told_once()
    {
        IAsyncEnumerator<string> all = await AnswerAsync(23, "0804" + "01016200", "0804" + "01016200", "0804" + "01016300");

        Assert.Equal("+a/b", await NextAsync(all));
        Assert.Equal("+a/c", await NextAsync(all));
    }

    [Theory]
    [InlineData(23, 0x303, "0E03" + "010162")] // "If a subscriber receives a NAMESPACE_DONE before the corresponding NAMESPACE, it MUST close the session with UNEXPECTED_MESSAGE."
    [InlineData(23, 0x303, "0701" + "00")] // A second answer.
    [InlineData(23, 0x305, "0806" + "010162" + "010101")] // No parameter says that it can be in a NAMESPACE.
    [InlineData(23, 0x302, "0803" + "0100" + "00")] // Section "Track Naming": an empty field.
    [InlineData(22, 0x300, "080004" + "010162" + "00")] // Only draft 23 has parameters there.
    public async Task Breaking_a_rule_closes_the_session(int draft, ulong code, string message)
    {
        IAsyncEnumerator<string> all = await AnswerAsync(draft, message);

        Assert.Equal(code, (await Assert.ThrowsAnyAsync<MoqtException>(() => NextAsync(all))).ErrorCode);
        Assert.Equal(code, (await _session.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    /// <summary>Returns the next change, like +a/b or -a/b, or null at the end.</summary>
    private static async Task<string?> NextAsync(IAsyncEnumerator<string> changes) =>
        await changes.MoveNextAsync().AsTask().WaitAsync(Cancel) ? changes.Current : null;

    private IAsyncEnumerator<string> Find(params string[] prefix) => _session.FindNamespacesAsync(prefix, Cancel)
        .Select(change => $"{(change.IsPublished ? "+" : "-")}{string.Join('/', change.Namespace)}").GetAsyncEnumerator(Cancel);

    /// <summary>Starts a search for what begins with "a", and has a server accept it and send these bytes.</summary>
    private async Task<IAsyncEnumerator<string>> AnswerAsync(int draft, params string[] messages)
    {
        (InMemoryConnection client, _server) = InMemoryConnection.CreatePair(draft);
        ITransportStream control = await _server.OpenStreamAsync(bidirectional: false, priority: 0, Cancel);
        await control.WriteAsync(Convert.FromHexString(draft == 23 ? "AF0000" : "AF000000"), endStream: false);
        _session = await MoqtSession.StartAsync(client, isServer: false, new(), Cancel);
        await _server.AcceptStreamAsync(Cancel); // Its control stream.
        _ = AnswerRequestAsync();
        return Find("a");

        async Task AnswerRequestAsync()
        {
            ITransportStream request = await _server.AcceptStreamAsync(Cancel);
            await request.WriteAsync(Convert.FromHexString((draft == 23 ? "070100" : "07000100") + string.Concat(messages)), endStream: false);
        }
    }

    private async Task<MoqtSession> ConnectAsync(int draft, MoqtOptions serverOptions, MoqtOptions? options = null)
    {
        (InMemoryConnection client, _server) = InMemoryConnection.CreatePair(draft);
        _draft = Drafts.Get(draft);
        Task<MoqtSession> connecting = MoqtSession.StartAsync(client, isServer: false, new(), Cancel, options);
        MoqtSession server = await MoqtSession.StartAsync(_server, isServer: true, new(), Cancel, serverOptions);
        _session = await connecting;
        return server;
    }
}
