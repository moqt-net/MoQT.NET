using System.Text;
using MoQT.NET.Quic;

namespace MoQT.NET.Tests;

// Drafts 18, 22 and 23, sections "Subscribing to Namespaces" and "SUBSCRIBE_NAMESPACE", unless a test names another one.
public class PublishedNamespacesTests
{
    private readonly PublishedNamespaces _namespaces = new();
    private InMemoryConnection _subscriber = null!;
    private MoqtSession _session = null!;
    private MoqtDraft _draft = null!;
    private ulong _nextId;

    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    // "On success, the publisher MUST send a NAMESPACE message for each namespace it knows that matches the Track Namespace Prefix,
    // and further NAMESPACE or NAMESPACE_DONE messages as that set changes."
    [Theory]
    [InlineData(18)]
    [InlineData(22)]
    [InlineData(23)]
    public async Task A_subscriber_learns_which_namespaces_there_are(int draft)
    {
        Assert.True(_namespaces.Add("cameras", "garden"));
        Assert.True(_namespaces.Add("chat"));
        await ConnectAsync(draft, _namespaces);
        TransportReader answers = await AskAsync("cameras");
        Assert.Equal("ok", await ReadAsync(answers));
        Assert.Equal("+garden", await ReadAsync(answers));

        Assert.False(_namespaces.Add("cameras", "garden"));
        Assert.False(_namespaces.Remove("cameras", "door"));
        Assert.True(_namespaces.Remove("chat"));
        Assert.True(_namespaces.Add("cameras", "door", "left"));
        Assert.Equal("+door/left", await ReadAsync(answers));
        Assert.True(_namespaces.Remove("cameras", "garden"));
        Assert.Equal("-garden", await ReadAsync(answers));
    }

    // Section "Namespace Prefix Matching": "requiring an exact match for each field".
    [Theory]
    [InlineData("", "a", "a")]
    [InlineData("a", "a", "")]
    [InlineData("a", "a/b/c", "b/c")]
    [InlineData("a/b", "a/b/c", "c")]
    [InlineData("a", "ab", null)]
    [InlineData("a/b", "a", null)]
    [InlineData("b", "a/b", null)]
    [InlineData("a-b", "a/b", null)]
    public async Task Only_whole_fields_match(string prefix, string name, string? suffix)
    {
        await ConnectAsync(22, _namespaces);
        TransportReader answers = await AskAsync(Split(prefix));
        Assert.Equal("ok", await ReadAsync(answers));

        _namespaces.Add(Split(name));
        _namespaces.Add([.. Split(prefix), "last"]);

        string first = await ReadAsync(answers);
        Assert.Equal(suffix is null ? "+last" : $"+{suffix}", first);
    }

    // "Limited endpoints SHOULD respond to any unsupported messages with the appropriate NOT_SUPPORTED error code", section "Modularity".
    [Fact]
    public async Task Without_a_list_the_question_isnt_supported()
    {
        await ConnectAsync(22, namespaces: null);

        TransportReader answers = await AskAsync("a");

        Assert.Equal("error 0x3", await ReadAsync(answers));
        Assert.Equal("end", await ReadAsync(answers));
    }

    // Drafts 18 and 22: a prefix that "shares a common prefix with an established SUBSCRIBE_NAMESPACE" gets PREFIX_OVERLAP. Draft 23 has no such rule.
    // Any two prefixes share the empty one, so this is read as one of them being a prefix of the other.
    [Theory]
    [InlineData(18, "a", "error 0x30")]
    [InlineData(22, "a/b", "error 0x30")]
    [InlineData(22, "a/b/c", "error 0x30")]
    [InlineData(22, "", "error 0x30")]
    [InlineData(22, "a/c", "ok")]
    [InlineData(23, "a/b", "ok")]
    public async Task Requests_that_overlap_are_refused_until_the_first_is_cancelled(int draft, string prefix, string answer)
    {
        await ConnectAsync(draft, _namespaces);
        ITransportStream first = await OpenAsync("a", "b");
        Assert.Equal("ok", await ReadAsync(new(first, _draft)));

        Assert.Equal(answer, await ReadAsync(await AskAsync(Split(prefix))));

        first.Reset(1);
        first.StopReading(1);
        while (await ReadAsync(await AskAsync("a", "b")) != "ok")
        {
            await Task.Delay(1, Cancel); // The cancellation is still on its way.
        }
    }

    // Draft 18: it "can be cancelled by closing the stream with either a FIN or RESET_STREAM". The later drafts only name a reset and STOP_SENDING.
    [Theory]
    [InlineData(18, false)]
    [InlineData(22, true)]
    [InlineData(23, true)]
    public async Task Ending_the_request_only_cancels_it_on_draft_18(int draft, bool goesOn)
    {
        await ConnectAsync(draft, _namespaces);
        ITransportStream request = await OpenAsync("a");
        var answers = new TransportReader(request, _draft);
        Assert.Equal("ok", await ReadAsync(answers));

        await request.WriteAsync(default, endStream: true);
        if (goesOn)
        {
            _namespaces.Add("a", "b");
            Assert.Equal("+b", await ReadAsync(answers));
        }
        else
        {
            await Assert.ThrowsAsync<QuicException>(() => ReadAsync(answers));
        }
    }

    // Section "Updating Subscriptions": if an update "fails for a SUBSCRIBE_NAMESPACE [...], the responder MUST close the bidi stream".
    [Fact]
    public async Task An_update_is_refused_and_ends_the_request()
    {
        await ConnectAsync(22, _namespaces);
        ITransportStream request = await OpenAsync("a");
        var answers = new TransportReader(request, _draft);
        Assert.Equal("ok", await ReadAsync(answers));

        await SendAsync(request, RequestUpdateMessage.Type, writer => writer.WriteNumber(0));

        Assert.Equal("error 0x3", await ReadAsync(answers));
        Assert.Equal("end", await ReadAsync(answers));
        Assert.False(_session.Closed.IsCompleted);
    }

    // "The publisher MUST NOT send NAMESPACE_DONE for a namespace suffix before the corresponding NAMESPACE."
    [Fact]
    public async Task A_slow_subscriber_ends_up_with_the_right_namespaces()
    {
        await ConnectAsync(23, _namespaces);
        TransportReader answers = await AskAsync();
        Assert.Equal("ok", await ReadAsync(answers));
        string filler = new('x', 1000); // So that the stream is full long before the end.
        for (int i = 0; i < 1000; i++)
        {
            _namespaces.Add($"{i}{filler}");
            _namespaces.Remove($"{i - 2}{filler}");
        }

        _namespaces.Add("last");
        var known = new HashSet<string>();
        while (!known.SetEquals([$"998{filler}", $"999{filler}", "last"]))
        {
            string change = await ReadAsync(answers);
            Assert.True(change[0] == '+' ? known.Add(change[1..]) : change[0] == '-' && known.Remove(change[1..]), change[..5]);
        }
    }

    [Theory]
    [InlineData(0x50, "0101610000", 0x300)] // Longer than its fields.
    [InlineData(0x50, "010161011001", 0x305)] // Section "SUBSCRIBE_NAMESPACE": "The only parameter that can appear [...] is AUTHORIZATION_TOKEN."
    [InlineData(0x50, "010000", 0x302)] // Section "Track Naming": an empty field.
    [InlineData(0x7, "00", 0x303)] // Follows a request, though only the publisher answers.
    public async Task Breaking_a_rule_closes_the_session(ulong type, string body, ulong code)
    {
        await ConnectAsync(22, _namespaces);
        ITransportStream stream = type == 0x50 ? await _subscriber.OpenStreamAsync(bidirectional: true, priority: 0, Cancel) : await OpenAsync("a");

        await SendAsync(stream, type, writer => writer.WriteRaw(Convert.FromHexString(body)));

        Assert.Equal(code, (await _session.Closed.WaitAsync(Cancel)).ErrorCode);
    }

    // Section "Session-Level Tracks and Namespaces"
    [Fact]
    public async Task Session_level_namespaces_cant_be_published_or_found()
    {
        Assert.Throws<ArgumentException>(() => _namespaces.Add(".session", "a"));
        await ConnectAsync(22, _namespaces);

        Assert.Equal("error 0x10", await ReadAsync(await AskAsync(".session")));
    }

    private static string[] Split(string name) => name.Split('/', StringSplitOptions.RemoveEmptyEntries);

    private async Task ConnectAsync(int draft, PublishedNamespaces? namespaces)
    {
        (_subscriber, InMemoryConnection publisher) = InMemoryConnection.CreatePair(draft);
        _draft = Drafts.Get(draft);
        Task<MoqtSession> connecting = MoqtSession.StartAsync(_subscriber, isServer: false, new(), Cancel);
        _session = await MoqtSession.StartAsync(publisher, isServer: true, new(), Cancel, new() { Namespaces = namespaces });
        await connecting;
    }

    private async Task<TransportReader> AskAsync(params string[] prefix) => new(await OpenAsync(prefix), _draft);

    private async Task<ITransportStream> OpenAsync(params string[] prefix)
    {
        ITransportStream stream = await _subscriber.OpenStreamAsync(bidirectional: true, priority: 0, Cancel);
        await SendAsync(stream, 0x50, writer =>
        {
            writer.WriteNumber((ulong)prefix.Length);
            foreach (string field in prefix)
            {
                writer.WriteBytes(Encoding.UTF8.GetBytes(field));
            }

            writer.WriteNumber(0); // Parameters.
        });
        return stream;
    }

    private async Task SendAsync(ITransportStream stream, ulong type, Action<MessageWriter> writeBody)
    {
        var message = new MessageWriter(_draft);
        message.Begin(type);
        if (type != 0x7)
        {
            message.WriteNumber(_nextId);
            _nextId += 2;
        }

        writeBody(message);
        message.End();
        await message.SendAsync(stream);
    }

    /// <summary>Returns "ok", an error with its code, "end", or a namespace that came (+) or went (-).</summary>
    private async Task<string> ReadAsync(TransportReader answers)
    {
        ulong? type = await answers.ReadNumberAsync().AsTask().WaitAsync(Cancel);
        return type is null ? "end" : Describe((await answers.ReadBodyAsync()).Span);

        string Describe(ReadOnlySpan<byte> body)
        {
            var reader = new MessageReader(body);
            if (type is RequestErrorMessage.Type or RequestOkMessage.Type)
            {
                ulong first = reader.ReadNumber();
                return type == RequestOkMessage.Type ? "ok" : $"error 0x{first:x}";
            }

            Assert.True(type is 0x8 or 0xE, $"0x{type:x}");
            string[] fields = new string[reader.ReadNumber()];
            for (int i = 0; i < fields.Length; i++)
            {
                fields[i] = Encoding.UTF8.GetString(reader.ReadBytes());
            }

            if (type == 0x8 && _draft.Number == 23)
            {
                Assert.Equal(0ul, reader.ReadNumber()); // Section "NAMESPACE": only draft 23 has parameters here.
            }

            reader.End();
            return (type == 0x8 ? "+" : "-") + string.Join('/', fields);
        }
    }
}
