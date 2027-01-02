using System.Text;
using Microsoft.Extensions.Time.Testing;
using MoQT.NET.Relay;

namespace MoQT.NET.Tests.Relay;

// Section "Multiple Publishers": relays "MUST handle Objects for the same Track from multiple publishers". Section "Subgroup Streams": a publisher
// "SHOULD NOT open more than one stream at a time with the same Subgroup Header field values".
public class SubgroupJoinerTests
{
    private static CancellationToken Cancel => TestContext.Current.CancellationToken;

    /// <param name="events">
    /// What the publishers a, b and c do, one after another, and d and e in the next group, as is f, which is the publisher a again: + starts a stream with the subgroup's first
    /// object, ~ starts one in the middle, a number is an object, . ends the stream, ! breaks it off and ? loses its publisher. =2 waits until the subscriber has read two objects,
    /// with "time", half a minute goes by, "drop" drops the publisher b, and "gone" says that no lost one comes back.
    /// </param>
    /// <param name="expected">The streams that a subscriber gets, in the same way.</param>
    /// <param name="maxSilence">How many minutes a publisher can send nothing if another one has a later group.</param>
    [Theory]
    [InlineData("a+ b+ a0 b0 b1 a1 a2 a. b2 b.", "+ 0 1 2 .")]
    [InlineData("a+ a0 a1 a. b+ b0 b1 b.", "+ 0 1 .")] // It comes too late.
    [InlineData("a+ b+ a0 a1 =2 a! b0 b1 b2 b.", "+ 0 1 2 .")] // One carries on where the other breaks off.
    [InlineData("a+ b+ a0 b0 b1 b! =2 a!", "+ 0 1 !")]
    [InlineData("a+ b+ a0 b. a1 a.", "+ 0 1 .")] // An empty stream can only say that the group has ended.
    [InlineData("a+ b~ b. a0 a1 a.", "+ 0 1 .")]
    [InlineData("a+ b~ a0 a1 b1 b2 =3 a2 a. b.", "+ 0 1 2 .")] // Nothing is missing, so it doesn't wait.
    [InlineData("a+ b~ a0 b1 a1 b2 =3 a2 a. b.", "+ 0 1 2 .")]
    [InlineData("a~ b+ b0 a1 b1 a2 b2 a. b.", "+ 0 1 2 .")]
    [InlineData("a+ b~ a0 b3 a2 a3 =3 b5 a5 b. a.", "+ 0 2 3 5 .")] // Only the other one knows that there's a 2, and no 1.
    [InlineData("a+ b~ a0 b3 =1 a! =2 b4 b.", "+ 0 !, ~ 3 4 .")] // Nobody knows now.
    [InlineData("a+ b~ a0 b3 =1 time a1 =2 time =3 b! a!", "+ 0 1 !, ~ 3 !")] // It waits for a minute in all.
    [InlineData("a+ b~ a0 b3 drop a1 a.", "+ 0 1 .")] // What waited doesn't go out then.
    [InlineData("a~ b~ a3 b5 =1 a4 a5 a. b.", "~ 3 4 5 .")] // The one with the earliest object goes first.
    [InlineData("a~ b~ c~ c5 b4 a3 a4 a5 =3 a6 a. b. c.", "~ 3 4 5 6 .")]
    [InlineData("a+ b~ a0 b3 =1 time time =2 b4 a2 a3 a4 a5 b5 a. b.", "+ 0 !, ~ 3 4 5 ., ~ 2 3 4 5 .")] // Nobody knows if there's a 1. An object that is late isn't left out.
    [InlineData("a+ b~ a0 b3 =1 time time =2 a2 =3 b! a3 a.", "+ 0 !, ~ 3 !, ~ 2 3 .")]
    [InlineData("a+ b~ a0 b3 =1 time time =2 b! a2 a3 a.", "+ 0 !, ~ 3 !, ~ 2 3 .")]
    [InlineData("a+ a0 =1 a! b+ c+ b0 b1 c0 c1 c2 b2 b. c.", "+ 0 !, ~ 1 2 .")]
    [InlineData("a+ a0 a. b+ d+ d0 d. c+ c0 c.", "+ 0 ., + 0 ., + 0 .")] // The one that is late doesn't hold up the next group. After that, the first one is forgotten.
    [InlineData("a+ a0 =1 a? b~ b1 b.", "+ 0 1 .")] // It comes back and goes on.
    [InlineData("a+ a0 =1 a? b~ b1 b? =2 c+ c0 c1 c2 c.", "+ 0 1 2 .")]
    [InlineData("a+ a0 =1 a? b~ b2 b.", "+ 0 !, ~ 2 .")] // Nobody knows if there's a 1.
    [InlineData("a+ a0 =1 a? gone", "+ 0 !")]
    [InlineData("a+ b+ a0 a? gone b0 b1 b.", "+ 0 1 .")]
    [InlineData("a+ b~ a0 b3 =1 a? =2 b.", "+ 0 !, ~ 3 .")] // What waited for it doesn't wait any more.
    [InlineData("a+ a0 =1 a? d+ d0 =2 time time d. gone", "+ 0 !, + 0 .")] // It goes on with a later group, so nobody waits for the rest.
    [InlineData("a+ a0 =1 a? d+ d0 =2 time b~ b1 time b2 b. d.", "+ 0 1 2 ., + 0 .")]
    [InlineData("a+ a0 =1 a? d+ d0 =2 d? time time e~ e1 e.", "+ 0 !, + 0 1 .")] // The later one is still open.
    [InlineData("a+ b+ a0 a. =1 b? gone", "+ 0 .")] // It has ended already.
    [InlineData("a+ a0 a. =1 b~ b3 =2 b? gone", "+ 0 ., ~ 3 !")]
    [InlineData("a+ b~ a0 b3 =1 time time =2 a2 =3 a? gone b4 b.", "+ 0 !, ~ 3 4 ., ~ 2 !")] // That was a stream of its own.
    [InlineData("d+ d0 =1 d? a+ a0 =2 time time a. gone", "+ 0 !, + 0 .")] // The other one is earlier.
    [InlineData("a+ a0 =1 d+ d0 =2 time time d. a1 a.", "+ 0 !, + 0 ., ~ 1 .")] // It was silent for too long, but it's there.
    [InlineData("a+ a0 =1 d+ d0 =2 time a1 =3 time a2 a. d.", "+ 0 1 2 ., + 0 .")] // It wasn't.
    [InlineData("a+ a0 =1 d+ d0 =2 time a1 =3 time time d.", "+ 0 1 !, + 0 .")]
    [InlineData("a+ b+ a0 =1 d+ d0 =2 time b1 =3 time b2 b. a. d.", "+ 0 1 2 ., + 0 .")] // Only one of them was.
    [InlineData("a+ a0 =1 d+ d0 =2 time time a1 a. d.", "+ 0 1 ., + 0 .", 0)]
    [InlineData("a+ a0 =1 f+ f0 =2 time time a1 a. f.", "+ 0 1 ., + 0 .")] // Nobody else has a later group.
    [InlineData("a+ b+ a0 =1 f+ f0 =2 time time b1 b. a. f.", "+ 0 1 ., + 0 .")]
    [InlineData("d+ d0 =1 a+ a0 =2 time time d1 d. a.", "+ 0 1 ., + 0 .")] // The other one is earlier.
    public async Task Streams_of_the_same_subgroup_become_one(string events, string expected, int maxSilence = 1)
    {
        var time = new FakeTimeProvider();
        var track = new PublishedTrack(new(["a"], "b"), [], largest: null) { Time = time, ReorderingTimeout = TimeSpan.FromMinutes(1) };
        Subscription subscriber = await TrackForwarderTests.TakeAsync(track);
        var joiner = new SubgroupJoiner(track, maxRemembered: 1) { MaxSilence = TimeSpan.FromMinutes(maxSilence) };
        var publishers = "abcde".ToDictionary(name => name, name => new TrackPublisher(name, isAskedFor: false));
        publishers['f'] = publishers['a'];
        Dictionary<char, JoinedStream> streams = [];
        Dictionary<char, Task> doing = [];
        using var dropped = new CancellationTokenSource();

        int count = 0;
        Task<string[]> reading = ReadAllAsync();

        foreach (string item in events.Split(' '))
        {
            if (item[0] == '=')
            {
                await Wait.UntilAsync(() => count >= int.Parse(item[1..], null));
            }
            else if (item == "time")
            {
                time.Advance(TimeSpan.FromSeconds(30));
            }
            else if (item == "gone")
            {
                await Task.WhenAll(doing.Values.Take(1));
                joiner.CutOffHeld();
            }
            else if (item == "drop")
            {
                await dropped.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => doing['b']);
                doing['b'] = DoAsync(Task.CompletedTask, 'b', "!");
            }
            else
            {
                doing[item[0]] = DoAsync(doing.GetValueOrDefault(item[0], Task.CompletedTask), item[0], item[1..]);
            }
        }

        await Task.WhenAll(doing.Values).WaitAsync(TimeSpan.FromSeconds(5), Cancel);
        _ = track.EndAsync(PublishDoneStatus.TrackEnded, "");
        Assert.Equal(expected, string.Join(", ", await reading.WaitAsync(TimeSpan.FromSeconds(5), Cancel)));

        async Task<string[]> ReadAllAsync()
        {
            var streams = new List<Task<string>>();
            await foreach (SubgroupReader reader in subscriber.ReadSubgroupsAsync(Cancel))
            {
                streams.Add(ReadAsync(reader, () => Interlocked.Increment(ref count)));
            }

            return await Task.WhenAll(streams);
        }

        async Task DoAsync(Task before, char publisher, string what)
        {
            await before;
            publishers[publisher].LastHeard = time.GetTimestamp();
            var header = new SubgroupHeader(
                TrackAlias: publisher, GroupId: publisher >= 'd' ? 6ul : 5, SubgroupId: 3, Priority: 9, HasProperties: false, EndsGroup: false, StartsSubgroup: what == "+");
            switch (what)
            {
                case "+" or "~": streams[publisher] = joiner.Join(header, publishers[publisher]); break;
                case "?": streams[publisher].Hold(); break;
                case "." or "!": streams[publisher].End(isComplete: what == "."); break;
                default: await streams[publisher].SendAsync(ulong.Parse(what, null), new byte[] { 1 }, default, ObjectStatus.Normal, publisher == 'b' ? dropped.Token : Cancel); break;
            }
        }
    }

    private static async Task<string> ReadAsync(SubgroupReader reader, Action onObject)
    {
        StringBuilder read = new(reader.Header.StartsSubgroup ? "+" : "~");
        try
        {
            while (await reader.ReadAsync())
            {
                read.Append(null, $" {reader.ObjectId}");
                onObject();
            }

            return $"{read} .";
        }
        catch (MoqtException)
        {
            return $"{read} !";
        }
    }
}
