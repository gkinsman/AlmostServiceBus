using AlmostServiceBus.Core.Broker;
using AlmostServiceBus.Tests.TestHelpers;

namespace AlmostServiceBus.Tests.Broker;

/// <summary>
/// A receiver can take a message the moment Enqueue hands it over. If Enqueue added the message to the
/// queue's peekable list only after that, a receiver that completed it in between would leave it in the
/// list: peek then shows a settled message as active forever.
/// </summary>
public class EnqueueCompleteRaceTests
{
    private const int Rounds = 30;

    // Caps keep a round's cost the same on any machine: without them a 32-core box sends 320,000
    // messages a round and the two tests take over a minute.
    private const int MaxSenders = 16;
    private const int MaxReceivers = 8;
    private const int MessagesPerRound = 20_000;

    // A round finishes in well under a second; a lost message would otherwise spin the receivers forever.
    private static readonly TimeSpan RoundTimeout = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task CompletedMessages_ShouldNotPeekAsActive()
    {
        for (var round = 0; round < Rounds; round++)
            Assert.Equal(0, await StillActiveAfterRoundAsync(sessions: false));
    }

    [Fact]
    public async Task CompletedSessionMessages_ShouldNotPeekAsActive()
    {
        for (var round = 0; round < Rounds; round++)
            Assert.Equal(0, await StillActiveAfterRoundAsync(sessions: true));
    }

    private static async Task<int> StillActiveAfterRoundAsync(bool sessions)
    {
        // More threads than cores, so senders get preempted between handing a message over and listing it.
        var senders = Math.Clamp(Environment.ProcessorCount * 2, 4, MaxSenders);
        var receiverCount = Math.Clamp(Environment.ProcessorCount, 2, MaxReceivers);
        var perSender = MessagesPerRound / senders;
        var total = senders * perSender;
        using var queue = new QueueEntity("race") { RequiresSession = sessions };
        using var timeout = new CancellationTokenSource(RoundTimeout);
        var ct = timeout.Token;
        var completed = 0;

        // With sessions, each receiver locks a session of its own, as a session processor does.
        var receivers = Enumerable.Range(0, receiverCount).Select(r => DedicatedThread.Run(() =>
        {
            SessionState? session = null;
            while (Volatile.Read(ref completed) < total && !ct.IsCancellationRequested)
            {
                if (sessions && session is null)
                {
                    session = queue.Sessions!.TryAcceptSession($"s-{r}", $"receiver-{r}");
                    continue;
                }

                var message = session is null
                    ? queue.TryDequeueImmediate()
                    : queue.TryDequeueFromSession(session, out var fromSession) ? fromSession : null;
                if (message is null)
                    continue;

                queue.Complete(message.LockToken!);
                Interlocked.Increment(ref completed);
            }
        })).ToArray();

        var sending = Enumerable.Range(0, senders).Select(s => DedicatedThread.Run(() =>
        {
            for (var i = 0; i < perSender && !ct.IsCancellationRequested; i++)
            {
                queue.Enqueue(new BrokeredMessage
                {
                    MessageId = $"m-{s}-{i}",
                    SessionId = sessions ? $"s-{i % receiverCount}" : null,
                });
            }
        }));

        await Task.WhenAll(sending.Concat(receivers));

        Assert.False(ct.IsCancellationRequested,
            $"Round timed out after {RoundTimeout.TotalSeconds}s with {Volatile.Read(ref completed)} of {total} messages completed.");

        return queue.PeekMessages(total).Count(m => m.State == MessageState.Active);
    }
}
