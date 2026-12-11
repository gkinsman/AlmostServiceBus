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
    // One round hits the window about one time in ten on a 14-core machine.
    private const int Rounds = 30;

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
        var senders = Environment.ProcessorCount * 2;
        var receiverCount = Environment.ProcessorCount;
        const int perSender = 5_000;
        var total = senders * perSender;
        using var queue = new QueueEntity("race") { RequiresSession = sessions };
        var completed = 0;

        // With sessions, each receiver locks a session of its own, as a session processor does.
        var receivers = Enumerable.Range(0, receiverCount).Select(r => DedicatedThread.Run(() =>
        {
            SessionState? session = null;
            while (Volatile.Read(ref completed) < total)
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
            for (var i = 0; i < perSender; i++)
            {
                queue.Enqueue(new BrokeredMessage
                {
                    MessageId = $"m-{s}-{i}",
                    SessionId = sessions ? $"s-{i % receiverCount}" : null,
                });
            }
        }));

        await Task.WhenAll(sending.Concat(receivers));

        return queue.PeekMessages(total).Count(m => m.State == MessageState.Active);
    }
}
