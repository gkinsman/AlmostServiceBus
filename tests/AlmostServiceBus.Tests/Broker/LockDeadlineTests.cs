using AlmostServiceBus.Core.Broker;

namespace AlmostServiceBus.Tests.Broker;

/// <summary>
/// Lock deadlines at broker level, where timing is deterministic: the lock sweep first runs five
/// seconds after the queue is created, so a lock of a few milliseconds has expired well before
/// any sweep could reclaim it. The conformance suite checks the same rules against real Azure.
/// </summary>
public class LockDeadlineTests
{
    private static readonly TimeSpan TinyLock = TimeSpan.FromMilliseconds(30);

    private static BrokeredMessage CreateMessage(string? sessionId = null) => new()
    {
        Body = System.Text.Encoding.UTF8.GetBytes("hello"),
        SessionId = sessionId,
    };

    private static (QueueEntity Queue, BrokeredMessage Message) ReceiveOne(TimeSpan? lockDuration = null)
    {
        var queue = new QueueEntity("q") { LockDuration = lockDuration ?? TinyLock };
        queue.Enqueue(CreateMessage());
        var message = queue.TryDequeueImmediate();
        Assert.NotNull(message);
        return (queue, message);
    }

    private static void ExpireLock() => Thread.Sleep(TinyLock * 3);

    [Fact]
    public void RenewLock_InTheSameMillisecond_StillMovesLockedUntilForward()
    {
        var (queue, message) = ReceiveOne(TimeSpan.FromSeconds(30));
        var previous = message.LockedUntil;
        for (var i = 0; i < 50; i++)
        {
            var renewed = queue.RenewLock(message.LockToken!);
            Assert.NotNull(renewed);
            Assert.True(renewed > previous, $"renewal {i + 1}: {renewed:O} is not after {previous:O}");
            Assert.Equal(0, renewed.Value.UtcTicks % TimeSpan.TicksPerMillisecond);
            previous = renewed.Value;
        }
    }

    [Fact]
    public void RenewSessionLock_InTheSameMillisecond_StillMovesLockedUntilForward()
    {
        var sessions = new SessionManager(TimeSpan.FromSeconds(30));
        sessions.Enqueue(CreateMessage("s"));
        var session = sessions.TryAcceptSession("s", "receiver")!;
        var previous = session.LockedUntil;
        for (var i = 0; i < 50; i++)
        {
            var renewed = sessions.RenewSessionLock("s");
            Assert.NotNull(renewed);
            Assert.True(renewed > previous, $"renewal {i + 1}: {renewed:O} is not after {previous:O}");
            previous = renewed.Value;
        }
    }

    [Theory]
    [InlineData("complete")]
    [InlineData("deadletter")]
    [InlineData("defer")]
    public void Settle_AfterLockExpiry_BeforeAnySweep_ThrowsLockLost_AndRequeues(string disposition)
    {
        var (queue, message) = ReceiveOne();
        var token = message.LockToken!;
        ExpireLock();

        Action settle = disposition switch
        {
            "complete" => () => queue.Complete(token),
            "deadletter" => () => queue.DeadLetter(token, "r", "d"),
            _ => () => queue.Defer(token),
        };
        var ex = Assert.Throws<MessageLockLostException>(settle);
        Assert.Equal("com.microsoft:message-lock-lost", ex.ErrorCondition);
        Assert.False(queue.IsLockValid(token));
        Assert.Equal(0, queue.ConsumedCount);
        Assert.Equal(0, queue.DeadLetterQueue.MessageCount);
    }

    [Fact]
    public void Abandon_AfterLockExpiry_IsAccepted()
    {
        var (queue, message) = ReceiveOne();
        ExpireLock();

        queue.Abandon(message.LockToken!);
        Assert.False(queue.IsLockValid(message.LockToken!));
    }

    [Fact]
    public void Complete_UnknownOrAlreadySettledToken_ThrowsLockLost()
    {
        var (queue, message) = ReceiveOne(TimeSpan.FromSeconds(30));
        queue.Complete(message.LockToken!);

        Assert.Throws<MessageLockLostException>(() => queue.Complete(message.LockToken!));
        Assert.Throws<MessageLockLostException>(() => queue.Complete(Guid.NewGuid().ToString()));
        Assert.Equal(1, queue.ConsumedCount);
    }

    [Fact]
    public void SessionQueue_SettleAfterSessionLockExpiry_ThrowsSessionLockLost_EvenForAbandon()
    {
        var queue = new QueueEntity("q") { RequiresSession = true, LockDuration = TinyLock };
        queue.Enqueue(CreateMessage("s"));
        queue.Enqueue(CreateMessage("s"));
        var session = queue.Sessions!.TryAcceptSession("s", "receiver")!;
        Assert.True(queue.TryDequeueFromSession(session, out var first));
        Assert.True(queue.TryDequeueFromSession(session, out var second));
        ExpireLock();

        var ex = Assert.Throws<SessionLockLostException>(() => queue.Complete(first.LockToken!));
        Assert.Equal("com.microsoft:session-lock-lost", ex.ErrorCondition);
        Assert.Throws<SessionLockLostException>(() => queue.Abandon(second.LockToken!));
    }

    [Fact]
    public void TransactionHold_KeepsAnExpiringMessageSettleable()
    {
        var (queue, message) = ReceiveOne();
        var token = message.LockToken!;
        Assert.True(queue.TryHoldForTransaction(token));
        ExpireLock();

        Assert.True(queue.IsLockValid(token));
        queue.Complete(token);
        queue.ReleaseTransactionHold(token);
        Assert.Equal(1, queue.ConsumedCount);
    }

    [Fact]
    public void TransactionHold_IsRefusedOnceTheLockHasExpired()
    {
        var (queue, message) = ReceiveOne();
        ExpireLock();

        Assert.False(queue.TryHoldForTransaction(message.LockToken!));
        Assert.Throws<MessageLockLostException>(() => queue.Complete(message.LockToken!));
    }

    [Fact]
    public void DeferredMessage_LockExpiry_LeavesItDeferred_AndCompletingRemovesIt()
    {
        var queue = new QueueEntity("q") { LockDuration = TinyLock };
        queue.Enqueue(CreateMessage());
        var message = queue.TryDequeueImmediate()!;
        queue.Defer(message.LockToken!);

        var deferred = queue.ReceiveDeferred(message.SequenceNumber)!;
        ExpireLock();
        Assert.Throws<MessageLockLostException>(() => queue.Complete(deferred.LockToken!));

        // Not back in the active queue; still fetchable by sequence number.
        Assert.Null(queue.TryDequeueImmediate());
        var again = queue.ReceiveDeferred(message.SequenceNumber)!;
        queue.Complete(again.LockToken!);

        Assert.Null(queue.ReceiveDeferred(message.SequenceNumber));
        Assert.Empty(queue.PeekFromSequence(0, 10));
    }

    [Fact]
    public void DeferredMessage_Abandon_StaysDeferred()
    {
        var queue = new QueueEntity("q") { LockDuration = TimeSpan.FromSeconds(30) };
        queue.Enqueue(CreateMessage());
        var message = queue.TryDequeueImmediate()!;
        queue.Defer(message.LockToken!);

        var deferred = queue.ReceiveDeferred(message.SequenceNumber)!;
        queue.Abandon(deferred.LockToken!);

        Thread.Sleep(TimeSpan.FromSeconds(1.2)); // past the abandon redelivery delay
        Assert.Null(queue.TryDequeueImmediate());
        Assert.NotNull(queue.ReceiveDeferred(message.SequenceNumber));
    }
}
