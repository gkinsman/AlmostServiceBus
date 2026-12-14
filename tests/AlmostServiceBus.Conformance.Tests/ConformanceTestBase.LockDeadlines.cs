using System.Transactions;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

namespace AlmostServiceBus.Conformance.Tests;

// Lock deadlines: what happens to message and session locks at and after their expiry, and when the
// link that received a message goes away. Real Service Bus is the oracle; these run against both.
public abstract partial class ConformanceTestBase
{
    // Service Bus's minimum lock duration.
    private static readonly TimeSpan ShortLock = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan PastShortLock = TimeSpan.FromSeconds(6.5);

    public static TheoryData<string> Dispositions => new() { "complete", "abandon", "deadletter", "defer" };

    private static Task SettleAsync(ServiceBusReceiver receiver, ServiceBusReceivedMessage message, string disposition) =>
        disposition switch
        {
            "complete" => receiver.CompleteMessageAsync(message),
            "abandon" => receiver.AbandonMessageAsync(message),
            "deadletter" => receiver.DeadLetterMessageAsync(message, "lock-deadline-test", "dead-lettered by the lock-deadline test"),
            "defer" => receiver.DeferMessageAsync(message),
            _ => throw new ArgumentOutOfRangeException(nameof(disposition), disposition, null),
        };

    // The update-disposition wire values.
    private static string ManagementStatus(string disposition) => disposition switch
    {
        "complete" => "completed",
        "abandon" => "abandoned",
        "deadletter" => "suspended",
        "defer" => "defered",
        _ => throw new ArgumentOutOfRangeException(nameof(disposition), disposition, null),
    };

    private async Task<string> CreateShortLockQueueAsync(bool requiresSession = false, TimeSpan? lockDuration = null) =>
        await CreateTestQueueAsync(new CreateQueueOptions("_")
        {
            LockDuration = lockDuration ?? ShortLock,
            RequiresSession = requiresSession,
        });

    // ── (a) Renewal always moves the deadline forward ──────────────────────────

    [Fact]
    public async Task RenewMessageLock_BackToBack_LockedUntilStrictlyIncreases()
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync(lockDuration: TimeSpan.FromSeconds(30));
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("renew"));
        await using var receiver = Client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);

        var previous = message.LockedUntil;
        for (var i = 0; i < 10; i++)
        {
            await receiver.RenewMessageLockAsync(message);
            Assert.True(message.LockedUntil > previous,
                $"renewal {i + 1} left LockedUntil at {message.LockedUntil:O}, previous {previous:O}");
            previous = message.LockedUntil;
        }

        await receiver.CompleteMessageAsync(message);
    }

    [Fact]
    public async Task RenewSessionLock_BackToBack_SessionLockedUntilStrictlyIncreases()
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync(requiresSession: true, lockDuration: TimeSpan.FromSeconds(30));
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("renew") { SessionId = "s" });
        await using var receiver = await Client.AcceptSessionAsync(queue, "s");

        var previous = receiver.SessionLockedUntil;
        for (var i = 0; i < 10; i++)
        {
            await receiver.RenewSessionLockAsync();
            Assert.True(receiver.SessionLockedUntil > previous,
                $"renewal {i + 1} left SessionLockedUntil at {receiver.SessionLockedUntil:O}, previous {previous:O}");
            previous = receiver.SessionLockedUntil;
        }
    }

    // ── (b) Settling against an expired lock ───────────────────────────────────
    // Azure refuses complete, dead-letter and defer with MessageLockLost but lets an abandon through:
    // the message is going back to the queue either way.

    [Theory]
    [MemberData(nameof(Dispositions))]
    public async Task SettleOnLink_AfterLockExpiry_RefusedExceptAbandon_AndMessageIsRedelivered(string disposition)
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync();
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage(disposition));
        await using var receiver = Client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);

        await Task.Delay(PastShortLock);

        if (disposition == "abandon")
        {
            await SettleAsync(receiver, message, disposition);
        }
        else
        {
            var ex = await Assert.ThrowsAsync<ServiceBusException>(() => SettleAsync(receiver, message, disposition));
            Assert.Equal(ServiceBusFailureReason.MessageLockLost, ex.Reason);
        }

        var redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal(disposition, redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);
        await receiver.CompleteMessageAsync(redelivered);
    }

    [Theory]
    [MemberData(nameof(Dispositions))]
    public async Task SettleViaManagement_AfterLockExpiry_RefusedExceptAbandon_AndMessageIsRedelivered(string disposition)
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync();
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage(disposition));
        await using var receiver = Client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        await using var management = await RawManagementClient.ConnectAsync(ConnectionString, queue);

        await Task.Delay(PastShortLock);

        var reply = await management.UpdateDispositionAsync(message.LockToken, ManagementStatus(disposition));
        if (disposition == "abandon")
        {
            Assert.Equal(200, reply.StatusCode);
        }
        else
        {
            Assert.Equal(410, reply.StatusCode);
            Assert.Equal("com.microsoft:message-lock-lost", reply.ErrorCondition);
        }

        var redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal(disposition, redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);
        await receiver.CompleteMessageAsync(redelivered);
    }

    [Fact]
    public async Task SettleViaManagement_AlreadySettledOrUnknownLockToken_FailsWithMessageLockLost()
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync(lockDuration: TimeSpan.FromSeconds(30));
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("once"));
        await using var receiver = Client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        await using var management = await RawManagementClient.ConnectAsync(ConnectionString, queue);

        Assert.Equal(200, (await management.UpdateDispositionAsync(message.LockToken, "completed")).StatusCode);

        var twice = await management.UpdateDispositionAsync(message.LockToken, "completed");
        Assert.Equal(410, twice.StatusCode);
        Assert.Equal("com.microsoft:message-lock-lost", twice.ErrorCondition);

        var unknown = await management.UpdateDispositionAsync(Guid.NewGuid().ToString(), "completed");
        Assert.Equal(410, unknown.StatusCode);
        Assert.Equal("com.microsoft:message-lock-lost", unknown.ErrorCondition);

        // The link that received it can't settle it any more either.
        var ex = await Assert.ThrowsAsync<ServiceBusException>(() => receiver.CompleteMessageAsync(message));
        Assert.Equal(ServiceBusFailureReason.MessageLockLost, ex.Reason);
    }

    [Fact]
    public async Task SettleDeferredMessage_AfterLockExpiry_FailsWithMessageLockLost_AndMessageStaysDeferred()
    {
        // The .NET SDK settles a message it fetched by sequence number through $management.
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync();
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("deferred"));
        await using var receiver = Client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        await receiver.DeferMessageAsync(message);

        var deferred = await receiver.ReceiveDeferredMessageAsync(message.SequenceNumber);
        Assert.NotNull(deferred);
        await Task.Delay(PastShortLock);

        var ex = await Assert.ThrowsAsync<ServiceBusException>(() => receiver.CompleteMessageAsync(deferred));
        Assert.Equal(ServiceBusFailureReason.MessageLockLost, ex.Reason);

        // Still deferred: not handed to an ordinary receive, but fetchable by sequence number again.
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2)));
        var again = await receiver.ReceiveDeferredMessageAsync(message.SequenceNumber);
        Assert.NotNull(again);
        Assert.Equal("deferred", again.Body.ToString());
        await receiver.CompleteMessageAsync(again);
    }

    [Theory]
    [MemberData(nameof(Dispositions))]
    public async Task SettleSessionMessageViaManagement_AfterSessionLockExpiry_FailsWithSessionLockLost(string disposition)
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync(requiresSession: true);
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage(disposition) { SessionId = "s" });
        await using var receiver = await Client.AcceptSessionAsync(queue, "s");
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        await using var management = await RawManagementClient.ConnectAsync(ConnectionString, queue);

        await Task.Delay(PastShortLock);

        var reply = await management.UpdateDispositionAsync(message.LockToken, ManagementStatus(disposition));
        Assert.Equal(410, reply.StatusCode);
        Assert.Equal("com.microsoft:session-lock-lost", reply.ErrorCondition);

        // The session is free again and its message comes back.
        await using var next = await Client.AcceptSessionAsync(queue, "s");
        var redelivered = await next.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal(disposition, redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);
        await next.CompleteMessageAsync(redelivered);
    }

    // ── (c) Transactions and lock expiry ───────────────────────────────────────
    // Azure checks the lock when the transactional disposition arrives, not at commit: a settle
    // accepted while the lock held still commits after the lock would have run out.

    [Fact]
    public async Task TransactionalComplete_LockExpiresBeforeCommit_CommitStillCompletesMessage()
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync();
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("txn"));
        await using var receiver = Client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await receiver.CompleteMessageAsync(message);
            // Long enough for the emulator's lock sweep to have run too.
            await Task.Delay(TimeSpan.FromSeconds(12));
            scope.Complete();
        }

        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3)));
        Assert.Null(await receiver.PeekMessageAsync());
    }

    [Fact]
    public async Task TransactionalComplete_AfterLockExpiry_FailsWithMessageLockLost_AndMessageIsRedelivered()
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync();
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("txn"));
        await using var receiver = Client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        await Task.Delay(PastShortLock);

        ServiceBusException? settleError = null;
        var commit = async () =>
        {
            using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
            settleError = await Assert.ThrowsAsync<ServiceBusException>(() => receiver.CompleteMessageAsync(message));
            scope.Complete();
        };
        // The scope's commit fails too: the transaction holds a refused operation.
        await Assert.ThrowsAnyAsync<TransactionException>(commit);
        Assert.Equal(ServiceBusFailureReason.MessageLockLost, settleError?.Reason);

        var redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal("txn", redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);
        await receiver.CompleteMessageAsync(redelivered);
    }

    // ── (d) Closing a receiver does not give its messages back ─────────────────

    [Fact]
    public async Task ClosingReceiver_KeepsMessageLocked_AndItStaysSettleableViaManagement()
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync(lockDuration: TimeSpan.FromSeconds(15));
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("orphan"));

        ServiceBusReceivedMessage? message;
        var received = System.Diagnostics.Stopwatch.StartNew();
        await using (var first = Client.CreateReceiver(queue))
        {
            message = await first.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(message);
            received.Restart();
        }

        // Not abandoned by the close: another receiver doesn't get it while the lock holds.
        await using var second = Client.CreateReceiver(queue);
        Assert.Null(await second.ReceiveMessageAsync(TimeSpan.FromSeconds(3)));

        await using var management = await RawManagementClient.ConnectAsync(ConnectionString, queue);
        var reply = await management.UpdateDispositionAsync(message.LockToken, "completed");
        Assert.Equal(200, reply.StatusCode);

        // Completed, so it doesn't come back after the lock would have lapsed either.
        var remaining = TimeSpan.FromSeconds(17) - received.Elapsed;
        if (remaining > TimeSpan.Zero)
            await Task.Delay(remaining);
        Assert.Null(await second.ReceiveMessageAsync(TimeSpan.FromSeconds(3)));
    }

    [Fact]
    public async Task ClosingReceiver_UnsettledMessageReturnsOnlyAfterLockExpiry()
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync(lockDuration: TimeSpan.FromSeconds(10));
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("orphan"));

        var received = System.Diagnostics.Stopwatch.StartNew();
        await using (var first = Client.CreateReceiver(queue))
        {
            Assert.NotNull(await first.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
            received.Restart();
        }

        await using var second = Client.CreateReceiver(queue);
        var redelivered = await second.ReceiveMessageAsync(TimeSpan.FromSeconds(30));
        Assert.NotNull(redelivered);
        // Server and local clocks differ, so time it locally rather than against LockedUntil.
        Assert.True(received.Elapsed >= TimeSpan.FromSeconds(9),
            $"redelivered {received.Elapsed.TotalSeconds:F1}s after the receive, inside the 10s lock");
        Assert.Equal(2, redelivered.DeliveryCount);
        await second.CompleteMessageAsync(redelivered);
    }

    // ── (e) A session receiver that loses its session lock is detached ─────────
    // Azure detaches the link with com.microsoft:session-lock-lost as the lock runs out; the .NET SDK
    // then treats the session receiver as closed.

    [Fact]
    public async Task SessionReceiver_AfterSessionLockExpiry_IsDetached()
    {
        ThrowIfSkipped();
        var queue = await CreateShortLockQueueAsync(requiresSession: true);
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessagesAsync([
            new ServiceBusMessage("one") { SessionId = "s" },
            new ServiceBusMessage("two") { SessionId = "s" },
        ]);
        await using var receiver = await Client.AcceptSessionAsync(queue, "s");
        var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        Assert.False(receiver.IsClosed);

        await Task.Delay(PastShortLock);

        Assert.True(receiver.IsClosed, "the session receiver is still open after its session lock ran out");
        await Assert.ThrowsAsync<ObjectDisposedException>(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2)));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => receiver.CompleteMessageAsync(first));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => receiver.RenewSessionLockAsync());

        await using var next = await Client.AcceptSessionAsync(queue, "s");
        var redelivered = await next.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal("one", redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);
    }
}
