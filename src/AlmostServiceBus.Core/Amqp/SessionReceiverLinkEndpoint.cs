using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Listener;
using global::Amqp.Types;
using AlmostServiceBus.Core.Broker;
using Microsoft.Extensions.Logging;
using BrokerSessionState = AlmostServiceBus.Core.Broker.SessionState;

namespace AlmostServiceBus.Core.Amqp;

/// <summary>
/// Session-aware receiver link endpoint. Locks a session on creation and
/// delivers messages only from that session's channel in FIFO order.
/// </summary>
public class SessionReceiverLinkEndpoint : LinkEndpoint
{
    private static readonly ILogger Log = AmqpLog.CreateLogger<SessionReceiverLinkEndpoint>();
    private readonly QueueEntity _queue;
    private readonly BrokerSessionState _session;
    private readonly Lock _pumpLock = new();
    private readonly bool _preSettled;
    private readonly Broker.Transactions.TransactionManager? _transactions;
    private readonly ReceiverLinkEndpoint.CreditShadow _credit = new();
    // The receiver that holds the session lock: the endpoint is created right after the accept.
    private readonly string? _lockOwner;
    private CancellationTokenSource? _pumpCts;
    private Task? _pumpTask;
    private Timer? _lockWatch;
    private ListenerLink? _link;

    public SessionReceiverLinkEndpoint(QueueEntity queue, BrokerSessionState session, bool preSettled = false, Broker.Transactions.TransactionManager? transactions = null)
    {
        _queue = queue;
        _session = session;
        _preSettled = preSettled;
        _transactions = transactions;
        _lockOwner = session.LockedBy;
    }

    /// <summary>
    /// Detaches the link with com.microsoft:session-lock-lost once the session lock runs out
    /// without being renewed, as real Service Bus does. The .NET SDK then treats the session
    /// receiver as closed; without the detach it kept receiving and settling on a lock it no
    /// longer held. Call once the attach has completed.
    /// </summary>
    internal void WatchSessionLock(ListenerLink link)
    {
        _link = link;
        _lockWatch = new Timer(_ => CheckSessionLock(), null, UntilLockExpiry(), Timeout.InfiniteTimeSpan);
    }

    private TimeSpan UntilLockExpiry()
    {
        var remaining = _session.LockedUntil - DateTimeOffset.UtcNow;
        // A little past the deadline, so a lock that is exactly due counts as expired.
        return remaining > TimeSpan.Zero ? remaining + TimeSpan.FromMilliseconds(10) : TimeSpan.FromMilliseconds(10);
    }

    private void CheckSessionLock()
    {
        try
        {
            var link = _link;
            if (link is null || link.IsClosed)
                return;

            if (SessionManager.IsHeldBy(_session, _lockOwner))
            {
                _lockWatch?.Change(UntilLockExpiry(), Timeout.InfiniteTimeSpan);
                return;
            }

            Log.LogDebug("Session lock for '{SessionId}' on queue '{Queue}' ran out; detaching the receiver link",
                _session.SessionId, _queue.Name);
            link.Close(TimeSpan.Zero, new Error(new Symbol("com.microsoft:session-lock-lost"))
            {
                Description = $"The session lock has expired on the MessageSession. Accept a new MessageSession. Session '{_session.SessionId}'."
            });
        }
        catch (Exception ex)
        {
            Log.LogDebug(ex, "Session lock watch failed for session '{SessionId}'", _session.SessionId);
        }
    }

    public override void OnFlow(FlowContext flowContext)
    {
        try
        {
            if (flowContext.Link.IsDraining)
            {
                ReceiverLinkEndpoint.CompleteDrain(flowContext, _credit);
                _pumpCts?.Cancel();
                return;
            }

            _credit.OnFlow(flowContext);

            lock (_pumpLock)
            {
                if (_pumpTask is null || _pumpTask.IsCompleted)
                {
                    var cts = new CancellationTokenSource();
                    _pumpCts = cts;
                    var link = flowContext.Link;
                    link.Closed += (_, __) => cts.Cancel();
                    link.Session.Connection.Closed += (_, __) => cts.Cancel();
                    _pumpTask = Task.Run(() => SessionPumpAsync(link, cts.Token));
                }
            }
        }
        catch (Exception ex)
        {
            Log.LogWarning(ex, "OnFlow failed for session '{SessionId}'", _session.SessionId);
        }
    }

    private async Task SessionPumpAsync(ListenerLink link, CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                if (link.IsDraining)
                    break;

                // Check AMQPNetLite's internal credit before dequeuing
                if (ReceiverLinkEndpoint.GetLinkCreditStatic(link) <= 0)
                {
                    await Task.Delay(1, ct);
                    continue;
                }

                // Dequeue through the queue so the delivery is locked, tracked as pending and
                // counted the same way as a non-session dequeue (MessageCount goes down).
                if (!_queue.TryDequeueFromSession(_session, out var brokered))
                {
                    // Block until a session message is available rather than busy-polling.
                    await _session.WaitToReadAsync(ct);
                    continue;
                }

                var amqpMessage = ReceiverLinkEndpoint.ConvertToAmqpMessage(brokered);

                // Add session ID to message annotations (SDK reads this)
                amqpMessage.MessageAnnotations[new Symbol("x-opt-session-id")] = _session.SessionId;

                try
                {
                    ReceiverLinkEndpoint.Deliver(link, _queue, brokered, amqpMessage);
                    _credit.OnSent();

                    // ReceiveAndDelete (pre-settled) mode: auto-complete since the client
                    // never sends a disposition.
                    if (_preSettled && brokered.LockToken is not null)
                        _queue.Complete(brokered.LockToken);

                    await Task.Yield();
                }
                catch (Exception ex)
                {
                    // Send failed — link is closing/draining.
                    // Abandon the message so it re-enters the queue for the next consumer.
                    Log.LogDebug(ex, "Session PUMP SendMessage failed for session '{SessionId}', abandoning message {MessageId}",
                        _session.SessionId, brokered.MessageId);
                    if (brokered.LockToken is not null)
                        _queue.Abandon(brokered.LockToken);
                    break;
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            Log.LogWarning(ex, "SessionPumpAsync: unexpected error for session '{SessionId}'", _session.SessionId);
        }
    }

    public override void OnDisposition(DispositionContext dispositionContext)
    {
        var lockToken = ReceiverLinkEndpoint.GetLockTokenStatic(dispositionContext.Message);

        // See ReceiverLinkEndpoint.IsTeardownOutcome: outcomes AMQPNetLite manufactures while
        // aborting the link are not client settlements. The session lock is released in
        // OnLinkClosed; the messages stay pending and are reclaimed when a receiver next accepts
        // the session, as on real Service Bus.
        if (ReceiverLinkEndpoint.IsTeardownOutcome(dispositionContext))
        {
            Log.LogDebug("DISP lock={LockToken} ignored: link closed, outcome synthesised by teardown session='{SessionId}'",
                lockToken, _session.SessionId);
            return;
        }

        // Transactional settlement: buffer the real outcome under the transaction and echo a
        // transactional disposition. The message stays locked until the client commits; on
        // rollback nothing is applied and the session lock governs redelivery.
        if (dispositionContext.DeliveryState is global::Amqp.Transactions.TransactionalState txnState)
        {
            ReceiverLinkEndpoint.EnlistTransactionalSettlement(_queue, _transactions, dispositionContext, txnState, lockToken, ApplySettlement);
            return;
        }

        try
        {
            _queue.ThrowIfReceiveDisabled();
            if (lockToken is not null && dispositionContext.DeliveryState is not null)
                ApplySettlement(lockToken, dispositionContext.DeliveryState);

            ReceiverLinkEndpoint.SettleWithClientOutcome(dispositionContext);
        }
        catch (EntityDisabledException ex)
        {
            // Real Service Bus refuses settlement while the entity does not allow receives.
            ReceiverLinkEndpoint.RejectSettlement(dispositionContext, "com.microsoft:entity-disabled", ex.Message);
        }
        catch (MessageLockLostException ex)
        {
            Log.LogDebug("DISP lock={LockToken} LOCK LOST session='{SessionId}' queue='{Queue}'", lockToken, _session.SessionId, _queue.Name);
            ReceiverLinkEndpoint.RejectLockLost(dispositionContext, ex);
        }
        catch (Exception ex)
        {
            Log.LogWarning(ex, "OnDisposition failed for session '{SessionId}', lock={LockToken}", _session.SessionId, lockToken);
        }
    }

    /// <summary>
    /// Applies a settlement outcome to a pending session message. Shared by the normal and
    /// transactional disposition paths.
    /// </summary>
    private void ApplySettlement(string lockToken, DeliveryState state)
    {
        switch (state)
        {
            case Accepted:
                _queue.Complete(lockToken);
                break;
            case Released:
                // Not QueueEntity.Release: re-enqueueing straight into the still-locked session
                // stalls MassTransitSessionLoadTests (0/500 consumed).
                _queue.Abandon(lockToken);
                break;
            case Rejected rejected:
                // Use the shared helper so the Azure SDK's DeadLetterReason /
                // DeadLetterErrorDescription (sent in Error.Info map) are
                // extracted consistently on session and non-session queues.
                var (dlReason, dlDescription) =
                    ReceiverLinkEndpoint.ExtractDeadLetterInfoStatic(rejected);
                _queue.DeadLetter(lockToken, dlReason, dlDescription,
                    ReceiverLinkEndpoint.ExtractRejectedProperties(rejected));
                break;
            case Modified modified:
                // Azure Service Bus semantics:
                //   Modified.UndeliverableHere=true  → Defer
                //   Modified.UndeliverableHere=false → Abandon with property modifications
                var modProps = ReceiverLinkEndpoint.ExtractMessageAnnotationProperties(modified);
                if (modified.UndeliverableHere == true)
                    _queue.Defer(lockToken, modProps);
                else
                    _queue.Abandon(lockToken, modProps);
                break;
            default:
                _queue.Complete(lockToken);
                break;
        }
    }

    public override void OnLinkClosed(ListenerLink link, Error error)
    {
        try
        {
            _pumpCts?.Cancel();
            _pumpCts?.Dispose();
            _pumpCts = null;
            _lockWatch?.Dispose();
            _lockWatch = null;

            // Release the session lock so a new receiver can pick up this session
            // immediately. Under high load (e.g. connection resets), holding the lock
            // for the full LockDuration (30s) starves new receivers and causes messages
            // to pile up.
            //
            // Note: we do NOT reclaim pending messages here. If the client's settlement
            // for a message was in-flight when the link closed, reclaiming immediately
            // would race: the settlement might arrive for the old receiver, but the
            // re-enqueued message is already being processed by a new receiver, causing
            // R-DUPE cascades via published events.
            //
            // Instead, ReclaimPendingForSession is called when a NEW receiver accepts
            // this session (see ServiceBusLinkProcessor). At that point, any pending
            // messages for this session must be from a previous (dead) receiver, so
            // reclaiming is safe.
            try
            {
                // Only our own lock: if it expired, another receiver may hold the session now.
                _queue.Sessions?.ReleaseSession(_session.SessionId, _lockOwner);
                Log.LogDebug("Released session lock for session '{SessionId}' on link close (error={Error})",
                    _session.SessionId, error?.Description);
            }
            catch (Exception ex)
            {
                Log.LogDebug(ex, "Failed to release session lock for '{SessionId}'", _session.SessionId);
            }
        }
        catch (Exception ex)
        {
            Log.LogWarning(ex, "OnLinkClosed failed for session '{SessionId}'", _session.SessionId);
        }

        base.OnLinkClosed(link, error);
    }
}
