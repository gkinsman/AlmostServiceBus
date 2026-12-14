using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using AlmostServiceBus.Core.Amqp;
using AlmostServiceBus.Core.Diagnostics;
using Microsoft.Extensions.Logging;

namespace AlmostServiceBus.Core.Broker;

/// <summary>
/// An in-memory queue entity backed by a <see cref="Channel{T}"/>.
/// </summary>
public sealed class QueueEntity : IDisposable
{
    private static readonly ILogger Log = AmqpLog.CreateLogger<QueueEntity>();
    internal const string ExpiredDeadLetterReason = "TTLExpiredException";
    internal const string ExpiredDeadLetterDescription = "The message expired and was dead lettered.";

    private readonly Channel<BrokeredMessage> _channel;
    /// <summary>
    /// Priority channel for re-enqueued messages (abandon / lock expiry).
    /// Real ASB re-delivers abandoned messages before newly published ones;
    /// draining this channel first in <see cref="TryDequeueImmediate"/> matches that behavior.
    /// </summary>
    private readonly Channel<BrokeredMessage> _redeliveryChannel;
    private readonly ConcurrentDictionary<string, BrokeredMessage> _pending = new();
    /// <summary>
    /// Messages currently in the queue or locked by a receiver, by lock token. Settled messages
    /// leave this map (see <see cref="RecordSettled"/>) so memory is bounded by the live backlog
    /// rather than by everything the queue has ever seen.
    /// </summary>
    private readonly ConcurrentDictionary<string, BrokeredMessage> _allMessages = new();
    /// <summary>
    /// The most recently completed / dead-lettered messages, oldest first, for the dashboard's
    /// history view. Capped at <see cref="RecentSettledCapacity"/>.
    /// </summary>
    private readonly ConcurrentQueue<BrokeredMessage> _recentSettled = new();
    private const int RecentSettledCapacity = 200;
    private readonly ConcurrentDictionary<long, BrokeredMessage> _deferredBySequence = new();
    private readonly DuplicateDetectionHistory _duplicateHistory = new();
    /// <summary>
    /// Lock tokens with a settlement buffered in an open transaction. Real Service Bus checks the
    /// lock when the transactional disposition arrives and then holds the message for the
    /// transaction: a commit after the lock would have run out still applies, so the sweep and
    /// the settle-time expiry check leave these alone. A hold lapses after
    /// <see cref="TransactionTimeout"/> (Service Bus aborts a transaction after two minutes), so
    /// a client that vanishes mid-transaction can't pin a message forever.
    /// </summary>
    private readonly ConcurrentDictionary<string, DateTimeOffset> _transactionHolds = new();
    internal static readonly TimeSpan TransactionTimeout = TimeSpan.FromMinutes(2);
    private readonly bool _isDeadLetterQueue;
    private QueueEntity? _deadLetterQueue;
    private QueueEntity? _deadLetterParent;
    private NamespaceContext? _namespace;
    private SessionManager? _sessionManager;
    private int _messageCount;
    private int _totalMessageCount;
    private int _consumedCount;
    private int _expiredCount;
    private long _sequenceNumber;
    private MessageEventBus? _eventBus;
    private string? _namespaceName;
    private string? _entityName;
    private string? _telemetryTopic;
    private string? _telemetrySubscription;
    private Timer? _lockExpiryTimer;

    public QueueEntity(string name, bool isDeadLetterQueue = false)
    {
        Name = name;
        _isDeadLetterQueue = isDeadLetterQueue;

        _channel = Channel.CreateUnbounded<BrokeredMessage>(new UnboundedChannelOptions
        {
            SingleWriter = false,
            SingleReader = false
        });

        _redeliveryChannel = Channel.CreateUnbounded<BrokeredMessage>(new UnboundedChannelOptions
        {
            SingleWriter = false,
            SingleReader = false
        });

        // Sweep for expired locks every 5 seconds, matching real ASB behavior
        // where messages automatically become available after lock expiry.
        _lockExpiryTimer = new Timer(_ => SweepExpiredLocks(), null, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5));
    }

    public void Dispose()
    {
        _lockExpiryTimer?.Dispose();
        _lockExpiryTimer = null;
        _deadLetterQueue?.Dispose();
    }

    // --- Configuration properties ---

    public string Name { get; }

    public TimeSpan LockDuration { get; set; } = TimeSpan.FromSeconds(30);

    public int MaxDeliveryCount { get; set; } = 10;

    public bool RequiresSession { get; set; }

    /// <summary>
    /// Session manager for session-enabled queues. Created lazily when <see cref="RequiresSession"/> is true.
    /// Thread-safe: multiple AMQP links (receiver, management) may access this concurrently.
    /// </summary>
    public SessionManager? Sessions
    {
        get
        {
            if (!RequiresSession) return null;
            if (_sessionManager is not null) return _sessionManager;
            var sm = new SessionManager(LockDuration) { TimeProvider = TimeProvider };
            Interlocked.CompareExchange(ref _sessionManager, sm, null);
            return _sessionManager;
        }
    }

    public bool DeadLetteringOnMessageExpiration { get; set; }

    public TimeSpan DefaultMessageTimeToLive { get; set; } = TimeSpan.MaxValue;

    /// <summary>
    /// Clock for message expiry. Taken from the namespace; settable so tests can move time on.
    /// </summary>
    public TimeProvider TimeProvider { get; set; } = TimeProvider.System;

    public bool EnablePartitioning { get; set; } = false;

    public bool EnableExpress { get; set; } = false;

    public bool EnableBatchedOperations { get; set; } = true;

    public long MaxSizeInMegabytes { get; set; } = 1024L;

    public string? ForwardTo { get; set; }

    public string? ForwardDeadLetteredMessagesTo { get; set; }

    /// <summary>
    /// Real Service Bus refuses receivers and browsers on an entity that auto-forwards. That
    /// includes the dead-letter queue of an entity that forwards its dead-lettered messages.
    /// </summary>
    internal bool AutoForwards =>
        ForwardTo is not null || _deadLetterParent?.ForwardDeadLetteredMessagesTo is not null;

    public TimeSpan? AutoDeleteOnIdle { get; set; }

    public bool RequiresDuplicateDetection { get; set; } = false;

    public TimeSpan DuplicateDetectionHistoryTimeWindow { get; set; } = TimeSpan.FromMinutes(10);

    public string? UserMetadata { get; set; }

    private volatile EntityStatus _status;

    /// <summary>
    /// The entity's own status: the queue's, or for a subscription's queue the subscription's. Changing it
    /// closes receivers it now refuses (see <see cref="StatusChanged"/>). A dead-letter queue follows its parent.
    /// </summary>
    public EntityStatus Status
    {
        get => _deadLetterParent?.Status ?? _status;
        set
        {
            if (_status == value)
                return;
            _status = value;
            NotifyStatusChanged();
        }
    }

    /// <summary>The topic a subscription's queue belongs to; its <c>Disabled</c> status disables the subscription too.</summary>
    internal TopicEntity? Topic { get; set; }

    /// <summary>The queue whose dead-letter queue this is, or null.</summary>
    internal QueueEntity? DeadLetterParent => _deadLetterParent;

    /// <summary>Whether a subscription's queue (or its dead-letter queue).</summary>
    internal bool IsSubscription => (DeadLetterParent ?? this).Topic is not null;

    /// <summary>Real Service Bus refuses sends to a queue that is <c>Disabled</c> or <c>SendDisabled</c>.</summary>
    public bool IsSendDisabled => _deadLetterParent is null && _status.BlocksSend();

    /// <summary>
    /// Receives (and settlement, lock renewal, browsing a queue) are refused when the entity is <c>Disabled</c> or
    /// <c>ReceiveDisabled</c>, when its parent is (for a dead-letter queue), or when a subscription's topic is <c>Disabled</c>.
    /// </summary>
    public bool IsReceiveDisabled =>
        _deadLetterParent is { } parent
            ? parent.IsReceiveDisabled
            : _status.BlocksReceive() || Topic?.Status == EntityStatus.Disabled;

    /// <summary>Raised when this entity's effective status may have changed (its own, its parent's or its topic's).</summary>
    internal event Action? StatusChanged;

    internal void NotifyStatusChanged()
    {
        StatusChanged?.Invoke();
        _deadLetterQueue?.NotifyStatusChanged();
    }

    /// <summary>
    /// The entity's name as Service Bus writes it in errors raised on an open link or a management request:
    /// <c>{namespace}:Queue:{queue}</c> or <c>{namespace}:Topic:{topic}|{subscription}</c>.
    /// </summary>
    internal string TrackingName
    {
        get
        {
            var owner = DeadLetterParent ?? this;
            var ns = owner._namespace?.Name ?? owner._namespaceName ?? "default";
            const string separator = "/Subscriptions/";
            var at = owner.Name.LastIndexOf(separator, StringComparison.OrdinalIgnoreCase);
            return owner.Topic is not null && at > 0
                ? $"{ns}:Topic:{owner.Name[..at]}|{owner.Name[(at + separator.Length)..]}"
                : $"{ns}:Queue:{owner.Name}";
        }
    }

    /// <summary>Azure's text for a refused receive-side operation on an open link or a management request.</summary>
    internal string ReceiveDisabledMessage =>
        (DeadLetterParent ?? this)._status == EntityStatus.ReceiveDisabled
            ? $"Messaging entity '{TrackingName}' is currently disabled for Receive operations."
            : $"Messaging entity '{TrackingName}' is currently disabled.";

    /// <summary>Throws <see cref="EntityDisabledException"/> when receive-side operations are refused.</summary>
    internal void ThrowIfReceiveDisabled()
    {
        if (IsReceiveDisabled)
            throw new EntityDisabledException(ReceiveDisabledMessage);
    }

    /// <summary>
    /// Approximate count of messages currently in the queue.
    /// </summary>
    public int MessageCount => _messageCount;

    /// <summary>
    /// Messages waiting for delivery plus those locked by a receiver. Mirrors Service Bus's
    /// <c>ActiveMessageCount</c>, which keeps counting a message until it is settled.
    /// </summary>
    public int ActiveMessageCount => _messageCount + _pending.Count;

    /// <summary>
    /// Total messages that have passed through this queue (active + consumed + dead-lettered).
    /// Used by the dashboard to show queues that have had any activity.
    /// </summary>
    public int TotalMessageCount => _totalMessageCount;

    /// <summary>
    /// Number of messages completed on this queue.
    /// </summary>
    public int ConsumedCount => _consumedCount;

    /// <summary>
    /// Number of messages dropped on this queue because their time-to-live passed (those
    /// dead-lettered on expiry count as dead-lettered instead).
    /// </summary>
    public int ExpiredCount => _expiredCount;

    // ForwardTo is resolved by name on every delivery, so the target can be created after this
    // entity, or deleted and recreated, without re-wiring.
    internal void SetNamespace(NamespaceContext ns)
    {
        _namespace = ns;
        TimeProvider = ns.TimeProvider;
    }

    public void SetEventBus(MessageEventBus bus, string namespaceName, string entityName)
    {
        _eventBus = bus;
        _namespaceName = namespaceName;
        _entityName = entityName;
    }

    /// <summary>Makes a subscription's queue report its topic and subscription in telemetry.</summary>
    internal void SetTelemetryIdentity(string topicName, string subscriptionName)
    {
        _telemetryTopic = topicName;
        _telemetrySubscription = subscriptionName;
    }

    /// <summary>
    /// How this queue names itself in spans and metrics. A dead-letter queue has no namespace of
    /// its own, so it reports its parent's.
    /// </summary>
    internal TelemetryEntity TelemetryEntity =>
        new((_namespace ?? _deadLetterParent?._namespace)?.Name ?? _namespaceName ?? _deadLetterParent?._namespaceName,
            _telemetryTopic ?? Name, _telemetrySubscription);

    /// <summary>Messages deferred on this queue and not yet received by sequence number.</summary>
    internal int DeferredMessageCount => _deferredBySequence.Count;

    /// <summary>The dead-letter queue if it has been created; unlike <see cref="DeadLetterQueue"/>, never creates it.</summary>
    internal QueueEntity? ExistingDeadLetterQueue => _isDeadLetterQueue ? null : _deadLetterQueue;

    /// <summary>
    /// The dead-letter queue for this entity. Created lazily.
    /// If this instance is already a dead-letter queue, returns itself.
    /// </summary>
    public QueueEntity DeadLetterQueue
    {
        get
        {
            if (_isDeadLetterQueue)
                return this;

            if (_deadLetterQueue is not null)
                return _deadLetterQueue;

            var dlq = new QueueEntity($"{Name}/$deadletterqueue", isDeadLetterQueue: true) { _deadLetterParent = this };
            if (Interlocked.CompareExchange(ref _deadLetterQueue, dlq, null) != null)
                dlq.Dispose(); // lost the race — dispose the duplicate (has a Timer)
            return _deadLetterQueue;
        }
    }

    // --- Operations ---

    /// <summary>
    /// Enqueues a message, assigning a lock token if one is not already set.
    /// When duplicate detection is enabled, silently drops messages with a
    /// MessageId that was seen within the <see cref="DuplicateDetectionHistoryTimeWindow"/>.
    /// </summary>
    public void Enqueue(BrokeredMessage message)
    {
        StampExpiry(message);

        if (RequiresSession && string.IsNullOrEmpty(message.SessionId))
            throw new SessionRequiredException(Name);

        if (IsDuplicate(message))
            return;

        if (RequiresSession)
        {
            // Assign sequence number and lock token BEFORE enqueuing to the
            // SessionManager so the PriorityQueue can order by SequenceNumber.
            // Clone() resets SequenceNumber to 0, so messages arriving via
            // topic subscription forwarding need a fresh one here.
            message.LockToken ??= Guid.NewGuid().ToString();
            if (message.SequenceNumber == 0)
                message.SequenceNumber = Interlocked.Increment(ref _sequenceNumber);

            // Add the message to _allMessages before handing it to receivers. A receiver can complete
            // it right away, and completing removes it from _allMessages; if it were added after,
            // it would stay there and peek as an active message forever.
            _allMessages[message.LockToken!] = message;
            Interlocked.Increment(ref _messageCount);
            message.MarkAvailable(this);
            Sessions!.Enqueue(message);
            Interlocked.Increment(ref _totalMessageCount);
            PublishEnqueued(message);
            return;
        }

        if (ForwardTo is not null && _namespace is not null)
        {
            _namespace.Forward(this, message);
            return;
        }

        message.LockToken ??= Guid.NewGuid().ToString();
        // Ensure every message has a unique sequence number — the Azure SDK uses this
        // as the transport message ID for deduplication. Clone() resets SequenceNumber
        // to 0, so messages arriving via topic subscription forwarding need a fresh one.
        if (message.SequenceNumber == 0)
            message.SequenceNumber = Interlocked.Increment(ref _sequenceNumber);
        // Add to _allMessages before writing to the channel, for the same reason as with sessions above.
        _allMessages[message.LockToken!] = message;
        Interlocked.Increment(ref _messageCount);
        message.MarkAvailable(this);
        _channel.Writer.TryWrite(message);
        Interlocked.Increment(ref _totalMessageCount);
        PublishEnqueued(message);
    }

    /// <summary>
    /// Gives <paramref name="message"/> this queue's next sequence number now, so subscription filters can read
    /// <c>sys.SequenceNumber</c> as they can on Azure. <see cref="Enqueue"/> keeps a number that is already set.
    /// </summary>
    internal void AssignSequenceNumber(BrokeredMessage message)
    {
        if (message.SequenceNumber == 0)
            message.SequenceNumber = Interlocked.Increment(ref _sequenceNumber);
    }

    // Real Service Bus caps a message's time-to-live at the entity default (a message without one
    // gets the default) and counts it from the enqueue time. Dead-letter queues never expire messages.
    private void StampExpiry(BrokeredMessage message)
    {
        if (_isDeadLetterQueue)
        {
            message.ExpiresAtUtc = DateTimeOffset.MaxValue;
            return;
        }

        var ttl = message.EffectiveTimeToLive < DefaultMessageTimeToLive
            ? message.EffectiveTimeToLive
            : DefaultMessageTimeToLive;
        message.EffectiveTimeToLive = ttl;
        message.ExpiresAtUtc = BrokeredMessage.AddSaturating(message.EnqueuedTimeUtc, ttl);
    }

    // For messages the broker itself refuses on the way in. Real Service Bus puts those it can't
    // auto-forward in the source's ordinary dead-letter queue, with only a reason, not in the
    // transfer dead-letter queue the docs describe. A message already dead-lettered once (forwarded
    // by ForwardDeadLetteredMessagesTo) keeps its description unless a new one is given.
    /// <param name="source">
    /// Set on dead-letters the service raises itself (Azure uses <c>FilteringEngine</c> for rule failures). Azure
    /// reports it as a <c>DeadLetterSource</c> application property; the dead-letter-source annotation is reserved
    /// for messages forwarded out of a dead-letter queue.
    /// </param>
    internal void DeadLetterOnArrival(BrokeredMessage message, string reason, string? description = null, string? source = null)
    {
        message.DeadLetterReason = reason;
        if (description is not null)
            message.DeadLetterErrorDescription = description;
        if (source is not null)
            message.ApplicationProperties["DeadLetterSource"] = source;
        message.LockToken = null;
        message.State = MessageState.Active;

        _eventBus?.Publish(new MessageEvent(
            MessageEventType.DeadLettered, _namespaceName ?? "", _entityName ?? "",
            message.MessageId, message.SequenceNumber, message.ContentType,
            null, null, DateTimeOffset.UtcNow));
        RecordDeadLettered(message, DeadLetterCause.OnArrival);

        DeadLetterQueue.Enqueue(message);
    }

    private void PublishEnqueued(BrokeredMessage message)
    {
        if (_eventBus is null) return;
        _eventBus.Publish(new MessageEvent(
            MessageEventType.Enqueued, _namespaceName ?? "", _entityName ?? "",
            message.MessageId, message.SequenceNumber, message.ContentType,
            TruncateBody(message), ExtractScalars(message),
            DateTimeOffset.UtcNow,
            // Snapshot so a later properties-to-modify on abandon/defer can't mutate what the
            // dashboard already received.
            ApplicationProperties: message.ApplicationProperties.Count > 0
                ? new Dictionary<string, object>(message.ApplicationProperties)
                : null,
            Subject: message.Subject,
            CorrelationId: message.CorrelationId));
    }

    /// <summary>
    /// Re-enqueues a message that was previously dequeued (lock expiry or abandon).
    /// Unlike <see cref="Enqueue"/>, this does NOT fire an SSE event because the message
    /// is not new — it is returning to the queue. Firing Enqueued here would cause the
    /// dashboard's local SSE-driven counters to drift upward on every redelivery cycle.
    /// Writes to <see cref="_redeliveryChannel"/> so that re-enqueued messages are
    /// delivered before newly published ones, matching real ASB behavior.
    /// </summary>
    private void ReEnqueue(BrokeredMessage message, bool immediate = false)
    {
        message.LockToken ??= Guid.NewGuid().ToString();
        if (message.SequenceNumber == 0)
            message.SequenceNumber = Interlocked.Increment(ref _sequenceNumber);

        _allMessages[message.LockToken!] = message;
        Interlocked.Increment(ref _messageCount);

        // Delay redelivery by 1 second to match real Azure Service Bus behavior.
        // In real ASB, network round-trip latency naturally separates the consumer's
        // completion of the faulted dispatch from the redelivered message arriving.
        // Without this delay, the emulator's in-process redelivery races with
        // MassTransit's ConsumerAgent cleanup, causing spurious R-DUPE detection.
        if (immediate)
            MakeAvailable(message);
        else
            _ = DelayedReEnqueue(message);
    }

    private async Task DelayedReEnqueue(BrokeredMessage message)
    {
        await Task.Delay(TimeSpan.FromSeconds(1));
        MakeAvailable(message);
    }

    private void MakeAvailable(BrokeredMessage message)
    {
        message.MarkAvailable(this);
        if (RequiresSession)
            Sessions!.Enqueue(message);
        else
            _redeliveryChannel.Writer.TryWrite(message);
    }

    private bool IsDuplicate(BrokeredMessage message) =>
        RequiresDuplicateDetection &&
        !_duplicateHistory.TryRecord(message.MessageId, DuplicateDetectionHistoryTimeWindow, TimeProvider.GetUtcNow());

    /// <summary>
    /// Asynchronously dequeues the next message, incrementing its delivery count
    /// and tracking it in the pending dictionary. Redeliveries take priority.
    /// </summary>
    public async ValueTask<BrokeredMessage> DequeueAsync(CancellationToken cancellationToken = default)
    {
        while (true)
        {
            if (TryDequeueImmediate() is { } message)
                return message;

            if (!await WaitToReadAsync(cancellationToken).ConfigureAwait(false))
                cancellationToken.ThrowIfCancellationRequested();
        }
    }

    /// <summary>
    /// Non-blocking attempt to dequeue the next message of <paramref name="session"/> on this
    /// session-enabled queue. The message is locked, tracked as pending and counted exactly like
    /// a non-session dequeue. Returns <see langword="false"/> if the session has no messages.
    /// </summary>
    public bool TryDequeueFromSession(SessionState session, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out BrokeredMessage? message)
    {
        while (session.TryDequeue(out message) && message is not null)
        {
            if (!TryTakeForDelivery(message))
                continue;

            BeginDelivery(message);
            return true;
        }

        message = null;
        return false;
    }

    /// <summary>
    /// Claims a message just read from the channel or a session. Returns <see langword="false"/>
    /// when the expiry sweep already took it, or when it has expired, in which case it is expired
    /// here: real Service Bus never hands an expired message to a receiver.
    /// </summary>
    private bool TryTakeForDelivery(BrokeredMessage message)
    {
        if (!message.TryClaim(this))
            return false;

        if (message.IsExpired(TimeProvider.GetUtcNow()))
        {
            Expire(message);
            return false;
        }

        return true;
    }

    /// <summary>
    /// Expires a claimed message that was waiting in the queue: dead-letters it with the reason
    /// real Service Bus uses when <see cref="DeadLetteringOnMessageExpiration"/> is set, otherwise
    /// drops it. Dead-lettering goes through <see cref="MoveToDeadLetterQueue"/>, so
    /// <see cref="ForwardDeadLetteredMessagesTo"/> applies.
    /// </summary>
    private void Expire(BrokeredMessage message)
    {
        Interlocked.Decrement(ref _messageCount);
        SettleExpired(message);
    }

    private void SettleExpired(BrokeredMessage message)
    {
        var lockToken = message.LockToken!;

        if (DeadLetteringOnMessageExpiration)
        {
            MoveToDeadLetterQueue(lockToken, message, ExpiredDeadLetterReason, ExpiredDeadLetterDescription, DeadLetterCause.Expired);
            return;
        }

        RecordSettled(lockToken, message, MessageState.Expired);
        Interlocked.Increment(ref _expiredCount);
        BrokerTelemetry.Count(BrokerTelemetry.MessagesExpired, TelemetryEntity);
        _eventBus?.Publish(new MessageEvent(
            MessageEventType.Expired, _namespaceName ?? "", _entityName ?? "",
            message.MessageId, message.SequenceNumber, message.ContentType,
            null, null, DateTimeOffset.UtcNow));
    }

    /// <summary>
    /// Expires every waiting message whose time-to-live has passed and returns how many it
    /// expired. Locked messages are left alone, as in real Service Bus: they expire once they're
    /// abandoned or released or their lock lapses. Dead-letter queues never expire messages.
    /// </summary>
    public int ExpireMessages()
    {
        if (_isDeadLetterQueue)
            return 0;

        var now = TimeProvider.GetUtcNow();
        var expired = 0;
        foreach (var message in _allMessages.Values)
        {
            if (!message.IsExpired(now))
                continue;

            try
            {
                // Locked messages and those waiting out a redelivery delay aren't available,
                // so the claim fails for them.
                if (!message.TryClaim(this))
                    continue;

                if (RequiresSession)
                    Sessions!.TryRemove(message);

                Expire(message);
                expired++;
            }
            catch (Exception ex)
            {
                Log.LogWarning(ex, "Could not expire message {MessageId} (seq {SequenceNumber}) on '{Queue}'.",
                    message.MessageId, message.SequenceNumber, Name);
            }
        }

        return expired;
    }

    /// <summary>
    /// Marks a message that has just left the queue as delivered: starts its lock, bumps its
    /// delivery count, moves it to pending and takes it out of <see cref="MessageCount"/>.
    /// </summary>
    private void BeginDelivery(BrokeredMessage message)
    {
        Interlocked.Decrement(ref _messageCount);
        message.IncrementDeliveryCount();
        message.LockedUntil = LockDeadline.Next(message.LockedUntil, LockDuration);
        TrackPending(message);
    }

    /// <summary>
    /// Non-blocking attempt to dequeue the next message. Returns null if nothing is available.
    /// Re-enqueued messages (abandon / lock expiry) are delivered before newly published ones,
    /// matching real Azure Service Bus behavior.
    /// </summary>
    public BrokeredMessage? TryDequeueImmediate()
    {
        while (_redeliveryChannel.Reader.TryRead(out var message) || _channel.Reader.TryRead(out message))
        {
            if (!TryTakeForDelivery(message))
                continue;

            BeginDelivery(message);
            return message;
        }

        return null;
    }

    /// <summary>
    /// Waits asynchronously until a message is available in either the redelivery
    /// or normal channel. Used by the message pump to avoid busy-polling.
    /// </summary>
    public async ValueTask<bool> WaitToReadAsync(CancellationToken ct = default)
    {
        var redelivery = _redeliveryChannel.Reader.WaitToReadAsync(ct).AsTask();
        var normal = _channel.Reader.WaitToReadAsync(ct).AsTask();
        await Task.WhenAny(redelivery, normal);
        return !ct.IsCancellationRequested;
    }

    /// <summary>
    /// Adds a message to the pending (locked) dictionary by its lock token.
    /// </summary>
    public void TrackPending(BrokeredMessage message)
    {
        if (message.LockToken is not null)
            _pending[message.LockToken] = message;
    }

    /// <summary>
    /// Returns whether a settlement against <paramref name="lockToken"/> would currently
    /// succeed: the message is still pending and its lock (for a session queue, its session's
    /// lock) has not expired, or a transaction holds it.
    /// </summary>
    public bool IsLockValid(string lockToken) =>
        _pending.TryGetValue(lockToken, out var message)
        && (IsHeldForTransaction(lockToken) || !IsLockExpired(message));

    /// <summary>
    /// Checks the lock for a settlement buffered in a transaction and, if it holds, keeps the
    /// message for the transaction until <see cref="ReleaseTransactionHold"/>: the sweep leaves it
    /// alone and the eventual settlement ignores the lock's expiry. Real Service Bus checks the
    /// lock when the transactional disposition arrives, not at commit.
    /// </summary>
    public bool TryHoldForTransaction(string lockToken)
    {
        // Hold first, then check, so a concurrent sweep either sees the hold or we see the sweep.
        _transactionHolds[lockToken] = DateTimeOffset.UtcNow;
        if (_pending.TryGetValue(lockToken, out var message) && !IsLockExpired(message))
            return true;
        _transactionHolds.TryRemove(lockToken, out _);
        return false;
    }

    public void ReleaseTransactionHold(string lockToken) => _transactionHolds.TryRemove(lockToken, out _);

    private bool IsHeldForTransaction(string lockToken)
    {
        if (!_transactionHolds.TryGetValue(lockToken, out var since))
            return false;
        if (DateTimeOffset.UtcNow - since < TransactionTimeout)
            return true;
        _transactionHolds.TryRemove(lockToken, out _);
        return false;
    }

    /// <summary>
    /// Whether a pending message's lock has run out. On a session queue the session lock governs
    /// every message in the session, as on real Service Bus.
    /// </summary>
    private bool IsLockExpired(BrokeredMessage message)
    {
        if (RequiresSession)
            return message.SessionId is null || Sessions?.IsSessionLocked(message.SessionId) != true;
        return message.LockedUntil != default && DateTimeOffset.UtcNow > message.LockedUntil;
    }

    private MessageLockLostException LockLost(string lockToken) =>
        RequiresSession ? new SessionLockLostException(lockToken) : new MessageLockLostException(lockToken);

    /// <summary>
    /// Takes a pending message for settlement. Real Service Bus refuses to complete, dead-letter
    /// or defer a message whose lock has expired or that it doesn't know (already settled, or
    /// lock token never issued), with message-lock-lost (session-lock-lost on a session queue).
    /// An expired message goes straight back to the queue — no need to wait for the sweep.
    /// An abandon is <paramref name="lenient"/>: Azure accepts it after the lock has run out,
    /// since the message is going back to the queue either way, so it returns null instead.
    /// Not on a session queue, though: there a lost session lock refuses every settlement.
    /// </summary>
    /// <param name="disposition">The settlement, for the span of a refused one.</param>
    private BrokeredMessage? TakeForSettlement(string disposition, string lockToken, bool lenient = false)
    {
        lenient &= !RequiresSession;
        if (!_pending.TryRemove(lockToken, out var message))
            return lenient ? null : throw Refused(disposition, lockToken, null);

        if (!IsHeldForTransaction(lockToken) && IsLockExpired(message))
        {
            ReEnqueueExpired(lockToken, message);
            return lenient ? null : throw Refused(disposition, lockToken, message);
        }

        return message;
    }

    /// <summary>
    /// A refused settlement still gets its settle span, failed with the lock-lost error the
    /// client receives (and parented on the message's trace when the message is known).
    /// </summary>
    private MessageLockLostException Refused(string disposition, string lockToken, BrokeredMessage? message)
    {
        var error = LockLost(lockToken);
        using var activity = StartSettleActivity(disposition, message);
        BrokerTelemetry.SetError(activity, error);
        return error;
    }

    /// <summary>
    /// A deferred message (fetched by sequence number) that is settled for good leaves the
    /// deferred set; it used to linger there and stay receivable after being completed.
    /// </summary>
    private void LeaveDeferred(BrokeredMessage message)
    {
        if (message.State == MessageState.Deferred)
            _deferredBySequence.TryRemove(message.SequenceNumber, out _);
    }

    /// <summary>
    /// Completes a message, removing it from the pending dictionary.
    /// Throws <see cref="MessageLockLostException"/> (<see cref="SessionLockLostException"/> on a
    /// session queue) if the lock has expired or the lock token is unknown.
    /// </summary>
    public void Complete(string lockToken)
    {
        var message = TakeForSettlement("complete", lockToken)!;
        LeaveDeferred(message);
        using var activity = StartSettleActivity("complete", message);

        RecordSettled(lockToken, message, MessageState.Consumed);
        Interlocked.Increment(ref _consumedCount);
        BrokerTelemetry.Count(BrokerTelemetry.MessagesCompleted, TelemetryEntity);

        _eventBus?.Publish(new MessageEvent(
            MessageEventType.Completed, _namespaceName ?? "", _entityName ?? "",
            message.MessageId, message.SequenceNumber, message.ContentType,
            null, null, DateTimeOffset.UtcNow));
    }

    /// <summary>
    /// Abandons a message. If delivery count has reached <see cref="MaxDeliveryCount"/>,
    /// the message is moved to the dead-letter queue; otherwise it is re-enqueued.
    /// </summary>
    public void Abandon(string lockToken) => Abandon(lockToken, null);

    /// <summary>
    /// Abandons a pending message, optionally merging the supplied properties into
    /// the message's ApplicationProperties before re-delivery. Used by the SDK's
    /// AbandonMessageAsync(message, propertiesToModify) overload.
    /// </summary>
    public void Abandon(string lockToken, IDictionary<string, object>? propertiesToModify)
    {
        if (TakeForSettlement("abandon", lockToken, lenient: true) is not { } message)
            return;

        using var activity = StartSettleActivity("abandon", message);

        if (propertiesToModify is not null)
        {
            foreach (var kvp in propertiesToModify)
                message.ApplicationProperties[kvp.Key] = kvp.Value;
        }

        _eventBus?.Publish(new MessageEvent(
            MessageEventType.Abandoned, _namespaceName ?? "", _entityName ?? "",
            message.MessageId, message.SequenceNumber, message.ContentType,
            null, null, DateTimeOffset.UtcNow));
        BrokerTelemetry.Count(BrokerTelemetry.MessagesAbandoned, TelemetryEntity);

        // An abandoned deferred message stays deferred, fetchable by sequence number.
        if (message.State == MessageState.Deferred)
            return;

        if (message.DeliveryCount >= MaxDeliveryCount)
        {
            MoveToDeadLetterQueue(lockToken, message, "MaxDeliveryCountExceeded",
                $"Message could not be consumed after {MaxDeliveryCount} delivery attempts.", DeadLetterCause.MaxDeliveryCount);
        }
        else
        {
            // Remove old _allMessages entry — ReEnqueue will create a new one with fresh lock token.
            _allMessages.TryRemove(lockToken, out _);
            // Assign a fresh lock token so the re-delivered message gets a unique AMQP
            // delivery tag. The Azure SDK tracks pending disposition operations by lock
            // token (delivery tag); reusing the old token causes
            // "A pending operation with the same identifier already exists" when the
            // client tries to settle the re-delivered message.
            message.LockToken = null;
            ReEnqueue(message);
        }
    }

    /// <summary>
    /// Returns a pending message that the client never handed to the application (AMQP
    /// <c>released</c> outcome) to the queue straight away, without counting the delivery.
    /// </summary>
    /// <remarks>
    /// AMQP 1.0 (3.4.4) defines released as "not (and will not be) acted upon"; only a
    /// <c>modified</c> outcome with delivery-failed counts as a failed delivery. The Azure SDK
    /// sends released for messages that reached an idle receiver link, which is why it must
    /// neither wait out <see cref="Abandon(string)"/>'s redelivery delay nor creep towards
    /// <see cref="MaxDeliveryCount"/>: a message bouncing off a few idle links (for example a
    /// framework's undisposed purge receivers) otherwise arrives seconds late or dead-letters.
    /// The SDK's own AbandonMessageAsync sends <c>modified</c> and still goes through Abandon.
    /// </remarks>
    public void Release(string lockToken)
    {
        if (TakeForSettlement("release", lockToken, lenient: true) is not { } message)
            return;

        using var activity = StartSettleActivity("release", message);
        message.DecrementDeliveryCount();
        if (message.State == MessageState.Deferred)
            return;

        _eventBus?.Publish(new MessageEvent(
            MessageEventType.Abandoned, _namespaceName ?? "", _entityName ?? "",
            message.MessageId, message.SequenceNumber, message.ContentType,
            null, null, DateTimeOffset.UtcNow));
        BrokerTelemetry.Count(BrokerTelemetry.MessagesReleased, TelemetryEntity);

        _allMessages.TryRemove(lockToken, out _);
        // Fresh lock token for a distinct delivery tag, as in Abandon.
        message.LockToken = null;
        ReEnqueue(message, immediate: true);
    }

    /// <summary>
    /// Moves a pending message to the dead-letter queue with the given reason and description.
    /// </summary>
    public void DeadLetter(string lockToken, string? reason, string? description) =>
        DeadLetter(lockToken, reason, description, null);

    /// <summary>
    /// Moves a pending message to the dead-letter queue with the given reason, description,
    /// and optional properties to merge into ApplicationProperties.
    /// </summary>
    public void DeadLetter(string lockToken, string? reason, string? description, IDictionary<string, object>? propertiesToModify)
    {
        var message = TakeForSettlement("dead_letter", lockToken)!;
        LeaveDeferred(message);

        if (propertiesToModify is not null)
        {
            foreach (var kvp in propertiesToModify)
            {
                // Standard Service Bus convention: dead-letter reason/description can be
                // supplied via either the reason/description args or as well-known property
                // keys on properties-to-modify.
                if (kvp.Key == "DeadLetterReason" && reason is null)
                    reason = kvp.Value?.ToString();
                else if (kvp.Key == "DeadLetterErrorDescription" && description is null)
                    description = kvp.Value?.ToString();
                else if (kvp.Value is not null)
                    message.ApplicationProperties[kvp.Key] = kvp.Value;
            }
        }

        using var activity = StartSettleActivity("dead_letter", message);
        if (reason is not null)
            activity?.SetTag(AlmostServiceBusDiagnostics.Tags.DeadLetterReason, reason);
        MoveToDeadLetterQueue(lockToken, message, reason, description, DeadLetterCause.Client);
    }

    /// <summary>
    /// Takes a settled message out of the live map and keeps a snapshot of it in the bounded
    /// recent-history ring so the dashboard can still show it. Previously settled messages
    /// stayed in <see cref="_allMessages"/> forever, so a busy queue grew without limit and
    /// every dashboard poll walked the whole history.
    /// </summary>
    /// <remarks>
    /// The history holds a <em>copy</em>. A dead-lettered message goes on to live in the
    /// dead-letter queue, where it must be <see cref="MessageState.Active"/> to be peekable;
    /// stamping <see cref="MessageState.DeadLettered"/> on the shared object made explicitly
    /// dead-lettered messages invisible to both the dashboard's DLQ view and the SDK's
    /// dead-letter peek.
    /// </remarks>
    private void RecordSettled(string lockToken, BrokeredMessage message, MessageState state)
    {
        _allMessages.TryRemove(lockToken, out _);

        _recentSettled.Enqueue(HistorySnapshot(message, state));
        while (_recentSettled.Count > RecentSettledCapacity && _recentSettled.TryDequeue(out _))
        {
        }
    }

    private static BrokeredMessage HistorySnapshot(BrokeredMessage message, MessageState state) => new()
    {
        State = state,
        MessageId = message.MessageId,
        Body = message.Body,
        ContentType = message.ContentType,
        CorrelationId = message.CorrelationId,
        SessionId = message.SessionId,
        PartitionKey = message.PartitionKey,
        Subject = message.Subject,
        ReplyTo = message.ReplyTo,
        ReplyToSessionId = message.ReplyToSessionId,
        To = message.To,
        ScheduledEnqueueTimeUtc = message.ScheduledEnqueueTimeUtc,
        TimeToLive = message.TimeToLive,
        ApplicationProperties = new Dictionary<string, object>(message.ApplicationProperties),
        SequenceNumber = message.SequenceNumber,
        DeliveryCount = message.DeliveryCount,
        DeadLetterReason = message.DeadLetterReason,
        DeadLetterErrorDescription = message.DeadLetterErrorDescription,
        DeadLetterSource = message.DeadLetterSource,
        EnqueuedTimeUtc = message.EnqueuedTimeUtc,
        LockToken = message.LockToken,
    };

    /// <summary>
    /// Single exit for every path that dead-letters a pending message (explicit dead-letter,
    /// abandon past <see cref="MaxDeliveryCount"/>, lock-expiry sweep past the limit): stamps
    /// the reason, records the message in this queue's history, and enqueues it — still
    /// <see cref="MessageState.Active"/> — in the dead-letter queue, or in
    /// <see cref="ForwardDeadLetteredMessagesTo"/> when that is set and can take it.
    /// </summary>
    private void MoveToDeadLetterQueue(string lockToken, BrokeredMessage message, string? reason, string? description, string cause)
    {
        message.DeadLetterReason = reason;
        message.DeadLetterErrorDescription = description;

        RecordSettled(lockToken, message, MessageState.DeadLettered);

        _eventBus?.Publish(new MessageEvent(
            MessageEventType.DeadLettered, _namespaceName ?? "", _entityName ?? "",
            message.MessageId, message.SequenceNumber, message.ContentType,
            null, null, DateTimeOffset.UtcNow));
        RecordDeadLettered(message, cause);

        // Moving a message to the DLQ creates a new delivery in a different queue.
        // Reusing the old lock token can collide with an in-flight settlement for the
        // original delivery in Azure SDK clients ("A pending operation with the same
        // identifier already exists"), so force the DLQ enqueue to assign a fresh token.
        message.LockToken = null;
        message.State = MessageState.Active;

        if (ForwardDeadLetteredMessagesTo is not null && _namespace is not null
            && _namespace.ForwardDeadLetter(this, message))
            return;

        DeadLetterQueue.Enqueue(message);
    }

    /// <summary>
    /// Defers a pending message — it stays in the queue but is no longer visible to
    /// regular receivers. The message can only be retrieved via
    /// ReceiveDeferred(sequenceNumber).
    /// </summary>
    public void Defer(string lockToken, IDictionary<string, object>? propertiesToModify = null)
    {
        var message = TakeForSettlement("defer", lockToken)!;

        using var activity = StartSettleActivity("defer", message);

        if (propertiesToModify is not null)
        {
            foreach (var kvp in propertiesToModify)
                message.ApplicationProperties[kvp.Key] = kvp.Value;
        }

        message.State = MessageState.Deferred;
        // Stash by SequenceNumber so the SDK can retrieve via ReceiveBySequenceNumber.
        _deferredBySequence[message.SequenceNumber] = message;
        // Also remove from the active _allMessages map (it's now in the deferred map).
        _allMessages.TryRemove(lockToken, out _);

        _eventBus?.Publish(new MessageEvent(
            MessageEventType.Deferred, _namespaceName ?? "", _entityName ?? "",
            message.MessageId, message.SequenceNumber, message.ContentType,
            null, null, DateTimeOffset.UtcNow));
        BrokerTelemetry.Count(BrokerTelemetry.MessagesDeferred, TelemetryEntity);
    }

    /// <summary>
    /// Starts the span for settling <paramref name="message"/> with <paramref name="disposition"/>
    /// (the semantic conventions' <c>messaging.servicebus.disposition_status</c> values, plus
    /// <c>release</c>), parented on the client's trace context on the message.
    /// </summary>
    private Activity? StartSettleActivity(string disposition, BrokeredMessage? message)
    {
        var activity = BrokerTelemetry.StartMessageActivity(disposition, "settle", ActivityKind.Server, TelemetryEntity, message);
        activity?.SetTag(AlmostServiceBusDiagnostics.Tags.DispositionStatus, disposition);
        return activity;
    }

    /// <summary>
    /// Records a message delivered to a receiver: the pumps call it once the transfer is sent,
    /// <see cref="ReceiveDeferred"/> when it hands a deferred message out.
    /// </summary>
    internal void RecordDelivered() => BrokerTelemetry.Count(BrokerTelemetry.MessagesDelivered, TelemetryEntity);

    private void RecordDeadLettered(BrokeredMessage message, string cause)
    {
        BrokerTelemetry.Count(BrokerTelemetry.MessagesDeadLettered, TelemetryEntity, AlmostServiceBusDiagnostics.Tags.DeadLetterCause, cause);
        // Only on the broker's own running span (a settle or publish): never annotate a caller's.
        if (BrokerTelemetry.CurrentBrokerSpan is not { } activity)
            return;
        activity.AddEvent(new ActivityEvent("dead_lettered", tags: new ActivityTagsCollection
        {
            [AlmostServiceBusDiagnostics.Tags.DeadLetterCause] = cause,
            [AlmostServiceBusDiagnostics.Tags.DeadLetterReason] = message.DeadLetterReason,
        }));
    }

    /// <summary>Values of <see cref="AlmostServiceBusDiagnostics.Tags.DeadLetterCause"/>.</summary>
    private static class DeadLetterCause
    {
        public const string Client = "client";
        public const string MaxDeliveryCount = "max_delivery_count";
        public const string Expired = "expired";
        public const string OnArrival = "on_arrival";
    }

    /// <summary>
    /// Retrieves a deferred message by its sequence number. Used by the SDK's
    /// ReceiveDeferredMessagesAsync. Returns null if no deferred message exists for
    /// the given sequence number.
    /// </summary>
    public BrokeredMessage? ReceiveDeferred(long sequenceNumber)
    {
        if (!_deferredBySequence.TryGetValue(sequenceNumber, out var msg))
            return null;

        // Real Service Bus doesn't sweep expired deferred messages, but the attempt to receive one
        // expires it and reports it as not found.
        if (msg.IsExpired(TimeProvider.GetUtcNow()))
        {
            if (_deferredBySequence.TryRemove(sequenceNumber, out var expired))
                SettleExpired(expired);
            return null;
        }

        // Stamp a fresh lock token and add to pending so the consumer can settle it.
        msg.LockToken = Guid.NewGuid().ToString();
        msg.LockedUntil = LockDeadline.Next(msg.LockedUntil, LockDuration);
        _pending[msg.LockToken] = msg;
        RecordDelivered();
        return msg;
    }

    /// <summary>
    /// Returns up to <paramref name="maxCount"/> active or deferred messages with
    /// SequenceNumber >= <paramref name="fromSequenceNumber"/>. Used by the SDK's
    /// PeekMessageAsync.
    /// </summary>
    public IEnumerable<BrokeredMessage> PeekFromSequence(long fromSequenceNumber, int maxCount, string? sessionFilter = null)
    {
        var candidates = new List<BrokeredMessage>();
        foreach (var msg in _allMessages.Values)
        {
            // Peek only returns messages that haven't been settled (Active state).
            // Consumed/DeadLettered messages are filtered out — they're either gone or
            // moved to the DLQ (which is a separate entity).
            if (msg.State != MessageState.Active) continue;
            if (msg.SequenceNumber < fromSequenceNumber) continue;
            if (sessionFilter is not null && msg.SessionId != sessionFilter) continue;
            candidates.Add(msg);
        }
        foreach (var msg in _deferredBySequence.Values)
        {
            if (msg.SequenceNumber < fromSequenceNumber) continue;
            if (sessionFilter is not null && msg.SessionId != sessionFilter) continue;
            candidates.Add(msg);
        }

        candidates.Sort((a, b) => a.SequenceNumber.CompareTo(b.SequenceNumber));
        return candidates.Take(maxCount);
    }

    /// <summary>
    /// Renews the lock on a pending message, extending <see cref="BrokeredMessage.LockedUntil"/>
    /// by <see cref="LockDuration"/>. Returns the new <see cref="BrokeredMessage.LockedUntil"/>
    /// time, or <see langword="null"/> if the message was not found in pending (it was
    /// completed, abandoned, or its lock was swept and re-enqueued under a new token).
    ///
    /// Race-safe: if <see cref="SweepExpiredLocks"/> runs concurrently and moves the
    /// message out of _pending (via ReEnqueueExpired, which sets LockToken=null before
    /// re-enqueueing), the final check catches it and returns null so the caller knows
    /// the renewal is invalid.
    /// </summary>
    public DateTimeOffset? RenewLock(string lockToken)
    {
        if (!_pending.TryGetValue(lockToken, out var message))
            return null;

        var newExpiry = LockDeadline.Next(message.LockedUntil, LockDuration);
        message.LockedUntil = newExpiry;

        // Race check: if the sweep concurrently re-enqueued this message between
        // our TryGetValue and our LockedUntil write, it will have cleared LockToken
        // (see ReEnqueueExpired → ReEnqueue). If the token no longer matches, our
        // renewal landed on a message that's no longer under this lock token.
        if (!string.Equals(message.LockToken, lockToken, StringComparison.Ordinal))
            return null;

        // Belt-and-braces: also confirm the message is still in _pending. If it was
        // removed (completed/abandoned/swept) after our TryGetValue, the renewal is void.
        if (!_pending.ContainsKey(lockToken))
            return null;

        return newExpiry;
    }

    /// <summary>
    /// Re-enqueues a message whose lock has expired, cleaning up the old _allMessages
    /// entry and respecting MaxDeliveryCount. A deferred message fetched by sequence number
    /// simply stays deferred. The old lock token is forgotten, so a late settlement against it
    /// fails with lock-lost.
    /// </summary>
    private void ReEnqueueExpired(string oldLockToken, BrokeredMessage message)
    {
        if (message.State == MessageState.Deferred)
            return;

        if (message.DeliveryCount >= MaxDeliveryCount)
        {
            MoveToDeadLetterQueue(oldLockToken, message, "MaxDeliveryCountExceeded",
                $"Message could not be consumed after {MaxDeliveryCount} delivery attempts.", DeadLetterCause.MaxDeliveryCount);
        }
        else
        {
            // Remove old dashboard entry — ReEnqueue will create a new one with fresh lock token.
            // A session message goes back at once: nobody holds the session (that is why its
            // lock lapsed), and a delayed return would let later messages overtake it.
            _allMessages.TryRemove(oldLockToken, out _);
            message.LockToken = null;
            ReEnqueue(message, immediate: RequiresSession);
        }
    }

    /// <summary>
    /// Reclaims pending (in-flight) messages for a specific session, re-enqueuing
    /// them to the session queue so the next receiver can process them. Called when
    /// a session receiver link closes (connection reset, timeout) to avoid messages
    /// being stuck in _pending until lock expiry.
    /// </summary>
    public void ReclaimPendingForSession(string sessionId)
    {
        var reclaimed = 0;
        foreach (var (lockToken, message) in _pending)
        {
            if (string.Equals(message.SessionId, sessionId, StringComparison.OrdinalIgnoreCase)
                && _pending.TryRemove(lockToken, out var removed))
            {
                _allMessages.TryRemove(lockToken, out _);
                removed.LockToken = null;
                // Immediately, before the new receiver's first dequeue, so the session keeps
                // its order: a delayed return let the session's next message overtake it.
                ReEnqueue(removed, immediate: true);
                reclaimed++;
            }
        }

        if (reclaimed > 0)
        {
            System.Diagnostics.Debug.WriteLine(
                $"[QUEUE] Reclaimed {reclaimed} pending messages for session '{sessionId}' on queue '{Name}'");
        }
    }

    /// <summary>
    /// Background sweep that returns expired-lock messages to the queue,
    /// matching real Azure Service Bus behavior where messages automatically
    /// become available after lock expiry even if the consumer never settles.
    /// For session queues, this catches orphaned messages whose session lock
    /// was released but whose individual message locks haven't been settled.
    /// </summary>
    private void SweepExpiredLocks()
    {
        var now = DateTimeOffset.UtcNow;
        // Grace period: don't re-enqueue immediately when a lock expires. Auto-renewal
        // requests from the SDK may be in flight, and under high CPU load the management
        // request processing can lag by a few seconds. Without a grace period, the sweep
        // races with auto-renewal: it re-enqueues a message whose consumer is still alive
        // and about to renew, causing R-DUPE cascades.
        //
        // The grace is 10% of LockDuration (e.g. 6s for 60s locks, 3s for 30s locks,
        // proportional for shorter test locks).
        var graceTicks = Math.Max(LockDuration.Ticks / 10, TimeSpan.FromMilliseconds(1).Ticks);
        var sweepThreshold = now - new TimeSpan(graceTicks);
        foreach (var (lockToken, message) in _pending)
        {
            if (message.LockedUntil == default || sweepThreshold <= message.LockedUntil)
                continue;

            // A settlement buffered in an open transaction holds the message until discharge.
            if (IsHeldForTransaction(lockToken))
                continue;

            // For session-enabled queues, the session lock governs message lifetime.
            // Only sweep messages whose session lock has ALSO expired or been released.
            // This matches real Azure Service Bus behavior where individual message
            // locks don't expire independently while the session is locked.
            if (RequiresSession && message.SessionId is not null
                && Sessions?.IsSessionLocked(message.SessionId) == true)
            {
                continue;
            }

            // Atomically remove from pending — if another thread already removed it
            // (e.g. Complete/Abandon), TryRemove returns false and we skip. A settlement that
            // loses the race finds the token gone and fails with lock-lost.
            if (!_pending.TryRemove(lockToken, out var expired))
                continue;

            // Re-check: RenewLock may have extended LockedUntil, or a transaction taken a hold,
            // between the expiry check above and the TryRemove. If so, put the message back —
            // re-enqueuing a renewed message causes duplicate delivery and permanent R-DUPE
            // cycles in MassTransit's ConsumerAgent tracking.
            if (expired.LockedUntil > DateTimeOffset.UtcNow || IsHeldForTransaction(lockToken))
            {
                _pending[lockToken] = expired;
                continue;
            }

            ReEnqueueExpired(lockToken, expired);
        }
    }

    /// <summary>
    /// Returns a snapshot of messages in the queue without removing them.
    /// Active messages are shown first, then most recent consumed/dead-lettered.
    /// </summary>
    /// <summary>
    /// Sessions with a message in this queue that is available, locked or deferred (scheduled messages live in
    /// the <see cref="ScheduledMessageProcessor"/>). Real Service Bus lists all of them.
    /// </summary>
    internal HashSet<string> LiveSessionIds()
    {
        var ids = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var message in _allMessages.Values.Concat(_deferredBySequence.Values))
        {
            if (!string.IsNullOrEmpty(message.SessionId))
                ids.Add(message.SessionId);
        }
        return ids;
    }

    public IReadOnlyList<BrokeredMessage> PeekMessages(int maxCount = 50)
    {
        // Show active messages first (by sequence number), then recent non-active ones.
        var active = new List<BrokeredMessage>();
        foreach (var m in _allMessages.Values)
        {
            if (m.State == MessageState.Active)
                active.Add(m);
        }

        var settled = _recentSettled.ToList();

        active.Sort((a, b) => a.SequenceNumber.CompareTo(b.SequenceNumber));
        settled.Reverse(); // newest first

        var result = new List<BrokeredMessage>(Math.Min(maxCount, active.Count + settled.Count));
        result.AddRange(active.Take(maxCount));
        if (result.Count < maxCount)
            result.AddRange(settled.Take(maxCount - result.Count));

        return result.AsReadOnly();
    }

    private static string? TruncateBody(BrokeredMessage message)
    {
        if (message.Body is null || message.Body.Length == 0) return null;
        var text = Encoding.UTF8.GetString(message.Body);
        return text.Length > 500 ? text[..500] : text;
    }

    private static Dictionary<string, object>? ExtractScalars(BrokeredMessage message)
    {
        try
        {
            if (message.Body is null || message.Body.Length == 0) return null;
            var doc = JsonDocument.Parse(message.Body);
            var root = doc.RootElement;
            if (root.TryGetProperty("message", out var inner))
                root = inner;
            var scalars = new Dictionary<string, object>();
            foreach (var prop in root.EnumerateObject())
            {
                if (prop.Value.ValueKind is JsonValueKind.String)
                    scalars[prop.Name] = prop.Value.GetString()!;
                else if (prop.Value.ValueKind is JsonValueKind.Number)
                    scalars[prop.Name] = prop.Value.GetDouble();
                else if (prop.Value.ValueKind is JsonValueKind.True or JsonValueKind.False)
                    scalars[prop.Name] = prop.Value.GetBoolean();
                if (scalars.Count >= 5) break;
            }
            return scalars.Count > 0 ? scalars : null;
        }
        catch { return null; }
    }
}

/// <summary>
/// Thrown when a settlement operation is attempted on a message whose lock has expired, or
/// whose lock token the queue doesn't know (already settled).
/// </summary>
public class MessageLockLostException : Exception
{
    public string LockToken { get; }

    /// <summary>The AMQP error condition real Service Bus reports for this failure.</summary>
    public virtual string ErrorCondition => "com.microsoft:message-lock-lost";

    public MessageLockLostException(string lockToken)
        : this(lockToken, "The lock supplied is invalid. Either the lock expired, or the message has already been removed from the queue.")
    {
    }

    protected MessageLockLostException(string lockToken, string message)
        : base(message)
    {
        LockToken = lockToken;
    }
}

/// <summary>
/// Thrown when a message on a session queue is settled after its session's lock was lost
/// (expired, or released when the session receiver closed).
/// </summary>
public sealed class SessionLockLostException : MessageLockLostException
{
    public override string ErrorCondition => "com.microsoft:session-lock-lost";

    public SessionLockLostException(string lockToken)
        : base(lockToken, "The session lock was lost. Request a new session receiver.")
    {
    }
}

// Real Service Bus refuses these with amqp:not-allowed, which the SDK surfaces as InvalidOperationException.
public sealed class SessionRequiredException : InvalidOperationException
{
    public SessionRequiredException(string entityName)
        : base($"Cannot send a message without a SessionId to session-required queue '{entityName}'.")
    {
    }
}
