using System.Collections.Concurrent;
using System.Diagnostics;
using AlmostServiceBus.Core.Diagnostics;

namespace AlmostServiceBus.Core.Broker;

/// <summary>
/// Represents a Service Bus topic that fans published messages out to all registered subscriptions.
/// </summary>
public sealed class TopicEntity
{
    private static readonly StringComparer SubscriptionKeyComparer = StringComparer.OrdinalIgnoreCase;

    private readonly ConcurrentDictionary<string, SubscriptionEntity> _subscriptions =
        new(SubscriptionKeyComparer);

    private MessageEventBus? _eventBus;
    private string? _namespaceName;
    private NamespaceContext? _namespace;
    private readonly DuplicateDetectionHistory _duplicateHistory = new();
    private TimeProvider _timeProvider = TimeProvider.System;

    public TopicEntity(string name)
    {
        Name = name;
    }

    /// <summary>
    /// Connects this topic's subscription queues to the dashboard event stream. A subscription's
    /// own queue (used when it has no ForwardTo) publishes under the entity path
    /// <c>{topic}/subscriptions/{subscription}</c>, which is how the dashboard addresses it.
    /// Applies to subscriptions added later as well as any that already exist.
    /// </summary>
    public void SetEventBus(MessageEventBus bus, string namespaceName)
    {
        _eventBus = bus;
        _namespaceName = namespaceName;
        foreach (var sub in _subscriptions.Values)
            Wire(sub);
    }

    internal void SetNamespace(NamespaceContext ns)
    {
        _namespace = ns;
        _timeProvider = ns.TimeProvider;
        foreach (var sub in _subscriptions.Values)
            Wire(sub);
    }

    private void Wire(SubscriptionEntity sub)
    {
        sub.Queue.Topic = this;
        if (_eventBus is not null)
            sub.Queue.SetEventBus(_eventBus, _namespaceName ?? "", $"{Name}/subscriptions/{sub.Name}");
        if (_namespace is not null)
            sub.Queue.SetNamespace(_namespace);
    }

    // --- Configuration ---

    public string Name { get; }

    public long MaxSizeInMegabytes { get; set; } = 1024L;

    public TimeSpan DefaultMessageTimeToLive { get; set; } = TimeSpan.MaxValue;

    public bool EnablePartitioning { get; set; } = false;

    public bool EnableExpress { get; set; } = false;

    public bool EnableBatchedOperations { get; set; } = true;

    public bool EnableSubscriptionPartitioning { get; set; } = false;

    public bool SupportOrdering { get; set; } = false;

    public TimeSpan? AutoDeleteOnIdle { get; set; }

    public bool RequiresDuplicateDetection { get; set; } = false;

    public TimeSpan DuplicateDetectionHistoryTimeWindow { get; set; } = TimeSpan.FromMinutes(10);

    public string? UserMetadata { get; set; }

    private volatile EntityStatus _status;

    /// <summary>
    /// <c>Disabled</c> and <c>SendDisabled</c> refuse publishes; <c>Disabled</c> also refuses every subscription's
    /// receivers. <c>ReceiveDisabled</c> is not a valid topic status (Azure refuses to set it).
    /// </summary>
    public EntityStatus Status
    {
        get => _status;
        set
        {
            if (_status == value)
                return;
            _status = value;
            foreach (var sub in _subscriptions.Values)
                sub.Queue.NotifyStatusChanged();
        }
    }

    public bool IsSendDisabled => _status.BlocksSend();

    // --- Subscription management ---

    /// <summary>
    /// Adds a new subscription with the given name, or returns the existing one if it already exists.
    /// </summary>
    public SubscriptionEntity AddSubscription(string name) =>
        _subscriptions.GetOrAdd(name, n =>
        {
            var sub = new SubscriptionEntity(n, Name);
            Wire(sub);
            return sub;
        });

    public SubscriptionEntity? GetSubscription(string name) =>
        _subscriptions.TryGetValue(name, out var sub) ? sub : null;

    public IReadOnlyCollection<SubscriptionEntity> GetSubscriptions() =>
        _subscriptions.Values.ToList();

    public bool RemoveSubscription(string name) =>
        _subscriptions.TryRemove(name, out _);

    // --- Publishing ---

    /// <summary>
    /// Publishes a message to all subscriptions, cloning the message once per subscription.
    /// The topic's default time-to-live caps the message's; each subscription then caps it again.
    /// </summary>
    public void Publish(BrokeredMessage message)
    {
        // A child of the send (or forward) that brought the message here; the subscriptions'
        // filters, actions and any dead-lettering run inside it.
        using var activity = BrokerTelemetry.StartMessageActivity(
            "publish", "send", ActivityKind.Internal, new TelemetryEntity(_namespace?.Name ?? _namespaceName, Name), message,
            preferCurrent: true);

        if (IsDuplicate(message))
        {
            activity?.SetTag(AlmostServiceBusDiagnostics.Tags.Duplicate, true);
            return;
        }

        var subscriptions = 0;
        foreach (var subscription in _subscriptions.Values)
        {
            var copy = message.Clone();
            if (DefaultMessageTimeToLive < copy.EffectiveTimeToLive)
                copy.EffectiveTimeToLive = DefaultMessageTimeToLive;
            subscription.DeliverMessage(copy);
            subscriptions++;
        }
        activity?.SetTag(AlmostServiceBusDiagnostics.Tags.FanOutSubscriptions, subscriptions);
    }

    private bool IsDuplicate(BrokeredMessage message) =>
        RequiresDuplicateDetection &&
        !_duplicateHistory.TryRecord(message.MessageId, DuplicateDetectionHistoryTimeWindow, _timeProvider.GetUtcNow());
}
