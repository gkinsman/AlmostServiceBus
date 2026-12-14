using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using AlmostServiceBus.Core.Broker;
using static AlmostServiceBus.Core.Diagnostics.AlmostServiceBusDiagnostics;

namespace AlmostServiceBus.Core.Diagnostics;

/// <summary>
/// The broker as an OpenTelemetry signal: where an entity's spans and measurements are named
/// from. A queue is its own destination; a subscription's queue reports its topic as the
/// destination and its own name as the subscription; a dead-letter queue reports its full path.
/// </summary>
internal readonly record struct TelemetryEntity(string? Namespace, string Destination, string? Subscription = null);

/// <summary>
/// The emulator's <see cref="ActivitySource"/>, <see cref="Meter"/> and instruments, with the
/// helpers the broker calls. Each helper returns at once when nothing listens: spans check
/// <see cref="ActivitySource.HasListeners"/> before reading a message's trace context, counters
/// check <see cref="Instrument.Enabled"/> before building tags.
/// </summary>
internal static class BrokerTelemetry
{
    private static readonly string? Version = typeof(BrokerTelemetry).Assembly
        .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;

    internal static readonly ActivitySource Source = new(SourceName, Version);
    internal static readonly Meter Meter = new(SourceName, Version);

    internal static readonly Counter<long> MessagesSent = Meter.CreateCounter<long>(
        Metrics.MessagesSent, "{message}", "Messages the broker accepted from senders (including scheduled and transactional sends, counted when they commit).");
    internal static readonly Counter<long> MessagesDelivered = Meter.CreateCounter<long>(
        Metrics.MessagesDelivered, "{message}", "Messages handed to receivers, redeliveries included.");
    internal static readonly Counter<long> MessagesCompleted = Meter.CreateCounter<long>(
        Metrics.MessagesCompleted, "{message}", "Messages completed by receivers.");
    internal static readonly Counter<long> MessagesAbandoned = Meter.CreateCounter<long>(
        Metrics.MessagesAbandoned, "{message}", "Messages abandoned by receivers.");
    internal static readonly Counter<long> MessagesReleased = Meter.CreateCounter<long>(
        Metrics.MessagesReleased, "{message}", "Messages a client released unprocessed (AMQP released outcome); they are redelivered without counting a delivery.");
    internal static readonly Counter<long> MessagesDeferred = Meter.CreateCounter<long>(
        Metrics.MessagesDeferred, "{message}", "Messages deferred by receivers.");
    internal static readonly Counter<long> MessagesDeadLettered = Meter.CreateCounter<long>(
        Metrics.MessagesDeadLettered, "{message}", "Messages moved to a dead-letter queue, by cause.");
    internal static readonly Counter<long> MessagesExpired = Meter.CreateCounter<long>(
        Metrics.MessagesExpired, "{message}", "Messages dropped because their time-to-live passed (those dead-lettered on expiry count as dead-lettered).");
    internal static readonly UpDownCounter<long> ActiveConnections = Meter.CreateUpDownCounter<long>(
        Metrics.ActiveConnections, "{connection}", "Open AMQP connections.");
    internal static readonly UpDownCounter<long> ActiveLinks = Meter.CreateUpDownCounter<long>(
        Metrics.ActiveLinks, "{link}", "Attached AMQP links, by the client's role on the link.");

    // Every live registry, for the queue-depth gauge. Weak, so a test's registry is collected
    // with its emulator.
    private static readonly ConditionalWeakTable<NamespaceRegistry, object> Registries = new();
    private static readonly ConditionalWeakTable<ScheduledMessageProcessor, object> Schedulers = new();
    private static readonly object Tracked = new();

    internal static readonly ObservableGauge<long> QueueDepth = Meter.CreateObservableGauge(
        Metrics.QueueDepth, ObserveQueueDepth, "{message}",
        "Messages held per queue or subscription, by state: active (waiting or locked), deferred, dead_lettered, and scheduled (per queue or topic).");

    internal static void Track(NamespaceRegistry registry) => Registries.AddOrUpdate(registry, Tracked);

    internal static void Track(ScheduledMessageProcessor scheduler) => Schedulers.AddOrUpdate(scheduler, Tracked);

    // ── Spans ────────────────────────────────────────────────────────────────

    /// <summary>
    /// Starts a span about a message on <paramref name="entity"/>, named
    /// <c>{operation} {destination}</c>. Its parent is the trace context the client put on the
    /// message, so the span joins the client's trace; without one (or with
    /// <paramref name="preferCurrent"/> and a current span) the current span is the parent.
    /// </summary>
    internal static Activity? StartMessageActivity(
        string operation, string operationType, ActivityKind kind, in TelemetryEntity entity,
        BrokeredMessage? message, bool preferCurrent = false)
    {
        if (!Source.HasListeners())
            return null;

        ClearStaleCurrent();
        var parent = preferCurrent && Activity.Current is { } current
            ? current.Context
            : message is null ? default : ExtractContext(message.ApplicationProperties);

        var activity = Source.StartActivity($"{operation} {entity.Destination}", kind, parent);
        if (activity is not { IsAllDataRequested: true })
            return activity;

        SetOperationTags(activity, operation, operationType, entity);
        if (message is not null)
            SetMessageTags(activity, message);
        return activity;
    }

    /// <summary>
    /// Starts a span for a request that isn't about one message (a management operation, a
    /// transaction). <paramref name="parent"/> defaults to the current span.
    /// </summary>
    internal static Activity? StartOperationActivity(
        string operation, string? operationType, string target, string? namespaceName,
        ActivityContext parent = default)
    {
        if (!Source.HasListeners())
            return null;

        ClearStaleCurrent();
        var activity = Source.StartActivity($"{operation} {target}", ActivityKind.Server, parent);
        if (activity is not { IsAllDataRequested: true })
            return activity;

        SetOperationTags(activity, operation, operationType, new TelemetryEntity(namespaceName, target));
        return activity;
    }

    /// <summary>
    /// The broker's own span that is running now, if any: never a caller's, never a stopped one.
    /// </summary>
    internal static Activity? CurrentBrokerSpan =>
        Activity.Current is { IsStopped: false } activity && activity.Source == Source ? activity : null;

    // Timers capture the execution context they are created in: a queue created inside a span
    // runs its lock sweep with that span, long stopped, as Activity.Current. Don't parent on it.
    private static void ClearStaleCurrent()
    {
        if (Activity.Current is { IsStopped: true })
            Activity.Current = null;
    }

    private static void SetOperationTags(Activity activity, string operation, string? operationType, in TelemetryEntity entity)
    {
        activity.SetTag(Tags.MessagingSystem, MessagingSystemValue);
        activity.SetTag(Tags.OperationName, operation);
        if (operationType is not null)
            activity.SetTag(Tags.OperationType, operationType);
        activity.SetTag(Tags.DestinationName, entity.Destination);
        if (entity.Subscription is not null)
            activity.SetTag(Tags.SubscriptionName, entity.Subscription);
        if (entity.Namespace is not null)
            activity.SetTag(Tags.Namespace, entity.Namespace);
    }

    internal static void SetMessageTags(Activity activity, BrokeredMessage message)
    {
        activity.SetTag(Tags.MessageId, message.MessageId);
        if (message.CorrelationId is not null)
            activity.SetTag(Tags.ConversationId, message.CorrelationId);
        if (message.SessionId is not null)
            activity.SetTag(Tags.SessionId, message.SessionId);
        if (message.SequenceNumber != 0)
            activity.SetTag(Tags.SequenceNumber, message.SequenceNumber);
        if (message.DeliveryCount != 0)
            activity.SetTag(Tags.DeliveryCount, message.DeliveryCount);
    }

    /// <summary>Marks a span failed, with the semantic conventions' <c>error.type</c>.</summary>
    internal static void SetError(Activity? activity, string errorType, string? description = null)
    {
        if (activity is null)
            return;
        activity.SetStatus(ActivityStatusCode.Error, description);
        activity.SetTag(Tags.ErrorType, errorType);
    }

    internal static void SetError(Activity? activity, Exception exception) =>
        SetError(activity, exception.GetType().FullName ?? exception.GetType().Name, exception.Message);

    /// <summary>
    /// The trace context a client put on a message: the Azure SDKs write a W3C traceparent as the
    /// <c>Diagnostic-Id</c> application property; other clients may use <c>traceparent</c> (with
    /// <c>tracestate</c>). Returns <see langword="default"/> when there is none or it doesn't parse.
    /// </summary>
    internal static ActivityContext ExtractContext(IReadOnlyDictionary<string, object> properties)
    {
        if (properties.Count == 0)
            return default;

        foreach (var key in TraceParentProperties)
        {
            if (properties.TryGetValue(key, out var value) && value is string traceParent
                && ActivityContext.TryParse(traceParent,
                    properties.TryGetValue("tracestate", out var state) ? state as string : null,
                    isRemote: true, out var context))
            {
                return context;
            }
        }

        return default;
    }

    // ── Metrics ──────────────────────────────────────────────────────────────

    internal static void Count(Counter<long> counter, in TelemetryEntity entity, long value = 1)
    {
        if (!counter.Enabled)
            return;
        var tags = EntityTags(entity);
        counter.Add(value, tags);
    }

    internal static void Count(Counter<long> counter, in TelemetryEntity entity, string key, object? tagValue)
    {
        if (!counter.Enabled)
            return;
        var tags = EntityTags(entity);
        tags.Add(key, tagValue);
        counter.Add(1, tags);
    }

    internal static void ConnectionOpened() => ActiveConnections.Add(1);

    internal static void ConnectionClosed() => ActiveConnections.Add(-1);

    /// <param name="namespaceName">The connection's namespace, when its CBS token has named one.</param>
    internal static void LinkAttached(string role, string? namespaceName) => ActiveLinks.Add(1, LinkTags(role, namespaceName));

    internal static void LinkDetached(string role, string? namespaceName) => ActiveLinks.Add(-1, LinkTags(role, namespaceName));

    private static TagList LinkTags(string role, string? namespaceName)
    {
        var tags = new TagList { { Tags.LinkRole, role } };
        if (namespaceName is not null)
            tags.Add(Tags.Namespace, namespaceName);
        return tags;
    }

    private static TagList EntityTags(in TelemetryEntity entity)
    {
        var tags = new TagList
        {
            { Tags.MessagingSystem, MessagingSystemValue },
            { Tags.DestinationName, entity.Destination },
        };
        if (entity.Subscription is not null)
            tags.Add(Tags.SubscriptionName, entity.Subscription);
        if (entity.Namespace is not null)
            tags.Add(Tags.Namespace, entity.Namespace);
        return tags;
    }

    private static IEnumerable<Measurement<long>> ObserveQueueDepth()
    {
        var measurements = new List<Measurement<long>>();
        foreach (var (registry, _) in Registries)
        {
            foreach (var ns in registry.Contexts)
            {
                foreach (var queue in ns.GetQueues())
                    AddDepth(measurements, queue);
                foreach (var topic in ns.GetTopics())
                    foreach (var subscription in topic.GetSubscriptions())
                        AddDepth(measurements, subscription.Queue);
            }
        }
        // Scheduled messages wait in the processor, addressed to a queue or topic, not in an entity.
        foreach (var (scheduler, _) in Schedulers)
        {
            foreach (var (ns, entity, count) in scheduler.ScheduledCounts())
                measurements.Add(Depth(new TelemetryEntity(ns, entity), "scheduled", count));
        }
        return measurements;
    }

    private static void AddDepth(List<Measurement<long>> measurements, QueueEntity queue)
    {
        var entity = queue.TelemetryEntity;
        measurements.Add(Depth(entity, "active", queue.ActiveMessageCount));
        measurements.Add(Depth(entity, "deferred", queue.DeferredMessageCount));
        measurements.Add(Depth(entity, "dead_lettered", queue.ExistingDeadLetterQueue?.ActiveMessageCount ?? 0));
    }

    private static Measurement<long> Depth(in TelemetryEntity entity, string state, long value)
    {
        var tags = EntityTags(entity);
        tags.Add(Tags.MessageState, state);
        return new Measurement<long>(value, tags);
    }
}
