using System.Collections.Concurrent;
using AlmostServiceBus.Core.Amqp;
using Microsoft.Extensions.Logging;

namespace AlmostServiceBus.Core.Broker;

/// <summary>
/// Stores scheduled messages and delivers them to their target entity when
/// their <see cref="BrokeredMessage.ScheduledEnqueueTimeUtc"/> arrives.
/// A background <see cref="PeriodicTimer"/> polls at a configurable interval.
/// </summary>
public sealed class ScheduledMessageProcessor : IDisposable
{
    private static readonly ILogger Log = AmqpLog.CreateLogger<ScheduledMessageProcessor>();
    private readonly record struct ScheduledKey(string NamespaceName, long SequenceNumber);
    private record ScheduledEntry(string EntityName, BrokeredMessage Message, NamespaceContext Namespace);

    private readonly NamespaceContext _defaultNamespace;
    private readonly ConcurrentDictionary<ScheduledKey, ScheduledEntry> _scheduled = new();

    private readonly Lock _lifetimeLock = new();
    private CancellationTokenSource? _cts;
    private Task? _backgroundTask;

    public ScheduledMessageProcessor(NamespaceContext namespaceContext)
    {
        _defaultNamespace = namespaceContext;
        Diagnostics.BrokerTelemetry.Track(this);
    }

    /// <summary>Scheduled messages waiting, per namespace and entity (for the queue-depth gauge).</summary>
    internal IEnumerable<(string Namespace, string Entity, int Count)> ScheduledCounts() =>
        _scheduled
            .GroupBy(e => (e.Key.NamespaceName, e.Value.EntityName))
            .Select(g => (g.Key.NamespaceName, g.Key.EntityName, g.Count()));

    /// <summary>
    /// Assigns a sequence number, stores the message for deferred delivery, and returns the sequence number.
    /// Uses the default namespace context for entity resolution at delivery time.
    /// </summary>
    public long Schedule(string entityName, BrokeredMessage message)
    {
        return Schedule(entityName, message, _defaultNamespace);
    }

    /// <summary>
    /// Assigns a sequence number, stores the message for deferred delivery, and returns the sequence number.
    /// The supplied <paramref name="namespaceContext"/> is used to resolve the target entity at delivery time,
    /// ensuring scheduled messages are delivered to the correct namespace when namespace isolation is active.
    /// </summary>
    public long Schedule(string entityName, BrokeredMessage message, NamespaceContext namespaceContext)
    {
        // Real Service Bus refuses a scheduled non-session message to a session-required queue at
        // schedule time, the same as a plain send; accepting it here would only fail when it falls due.
        var (queue, _) = namespaceContext.ResolveSendTarget(entityName);
        if (queue is { RequiresSession: true } && string.IsNullOrEmpty(message.SessionId))
            throw new SessionRequiredException(queue.Name);

        var seqNo = namespaceContext.NextSequenceNumber();
        message.SequenceNumber = seqNo;
        _scheduled[new ScheduledKey(namespaceContext.Name, seqNo)] = new ScheduledEntry(entityName, message, namespaceContext);
        return seqNo;
    }

    /// <summary>
    /// Cancels a previously scheduled message. Returns <see langword="true"/> if found and removed.
    /// </summary>
    public bool CancelScheduled(long sequenceNumber) =>
        CancelScheduled(sequenceNumber, _defaultNamespace);

    public bool CancelScheduled(long sequenceNumber, NamespaceContext namespaceContext) =>
        _scheduled.TryRemove(new ScheduledKey(namespaceContext.Name, sequenceNumber), out _);

    /// <summary>
    /// Returns scheduled messages for the given entity in the given namespace, optionally
    /// filtered by minimum sequence number. Used by PeekMessage to surface scheduled
    /// messages alongside active messages.
    /// </summary>
    public IEnumerable<BrokeredMessage> GetScheduledForEntity(string namespaceName, string entityName, long fromSequenceNumber = 0)
    {
        foreach (var (key, entry) in _scheduled)
        {
            if (!string.Equals(key.NamespaceName, namespaceName, StringComparison.OrdinalIgnoreCase))
                continue;
            if (!string.Equals(entry.EntityName, entityName, StringComparison.OrdinalIgnoreCase))
                continue;
            if (entry.Message.SequenceNumber < fromSequenceNumber)
                continue;
            yield return entry.Message;
        }
    }

    /// <summary>
    /// Number of messages scheduled for the given entity in the given namespace, reported as the
    /// entity's <c>ScheduledMessageCount</c> runtime property.
    /// </summary>
    public int CountScheduledForEntity(string namespaceName, string entityName) =>
        GetScheduledForEntity(namespaceName, entityName).Count();

    /// <summary>
    /// Looks up a single scheduled message by sequence number across all namespaces/entities.
    /// </summary>
    public BrokeredMessage? GetScheduledBySequence(string namespaceName, long sequenceNumber)
    {
        if (_scheduled.TryGetValue(new ScheduledKey(namespaceName, sequenceNumber), out var entry))
            return entry.Message;
        return null;
    }

    /// <summary>
    /// Checks all scheduled entries and delivers any whose enqueue time has arrived.
    /// Messages with no <see cref="BrokeredMessage.ScheduledEnqueueTimeUtc"/> (or a null value)
    /// are treated as immediately due.
    /// </summary>
    public void ProcessDueMessages()
    {
        foreach (var (key, entry) in _scheduled)
        {
            var scheduledTime = entry.Message.ScheduledEnqueueTimeUtc;
            if (scheduledTime.HasValue && scheduledTime.Value > entry.Namespace.TimeProvider.GetUtcNow())
                continue;

            // Remove from the scheduled store; if another thread beat us here, skip.
            if (!_scheduled.TryRemove(key, out _))
                continue;

            // Clear the scheduled time before delivery
            entry.Message.ScheduledEnqueueTimeUtc = null;

            // Real Service Bus enqueues the message on activation: that becomes its enqueued time,
            // and its time-to-live counts from there.
            entry.Message.EnqueuedTimeUtc = entry.Namespace.TimeProvider.GetUtcNow();

            Deliver(entry);
        }
    }

    // A message that can no longer be delivered is dropped, not put back: retrying would fail on
    // every tick. Real Service Bus deletes scheduled messages along with their entity.
    private static void Deliver(ScheduledEntry entry)
    {
        var (queue, topic) = entry.Namespace.ResolveSendTarget(entry.EntityName);
        try
        {
            if (queue is not null)
                queue.Enqueue(entry.Message);
            else if (topic is not null)
                topic.Publish(entry.Message);
            else
                Log.LogWarning("Scheduled message {MessageId} (seq {SequenceNumber}) dropped: entity '{Entity}' in namespace '{Namespace}' no longer exists.",
                    entry.Message.MessageId, entry.Message.SequenceNumber, entry.EntityName, entry.Namespace.Name);
        }
        catch (Exception ex)
        {
            Log.LogWarning(ex, "Scheduled message {MessageId} (seq {SequenceNumber}) could not be delivered to '{Entity}' in namespace '{Namespace}' and was dropped.",
                entry.Message.MessageId, entry.Message.SequenceNumber, entry.EntityName, entry.Namespace.Name);
        }
    }

    /// <summary>
    /// Starts a background task that calls <see cref="ProcessDueMessages"/> on the given interval.
    /// </summary>
    public void StartBackground(TimeSpan interval)
    {
        lock (_lifetimeLock)
        {
            // Cancel any existing background task before starting a new one.
            _cts?.Cancel();
            _cts?.Dispose();

            _cts = new CancellationTokenSource();
            var token = _cts.Token;

            _backgroundTask = Task.Run(async () =>
            {
                using var timer = new PeriodicTimer(interval);

                try
                {
                    while (await timer.WaitForNextTickAsync(token).ConfigureAwait(false))
                    {
                        try
                        {
                            ProcessDueMessages();
                        }
                        catch (Exception ex)
                        {
                            // An escaped exception would end this loop and silently stop all scheduled delivery.
                            Log.LogError(ex, "Scheduled message processing failed; retrying on the next tick.");
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    // Expected on disposal — exit cleanly.
                }
            }, token);
        }
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        lock (_lifetimeLock)
        {
            _cts?.Cancel();
            _cts?.Dispose();
            _cts = null;

            // Best-effort wait so callers can rely on the background task having stopped.
            try { _backgroundTask?.Wait(TimeSpan.FromSeconds(5)); } catch { /* ignore */ }
        }
    }
}
