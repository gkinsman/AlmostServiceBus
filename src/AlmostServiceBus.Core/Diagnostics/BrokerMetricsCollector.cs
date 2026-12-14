using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using AlmostServiceBus.Core.Broker;
using AlmostServiceBus.Core.Dashboard;
using static AlmostServiceBus.Core.Diagnostics.AlmostServiceBusDiagnostics;

namespace AlmostServiceBus.Core.Diagnostics;

/// <summary>
/// Reads the emulator's own <see cref="BrokerTelemetry.Meter"/> in process, for the dashboard's
/// Metrics page. One listener for the whole process keeps running totals of the counters per
/// namespace, and the live connection and link counts; the queue-depth gauge is read when a
/// snapshot is taken. Totals start when the listener does, so start it before the broker
/// takes traffic (<see cref="DashboardApiEndpoints.MapDashboardApi"/> does, along with the
/// <see cref="BrokerMetricsSampler"/> that keeps the page's history).
/// </summary>
internal sealed class BrokerMetricsCollector
{
    private static readonly Lazy<BrokerMetricsCollector> SharedInstance = new(() => new BrokerMetricsCollector());

    /// <summary>The process-wide collector, started on first use.</summary>
    public static BrokerMetricsCollector Shared => SharedInstance.Value;

    private sealed class Counters
    {
        public long Sent, Delivered, Completed, Abandoned, DeadLettered, Links;
    }

    private readonly record struct Depth(long Active, long Scheduled, long DeadLettered);

    private readonly ConcurrentDictionary<string, Counters> _namespaces = new(StringComparer.OrdinalIgnoreCase);
    private long _connections;
    private long _links;

    // Gauge readings land here while Snapshot holds the lock; the listener's callback is shared.
    private readonly Lock _scrapeLock = new();
    private Dictionary<string, Depth>? _scrape;

    private readonly MeterListener _listener;

    private BrokerMetricsCollector()
    {
        _listener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter == BrokerTelemetry.Meter)
                    listener.EnableMeasurementEvents(instrument);
            },
        };
        _listener.SetMeasurementEventCallback<long>(OnMeasurement);
        _listener.Start();
    }

    private void OnMeasurement(Instrument instrument, long value, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
    {
        string? ns = null;
        string? depthState = null;
        foreach (var tag in tags)
        {
            if (tag.Key == Tags.Namespace)
                ns = tag.Value as string;
            else if (tag.Key == Tags.MessageState)
                depthState = tag.Value as string;
        }

        switch (instrument.Name)
        {
            case Metrics.ActiveConnections:
                Interlocked.Add(ref _connections, value);
                return;
            case Metrics.ActiveLinks:
                Interlocked.Add(ref _links, value);
                if (ns is not null)
                    Interlocked.Add(ref For(ns).Links, value);
                return;
            case Metrics.QueueDepth:
                if (ns is not null && _scrape is { } scrape)
                {
                    var depth = scrape.GetValueOrDefault(ns);
                    scrape[ns] = depthState switch
                    {
                        "active" => depth with { Active = depth.Active + value },
                        "scheduled" => depth with { Scheduled = depth.Scheduled + value },
                        "dead_lettered" => depth with { DeadLettered = depth.DeadLettered + value },
                        _ => depth,
                    };
                }
                return;
        }

        if (ns is null)
            return;
        var counters = For(ns);
        switch (instrument.Name)
        {
            case Metrics.MessagesSent: Interlocked.Add(ref counters.Sent, value); break;
            case Metrics.MessagesDelivered: Interlocked.Add(ref counters.Delivered, value); break;
            case Metrics.MessagesCompleted: Interlocked.Add(ref counters.Completed, value); break;
            case Metrics.MessagesAbandoned: Interlocked.Add(ref counters.Abandoned, value); break;
            case Metrics.MessagesDeadLettered: Interlocked.Add(ref counters.DeadLettered, value); break;
        }
    }

    private Counters For(string ns) => _namespaces.GetOrAdd(ns, _ => new Counters());

    /// <summary>
    /// Running totals and current depths for every namespace of <paramref name="registry"/>, and
    /// their sum, stamped <paramref name="at"/> (default: now). Connections and links are counted
    /// across the process: a connection opens before its namespace is known. Rates and history
    /// are left empty; <see cref="BrokerMetricsSampler"/> fills them in.
    /// </summary>
    public BrokerMetrics Snapshot(NamespaceRegistry registry, DateTimeOffset? at = null)
    {
        Dictionary<string, Depth> depths;
        lock (_scrapeLock)
        {
            _scrape = new Dictionary<string, Depth>(StringComparer.OrdinalIgnoreCase);
            _listener.RecordObservableInstruments();
            depths = _scrape;
            _scrape = null;
        }

        var rows = registry.ListNamespaces()
            .Order(StringComparer.OrdinalIgnoreCase)
            .Select(name =>
            {
                var c = _namespaces.GetValueOrDefault(name) ?? new Counters();
                var d = depths.GetValueOrDefault(name);
                return new NamespaceMetrics(name,
                    Interlocked.Read(ref c.Sent), Interlocked.Read(ref c.Delivered), Interlocked.Read(ref c.Completed),
                    Interlocked.Read(ref c.Abandoned), Interlocked.Read(ref c.DeadLettered), Interlocked.Read(ref c.Links),
                    d.Active, d.Scheduled, d.DeadLettered, MessageRates.Zero);
            })
            .ToList();

        var totals = new NamespaceMetrics("*",
            rows.Sum(r => r.Sent), rows.Sum(r => r.Delivered), rows.Sum(r => r.Completed),
            rows.Sum(r => r.Abandoned), rows.Sum(r => r.DeadLettered), Interlocked.Read(ref _links),
            rows.Sum(r => r.ActiveMessages), rows.Sum(r => r.ScheduledMessages), rows.Sum(r => r.DeadLetterMessages),
            MessageRates.Zero);

        return new BrokerMetrics(at ?? DateTimeOffset.UtcNow, Interlocked.Read(ref _connections), totals, rows, [], 0, 0);
    }
}
