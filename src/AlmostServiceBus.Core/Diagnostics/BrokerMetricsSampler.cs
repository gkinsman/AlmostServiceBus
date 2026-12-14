using AlmostServiceBus.Core.Broker;
using AlmostServiceBus.Core.Dashboard;

namespace AlmostServiceBus.Core.Diagnostics;

/// <summary>
/// Keeps the Metrics page's recent history in the emulator, so the page can draw its charts as
/// soon as it opens. Every <see cref="Interval"/> it takes a snapshot of one registry's metrics,
/// turns the running totals into per-second rates (per namespace and overall) against the
/// previous snapshot, and appends the overall and per-namespace figures to a ring buffer spanning
/// <see cref="Window"/>. A sample costs one gauge scrape and a few dictionary lookups; the
/// buffer holds <c>Window / Interval</c> samples of one point per namespace plus the total.
/// </summary>
/// <remarks>
/// <see cref="DashboardApiEndpoints.MapDashboardApi"/> starts one per dashboard (the Host and the
/// TestHost) and disposes it when the app stops.
/// </remarks>
internal sealed class BrokerMetricsSampler : IDisposable
{
    public static readonly TimeSpan DefaultInterval = TimeSpan.FromSeconds(2);
    public static readonly TimeSpan DefaultWindow = TimeSpan.FromMinutes(5);

    private readonly Func<DateTimeOffset, BrokerMetrics> _snapshot;
    private readonly TimeProvider _time;
    // One sample: the overall point, and one per namespace (connections belong to none).
    private sealed record Reading(MetricsPoint Totals, Dictionary<string, MetricsPoint> Namespaces);

    private readonly Reading[] _ring;
    private int _head; // index of the oldest sample
    private int _count;

    private readonly Lock _lock = new();
    private BrokerMetrics? _previous;
    private Dictionary<string, MessageRates> _rates = new(StringComparer.OrdinalIgnoreCase);
    private MessageRates _totalRates = MessageRates.Zero;

    private ITimer? _timer;
    private int _sampling;

    public BrokerMetricsSampler(BrokerMetricsCollector collector, NamespaceRegistry registry, TimeProvider? time = null)
        : this(at => collector.Snapshot(registry, at), time ?? TimeProvider.System, DefaultInterval, DefaultWindow)
    {
    }

    /// <param name="snapshot">Takes a snapshot of running totals at the given time.</param>
    internal BrokerMetricsSampler(Func<DateTimeOffset, BrokerMetrics> snapshot, TimeProvider time, TimeSpan interval, TimeSpan window)
    {
        _snapshot = snapshot;
        _time = time;
        Interval = interval;
        Window = window;
        _ring = new Reading[(int)Math.Ceiling(window / interval) + 1];
    }

    public TimeSpan Interval { get; }
    public TimeSpan Window { get; }

    /// <summary>Takes the baseline sample now, then one every <see cref="Interval"/>.</summary>
    public void Start()
    {
        Sample();
        // Don't let the timer capture this caller's ExecutionContext (and its Activity.Current).
        using (ExecutionContext.SuppressFlow())
            _timer = _time.CreateTimer(_ => TrySample(), null, Interval, Interval);
    }

    public void Dispose() => _timer?.Dispose();

    // A slow sample (a huge broker, a paused debugger) makes the next tick skip rather than pile up.
    private void TrySample()
    {
        if (Interlocked.Exchange(ref _sampling, 1) == 1)
            return;
        try
        {
            Sample();
        }
        catch
        {
            // Metrics must never take the emulator down; the next tick tries again.
        }
        finally
        {
            Volatile.Write(ref _sampling, 0);
        }
    }

    /// <summary>Takes one sample. The first only sets the baseline that rates are taken against.</summary>
    internal void Sample()
    {
        var snapshot = _snapshot(_time.GetUtcNow());
        lock (_lock)
        {
            var previous = _previous;
            _previous = snapshot;
            if (previous is null)
                return;

            var seconds = (snapshot.Timestamp - previous.Timestamp).TotalSeconds;
            var before = previous.Namespaces.ToDictionary(n => n.Name, StringComparer.OrdinalIgnoreCase);
            // A namespace that appeared since the last sample started from zero.
            _rates = snapshot.Namespaces.ToDictionary(
                n => n.Name,
                n => RatesBetween(before.GetValueOrDefault(n.Name), n, seconds),
                StringComparer.OrdinalIgnoreCase);
            _totalRates = RatesBetween(previous.Totals, snapshot.Totals, seconds);

            var at = snapshot.Timestamp;
            Append(new Reading(
                Point(at, snapshot.Totals, _totalRates, snapshot.ActiveConnections),
                snapshot.Namespaces.ToDictionary(
                    n => n.Name, n => Point(at, n, _rates[n.Name], activeConnections: null), StringComparer.OrdinalIgnoreCase)));
        }
    }

    private static MetricsPoint Point(DateTimeOffset at, NamespaceMetrics m, MessageRates rates, long? activeConnections) =>
        new(at, rates, activeConnections, m.ActiveLinks, m.ActiveMessages, m.ScheduledMessages, m.DeadLetterMessages);

    /// <summary>
    /// The live counts and holdings, each namespace's rates over the last sampling interval, and
    /// the history after <paramref name="since"/> (all of it when null; none when
    /// <paramref name="includeHistory"/> is false): overall, or of
    /// <paramref name="namespaceName"/> when given (empty for one never sampled).
    /// </summary>
    public BrokerMetrics Read(DateTimeOffset? since = null, bool includeHistory = true, string? namespaceName = null)
    {
        var live = _snapshot(_time.GetUtcNow());
        lock (_lock)
        {
            var oldest = live.Timestamp - Window;
            var history = new List<MetricsPoint>();
            if (includeHistory)
            {
                for (var i = 0; i < _count; i++)
                {
                    var sample = _ring[(_head + i) % _ring.Length];
                    var point = namespaceName is null ? sample.Totals : sample.Namespaces.GetValueOrDefault(namespaceName);
                    if (point is not null && point.Timestamp > oldest && (since is null || point.Timestamp > since))
                        history.Add(point);
                }
            }

            return live with
            {
                Totals = live.Totals with { Rates = _totalRates },
                Namespaces = live.Namespaces
                    .Select(n => n with { Rates = _rates.GetValueOrDefault(n.Name) ?? MessageRates.Zero })
                    .ToList(),
                History = history,
                HistoryNamespace = namespaceName,
                IntervalMs = (int)Interval.TotalMilliseconds,
                WindowMs = (int)Window.TotalMilliseconds,
            };
        }
    }

    private void Append(Reading sample)
    {
        if (_count < _ring.Length)
        {
            _ring[(_head + _count) % _ring.Length] = sample;
            _count++;
        }
        else
        {
            _ring[_head] = sample;
            _head = (_head + 1) % _ring.Length;
        }
    }

    // Running totals only grow, so a fall means they were reset: read that interval as zero.
    private static MessageRates RatesBetween(NamespaceMetrics? before, NamespaceMetrics now, double seconds)
    {
        if (seconds <= 0)
            return MessageRates.Zero;
        double Rate(long from, long to) => Math.Max(0, (to - from) / seconds);
        return new MessageRates(
            Rate(before?.Sent ?? 0, now.Sent),
            Rate(before?.Delivered ?? 0, now.Delivered),
            Rate(before?.Completed ?? 0, now.Completed),
            Rate(before?.Abandoned ?? 0, now.Abandoned),
            Rate(before?.DeadLettered ?? 0, now.DeadLettered));
    }
}
