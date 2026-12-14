using AlmostServiceBus.Core.Dashboard;
using AlmostServiceBus.Core.Diagnostics;
using Microsoft.Extensions.Time.Testing;

namespace AlmostServiceBus.Tests.Diagnostics;

/// <summary>
/// The Metrics page's history: rates between samples, the ring buffer's window, <c>since</c>,
/// and the timer. Snapshots come from a fake source whose running totals the tests set.
/// </summary>
public class BrokerMetricsSamplerTests
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(10);

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 13, 12, 0, 0, TimeSpan.Zero));

    // Running totals per namespace: sent, completed, held (active) messages.
    private readonly Dictionary<string, (long Sent, long Completed, long Active)> _counts = new() { ["default"] = (0, 0, 0) };
    private int _snapshots;

    private BrokerMetrics Snapshot(DateTimeOffset at)
    {
        _snapshots++;
        var rows = _counts.Select(c => Row(c.Key, c.Value.Sent, c.Value.Completed, c.Value.Active)).ToList();
        var totals = Row("*", rows.Sum(r => r.Sent), rows.Sum(r => r.Completed), rows.Sum(r => r.ActiveMessages));
        return new BrokerMetrics(at, ActiveConnections: 3, totals, rows, [], 0, 0);
    }

    private static NamespaceMetrics Row(string name, long sent, long completed, long active) =>
        new(name, sent, Delivered: 0, completed, Abandoned: 0, DeadLettered: 0, ActiveLinks: 2, active,
            ScheduledMessages: 0, DeadLetterMessages: 0, MessageRates.Zero);

    private BrokerMetricsSampler CreateSampler() => new(Snapshot, _time, Interval, Window);

    private void Tick(BrokerMetricsSampler sampler)
    {
        _time.Advance(Interval);
        sampler.Sample();
    }

    [Fact]
    public void FirstSample_IsOnlyTheBaseline()
    {
        var sampler = CreateSampler();
        _counts["default"] = (100, 50, 7);
        sampler.Sample();

        var metrics = sampler.Read();

        Assert.Empty(metrics.History);
        Assert.Equal(MessageRates.Zero, metrics.Totals.Rates);
        Assert.Equal(100, metrics.Totals.Sent); // counts are still reported
        Assert.Equal(2000, metrics.IntervalMs);
        Assert.Equal(10_000, metrics.WindowMs);
    }

    [Fact]
    public void Sample_TakesPerSecondRatesPerNamespaceAndOverall()
    {
        _counts["orders"] = (0, 0, 0);
        var sampler = CreateSampler();
        sampler.Sample();

        _counts["default"] = (10, 4, 6);
        _counts["orders"] = (30, 30, 0);
        Tick(sampler);

        var metrics = sampler.Read();
        Assert.Equal(5, metrics.Namespaces.Single(n => n.Name == "default").Rates.Sent);
        Assert.Equal(2, metrics.Namespaces.Single(n => n.Name == "default").Rates.Completed);
        Assert.Equal(15, metrics.Namespaces.Single(n => n.Name == "orders").Rates.Sent);
        Assert.Equal(20, metrics.Totals.Rates.Sent);

        var point = Assert.Single(metrics.History);
        Assert.Equal(_time.GetUtcNow(), point.Timestamp);
        Assert.Equal(20, point.Rates.Sent);
        Assert.Equal(17, point.Rates.Completed);
        Assert.Equal(6, point.ActiveMessages);
        Assert.Equal(3, point.ActiveConnections);
        Assert.Equal(2, point.ActiveLinks);
    }

    [Fact]
    public void NamespaceThatAppearsBetweenSamples_StartsFromZero()
    {
        var sampler = CreateSampler();
        sampler.Sample();

        _counts["late"] = (8, 0, 8);
        Tick(sampler);

        Assert.Equal(4, sampler.Read().Namespaces.Single(n => n.Name == "late").Rates.Sent);
    }

    [Fact]
    public void TotalsThatFall_ReadAsZeroNotNegative()
    {
        _counts["default"] = (100, 100, 0);
        var sampler = CreateSampler();
        sampler.Sample();

        _counts["default"] = (10, 10, 0);
        Tick(sampler);

        Assert.Equal(MessageRates.Zero, sampler.Read().Totals.Rates);
    }

    [Fact]
    public void History_KeepsOnlyTheWindow_OldestFirst()
    {
        var sampler = CreateSampler();
        sampler.Sample();
        for (var i = 1; i <= 20; i++)
        {
            _counts["default"] = (i * 2L, 0, i);
            Tick(sampler);
        }

        var history = sampler.Read().History;

        // A 10s window at 2s intervals: the samples newer than now - 10s.
        Assert.Equal(5, history.Count);
        Assert.Equal(_time.GetUtcNow(), history[^1].Timestamp);
        Assert.All(history, p => Assert.True(p.Timestamp > _time.GetUtcNow() - Window));
        Assert.Equal(history.OrderBy(p => p.Timestamp), history);
        Assert.Equal(20, history[^1].ActiveMessages);
    }

    [Fact]
    public void Read_Since_ReturnsOnlyLaterSamples()
    {
        var sampler = CreateSampler();
        sampler.Sample();
        Tick(sampler);
        var seen = _time.GetUtcNow();
        Tick(sampler);
        Tick(sampler);

        var newer = sampler.Read(since: seen).History;

        Assert.Equal([seen + Interval, seen + 2 * Interval], newer.Select(p => p.Timestamp));
        Assert.Empty(sampler.Read(includeHistory: false).History);
    }

    [Fact]
    public void Start_SamplesEveryInterval_UntilDisposed()
    {
        var sampler = CreateSampler();
        sampler.Start();
        Assert.Equal(1, _snapshots); // the baseline, taken at once

        _time.Advance(Interval);
        _time.Advance(Interval);
        Assert.Equal(3, _snapshots);
        Assert.Equal(2, sampler.Read().History.Count);

        sampler.Dispose();
        var before = _snapshots;
        _time.Advance(Interval * 5);
        Assert.Equal(before, _snapshots);
        // Nothing new was sampled, and what there was has now aged out of the window.
        Assert.Empty(sampler.Read().History);
    }

    [Fact]
    public void Read_Namespace_ReturnsThatNamespacesHistory_WithoutConnections()
    {
        _counts["orders"] = (0, 0, 0);
        var sampler = CreateSampler();
        sampler.Sample();
        _counts["default"] = (2, 0, 1);
        _counts["orders"] = (20, 10, 9);
        Tick(sampler);

        var orders = sampler.Read(namespaceName: "ORDERS"); // names match as the registry's do
        var overall = sampler.Read();

        var point = Assert.Single(orders.History);
        Assert.Equal("ORDERS", orders.HistoryNamespace);
        Assert.Equal(10, point.Rates.Sent);
        Assert.Equal(9, point.ActiveMessages);
        Assert.Equal(2, point.ActiveLinks);
        // Connections belong to no namespace, so a namespace's points don't claim the total.
        Assert.Null(point.ActiveConnections);

        Assert.Null(overall.HistoryNamespace);
        Assert.Equal(11, Assert.Single(overall.History).Rates.Sent);
        Assert.Equal(3, overall.History[0].ActiveConnections);
    }

    [Fact]
    public void Read_NamespaceNeverSampled_HasNoHistory()
    {
        var sampler = CreateSampler();
        sampler.Sample();
        Tick(sampler);

        Assert.Empty(sampler.Read(namespaceName: "nowhere").History);
    }

    [Fact]
    public void Read_NamespaceThatAppearedLater_HasHistoryFromThen()
    {
        var sampler = CreateSampler();
        sampler.Sample();
        Tick(sampler);
        _counts["late"] = (4, 0, 0);
        Tick(sampler);
        Tick(sampler);

        Assert.Equal(2, sampler.Read(namespaceName: "late").History.Count);
        Assert.Equal(3, sampler.Read().History.Count);
    }
}
