using System.Net.Http.Json;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using AlmostServiceBus.TestHost;

namespace AlmostServiceBus.SdkIntegration.Tests;

/// <summary>
/// GET /api/dashboard/metrics: the Metrics page's totals, read from the emulator's own Meter.
/// The listener is process-wide and other tests run alongside, so assertions look at this
/// fixture's namespace row; totals and connection counts are only bounded from below.
/// </summary>
public class DashboardMetricsTests : IAsyncLifetime
{
    private readonly ServiceBusEmulatorFixture _fixture = new();
    private readonly HttpClient _http = new();
    private ServiceBusClient _client = null!;

    public async Task InitializeAsync()
    {
        await _fixture.StartAsync();
        _client = new ServiceBusClient(_fixture.ConnectionString, new ServiceBusClientOptions
        {
            TransportType = ServiceBusTransportType.AmqpTcp,
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
        });
    }

    public async Task DisposeAsync()
    {
        await _client.DisposeAsync();
        _http.Dispose();
        await _fixture.DisposeAsync();
    }

    private string Api => $"http://localhost:{_fixture.PublicPort}/api/dashboard";

    private async Task<(JsonElement Metrics, JsonElement Row)> GetMetricsAsync()
    {
        var metrics = await _http.GetFromJsonAsync<JsonElement>($"{Api}/metrics");
        var row = metrics.GetProperty("namespaces").EnumerateArray()
            .Single(n => n.GetProperty("name").GetString() == _fixture.Namespace);
        return (metrics, row);
    }

    private static long Long(JsonElement element, string property) => element.GetProperty(property).GetInt64();

    [Fact]
    public async Task Metrics_CountSettlementsAndReportHoldingsPerNamespace()
    {
        _fixture.GetNamespaceContext().CreateQueue("metered");
        var sender = _client.CreateSender("metered");
        for (var i = 0; i < 3; i++)
            await sender.SendMessageAsync(new ServiceBusMessage($"m{i}"));
        await sender.ScheduleMessageAsync(new ServiceBusMessage("later"), DateTimeOffset.UtcNow.AddHours(1));

        var receiver = _client.CreateReceiver("metered");
        var received = new List<ServiceBusReceivedMessage>();
        while (received.Count < 3)
            received.AddRange(await receiver.ReceiveMessagesAsync(3 - received.Count, TimeSpan.FromSeconds(10)));
        await receiver.CompleteMessageAsync(received[0]);
        await receiver.AbandonMessageAsync(received[1]);
        await receiver.DeadLetterMessageAsync(received[2]);

        var (metrics, row) = await GetMetricsAsync();

        Assert.Equal(4, Long(row, "sent"));
        Assert.True(Long(row, "delivered") >= 3);
        Assert.Equal(1, Long(row, "completed"));
        Assert.Equal(1, Long(row, "abandoned"));
        Assert.Equal(1, Long(row, "deadLettered"));
        Assert.Equal(1, Long(row, "activeMessages"));
        Assert.Equal(1, Long(row, "scheduledMessages"));
        Assert.Equal(1, Long(row, "deadLetterMessages"));
        // The sender and receiver links, on a connection authenticated to this namespace.
        Assert.True(Long(row, "activeLinks") >= 2);

        var totals = metrics.GetProperty("totals");
        Assert.Equal("*", totals.GetProperty("name").GetString());
        Assert.True(Long(totals, "sent") >= 4);
        Assert.True(Long(totals, "activeLinks") >= Long(row, "activeLinks"));
        Assert.True(Long(metrics, "activeConnections") >= 1);
        Assert.True(metrics.GetProperty("timestamp").GetDateTimeOffset() > DateTimeOffset.UtcNow.AddMinutes(-1));
    }

    [Fact]
    public async Task Metrics_AreRunningTotals_NotRecountedPerRequest()
    {
        _fixture.GetNamespaceContext().CreateQueue("steady");
        await _client.CreateSender("steady").SendMessageAsync(new ServiceBusMessage("x"));

        var (_, first) = await GetMetricsAsync();
        var (_, second) = await GetMetricsAsync();

        Assert.Equal(1, Long(first, "sent"));
        Assert.Equal(1, Long(second, "sent"));
        Assert.Equal(1, Long(second, "activeMessages"));
    }

    [Fact]
    public async Task Metrics_ListNamespacesWithNoTrafficAsZero()
    {
        _fixture.GetNamespaceContext();

        var (_, row) = await GetMetricsAsync();

        Assert.Equal(0, Long(row, "sent"));
        Assert.Equal(0, Long(row, "activeMessages"));
    }

    [Fact]
    public async Task Diagnostics_IncludeTheSameBrokerMetrics()
    {
        _fixture.GetNamespaceContext().CreateQueue("diag");
        await _client.CreateSender("diag").SendMessageAsync(new ServiceBusMessage("x"));

        var diagnostics = await _http.GetFromJsonAsync<JsonElement>($"{Api}/diagnostics");

        Assert.True(diagnostics.TryGetProperty("threadPool", out _));
        var row = diagnostics.GetProperty("broker").GetProperty("namespaces").EnumerateArray()
            .Single(n => n.GetProperty("name").GetString() == _fixture.Namespace);
        Assert.Equal(1, Long(row, "sent"));
    }

    [Fact]
    public async Task Metrics_CarryTheSampledHistory_AndRatesFromIt()
    {
        _fixture.GetNamespaceContext().CreateQueue("sampled");
        var sender = _client.CreateSender("sampled");

        // The dashboard's sampler runs every 2s from startup; keep sending until a sample has
        // seen this namespace's traffic.
        JsonElement metrics = default, row = default;
        var deadline = DateTime.UtcNow.AddSeconds(20);
        do
        {
            await sender.SendMessageAsync(new ServiceBusMessage("x"));
            await Task.Delay(250);
            (metrics, row) = await GetMetricsAsync();
        }
        while (row.GetProperty("rates").GetProperty("sent").GetDouble() == 0 && DateTime.UtcNow < deadline);

        Assert.True(row.GetProperty("rates").GetProperty("sent").GetDouble() > 0);
        Assert.Equal(2000, metrics.GetProperty("intervalMs").GetInt32());
        Assert.Equal(300_000, metrics.GetProperty("windowMs").GetInt32());

        var history = metrics.GetProperty("history").EnumerateArray().ToList();
        Assert.NotEmpty(history);
        var stamps = history.Select(p => p.GetProperty("timestamp").GetDateTimeOffset()).ToList();
        Assert.Equal(stamps.Order(), stamps);
        Assert.True(history[^1].GetProperty("rates").GetProperty("sent").GetDouble() > 0);

        // ?since= returns only the samples taken after the one the page already has.
        var last = Uri.EscapeDataString(history[^1].GetProperty("timestamp").GetString()!);
        var newer = await _http.GetFromJsonAsync<JsonElement>($"{Api}/metrics?since={last}");
        Assert.All(newer.GetProperty("history").EnumerateArray(),
            p => Assert.True(p.GetProperty("timestamp").GetDateTimeOffset() > stamps[^1]));

        // ?namespace= swaps in that namespace's history; connections belong to none, so it has none.
        var own = await _http.GetFromJsonAsync<JsonElement>(
            $"{Api}/metrics?namespace={Uri.EscapeDataString(_fixture.Namespace)}");
        Assert.Equal(_fixture.Namespace, own.GetProperty("historyNamespace").GetString());
        var ownHistory = own.GetProperty("history").EnumerateArray().ToList();
        Assert.Contains(ownHistory, p => p.GetProperty("rates").GetProperty("sent").GetDouble() > 0);
        Assert.All(ownHistory, p => Assert.Equal(JsonValueKind.Null, p.GetProperty("activeConnections").ValueKind));
    }

    [Fact]
    public async Task Diagnostics_LeaveOutTheHistory()
    {
        var diagnostics = await _http.GetFromJsonAsync<JsonElement>($"{Api}/diagnostics");

        Assert.Equal(0, diagnostics.GetProperty("broker").GetProperty("history").GetArrayLength());
    }
}
