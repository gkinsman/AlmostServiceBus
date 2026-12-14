using Azure.Messaging.ServiceBus;
using AlmostServiceBus.Core.Broker;
using AlmostServiceBus.TestHost;

namespace AlmostServiceBus.SdkIntegration.Tests;

/// <summary>
/// <see cref="ServiceBusClient.GetMessageSessionsAsync(string, CancellationToken)"/> and its overloads, which send
/// <c>com.microsoft:get-message-sessions</c> to the entity's $management node.
/// </summary>
public class MessageSessionsTests : IAsyncLifetime
{
    private readonly ServiceBusEmulatorFixture _fixture = new();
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
        await _fixture.DisposeAsync();
    }

    private QueueEntity SessionQueue(string name)
    {
        var queue = _fixture.GetNamespaceContext().CreateQueue(name);
        queue.RequiresSession = true;
        return queue;
    }

    private static async Task<List<string>> ToList(IAsyncEnumerable<string> sessions)
    {
        var ids = new List<string>();
        await foreach (var id in sessions)
            ids.Add(id);
        return ids;
    }

    private async Task Send(string entity, string sessionId, DateTimeOffset? scheduled = null)
    {
        await using var sender = _client.CreateSender(entity);
        var message = new ServiceBusMessage("x") { SessionId = sessionId };
        if (scheduled is { } at)
            message.ScheduledEnqueueTime = at;
        await sender.SendMessageAsync(message);
    }

    private async Task SetState(string queue, string sessionId, string? state)
    {
        await using var receiver = await _client.AcceptSessionAsync(queue, sessionId);
        await receiver.SetSessionStateAsync(state is null ? null : new BinaryData(state));
    }

    [Fact]
    public async Task ListsSessionsWithStateFirst_ThenSessionsWithMessages_InTheOrderTheyAppeared()
    {
        SessionQueue("q");
        await Send("q", "a-msgs");
        await SetState("q", "b-state", "st");
        await Send("q", "c-deferred");
        await Send("q", "d-scheduled", DateTimeOffset.UtcNow.AddHours(1));
        await SetState("q", "e-cleared", "st");
        await SetState("q", "e-cleared", null);
        await using (var receiver = await _client.AcceptSessionAsync("q", "c-deferred"))
            await receiver.DeferMessageAsync((await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))!);

        var ids = await ToList(_client.GetMessageSessionsAsync("q"));

        Assert.Equal(["b-state", "a-msgs", "c-deferred", "d-scheduled"], ids);
    }

    [Fact]
    public async Task SessionStateUpdatedAfter_ListsOnlySessionsWhoseStateChangedSince()
    {
        SessionQueue("q");
        await SetState("q", "old", "st");
        await Task.Delay(50);
        var cutoff = DateTimeOffset.UtcNow;
        await Task.Delay(50);
        await SetState("q", "new", "st");
        await Send("q", "messages-only");

        Assert.Equal(["new"], await ToList(_client.GetMessageSessionsAsync("q", cutoff)));
        Assert.Empty(await ToList(_client.GetMessageSessionsAsync("q", DateTimeOffset.UtcNow.AddMinutes(1))));
    }

    [Fact]
    public async Task MoreSessionsThanOnePage_AreAllListed()
    {
        SessionQueue("q");
        await using var sender = _client.CreateSender("q");
        var batch = await sender.CreateMessageBatchAsync();
        for (var i = 0; i < 250; i++)
            Assert.True(batch.TryAddMessage(new ServiceBusMessage("x") { SessionId = $"s-{i:D3}" }));
        await sender.SendMessagesAsync(batch);

        var ids = await ToList(_client.GetMessageSessionsAsync("q"));

        Assert.Equal(Enumerable.Range(0, 250).Select(i => $"s-{i:D3}"), ids);
    }

    [Fact]
    public async Task Subscription_ListsItsSessions()
    {
        var sub = _fixture.GetNamespaceContext().CreateSubscription("t", "s");
        sub.RequiresSession = true;
        await Send("t", "z");
        await Send("t", "y");

        Assert.Equal(["z", "y"], await ToList(_client.GetMessageSessionsAsync("t", "s")));
    }

    [Fact]
    public async Task EmptyQueue_ListsNothing()
    {
        SessionQueue("q");

        Assert.Empty(await ToList(_client.GetMessageSessionsAsync("q")));
    }

    [Fact]
    public async Task QueueWithoutSessions_ThrowsInvalidOperation()
    {
        _fixture.GetNamespaceContext().CreateQueue("plain");

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => ToList(_client.GetMessageSessionsAsync("plain")));
        Assert.Contains("RequiresSession", ex.Message);
    }

    [Fact]
    public async Task DisabledQueue_StillListsSessions()
    {
        var queue = SessionQueue("q");
        await Send("q", "a");
        queue.Status = EntityStatus.Disabled;

        Assert.Equal(["a"], await ToList(_client.GetMessageSessionsAsync("q")));
    }
}
