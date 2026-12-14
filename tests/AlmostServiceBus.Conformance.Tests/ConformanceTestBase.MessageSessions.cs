using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

namespace AlmostServiceBus.Conformance.Tests;

/// <summary>
/// Session enumeration: <see cref="ServiceBusClient.GetMessageSessionsAsync(string, CancellationToken)"/> and its
/// overloads (<c>com.microsoft:get-message-sessions</c>).
/// </summary>
public abstract partial class ConformanceTestBase
{
    private static async Task<List<string>> ToListAsync(IAsyncEnumerable<string> sessions)
    {
        var ids = new List<string>();
        await foreach (var id in sessions)
            ids.Add(id);
        return ids;
    }

    private async Task SetSessionStateAsync(string queue, string sessionId, string? state)
    {
        await using var receiver = await Client.AcceptSessionAsync(queue, sessionId);
        await receiver.SetSessionStateAsync(state is null ? null : new BinaryData(state));
    }

    /// <summary>The broker's clock, read from a message's enqueued time, so a cutoff is not skewed by the local clock.</summary>
    private async Task<DateTimeOffset> BrokerNowAsync(string sessionQueue)
    {
        await using var sender = Client.CreateSender(sessionQueue);
        await sender.SendMessageAsync(new ServiceBusMessage("clock") { SessionId = "zz-clock" });
        await using var receiver = await Client.AcceptSessionAsync(sessionQueue, "zz-clock",
            new ServiceBusSessionReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        return message.EnqueuedTime;
    }

    [Fact]
    public async Task Sessions_List_StateSessionsFirst_ThenSessionsWithAnyMessage_InTheOrderTheyAppeared()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { RequiresSession = true });
        await SendOneAsync(queue, sessionId: "s-c");
        await SetSessionStateAsync(queue, "s-state", "st");
        await SendOneAsync(queue, sessionId: "s-a");
        await SendOneAsync(queue, sessionId: "s-deferred");
        await using (var sender = Client.CreateSender(queue))
            await sender.ScheduleMessageAsync(new ServiceBusMessage("x") { SessionId = "s-scheduled" }, DateTimeOffset.UtcNow.AddHours(1));
        await SetSessionStateAsync(queue, "s-cleared", "st");
        await SetSessionStateAsync(queue, "s-cleared", null);
        await SendOneAsync(queue, sessionId: "s-completed");
        await using (var receiver = await Client.AcceptSessionAsync(queue, "s-completed"))
            await receiver.CompleteMessageAsync((await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))!);
        await using (var receiver = await Client.AcceptSessionAsync(queue, "s-deferred"))
            await receiver.DeferMessageAsync((await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))!);
        await using var locked = await Client.AcceptSessionAsync(queue, "s-a");
        Assert.NotNull(await locked.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));

        var ids = await ToListAsync(Client.GetMessageSessionsAsync(queue));

        Assert.Equal(["s-state", "s-c", "s-a", "s-deferred", "s-scheduled"], ids);
    }

    [Fact]
    public async Task Sessions_List_SessionThatEmptiesAndRefills_MovesToTheEnd()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { RequiresSession = true });
        await SendOneAsync(queue, sessionId: "a");
        await SendOneAsync(queue, sessionId: "b");
        await using (var receiver = await Client.AcceptSessionAsync(queue, "a"))
            await receiver.CompleteMessageAsync((await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))!);
        Assert.Equal(["b"], await ToListAsync(Client.GetMessageSessionsAsync(queue)));

        await SendOneAsync(queue, sessionId: "a");

        Assert.Equal(["b", "a"], await ToListAsync(Client.GetMessageSessionsAsync(queue)));
    }

    [Fact]
    public async Task Sessions_List_StateUpdatedAfter_OnlySessionsWhoseStateWasSetSince()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { RequiresSession = true });
        await SetSessionStateAsync(queue, "old", "st");
        await SetSessionStateAsync(queue, "cleared-later", "st");
        await Task.Delay(1000);
        var cutoff = await BrokerNowAsync(queue);
        await Task.Delay(1000);
        await SetSessionStateAsync(queue, "new", "st");
        await SetSessionStateAsync(queue, "cleared-later", null);
        await SendOneAsync(queue, sessionId: "messages-only");
        await SendOneAsync(queue, sessionId: "old"); // a message is not a state update

        Assert.Equal(["new"], await ToListAsync(Client.GetMessageSessionsAsync(queue, cutoff)));
        Assert.Empty(await ToListAsync(Client.GetMessageSessionsAsync(queue, cutoff.AddDays(1))));
        Assert.Equal(["old", "new"], await ToListAsync(Client.GetMessageSessionsAsync(queue, DateTimeOffset.MinValue)));
    }

    [Fact]
    public async Task Sessions_List_PagesPastTheSdkPageSize()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { RequiresSession = true });
        await using var sender = Client.CreateSender(queue);
        using var batch = await sender.CreateMessageBatchAsync();
        for (var i = 0; i < 130; i++)
            Assert.True(batch.TryAddMessage(new ServiceBusMessage("x") { SessionId = $"s-{i:D3}" }));
        await sender.SendMessagesAsync(batch);

        var ids = await ToListAsync(Client.GetMessageSessionsAsync(queue));

        Assert.Equal(Enumerable.Range(0, 130).Select(i => $"s-{i:D3}"), ids);
    }

    [Fact]
    public async Task Sessions_List_Subscription()
    {
        ThrowIfSkipped();
        var topic = await CreateTestTopicAsync();
        await AdminClient.CreateSubscriptionAsync(new CreateSubscriptionOptions(topic, "s") { RequiresSession = true });
        await SendOneAsync(topic, sessionId: "z");
        await SendOneAsync(topic, sessionId: "y");

        Assert.Equal(["z", "y"], await ToListAsync(Client.GetMessageSessionsAsync(topic, "s")));
    }

    [Fact]
    public async Task Sessions_List_EntityWithoutSessions_ThrowsInvalidOperation()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => ToListAsync(Client.GetMessageSessionsAsync(queue)));
        Assert.Contains("Ensure RequiresSession is set to true", ex.Message);
    }

    [Fact]
    public async Task Sessions_List_WorksWhileTheQueueIsDisabled()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { RequiresSession = true });
        await SendOneAsync(queue, sessionId: "a");
        await SetQueueStatusAsync(queue, EntityStatus.Disabled);

        Assert.Equal(["a"], await ToListAsync(Client.GetMessageSessionsAsync(queue)));
    }
}
