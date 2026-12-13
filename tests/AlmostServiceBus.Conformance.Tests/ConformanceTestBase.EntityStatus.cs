using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

namespace AlmostServiceBus.Conformance.Tests;

/// <summary>
/// Entity status (Active / Disabled / SendDisabled / ReceiveDisabled) on queues, topics and subscriptions.
/// </summary>
/// <remarks>
/// Each case uses fresh senders and receivers after changing a status: real Service Bus force-detaches the links
/// open on an entity whenever the entity is updated, which surfaces as a GeneralError rather than the status error.
/// </remarks>
public abstract partial class ConformanceTestBase
{
    private async Task SetQueueStatusAsync(string queue, EntityStatus status)
    {
        var properties = (await AdminClient.GetQueueAsync(queue)).Value;
        properties.Status = status;
        await AdminClient.UpdateQueueAsync(properties);
    }

    private async Task SetTopicStatusAsync(string topic, EntityStatus status)
    {
        var properties = (await AdminClient.GetTopicAsync(topic)).Value;
        properties.Status = status;
        await AdminClient.UpdateTopicAsync(properties);
    }

    private async Task SetSubscriptionStatusAsync(string topic, string subscription, EntityStatus status)
    {
        var properties = (await AdminClient.GetSubscriptionAsync(topic, subscription)).Value;
        properties.Status = status;
        await AdminClient.UpdateSubscriptionAsync(properties);
    }

    private async Task SendOneAsync(string entity, string body = "x", string? sessionId = null)
    {
        await using var sender = Client.CreateSender(entity);
        await sender.SendMessageAsync(new ServiceBusMessage(body) { SessionId = sessionId });
    }

    private async Task<ServiceBusReceivedMessage?> ReceiveOneAsync(string queue, SubQueue subQueue = SubQueue.None)
    {
        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = subQueue });
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3));
        if (message is not null)
            await receiver.CompleteMessageAsync(message);
        return message;
    }

    private async Task<ServiceBusReceivedMessage?> PeekOneAsync(string queue)
    {
        await using var receiver = Client.CreateReceiver(queue);
        return await receiver.PeekMessageAsync();
    }

    private static async Task<ServiceBusException> AssertEntityDisabledAsync(Func<Task> action)
    {
        var ex = await Assert.ThrowsAsync<ServiceBusException>(action);
        Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, ex.Reason);
        Assert.Contains("is currently disabled", ex.Message);
        return ex;
    }

    [Fact]
    public async Task Status_CreateQueueWithStatus_IsReportedBack()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { Status = EntityStatus.SendDisabled });

        Assert.Equal(EntityStatus.SendDisabled, (await AdminClient.GetQueueAsync(queue)).Value.Status);
        await AssertEntityDisabledAsync(() => SendOneAsync(queue));
    }

    [Fact]
    public async Task Status_DisabledQueue_RefusesSendReceiveAndDeadLetterReceive_ButNotPeek()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();
        await SendOneAsync(queue);
        await SetQueueStatusAsync(queue, EntityStatus.Disabled);

        await AssertEntityDisabledAsync(() => SendOneAsync(queue));
        await AssertEntityDisabledAsync(() => ReceiveOneAsync(queue));
        await AssertEntityDisabledAsync(() => ReceiveOneAsync(queue, SubQueue.DeadLetter));
        // .NET peeks over $management alone, which works whatever the status.
        Assert.NotNull(await PeekOneAsync(queue));
        Assert.Equal(1, (await AdminClient.GetQueueRuntimePropertiesAsync(queue)).Value.ActiveMessageCount);
    }

    [Fact]
    public async Task Status_SendDisabledQueue_RefusesSendAndSchedule_ButDelivers()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();
        await SendOneAsync(queue, "before");
        await SetQueueStatusAsync(queue, EntityStatus.SendDisabled);

        await AssertEntityDisabledAsync(() => SendOneAsync(queue));
        await AssertEntityDisabledAsync(async () =>
        {
            await using var sender = Client.CreateSender(queue);
            await sender.ScheduleMessageAsync(new ServiceBusMessage("later"), DateTimeOffset.UtcNow.AddHours(1));
        });
        Assert.NotNull(await PeekOneAsync(queue));
        Assert.Equal("before", (await ReceiveOneAsync(queue))?.Body.ToString());
    }

    [Fact]
    public async Task Status_ReceiveDisabledQueue_AcceptsSendsAndPeeks_ButRefusesReceiveAndDeadLetterReceive()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();
        await SetQueueStatusAsync(queue, EntityStatus.ReceiveDisabled);

        await SendOneAsync(queue);
        await AssertEntityDisabledAsync(() => ReceiveOneAsync(queue));
        await AssertEntityDisabledAsync(() => ReceiveOneAsync(queue, SubQueue.DeadLetter));
        Assert.NotNull(await PeekOneAsync(queue));
        Assert.Equal(1, (await AdminClient.GetQueueRuntimePropertiesAsync(queue)).Value.ActiveMessageCount);
    }

    [Fact]
    public async Task Status_ReceiveDisabled_LockedMessageCannotBeCompletedOrRenewed()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();
        await SendOneAsync(queue);
        await using var receiver = Client.CreateReceiver(queue);
        var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(locked);

        await SetQueueStatusAsync(queue, EntityStatus.ReceiveDisabled);

        await AssertEntityDisabledAsync(() => receiver.CompleteMessageAsync(locked));
        await AssertEntityDisabledAsync(() => receiver.RenewMessageLockAsync(locked));
    }

    [Fact]
    public async Task Status_ReceiveDisabledSessionQueue_RefusesSessionAccept()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { RequiresSession = true });
        await SendOneAsync(queue, sessionId: "s1");
        await SetQueueStatusAsync(queue, EntityStatus.ReceiveDisabled);

        await AssertEntityDisabledAsync(() => Client.AcceptSessionAsync(queue, "s1"));
        await AssertEntityDisabledAsync(() => Client.AcceptNextSessionAsync(queue));
    }

    [Fact]
    public async Task Status_DisabledTopic_RefusesPublishAndSubscriptionReceives_AndReportsSubscriptionsDisabled()
    {
        ThrowIfSkipped();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "s");
        await SetTopicStatusAsync(topic, EntityStatus.Disabled);

        await AssertEntityDisabledAsync(() => SendOneAsync(topic));
        await AssertEntityDisabledAsync(() => ReceiveOneAsync($"{topic}/Subscriptions/s"));
        Assert.Equal(EntityStatus.Disabled, (await AdminClient.GetSubscriptionAsync(topic, "s")).Value.Status);
    }

    [Fact]
    public async Task Status_SendDisabledTopic_RefusesPublish_ButSubscriptionsDeliver()
    {
        ThrowIfSkipped();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "s");
        await SendOneAsync(topic, "before");
        await SetTopicStatusAsync(topic, EntityStatus.SendDisabled);

        await AssertEntityDisabledAsync(() => SendOneAsync(topic));
        Assert.Equal(EntityStatus.Active, (await AdminClient.GetSubscriptionAsync(topic, "s")).Value.Status);
        await using var receiver = Client.CreateReceiver(topic, "s");
        Assert.Equal("before", (await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))?.Body.ToString());
    }

    [Fact]
    public async Task Status_TopicReceiveDisabledAndSubscriptionSendDisabled_AreRefused()
    {
        ThrowIfSkipped();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "s");

        await Assert.ThrowsAsync<ArgumentException>(() => SetTopicStatusAsync(topic, EntityStatus.ReceiveDisabled));
        await Assert.ThrowsAsync<ArgumentException>(() => SetSubscriptionStatusAsync(topic, "s", EntityStatus.SendDisabled));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            AdminClient.CreateSubscriptionAsync(new CreateSubscriptionOptions(topic, "s2") { Status = EntityStatus.SendDisabled }));
        Assert.Equal(EntityStatus.Active, (await AdminClient.GetTopicAsync(topic)).Value.Status);
    }

    [Theory]
    [InlineData("Disabled", "is currently disabled.")]
    [InlineData("ReceiveDisabled", "is currently disabled for Receive operations.")]
    public async Task Status_DisabledSubscription_KeepsTakingCopies_RefusesReceives_AllowsPeek(string status, string error)
    {
        ThrowIfSkipped();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "disabled");
        await CreateTestSubscriptionAsync(topic, "active");
        await SetSubscriptionStatusAsync(topic, "disabled", new EntityStatus(status));

        await SendOneAsync(topic);

        Assert.Equal(1, (await AdminClient.GetSubscriptionRuntimePropertiesAsync(topic, "disabled")).Value.ActiveMessageCount);
        Assert.Equal(1, (await AdminClient.GetSubscriptionRuntimePropertiesAsync(topic, "active")).Value.ActiveMessageCount);
        var ex = await AssertEntityDisabledAsync(() => ReceiveOneAsync($"{topic}/Subscriptions/disabled"));
        Assert.Contains($":Topic:{topic}|disabled' {error}", ex.Message);
        await using var browser = Client.CreateReceiver(topic, "disabled");
        Assert.NotNull(await browser.PeekMessageAsync());
    }

    [Fact]
    public async Task Status_ForwardingIntoDisabledQueue_DeadLettersOnTheSource()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var source = await CreateTestQueueAsync(new CreateQueueOptions("_") { ForwardTo = target });
        await SetQueueStatusAsync(target, EntityStatus.Disabled);

        await SendOneAsync(source);

        await using var deadLetters = Client.CreateReceiver(source, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var message = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(message);
        Assert.StartsWith("BR0012Messaging entity '", message.DeadLetterReason);
        Assert.Contains($":Queue:{target}' is currently disabled.", message.DeadLetterReason);
    }

    [Fact]
    public async Task Status_ForwardingIntoSendDisabledQueue_DeadLettersOnTheSource()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var source = await CreateTestQueueAsync(new CreateQueueOptions("_") { ForwardTo = target });
        await SetQueueStatusAsync(target, EntityStatus.SendDisabled);

        await SendOneAsync(source);

        await using var deadLetters = Client.CreateReceiver(source, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var message = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(message);
        Assert.StartsWith($"BR0012Messaging entity '", message.DeadLetterReason);
        Assert.Contains($":Queue:{target}' is currently disabled for Send operations.", message.DeadLetterReason);
    }

    [Fact]
    public async Task Status_ForwardingIntoReceiveDisabledQueue_StillDelivers()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var source = await CreateTestQueueAsync(new CreateQueueOptions("_") { ForwardTo = target });
        await SetQueueStatusAsync(target, EntityStatus.ReceiveDisabled);

        await SendOneAsync(source);
        await Task.Delay(2000);

        Assert.Equal(1, (await AdminClient.GetQueueRuntimePropertiesAsync(target)).Value.ActiveMessageCount);
        Assert.Equal(0, (await AdminClient.GetQueueRuntimePropertiesAsync(source)).Value.DeadLetterMessageCount);
    }
}
