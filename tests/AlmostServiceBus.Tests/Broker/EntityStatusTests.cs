using AlmostServiceBus.Core.Broker;

namespace AlmostServiceBus.Tests.Broker;

/// <summary>
/// Entity status rules at broker level. Each expectation was recorded against a real namespace (see EntityStatus).
/// </summary>
public class EntityStatusTests
{
    private static BrokeredMessage Message(string? sessionId = null) => new() { Body = [1], SessionId = sessionId };

    [Theory]
    [InlineData(EntityStatus.Active, false, false)]
    [InlineData(EntityStatus.Disabled, true, true)]
    [InlineData(EntityStatus.SendDisabled, true, false)]
    [InlineData(EntityStatus.ReceiveDisabled, false, true)]
    public void Queue_StatusBlocksSendAndReceive(EntityStatus status, bool sendBlocked, bool receiveBlocked)
    {
        var queue = new NamespaceContext("ns").CreateQueue("q");

        queue.Status = status;

        Assert.Equal(sendBlocked, queue.IsSendDisabled);
        Assert.Equal(receiveBlocked, queue.IsReceiveDisabled);
    }

    [Theory]
    [InlineData(EntityStatus.Disabled, true)]
    [InlineData(EntityStatus.SendDisabled, false)]
    [InlineData(EntityStatus.ReceiveDisabled, true)]
    public void DeadLetterQueue_FollowsParentReceiveStatus(EntityStatus status, bool receiveBlocked)
    {
        var queue = new NamespaceContext("ns").CreateQueue("q");

        queue.Status = status;

        Assert.Equal(receiveBlocked, queue.DeadLetterQueue.IsReceiveDisabled);
        Assert.False(queue.DeadLetterQueue.IsSendDisabled);
        Assert.Equal(status, queue.DeadLetterQueue.Status);
    }

    [Theory]
    [InlineData(EntityStatus.Disabled, true, true)]
    [InlineData(EntityStatus.SendDisabled, true, false)]
    public void Topic_DisabledAlsoDisablesSubscriptionReceives(EntityStatus status, bool publishBlocked, bool subscriptionReceiveBlocked)
    {
        var ns = new NamespaceContext("ns");
        var sub = ns.CreateSubscription("t", "s");
        var topic = ns.GetTopic("t")!;

        topic.Status = status;

        Assert.Equal(publishBlocked, topic.IsSendDisabled);
        Assert.Equal(subscriptionReceiveBlocked, sub.Queue.IsReceiveDisabled);
        Assert.Equal(subscriptionReceiveBlocked, sub.Queue.DeadLetterQueue.IsReceiveDisabled);
        Assert.Equal(EntityStatus.Active, sub.Status);
        Assert.Equal(subscriptionReceiveBlocked ? EntityStatus.Disabled : EntityStatus.Active, sub.ReportedStatus);
    }

    [Fact]
    public void Topic_ReEnabled_SubscriptionReportsItsOwnStatusAgain()
    {
        var ns = new NamespaceContext("ns");
        var sub = ns.CreateSubscription("t", "s");
        sub.Status = EntityStatus.ReceiveDisabled;
        var topic = ns.GetTopic("t")!;

        topic.Status = EntityStatus.Disabled;
        Assert.Equal(EntityStatus.Disabled, sub.ReportedStatus);
        topic.Status = EntityStatus.Active;

        Assert.Equal(EntityStatus.ReceiveDisabled, sub.ReportedStatus);
        Assert.True(sub.Queue.IsReceiveDisabled);
    }

    [Theory]
    [InlineData(EntityStatus.Disabled)]
    [InlineData(EntityStatus.ReceiveDisabled)]
    public void DisabledSubscription_StillTakesItsCopyOfEveryPublish(EntityStatus status)
    {
        var ns = new NamespaceContext("ns");
        var disabled = ns.CreateSubscription("t", "disabled");
        var active = ns.CreateSubscription("t", "active");
        disabled.Status = status;

        ns.GetTopic("t")!.Publish(Message());

        Assert.Equal(1, disabled.Queue.MessageCount);
        Assert.Equal(1, active.Queue.MessageCount);
        Assert.True(disabled.Queue.IsReceiveDisabled);
    }

    [Fact]
    public void ReceiveDisabledMessage_NamesTheEntityAsAzureDoes()
    {
        var ns = new NamespaceContext("ns");
        var queue = ns.CreateQueue("q");
        var sub = ns.CreateSubscription("t", "s");

        queue.Status = EntityStatus.Disabled;
        sub.Status = EntityStatus.ReceiveDisabled;

        var queueError = Assert.Throws<EntityDisabledException>(queue.ThrowIfReceiveDisabled);
        Assert.Equal("Messaging entity 'ns:Queue:q' is currently disabled.", queueError.Message);
        var dlqError = Assert.Throws<EntityDisabledException>(queue.DeadLetterQueue.ThrowIfReceiveDisabled);
        Assert.Equal("Messaging entity 'ns:Queue:q' is currently disabled.", dlqError.Message);
        var subError = Assert.Throws<EntityDisabledException>(sub.Queue.ThrowIfReceiveDisabled);
        Assert.Equal("Messaging entity 'ns:Topic:t|s' is currently disabled for Receive operations.", subError.Message);
    }

    [Fact]
    public void StatusChanged_RaisedOnQueueItsDeadLetterQueueAndTopicSubscriptions()
    {
        var ns = new NamespaceContext("ns");
        var queue = ns.CreateQueue("q");
        var sub = ns.CreateSubscription("t", "s");
        var raised = new List<string>();
        queue.StatusChanged += () => raised.Add("queue");
        queue.DeadLetterQueue.StatusChanged += () => raised.Add("dlq");
        sub.Queue.StatusChanged += () => raised.Add("sub");

        queue.Status = EntityStatus.ReceiveDisabled;
        queue.Status = EntityStatus.ReceiveDisabled; // unchanged: no event
        ns.GetTopic("t")!.Status = EntityStatus.Disabled;

        Assert.Equal(["queue", "dlq", "sub"], raised);
    }

    [Fact]
    public void ForwardingToDisabledQueue_DeadLettersOnTheSource()
    {
        var ns = new NamespaceContext("ns");
        var target = ns.CreateQueue("target");
        var source = ns.CreateQueue("source");
        source.ForwardTo = "target";
        target.Status = EntityStatus.Disabled;

        source.Enqueue(Message());

        Assert.Equal(0, target.MessageCount);
        var deadLettered = source.DeadLetterQueue.TryDequeueImmediate();
        Assert.NotNull(deadLettered);
        Assert.Equal(
            "BR0012Messaging entity 'ns:Queue:target' is currently disabled. For more information please see https://aka.ms/ServiceBusExceptions .",
            deadLettered.DeadLetterReason);
    }

    [Fact]
    public void ForwardingToSendDisabledQueue_DeadLettersOnTheSource()
    {
        var ns = new NamespaceContext("ns");
        var target = ns.CreateQueue("target");
        var source = ns.CreateQueue("source");
        source.ForwardTo = "target";
        target.Status = EntityStatus.SendDisabled;

        source.Enqueue(Message());

        Assert.Equal(0, target.MessageCount);
        Assert.Equal("BR0012Messaging entity 'ns:Queue:target' is currently disabled for Send operations.",
            source.DeadLetterQueue.TryDequeueImmediate()?.DeadLetterReason);
    }

    [Fact]
    public void ForwardingToReceiveDisabledQueue_StillDelivers()
    {
        var ns = new NamespaceContext("ns");
        var target = ns.CreateQueue("target");
        var source = ns.CreateQueue("source");
        source.ForwardTo = "target";
        target.Status = EntityStatus.ReceiveDisabled;
        source.Status = EntityStatus.Disabled; // a disabled source still forwards

        source.Enqueue(Message());

        Assert.Equal(1, target.MessageCount);
        Assert.Equal(0, source.DeadLetterQueue.MessageCount);
    }

    [Fact]
    public void ForwardingToDisabledTopic_DeadLettersOnTheSource()
    {
        var ns = new NamespaceContext("ns");
        var sub = ns.CreateSubscription("target", "s");
        var source = ns.CreateQueue("source");
        source.ForwardTo = "target";
        ns.GetTopic("target")!.Status = EntityStatus.Disabled;

        source.Enqueue(Message());

        Assert.Equal(0, sub.Queue.MessageCount);
        Assert.StartsWith("BR0012Messaging entity 'ns:Topic:target' is currently disabled.",
            source.DeadLetterQueue.TryDequeueImmediate()?.DeadLetterReason);
    }

    [Theory]
    [InlineData("Active", EntityStatus.Active)]
    [InlineData("Disabled", EntityStatus.Disabled)]
    [InlineData("SendDisabled", EntityStatus.SendDisabled)]
    [InlineData("ReceiveDisabled", EntityStatus.ReceiveDisabled)]
    [InlineData("Creating", null)]
    [InlineData(null, null)]
    public void Parse_KnowsTheFourStatuses(string? text, EntityStatus? expected) =>
        Assert.Equal(expected, EntityStatusExtensions.Parse(text));
}
