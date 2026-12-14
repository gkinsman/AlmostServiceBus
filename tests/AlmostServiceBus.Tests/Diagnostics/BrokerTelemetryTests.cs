using System.Diagnostics;
using AlmostServiceBus.Core.Amqp;
using AlmostServiceBus.Core.Broker;
using AlmostServiceBus.Core.Diagnostics;
using AlmostServiceBus.Tests.TestHelpers;
using static AlmostServiceBus.Core.Diagnostics.AlmostServiceBusDiagnostics;

namespace AlmostServiceBus.Tests.Diagnostics;

public class BrokerTelemetryTests : IDisposable
{
    // The W3C example context, as the Azure SDK would write it into Diagnostic-Id.
    private const string TraceId = "0af7651916cd43dd8448eb211c80319c";
    private const string SpanId = "b7ad6b7169203331";
    private const string TraceParent = $"00-{TraceId}-{SpanId}-01";

    private readonly TelemetryCapture _capture = new();
    private readonly string _namespace = $"otel-{Guid.NewGuid():N}";
    private readonly NamespaceContext _ns;

    public BrokerTelemetryTests()
    {
        _ns = new NamespaceRegistry().GetOrCreate(_namespace);
    }

    public void Dispose() => _capture.Dispose();

    private static BrokeredMessage TracedMessage(string id = "m1") => new()
    {
        MessageId = id,
        CorrelationId = "conversation-1",
        ApplicationProperties = { ["Diagnostic-Id"] = TraceParent },
    };

    [Fact]
    public void Complete_RecordsSettleSpanInTheMessagesTrace()
    {
        var queue = _ns.CreateQueue("orders");
        queue.Enqueue(TracedMessage());
        var message = queue.TryDequeueImmediate()!;

        queue.Complete(message.LockToken!);

        var span = Assert.Single(_capture.SpansIn(_namespace));
        Assert.Equal("complete orders", span.DisplayName);
        Assert.Equal(ActivityKind.Server, span.Kind);
        Assert.Equal(TraceId, span.TraceId.ToHexString());
        Assert.Equal(SpanId, span.ParentSpanId.ToHexString());
        Assert.Equal("servicebus", span.GetTagItem(Tags.MessagingSystem));
        Assert.Equal("settle", span.GetTagItem(Tags.OperationType));
        Assert.Equal("complete", span.GetTagItem(Tags.DispositionStatus));
        Assert.Equal("orders", span.GetTagItem(Tags.DestinationName));
        Assert.Equal("m1", span.GetTagItem(Tags.MessageId));
        Assert.Equal("conversation-1", span.GetTagItem(Tags.ConversationId));
        Assert.Equal(1, span.GetTagItem(Tags.DeliveryCount));
        Assert.Equal(ActivityStatusCode.Unset, span.Status);
    }

    [Fact]
    public void Settlements_AreCountedPerOutcome()
    {
        var queue = _ns.CreateQueue("work");
        queue.MaxDeliveryCount = 1;
        for (var i = 0; i < 4; i++)
            queue.Enqueue(new BrokeredMessage { MessageId = $"m{i}" });

        queue.Complete(queue.TryDequeueImmediate()!.LockToken!);
        queue.Defer(queue.TryDequeueImmediate()!.LockToken!);
        queue.DeadLetter(queue.TryDequeueImmediate()!.LockToken!, "bad", "it was bad");
        // Abandoning past MaxDeliveryCount dead-letters it.
        queue.Abandon(queue.TryDequeueImmediate()!.LockToken!);

        Assert.Equal(1, Sum(Metrics.MessagesCompleted));
        Assert.Equal(1, Sum(Metrics.MessagesDeferred));
        Assert.Equal(1, Sum(Metrics.MessagesAbandoned));

        var deadLettered = _capture.MeasurementsOf(Metrics.MessagesDeadLettered, _namespace);
        Assert.Equal(["client", "max_delivery_count"],
            deadLettered.Select(m => (string)m.Tag(Tags.DeadLetterCause)!).Order());
        Assert.All(deadLettered, m => Assert.Equal("work", m.Tag(Tags.DestinationName)));

        var spans = _capture.SpansIn(_namespace);
        Assert.Equal(["abandon", "complete", "dead_letter", "defer"],
            spans.Select(s => (string)s.GetTagItem(Tags.DispositionStatus)!).Order());
        var deadLetterSpan = spans.Single(s => s.DisplayName == "dead_letter work");
        Assert.Equal("bad", deadLetterSpan.GetTagItem(Tags.DeadLetterReason));
        var abandonSpan = spans.Single(s => s.DisplayName == "abandon work");
        var dlqEvent = Assert.Single(abandonSpan.Events);
        Assert.Equal("dead_lettered", dlqEvent.Name);
    }

    [Fact]
    public void Complete_AfterTheLockExpired_FailsTheSpan()
    {
        var queue = _ns.CreateQueue("slow");
        queue.LockDuration = TimeSpan.FromMilliseconds(1);
        queue.Enqueue(TracedMessage());
        var message = queue.TryDequeueImmediate()!;
        Thread.Sleep(20);

        Assert.Throws<MessageLockLostException>(() => queue.Complete(message.LockToken!));

        var span = Assert.Single(_capture.SpansIn(_namespace));
        Assert.Equal(ActivityStatusCode.Error, span.Status);
        Assert.Equal(typeof(MessageLockLostException).FullName, span.GetTagItem(Tags.ErrorType));
        Assert.Empty(_capture.MeasurementsOf(Metrics.MessagesCompleted, _namespace));
    }

    [Fact]
    public void DeadLetter_WithAnUnknownLockToken_FailsTheSpan()
    {
        var queue = _ns.CreateQueue("unknown-token");

        Assert.Throws<MessageLockLostException>(() => queue.DeadLetter(Guid.NewGuid().ToString(), "reason", null));

        var span = Assert.Single(_capture.SpansIn(_namespace));
        Assert.Equal(ActivityStatusCode.Error, span.Status);
        Assert.Equal("dead_letter", span.GetTagItem(Tags.DispositionStatus));
        Assert.Equal(typeof(MessageLockLostException).FullName, span.GetTagItem(Tags.ErrorType));
        Assert.Empty(_capture.MeasurementsOf(Metrics.MessagesDeadLettered, _namespace));
    }

    [Fact]
    public void TopicPublish_RecordsFanOutSpanAndSubscriptionIdentity()
    {
        _ns.CreateSubscription("events", "a");
        _ns.CreateSubscription("events", "b");
        var topic = _ns.GetTopic("events")!;

        topic.Publish(TracedMessage());

        var publish = Assert.Single(_capture.SpansIn(_namespace));
        Assert.Equal("publish events", publish.DisplayName);
        Assert.Equal(ActivityKind.Internal, publish.Kind);
        Assert.Equal(TraceId, publish.TraceId.ToHexString());
        Assert.Equal(2, publish.GetTagItem(Tags.FanOutSubscriptions));

        // A subscription's messages are settled as {topic} + subscription name.
        var subQueue = _ns.GetSubscription("events", "a")!.Queue;
        subQueue.Complete(subQueue.TryDequeueImmediate()!.LockToken!);
        var complete = _capture.SpansIn(_namespace).Single(s => s.DisplayName == "complete events");
        Assert.Equal("events", complete.GetTagItem(Tags.DestinationName));
        Assert.Equal("a", complete.GetTagItem(Tags.SubscriptionName));
        Assert.Equal(TraceId, complete.TraceId.ToHexString());
    }

    [Fact]
    public void Spans_DoNotParentOnAStoppedSpanCapturedByATimer()
    {
        // A queue's lock-sweep timer captures the execution context the queue was created in.
        // If that was inside a span, the sweep later runs with the stopped span as current.
        using var source = new ActivitySource("stale-parent-test");
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s == source,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
        };
        ActivitySource.AddActivityListener(listener);

        ExecutionContext captured;
        using (source.StartActivity("create queue"))
            captured = ExecutionContext.Capture()!;

        _ns.CreateSubscription("forwarded", "s");
        ExecutionContext.Run(captured, _ =>
        {
            Assert.True(Activity.Current!.IsStopped);
            _ns.GetTopic("forwarded")!.Publish(new BrokeredMessage());
        }, null);

        var publish = Assert.Single(_capture.SpansIn(_namespace));
        Assert.Equal(default, publish.ParentSpanId);
    }

    [Fact]
    public void RouteMessage_CountsSentMessages()
    {
        _ns.CreateQueue("inbox");
        var endpoint = new SenderLinkEndpoint(_ns, "inbox");

        endpoint.RouteMessage("inbox", new BrokeredMessage());
        endpoint.RouteMessage("inbox", new BrokeredMessage());
        Assert.Throws<InvalidOperationException>(() => endpoint.RouteMessage("missing", new BrokeredMessage()));

        var sent = _capture.MeasurementsOf(Metrics.MessagesSent, _namespace);
        Assert.Equal(2, sent.Sum(m => m.Value));
        Assert.All(sent, m => Assert.Equal("inbox", m.Tag(Tags.DestinationName)));
    }

    [Fact]
    public void QueueDepthGauge_ReportsActiveDeferredAndDeadLetteredMessages()
    {
        var queue = _ns.CreateQueue("depth");
        for (var i = 0; i < 4; i++)
            queue.Enqueue(new BrokeredMessage());
        queue.Defer(queue.TryDequeueImmediate()!.LockToken!);
        queue.DeadLetter(queue.TryDequeueImmediate()!.LockToken!, null, null);
        _ns.CreateSubscription("depth-topic", "sub").Queue.Enqueue(new BrokeredMessage());

        _capture.RecordObservableInstruments();

        var depth = _capture.MeasurementsOf(Metrics.QueueDepth, _namespace);
        long Depth(string destination, string state) => depth.Single(m =>
            Equals(m.Tag(Tags.DestinationName), destination) && Equals(m.Tag(Tags.MessageState), state)).Value;
        Assert.Equal(2, Depth("depth", "active"));
        Assert.Equal(1, Depth("depth", "deferred"));
        Assert.Equal(1, Depth("depth", "dead_lettered"));
        Assert.Equal(1, Depth("depth-topic", "active"));
        Assert.Equal("sub", depth.First(m => Equals(m.Tag(Tags.DestinationName), "depth-topic")).Tag(Tags.SubscriptionName));
    }

    [Fact]
    public void QueueDepthGauge_ReportsScheduledMessagesPerEntity()
    {
        _ns.CreateQueue("later");
        using var scheduler = new ScheduledMessageProcessor(_ns);
        scheduler.Schedule("later", new BrokeredMessage { ScheduledEnqueueTimeUtc = DateTimeOffset.UtcNow.AddHours(1) }, _ns);
        scheduler.Schedule("later", new BrokeredMessage { ScheduledEnqueueTimeUtc = DateTimeOffset.UtcNow.AddHours(1) }, _ns);

        _capture.RecordObservableInstruments();

        var scheduled = _capture.MeasurementsOf(Metrics.QueueDepth, _namespace)
            .Single(m => Equals(m.Tag(Tags.MessageState), "scheduled"));
        Assert.Equal("later", scheduled.Tag(Tags.DestinationName));
        Assert.Equal(2, scheduled.Value);
    }

    [Theory]
    [InlineData("Diagnostic-Id")]
    [InlineData("traceparent")]
    public void ExtractContext_ReadsW3CTraceParent(string property)
    {
        var context = BrokerTelemetry.ExtractContext(new Dictionary<string, object>
        {
            [property] = TraceParent,
            ["tracestate"] = "vendor=value",
        });

        Assert.Equal(TraceId, context.TraceId.ToHexString());
        Assert.Equal(SpanId, context.SpanId.ToHexString());
        Assert.True(context.IsRemote);
        Assert.Equal("vendor=value", context.TraceState);
    }

    [Theory]
    [InlineData("|legacy-hierarchical-id.1.")]
    [InlineData("not a traceparent")]
    public void ExtractContext_IgnoresValuesThatAreNotTraceParents(string value)
    {
        Assert.Equal(default, BrokerTelemetry.ExtractContext(new Dictionary<string, object> { ["Diagnostic-Id"] = value }));
        Assert.Equal(default, BrokerTelemetry.ExtractContext(new Dictionary<string, object> { ["Diagnostic-Id"] = 42 }));
    }

    private long Sum(string instrument) => _capture.MeasurementsOf(instrument, _namespace).Sum(m => m.Value);
}
