namespace AlmostServiceBus.Core.Diagnostics;

/// <summary>
/// Names of the emulator's OpenTelemetry signals. The broker emits traces through a
/// <see cref="System.Diagnostics.ActivitySource"/> and metrics through a
/// <see cref="System.Diagnostics.Metrics.Meter"/>, both called <see cref="SourceName"/>, using only
/// <c>System.Diagnostics</c>: subscribe with any OpenTelemetry pipeline, for example
/// <code>
/// services.AddOpenTelemetry()
///     .WithTracing(t =&gt; t.AddSource(AlmostServiceBusDiagnostics.SourceName))
///     .WithMetrics(m =&gt; m.AddMeter(AlmostServiceBusDiagnostics.SourceName));
/// </code>
/// Nothing is recorded, and next to nothing is spent, until something listens.
/// </summary>
/// <remarks>
/// Span names and attributes follow the OpenTelemetry messaging semantic conventions
/// (<c>messaging.system</c> = <c>servicebus</c>, span name <c>{operation} {destination}</c>).
/// Broker spans are parented on the trace context the client put on the message
/// (the Azure SDK's <c>Diagnostic-Id</c> application property, or a W3C <c>traceparent</c>), so
/// they appear inside the client's trace.
/// </remarks>
public static class AlmostServiceBusDiagnostics
{
    /// <summary>The name of both the <c>ActivitySource</c> and the <c>Meter</c>.</summary>
    public const string SourceName = "AlmostServiceBus";

    /// <summary>Value of <see cref="Tags.MessagingSystem"/> (the semantic conventions' value for Azure Service Bus).</summary>
    public const string MessagingSystemValue = "servicebus";

    /// <summary>Application properties the broker reads a message's trace context from, in order.</summary>
    public static readonly IReadOnlyList<string> TraceParentProperties = ["Diagnostic-Id", "traceparent"];

    /// <summary>Attribute keys on spans and metrics.</summary>
    public static class Tags
    {
        public const string MessagingSystem = "messaging.system";
        public const string OperationName = "messaging.operation.name";
        public const string OperationType = "messaging.operation.type";
        public const string DestinationName = "messaging.destination.name";
        public const string SubscriptionName = "messaging.destination.subscription.name";
        public const string MessageId = "messaging.message.id";
        public const string ConversationId = "messaging.message.conversation_id";
        public const string BatchMessageCount = "messaging.batch.message_count";
        public const string DeliveryCount = "messaging.servicebus.message.delivery_count";
        public const string EnqueuedTime = "messaging.servicebus.message.enqueued_time";
        public const string DispositionStatus = "messaging.servicebus.disposition_status";
        public const string ErrorType = "error.type";

        /// <summary>The emulator namespace (taken from the connection string's key name).</summary>
        public const string Namespace = "almostservicebus.namespace";
        public const string SessionId = "almostservicebus.session.id";
        public const string SequenceNumber = "almostservicebus.message.sequence_number";
        public const string DeadLetterReason = "almostservicebus.dead_letter.reason";
        /// <summary>Why a message was dead-lettered: <c>client</c>, <c>max_delivery_count</c>, <c>expired</c> or <c>on_arrival</c>.</summary>
        public const string DeadLetterCause = "almostservicebus.dead_letter.cause";
        /// <summary>Set on a topic publish that duplicate detection dropped.</summary>
        public const string Duplicate = "almostservicebus.message.duplicate";
        /// <summary>Number of subscriptions a topic publish was offered to.</summary>
        public const string FanOutSubscriptions = "almostservicebus.fanout.subscriptions";
        public const string TransactionId = "almostservicebus.transaction.id";
        public const string TransactionOutcome = "almostservicebus.transaction.outcome";
        /// <summary>The client's role on an AMQP link: <c>sender</c> or <c>receiver</c>.</summary>
        public const string LinkRole = "almostservicebus.link.role";
        /// <summary>For <see cref="Metrics.QueueDepth"/>: <c>active</c>, <c>deferred</c> or <c>dead_lettered</c>.</summary>
        public const string MessageState = "almostservicebus.message.state";
    }

    /// <summary>Metric instrument names.</summary>
    public static class Metrics
    {
        public const string MessagesSent = "almostservicebus.messages.sent";
        public const string MessagesDelivered = "almostservicebus.messages.delivered";
        public const string MessagesCompleted = "almostservicebus.messages.completed";
        public const string MessagesAbandoned = "almostservicebus.messages.abandoned";
        public const string MessagesReleased = "almostservicebus.messages.released";
        public const string MessagesDeferred = "almostservicebus.messages.deferred";
        public const string MessagesDeadLettered = "almostservicebus.messages.dead_lettered";
        public const string MessagesExpired = "almostservicebus.messages.expired";
        public const string ActiveConnections = "almostservicebus.connections.active";
        public const string ActiveLinks = "almostservicebus.links.active";
        public const string QueueDepth = "almostservicebus.queue.depth";
    }
}
