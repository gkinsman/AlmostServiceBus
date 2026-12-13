namespace AlmostServiceBus.Core.Dashboard;

/// <summary>
/// Emulator connection details surfaced on the dashboard so users can copy the
/// connection string without hunting through console output. The connection string
/// is the default (<c>RootManageSharedAccessKey</c>) one, matching the startup banner.
/// </summary>
public record EmulatorInfo(
    string ConnectionString,
    int AmqpPort,
    int ManagementPort,
    int DashboardPort);

public record NamespaceInfo(string Name, int QueueCount, int TopicCount, DateTimeOffset LastActivityAt);

public record EntityOverview(
    List<QueueInfo> Queues,
    List<TopicInfo> Topics);

public record QueueInfo(
    string Name,
    int MessageCount,
    int DeadLetterCount,
    int TotalMessageCount,
    int ConsumedCount,
    int MaxDeliveryCount,
    string? ForwardTo,
    int ExpiredCount = 0);

/// <summary>
/// Configuration and runtime state of a queue as shown on the dashboard's Properties tab.
/// Durations are ISO 8601 (<c>PT5M</c>); an unbounded duration is <see langword="null"/>.
/// </summary>
public record QueueProperties(
    string Name,
    string LockDuration,
    int MaxDeliveryCount,
    bool RequiresSession,
    string? DefaultMessageTimeToLive,
    bool DeadLetteringOnMessageExpiration,
    bool RequiresDuplicateDetection,
    string? DuplicateDetectionHistoryTimeWindow,
    bool EnableBatchedOperations,
    bool EnablePartitioning,
    bool EnableExpress,
    long MaxSizeInMegabytes,
    string? AutoDeleteOnIdle,
    string? ForwardTo,
    string? ForwardDeadLetteredMessagesTo,
    string? UserMetadata,
    int MessageCount,
    int DeadLetterCount,
    int TotalMessageCount,
    int ConsumedCount,
    int SessionCount);

public record TopicInfo(
    string Name,
    List<SubscriptionInfo> Subscriptions);

public record SubscriptionInfo(
    string Name,
    string? ForwardTo,
    int MessageCount,
    int DeadLetterCount,
    int RuleCount);

public record MessageInfo(
    string MessageId,
    long SequenceNumber,
    string? ContentType,
    string? CorrelationId,
    int DeliveryCount,
    DateTimeOffset EnqueuedTimeUtc,
    string? Subject,
    Dictionary<string, object>? ApplicationProperties,
    string? BodyText,
    Dictionary<string, object>? ScalarProperties,
    string State,
    string? DeadLetterReason = null,
    string? DeadLetterErrorDescription = null,
    string? DeadLetterSource = null);

/// <summary>
/// The broker's metrics for the dashboard's Metrics page, read from the emulator's own Meter.
/// Message counts are running totals since the emulator started and holdings are current, both
/// read when the request arrives; rates cover the last sampling interval, and
/// <paramref name="History"/> holds the overall figures sampled over the last
/// <paramref name="WindowMs"/>.
/// </summary>
/// <param name="ActiveConnections">Open AMQP connections, across all namespaces.</param>
/// <param name="Totals">The sum of <paramref name="Namespaces"/>, named <c>*</c>; its links count every link.</param>
/// <param name="History">
/// Samples oldest first: all of the window, or those after <c>?since=</c>. Overall figures, or
/// those of <paramref name="HistoryNamespace"/> when <c>?namespace=</c> named one.
/// </param>
public record BrokerMetrics(
    DateTimeOffset Timestamp,
    long ActiveConnections,
    NamespaceMetrics Totals,
    List<NamespaceMetrics> Namespaces,
    List<MetricsPoint> History,
    int IntervalMs,
    int WindowMs,
    string? HistoryNamespace = null);

/// <param name="ActiveLinks">Attached links on connections authenticated to this namespace.</param>
/// <param name="ActiveMessages">Messages waiting or locked, in queues and subscriptions.</param>
/// <param name="ScheduledMessages">Messages scheduled for later enqueue.</param>
/// <param name="DeadLetterMessages">Messages in dead-letter queues.</param>
/// <param name="Rates">Messages per second over the last sampling interval.</param>
public record NamespaceMetrics(
    string Name,
    long Sent,
    long Delivered,
    long Completed,
    long Abandoned,
    long DeadLettered,
    long ActiveLinks,
    long ActiveMessages,
    long ScheduledMessages,
    long DeadLetterMessages,
    MessageRates Rates);

/// <summary>Messages per second.</summary>
public record MessageRates(double Sent, double Delivered, double Completed, double Abandoned, double DeadLettered)
{
    public static readonly MessageRates Zero = new(0, 0, 0, 0, 0);
}

/// <summary>One sample of the overall or one namespace's figures, for the Metrics page's charts.</summary>
/// <param name="ActiveConnections">Open connections overall; null for a namespace (connections belong to none).</param>
public record MetricsPoint(
    DateTimeOffset Timestamp,
    MessageRates Rates,
    long? ActiveConnections,
    long ActiveLinks,
    long ActiveMessages,
    long ScheduledMessages,
    long DeadLetterMessages);
