using System.Xml;
using System.Xml.Linq;
using AlmostServiceBus.Core.Broker;

namespace AlmostServiceBus.Core.Management;

/// <summary>
/// Serializes Service Bus entities into Atom XML format compatible with the Azure SDK.
/// </summary>
public static class AtomXmlWriter
{
    private static readonly XNamespace Atom = "http://www.w3.org/2005/Atom";
    private static readonly XNamespace Sb = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
    private static readonly XNamespace Xsi = "http://www.w3.org/2001/XMLSchema-instance";
    private static readonly XNamespace SbCounts = "http://schemas.microsoft.com/netservices/2011/06/servicebus";

    /// <summary>
    /// Formats a <see cref="TimeSpan"/> in ISO 8601 duration format.
    /// For <see cref="TimeSpan.MaxValue"/>, returns the Azure-specific representation.
    /// </summary>
    public static string FormatTimeSpan(TimeSpan ts)
    {
        if (ts == TimeSpan.MaxValue)
            return "P10675199DT2H48M5.4775807S";
        return XmlConvert.ToString(ts);
    }

    /// <summary>Parses a TimeSpan from an ISO 8601 duration string.</summary>
    private static TimeSpan ParseTimeSpan(string value)
    {
        if (value == "P10675199DT2H48M5.4775807S")
            return TimeSpan.MaxValue;
        return XmlConvert.ToTimeSpan(value);
    }

    // ── Queue ────────────────────────────────────────────────────────────────

    public static string WriteQueueEntry(QueueEntity queue, string baseUrl = "", Func<string, int>? scheduledCount = null) =>
        SerializeToString(BuildQueueEntry(queue, baseUrl, scheduledCount));

    public static string WriteQueueFeed(IEnumerable<QueueEntity> queues, string baseUrl = "", Func<string, int>? scheduledCount = null) =>
        SerializeToString(BuildFeed(queues.Select(queue => BuildQueueEntry(queue, baseUrl, scheduledCount))));

    private static XElement BuildQueueEntry(QueueEntity queue, string baseUrl, Func<string, int>? scheduledCount)
    {
        var active = queue.ActiveMessageCount;
        var deadLetter = queue.DeadLetterQueue.ActiveMessageCount;
        var scheduled = scheduledCount?.Invoke(queue.Name) ?? 0;

        var desc = new XElement(Sb + "QueueDescription",
            new XAttribute(XNamespace.Xmlns + "i", Xsi.NamespaceName),
            Elem("LockDuration", FormatTimeSpan(queue.LockDuration)),
            Elem("MaxSizeInMegabytes", queue.MaxSizeInMegabytes),
            Elem("RequiresSession", queue.RequiresSession),
            Elem("DefaultMessageTimeToLive", FormatTimeSpan(queue.DefaultMessageTimeToLive)),
            Elem("DeadLetteringOnMessageExpiration", queue.DeadLetteringOnMessageExpiration),
            Elem("MaxDeliveryCount", queue.MaxDeliveryCount),
            Elem("EnablePartitioning", queue.EnablePartitioning),
            Elem("EnableExpress", queue.EnableExpress),
            Elem("EnableBatchedOperations", queue.EnableBatchedOperations),
            Elem("Status", queue.Status.ToString()),
            OptElem("ForwardTo", queue.ForwardTo),
            OptElem("ForwardDeadLetteredMessagesTo", queue.ForwardDeadLetteredMessagesTo),
            OptElem("UserMetadata", queue.UserMetadata),
            queue.AutoDeleteOnIdle.HasValue ? Elem("AutoDeleteOnIdle", FormatTimeSpan(queue.AutoDeleteOnIdle.Value)) : null,
            Elem("RequiresDuplicateDetection", queue.RequiresDuplicateDetection),
            Elem("DuplicateDetectionHistoryTimeWindow", FormatTimeSpan(queue.DuplicateDetectionHistoryTimeWindow)),
            Elem("MessageCount", active + deadLetter + scheduled),
            CountDetails(active, deadLetter, scheduled));

        return BuildEntry(queue.Name, queue.Name, desc, baseUrl);
    }

    // ── Topic ────────────────────────────────────────────────────────────────

    public static string WriteTopicEntry(TopicEntity topic, string baseUrl = "", Func<string, int>? scheduledCount = null) =>
        SerializeToString(BuildTopicEntry(topic, baseUrl, scheduledCount));

    public static string WriteTopicFeed(IEnumerable<TopicEntity> topics, string baseUrl = "", Func<string, int>? scheduledCount = null) =>
        SerializeToString(BuildFeed(topics.Select(t => BuildTopicEntry(t, baseUrl, scheduledCount))));

    // A topic never holds deliverable messages (they fan out to subscriptions immediately), so the
    // only non-zero count is the scheduled messages parked on it until they fire.
    private static XElement BuildTopicEntry(TopicEntity topic, string baseUrl, Func<string, int>? scheduledCount)
    {
        var desc = new XElement(Sb + "TopicDescription",
            new XAttribute(XNamespace.Xmlns + "i", Xsi.NamespaceName),
            Elem("DefaultMessageTimeToLive", FormatTimeSpan(topic.DefaultMessageTimeToLive)),
            Elem("MaxSizeInMegabytes", topic.MaxSizeInMegabytes),
            Elem("EnablePartitioning", topic.EnablePartitioning),
            Elem("EnableExpress", topic.EnableExpress),
            Elem("EnableBatchedOperations", topic.EnableBatchedOperations),
            Elem("Status", topic.Status.ToString()),
            Elem("EnableSubscriptionPartitioning", topic.EnableSubscriptionPartitioning),
            Elem("SupportOrdering", topic.SupportOrdering),
            OptElem("UserMetadata", topic.UserMetadata),
            topic.AutoDeleteOnIdle.HasValue ? Elem("AutoDeleteOnIdle", FormatTimeSpan(topic.AutoDeleteOnIdle.Value)) : null,
            Elem("RequiresDuplicateDetection", topic.RequiresDuplicateDetection),
            Elem("DuplicateDetectionHistoryTimeWindow", FormatTimeSpan(topic.DuplicateDetectionHistoryTimeWindow)),
            Elem("SubscriptionCount", topic.GetSubscriptions().Count),
            CountDetails(0, 0, scheduledCount?.Invoke(topic.Name) ?? 0));

        return BuildEntry(topic.Name, topic.Name, desc, baseUrl);
    }

    // ── Subscription ─────────────────────────────────────────────────────────

    public static string WriteSubscriptionEntry(SubscriptionEntity sub, string baseUrl = "") =>
        SerializeToString(BuildSubscriptionEntry(sub, baseUrl));

    public static string WriteSubscriptionFeed(IEnumerable<SubscriptionEntity> subs, string baseUrl = "") =>
        SerializeToString(BuildFeed(subs.Select(s => BuildSubscriptionEntry(s, baseUrl))));

    private static XElement BuildSubscriptionEntry(SubscriptionEntity sub, string baseUrl)
    {
        var active = sub.Queue.ActiveMessageCount;
        var deadLetter = sub.Queue.DeadLetterQueue.ActiveMessageCount;

        var desc = new XElement(Sb + "SubscriptionDescription",
            new XAttribute(XNamespace.Xmlns + "i", Xsi.NamespaceName),
            Elem("LockDuration", FormatTimeSpan(sub.LockDuration)),
            Elem("RequiresSession", sub.RequiresSession),
            Elem("DefaultMessageTimeToLive", FormatTimeSpan(sub.DefaultMessageTimeToLive)),
            Elem("DeadLetteringOnMessageExpiration", sub.DeadLetteringOnMessageExpiration),
            Elem("DeadLetteringOnFilterEvaluationExceptions", sub.DeadLetteringOnFilterEvaluationExceptions),
            Elem("MaxDeliveryCount", sub.MaxDeliveryCount),
            Elem("EnableBatchedOperations", sub.EnableBatchedOperations),
            Elem("Status", sub.ReportedStatus.ToString()),
            OptElem("ForwardTo", sub.ForwardTo),
            OptElem("ForwardDeadLetteredMessagesTo", sub.ForwardDeadLetteredMessagesTo),
            OptElem("UserMetadata", sub.UserMetadata),
            // Emitted with a max-value default when unset so the SDK admin clients, which require
            // these fields to be present, can deserialize the entry.
            Elem("AutoDeleteOnIdle", FormatTimeSpan(sub.AutoDeleteOnIdle ?? TimeSpan.MaxValue)),
            Elem("EntityAvailabilityStatus", "Available"),
            Elem("MessageCount", active + deadLetter),
            CountDetails(active, deadLetter, 0));

        // The SDK admin clients derive the topic and subscription names from the entry id path,
        // so it must be the full "{topic}/Subscriptions/{sub}" resource path, not just the leaf name.
        return BuildEntry($"{sub.TopicName}/Subscriptions/{sub.Name}", sub.Name, desc, baseUrl);
    }

    // ── Rule ─────────────────────────────────────────────────────────────────

    public static string WriteRuleEntry(RuleEntity rule, string topicName, string subscriptionName, string baseUrl = "") =>
        SerializeToString(BuildRuleEntry(rule, topicName, subscriptionName, baseUrl));

    public static string WriteRuleFeed(IEnumerable<RuleEntity> rules, string topicName, string subscriptionName, string baseUrl = "") =>
        SerializeToString(BuildFeed(rules.Select(r => BuildRuleEntry(r, topicName, subscriptionName, baseUrl))));

    private static XElement BuildRuleEntry(RuleEntity rule, string topicName, string subscriptionName, string baseUrl)
    {
        var filterType = rule.FilterType switch
        {
            FilterType.TrueFilter => "TrueFilter",
            FilterType.FalseFilter => "FalseFilter",
            FilterType.SqlFilter => "SqlFilter",
            FilterType.CorrelationFilter => "CorrelationFilter",
            _ => "TrueFilter"
        };

        // For TrueFilter/FalseFilter the SDK uses a SqlExpression of "1=1"/"1=0" internally,
        // but the type attribute signals the filter kind.
        var filterElement = new XElement(Sb + "Filter",
            new XAttribute(Xsi + "type", filterType));

        if (rule.FilterType is FilterType.SqlFilter or FilterType.TrueFilter)
        {
            var sqlExpr = rule.FilterType == FilterType.TrueFilter ? "1=1" : rule.SqlExpression;
            if (sqlExpr is not null)
                filterElement.Add(new XElement(Sb + "SqlExpression", sqlExpr));
            if (rule.FilterType == FilterType.SqlFilter && rule.FilterParameters is not null)
                filterElement.Add(BuildParameters(rule.FilterParameters));
        }
        else if (rule.FilterType == FilterType.CorrelationFilter)
        {
            if (rule.CorrelationId is not null)
                filterElement.Add(new XElement(Sb + "CorrelationId", rule.CorrelationId));
            if (rule.Subject is not null)
                filterElement.Add(new XElement(Sb + "Label", rule.Subject));
            if (rule.To is not null)
                filterElement.Add(new XElement(Sb + "To", rule.To));
            if (rule.ReplyTo is not null)
                filterElement.Add(new XElement(Sb + "ReplyTo", rule.ReplyTo));
            if (rule.SessionId is not null)
                filterElement.Add(new XElement(Sb + "SessionId", rule.SessionId));
            if (rule.ContentType is not null)
                filterElement.Add(new XElement(Sb + "ContentType", rule.ContentType));
            if (rule.MessageId is not null)
                filterElement.Add(new XElement(Sb + "MessageId", rule.MessageId));
            if (rule.ReplyToSessionId is not null)
                filterElement.Add(new XElement(Sb + "ReplyToSessionId", rule.ReplyToSessionId));

            if (rule.CorrelationFilterProperties is { Count: > 0 })
            {
                var propsEl = new XElement(Sb + "Properties");
                foreach (var (key, value) in rule.CorrelationFilterProperties)
                {
                    propsEl.Add(new XElement(Sb + "KeyValueOfstringanyType",
                        new XElement(Sb + "Key", key),
                        new XElement(Sb + "Value", value)));
                }
                filterElement.Add(propsEl);
            }
        }

        var actionType = rule.ActionExpression is null ? "EmptyRuleAction" : "SqlRuleAction";
        var actionElement = new XElement(Sb + "Action",
            new XAttribute(Xsi + "type", actionType));

        if (rule.ActionExpression is not null)
            actionElement.Add(new XElement(Sb + "SqlExpression", rule.ActionExpression));
        if (rule.ActionExpression is not null && rule.ActionParameters is not null)
            actionElement.Add(BuildParameters(rule.ActionParameters));

        var desc = new XElement(Sb + "RuleDescription",
            new XAttribute(XNamespace.Xmlns + "i", Xsi.NamespaceName),
            filterElement,
            actionElement,
            Elem("Name", rule.Name));

        // Full "{topic}/Subscriptions/{sub}/Rules/{rule}" path so the SDK can parse the entity names.
        return BuildEntry($"{topicName}/Subscriptions/{subscriptionName}/Rules/{rule.Name}", rule.Name, desc, baseUrl);
    }

    private static readonly XNamespace Xsd = "http://www.w3.org/2001/XMLSchema";

    // The SDK's parameter shape: each value carries an xsd type (it hard-codes the "l28" prefix).
    private static XElement BuildParameters(Dictionary<string, object?> parameters) =>
        new(Sb + "Parameters", parameters.Select(p =>
        {
            var (type, text) = p.Value switch
            {
                int i => ("int", XmlConvert.ToString(i)),
                long l => ("long", XmlConvert.ToString(l)),
                bool b => ("boolean", XmlConvert.ToString(b)),
                double d => ("double", XmlConvert.ToString(d)),
                DateTime dt => ("dateTime", XmlConvert.ToString(dt, XmlDateTimeSerializationMode.Utc)),
                TimeSpan ts => ("duration", XmlConvert.ToString(ts)),
                null => ("string", ""),
                var other => ("string", Convert.ToString(other, System.Globalization.CultureInfo.InvariantCulture) ?? "")
            };
            return new XElement(Sb + "KeyValueOfstringanyType",
                new XElement(Sb + "Key", p.Key),
                new XElement(Sb + "Value",
                    new XAttribute(Xsi + "type", "l28:" + type),
                    new XAttribute(XNamespace.Xmlns + "l28", Xsd.NamespaceName),
                    text));
        }));

    // ── Shared helpers ───────────────────────────────────────────────────────

    private static XElement BuildEntry(string resourcePath, string title, XElement description, string baseUrl) 
    {
        // Strip trailing slashes to prevent "http://hostname.com//topicName"
        baseUrl = baseUrl.TrimEnd('/');
        var resourceUrl = $"{baseUrl}/{resourcePath}?api-version=2021-05";

        return new XElement(Atom + "entry",
            new XElement(Atom + "id", resourceUrl),
            new XElement(Atom + "title", new XAttribute("type", "text"), title),
            new XElement(Atom + "author",
                new XElement(Atom + "name", "almost-service-bus")
            ),
            new XElement(Atom + "link", 
                new XAttribute("rel", "self"), 
                new XAttribute("href", resourceUrl)
            ),
            new XElement(Atom + "content", new XAttribute("type", "application/xml"), description)
        );
    }

    private static XElement BuildFeed(IEnumerable<XElement> entries) =>
        new(Atom + "feed",
            new XElement(Atom + "title", "Entities"),
            entries);

    private static XElement Elem(string localName, object value) =>
        new(Sb + localName, value is bool b ? b.ToString().ToLowerInvariant() : value);

    private static XElement CountDetails(int active, int deadLetter, int scheduled) =>
        new(Sb + "CountDetails",
            new XAttribute(XNamespace.Xmlns + "d2p1", SbCounts.NamespaceName),
            new XElement(SbCounts + "ActiveMessageCount", active),
            new XElement(SbCounts + "DeadLetterMessageCount", deadLetter),
            new XElement(SbCounts + "ScheduledMessageCount", scheduled),
            new XElement(SbCounts + "TransferMessageCount", 0),
            new XElement(SbCounts + "TransferDeadLetterMessageCount", 0));

    private static XElement? OptElem(string localName, string? value) =>
        value is null ? null : new XElement(Sb + localName, value);

    private static string SerializeToString(XElement element)
    {
        var sw = new StringWriter();
        var settings = new XmlWriterSettings
        {
            OmitXmlDeclaration = true,
            Indent = false,
        };
        using (var writer = XmlWriter.Create(sw, settings))
        {
            element.WriteTo(writer);
        }
        return sw.ToString();
    }
}
