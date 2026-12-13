using global::Amqp.Types;
using AlmostServiceBus.Core.Broker;

namespace AlmostServiceBus.Core.Amqp;

/// <summary>
/// <c>com.microsoft:get-message-sessions</c> on a queue's or subscription's $management node: the operation behind
/// <c>ServiceBusClient.GetMessageSessionsAsync</c> (.NET), <c>listMessageSessions</c> (Node), <c>listSessions</c> (Java)
/// and <c>list_queue_sessions</c> / <c>list_subscription_sessions</c> (Python).
/// </summary>
/// <remarks>
/// Every reply below is what a real namespace answered to the same request:
/// <list type="bullet">
/// <item>The body is a map of <c>last-updated-time</c> (timestamp), <c>skip</c> and <c>top</c> (ints). The SDKs send
/// <c>DateTime.MaxValue</c> (encoded as 253402300800000 ms, which AMQPNetLite decodes back to it) to list every session
/// with messages or state; any other time lists only the sessions whose state was set after it.</item>
/// <item>A page is <c>200</c> with <c>{ skip: request skip + count, sessions-ids: [...] }</c>; an empty one is
/// <c>204</c> with <c>com.microsoft:session-not-found</c> and no body.</item>
/// <item>No body at all is <c>501 amqp:not-implemented</c>; a missing field, <c>top</c> &lt;= 0 or <c>skip</c> &lt; 0 is
/// <c>500 amqp:internal-error</c>; an entity without sessions is <c>400 amqp:not-allowed</c>.</item>
/// <item>Other fields (the <c>last-session-id</c> some SDKs send) are ignored. The entity's status does not matter,
/// and a dead-letter queue's node lists its parent's sessions.</item>
/// </list>
/// </remarks>
internal static class MessageSessionsHandler
{
    internal const string NotSessionful =
        "A sessionful message receiver cannot be created on an entity that does not require sessions. " +
        "Ensure RequiresSession is set to true when creating a Queue or Subscription to enable sessionful behavior.";

    internal const string NotImplemented =
        "This SDK does not support operation 'com.microsoft:get-message-sessions' for an entity with partitioning enabled. " +
        "Please use a newer version of the SDK.";

    internal const string InternalError =
        "The service was unable to process the request; please retry the operation. For more information on exception " +
        "types and proper exception handling, please refer to http://go.microsoft.com/fwlink/?LinkId=761101";

    public static ManagementReply GetMessageSessions(QueueEntity? scopedQueue, object? body, IEnumerable<string> scheduledSessionIds)
    {
        var queue = scopedQueue?.DeadLetterParent ?? scopedQueue;
        if (queue?.Sessions is not { } sessions)
            return new ManagementReply(400, NotSessionful, "amqp:not-allowed");

        if (body is not Map map || map.Count == 0)
            return new ManagementReply(501, NotImplemented, "amqp:not-implemented");

        if (!TryGet(map, "last-updated-time", out var timeValue) || timeValue is not DateTime lastUpdated
            || !TryGetInt(map, "skip", out var skip) || !TryGetInt(map, "top", out var top)
            || skip < 0 || top <= 0)
            return new ManagementReply(500, InternalError, "amqp:internal-error");

        DateTimeOffset? updatedAfter = lastUpdated == DateTime.MaxValue
            ? null
            : new DateTimeOffset(DateTime.SpecifyKind(lastUpdated, DateTimeKind.Utc));

        var live = queue.LiveSessionIds();
        live.UnionWith(scheduledSessionIds);
        var from = (int)Math.Min(skip, int.MaxValue);
        var page = sessions.ListSessions(updatedAfter, live).Skip(from).Take((int)Math.Min(top, int.MaxValue)).ToArray();
        if (page.Length == 0)
            return new ManagementReply(204, "No Content", "com.microsoft:session-not-found");

        return new ManagementReply(200, "OK", Body: new Map
        {
            { "skip", from + page.Length },
            { "sessions-ids", page },
        });
    }

    // The SDKs key the request map with strings; AMQPNetLite clients may use symbols.
    private static bool TryGet(Map map, string key, out object? value) =>
        map.TryGetValue(key, out value) || map.TryGetValue(new Symbol(key), out value);

    private static bool TryGetInt(Map map, string key, out long value)
    {
        value = 0;
        if (!TryGet(map, key, out var raw))
            return false;
        switch (raw)
        {
            case int i: value = i; return true;
            case long l: value = l; return true;
            case uint u: value = u; return true;
            case short sh: value = sh; return true;
            case ulong ul when ul <= long.MaxValue: value = (long)ul; return true;
            default: return false;
        }
    }
}
