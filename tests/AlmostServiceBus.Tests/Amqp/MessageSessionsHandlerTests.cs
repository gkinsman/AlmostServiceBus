using AlmostServiceBus.Core.Amqp;
using AlmostServiceBus.Core.Broker;
using global::Amqp.Types;
using Microsoft.Extensions.Time.Testing;

namespace AlmostServiceBus.Tests.Amqp;

/// <summary>
/// <c>com.microsoft:get-message-sessions</c>: request and reply shapes, which sessions are listed and in what order.
/// Every expectation is what a real namespace answered to the same request.
/// </summary>
public class MessageSessionsHandlerTests
{
    // DateTime.MaxValue as AMQPNetLite decodes the SDKs' 253402300800000 ms sentinel.
    private static readonly DateTime AllSessions = DateTime.MaxValue;

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 1, 12, 0, 0, TimeSpan.Zero));
    private readonly NamespaceContext _ns;
    private readonly QueueEntity _queue;

    public MessageSessionsHandlerTests()
    {
        _ns = new NamespaceContext("ns", timeProvider: _time);
        _queue = _ns.CreateQueue("q");
        _queue.RequiresSession = true;
    }

    private static Map Body(DateTime lastUpdated, int skip = 0, int top = 100) =>
        new() { ["last-updated-time"] = lastUpdated, ["skip"] = skip, ["top"] = top };

    private void Send(string sessionId) => _queue.Enqueue(new BrokeredMessage { Body = [1], SessionId = sessionId });

    private void SetState(string sessionId, string? state) =>
        _queue.Sessions!.SetSessionState(sessionId, state is null ? null : System.Text.Encoding.UTF8.GetBytes(state));

    private ManagementReply List(object? body, IEnumerable<string>? scheduled = null) =>
        MessageSessionsHandler.GetMessageSessions(_queue, body, scheduled ?? []);

    private string[] Ids(DateTime lastUpdated) =>
        List(Body(lastUpdated)) switch
        {
            { StatusCode: 200, Body: Map map } => (string[])map["sessions-ids"],
            { StatusCode: 204 } => [],
            var other => throw new InvalidOperationException($"unexpected {other}"),
        };

    private BrokeredMessage Lock(string sessionId)
    {
        var session = _queue.Sessions!.TryAcceptSession(sessionId, "receiver")!;
        Assert.True(_queue.TryDequeueFromSession(session, out var message));
        return message;
    }

    [Fact]
    public void Page_ReturnsIdsAndNextSkip_InTheOrderSessionsAppeared()
    {
        foreach (var id in new[] { "s-c", "s-a", "S-b", "s-10", "s-2" })
            Send(id);

        var reply = List(Body(AllSessions, skip: 2, top: 2));

        Assert.Equal(200, reply.StatusCode);
        var map = Assert.IsType<Map>(reply.Body);
        Assert.Equal(new[] { "S-b", "s-10" }, map["sessions-ids"]);
        Assert.Equal(4, map["skip"]);
        Assert.Equal(new[] { "s-c", "s-a", "S-b", "s-10", "s-2" }, Ids(AllSessions));
    }

    [Fact]
    public void PagePastTheEnd_Is204SessionNotFound()
    {
        Send("a");

        var reply = List(Body(AllSessions, skip: 1));

        Assert.Equal(204, reply.StatusCode);
        Assert.Equal("com.microsoft:session-not-found", reply.ErrorCondition);
        Assert.Null(reply.Body);
    }

    [Fact]
    public void NoBody_Is501NotImplemented()
    {
        Assert.Equal((501, "amqp:not-implemented"), (List(null).StatusCode, List(null).ErrorCondition));
        Assert.Equal(501, List(new Map()).StatusCode);
    }

    [Theory]
    [InlineData(0, 0)]   // top 0
    [InlineData(0, -1)]  // negative top
    [InlineData(-1, 3)]  // negative skip
    public void InvalidSkipOrTop_Is500InternalError(int skip, int top)
    {
        Send("a");

        var reply = List(Body(AllSessions, skip, top));

        Assert.Equal((500, "amqp:internal-error"), (reply.StatusCode, reply.ErrorCondition));
    }

    [Theory]
    [InlineData("skip")]
    [InlineData("top")]
    [InlineData("last-updated-time")]
    public void MissingField_Is500InternalError(string field)
    {
        var body = Body(AllSessions);
        body.Remove(field);

        Assert.Equal(500, List(body).StatusCode);
    }

    [Fact]
    public void SymbolKeysAndExtraFields_AreAccepted()
    {
        Send("a");
        var body = new Map
        {
            [new Symbol("last-updated-time")] = AllSessions,
            [new Symbol("skip")] = 0,
            [new Symbol("top")] = 10,
            ["last-session-id"] = "ignored",
        };

        Assert.Equal(200, List(body).StatusCode);
    }

    [Fact]
    public void EntityWithoutSessions_Is400NotAllowed()
    {
        var plain = _ns.CreateQueue("plain");

        var reply = MessageSessionsHandler.GetMessageSessions(plain, Body(AllSessions), []);

        Assert.Equal((400, "amqp:not-allowed"), (reply.StatusCode, reply.ErrorCondition));
        Assert.Equal(MessageSessionsHandler.NotSessionful, reply.Description);
    }

    [Fact]
    public void DefaultMode_ListsSessionsWithStateFirstThenSessionsWithAnyMessage()
    {
        // As recorded: a-msgs, b-state, c-locked, d-deferred, e-scheduled, f-cleared, g-completed, h-state-no-messages.
        Send("a-msgs");
        SetState("b-state", "st");
        Send("c-locked");
        Send("d-deferred");
        SetState("f-cleared", "st");
        SetState("f-cleared", null);
        Send("g-completed");
        Send("h-state-no-messages");
        _queue.Complete(Lock("h-state-no-messages").LockToken!);
        SetState("h-state-no-messages", "st");
        _queue.Complete(Lock("g-completed").LockToken!);
        _queue.Defer(Lock("d-deferred").LockToken!);
        Lock("c-locked");

        var ids = MessageSessionsHandler.GetMessageSessions(_queue, Body(AllSessions), ["e-scheduled"]);

        Assert.Equal(
            new[] { "b-state", "h-state-no-messages", "a-msgs", "c-locked", "d-deferred", "e-scheduled" },
            (string[])((Map)ids.Body!)["sessions-ids"]);
    }

    [Fact]
    public void DefaultMode_SessionThatEmptiesAndRefills_MovesToTheEnd()
    {
        Send("a");
        Send("b");
        _queue.Complete(Lock("a").LockToken!);
        Assert.Equal(new[] { "b" }, Ids(AllSessions));

        Send("a");

        Assert.Equal(new[] { "b", "a" }, Ids(AllSessions));
    }

    [Fact]
    public void FilterMode_ListsOnlySessionsWhoseStateWasSetAfterTheTime()
    {
        SetState("old", "st");
        var cutoff = _time.GetUtcNow().UtcDateTime;
        _time.Advance(TimeSpan.FromSeconds(1));
        SetState("new", "st");
        SetState("cleared", "st");
        SetState("cleared", null);
        Send("messages-only");
        Send("old"); // a message does not count as an update

        Assert.Equal(new[] { "new" }, Ids(cutoff));
        Assert.Equal(new[] { "old", "new" }, Ids(DateTime.MinValue));
        Assert.Empty(Ids(_time.GetUtcNow().UtcDateTime));
        Assert.Equal(new[] { "old", "new", "messages-only" }, Ids(AllSessions));
    }

    [Fact]
    public void FilterMode_OneMillisecondBelowTheSentinel_IsAFilter()
    {
        Send("a");

        Assert.Empty(Ids(new DateTime(9999, 12, 31, 23, 59, 59, 999, DateTimeKind.Utc)));
    }

    [Fact]
    public void DeadLetterQueueNode_ListsTheParentsSessions()
    {
        Send("a");

        var reply = MessageSessionsHandler.GetMessageSessions(_queue.DeadLetterQueue, Body(AllSessions), []);

        Assert.Equal(new[] { "a" }, (string[])((Map)reply.Body!)["sessions-ids"]);
    }

    [Theory]
    [InlineData(EntityStatus.Disabled)]
    [InlineData(EntityStatus.SendDisabled)]
    [InlineData(EntityStatus.ReceiveDisabled)]
    public void AnyStatus_StillLists(EntityStatus status)
    {
        Send("a");
        _queue.Status = status;

        Assert.Equal(new[] { "a" }, Ids(AllSessions));
    }

    [Fact]
    public void Subscription_ListsItsSessions()
    {
        var sub = _ns.CreateSubscription("t", "s");
        sub.RequiresSession = true;
        _ns.GetTopic("t")!.Publish(new BrokeredMessage { Body = [1], SessionId = "z" });
        _ns.GetTopic("t")!.Publish(new BrokeredMessage { Body = [1], SessionId = "y" });

        var reply = MessageSessionsHandler.GetMessageSessions(sub.Queue, Body(AllSessions), []);

        Assert.Equal(new[] { "z", "y" }, (string[])((Map)reply.Body!)["sessions-ids"]);
    }
}
