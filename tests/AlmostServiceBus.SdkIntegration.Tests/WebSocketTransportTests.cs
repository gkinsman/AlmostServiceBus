using System.Transactions;
using Azure.Messaging.ServiceBus;
using AlmostServiceBus.TestHost;

namespace AlmostServiceBus.SdkIntegration.Tests;

/// <summary>
/// The real Azure SDK with <see cref="ServiceBusTransportType.AmqpWebSockets"/>. With
/// <c>UseDevelopmentEmulator=true</c> it dials <c>ws://localhost:{port}/$servicebus/websocket/</c>
/// on the same public port as plain AMQP; the multiplexer completes the upgrade and proxies the
/// WebSocket payload to the AMQP server.
/// </summary>
public class WebSocketTransportTests : IAsyncLifetime
{
    private readonly ServiceBusEmulatorFixture _fixture = new();

    public async Task InitializeAsync() => await _fixture.StartAsync();
    public async Task DisposeAsync() => await _fixture.DisposeAsync();

    private ServiceBusClient CreateClient(
        ServiceBusTransportType transport = ServiceBusTransportType.AmqpWebSockets,
        bool crossEntity = false) =>
        new(_fixture.ConnectionString, new ServiceBusClientOptions
        {
            TransportType = transport,
            EnableCrossEntityTransactions = crossEntity,
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
        });

    [Fact]
    public async Task Queue_SendAndReceive_RoundTripsOverWebSockets()
    {
        _fixture.GetNamespaceContext().CreateQueue("ws-queue");

        await using var client = CreateClient();
        await using var sender = client.CreateSender("ws-queue");
        await sender.SendMessageAsync(new ServiceBusMessage("hello over ws")
        {
            MessageId = "ws-1",
            Subject = "greeting",
            CorrelationId = "corr-1",
            ContentType = "text/plain",
            ApplicationProperties = { ["color"] = "blue", ["count"] = 7 },
        });

        await using var receiver = client.CreateReceiver("ws-queue");
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));

        Assert.NotNull(received);
        Assert.Equal("hello over ws", received.Body.ToString());
        Assert.Equal("ws-1", received.MessageId);
        Assert.Equal("greeting", received.Subject);
        Assert.Equal("corr-1", received.CorrelationId);
        Assert.Equal("text/plain", received.ContentType);
        Assert.Equal("blue", received.ApplicationProperties["color"]);
        Assert.Equal(7, received.ApplicationProperties["count"]);

        await receiver.CompleteMessageAsync(received);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500)));
    }

    [Fact]
    public async Task Queue_BatchAndLargeMessage_SurviveWebSocketFraming()
    {
        _fixture.GetNamespaceContext().CreateQueue("ws-batch");

        await using var client = CreateClient();
        await using var sender = client.CreateSender("ws-batch");

        using var batch = await sender.CreateMessageBatchAsync();
        for (var i = 0; i < 20; i++)
            Assert.True(batch.TryAddMessage(new ServiceBusMessage($"m{i}") { MessageId = $"b{i}" }));
        await sender.SendMessagesAsync(batch);

        // Larger than one AMQP frame and one WebSocket read buffer.
        var big = new byte[200 * 1024];
        Random.Shared.NextBytes(big);
        await sender.SendMessageAsync(new ServiceBusMessage(big) { MessageId = "big" });

        await using var receiver = client.CreateReceiver("ws-batch", new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete,
        });
        var ids = new List<string>();
        byte[]? bigBody = null;
        while (ids.Count < 21)
        {
            var messages = await receiver.ReceiveMessagesAsync(50, TimeSpan.FromSeconds(10));
            Assert.NotEmpty(messages);
            foreach (var m in messages)
            {
                ids.Add(m.MessageId);
                if (m.MessageId == "big")
                    bigBody = m.Body.ToArray();
            }
        }

        Assert.Equal(Enumerable.Range(0, 20).Select(i => $"b{i}").Append("big"), ids);
        Assert.Equal(big, bigBody);
    }

    [Fact]
    public async Task Processor_ReceivesOverWebSockets()
    {
        _fixture.GetNamespaceContext().CreateQueue("ws-processor");

        await using var client = CreateClient();
        await using var sender = client.CreateSender("ws-processor");
        for (var i = 0; i < 5; i++)
            await sender.SendMessageAsync(new ServiceBusMessage($"p{i}"));

        var received = new List<string>();
        var allReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var processor = client.CreateProcessor("ws-processor", new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = 1,
        });
        processor.ProcessMessageAsync += args =>
        {
            lock (received)
            {
                received.Add(args.Message.Body.ToString());
                if (received.Count == 5)
                    allReceived.TrySetResult();
            }
            return Task.CompletedTask;
        };
        processor.ProcessErrorAsync += args =>
        {
            allReceived.TrySetException(args.Exception);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync();
        await allReceived.Task.WaitAsync(TimeSpan.FromSeconds(15));
        await processor.StopProcessingAsync();

        Assert.Equal(["p0", "p1", "p2", "p3", "p4"], received);
    }

    [Fact]
    public async Task Sessions_FifoStateAndNextAvailable_OverWebSockets()
    {
        var queue = _fixture.GetNamespaceContext().CreateQueue("ws-sessions");
        queue.RequiresSession = true;

        await using var client = CreateClient();
        await using var sender = client.CreateSender("ws-sessions");
        for (var i = 0; i < 3; i++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage($"a{i}") { SessionId = "session-a" });
            await sender.SendMessageAsync(new ServiceBusMessage($"b{i}") { SessionId = "session-b" });
        }

        await using (var a = await client.AcceptSessionAsync("ws-sessions", "session-a"))
        {
            var messages = await ReceiveAllAsync(a, 3);
            Assert.Equal(["a0", "a1", "a2"], messages.Select(m => m.Body.ToString()));
            Assert.All(messages, m => Assert.Equal("session-a", m.SessionId));
            foreach (var m in messages)
                await a.CompleteMessageAsync(m);

            await a.SetSessionStateAsync(new BinaryData("state-a"));
            Assert.Equal("state-a", (await a.GetSessionStateAsync()).ToString());
            await a.RenewSessionLockAsync();
        }

        await using var next = await client.AcceptNextSessionAsync("ws-sessions");
        Assert.Equal("session-b", next.SessionId);
        var bMessages = await ReceiveAllAsync(next, 3);
        Assert.Equal(["b0", "b1", "b2"], bMessages.Select(m => m.Body.ToString()));
        foreach (var m in bMessages)
            await next.CompleteMessageAsync(m);
    }

    [Fact]
    public async Task Topic_PublishReachesEverySubscription_OverWebSockets()
    {
        var ctx = _fixture.GetNamespaceContext();
        ctx.CreateTopic("ws-topic");
        ctx.CreateSubscription("ws-topic", "sub-1");
        ctx.CreateSubscription("ws-topic", "sub-2");

        await using var client = CreateClient();
        await using var sender = client.CreateSender("ws-topic");
        await sender.SendMessageAsync(new ServiceBusMessage("event")
        {
            MessageId = "evt-1",
            ApplicationProperties = { ["kind"] = "created" },
        });

        foreach (var sub in new[] { "sub-1", "sub-2" })
        {
            await using var receiver = client.CreateReceiver("ws-topic", sub);
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
            Assert.NotNull(received);
            Assert.Equal("evt-1", received.MessageId);
            Assert.Equal("created", received.ApplicationProperties["kind"]);
            await receiver.CompleteMessageAsync(received);
        }
    }

    [Fact]
    public async Task ManagementOperations_PeekScheduleDeferAndDeadLetter_OverWebSockets()
    {
        _fixture.GetNamespaceContext().CreateQueue("ws-mgmt");

        await using var client = CreateClient();
        await using var sender = client.CreateSender("ws-mgmt");
        await using var receiver = client.CreateReceiver("ws-mgmt");

        // Scheduling and cancelling go over the $management link.
        var seq = await sender.ScheduleMessageAsync(new ServiceBusMessage("later"), DateTimeOffset.UtcNow.AddHours(1));
        await sender.CancelScheduledMessageAsync(seq);

        await sender.SendMessageAsync(new ServiceBusMessage("peek-me") { MessageId = "pk" });
        var peeked = await receiver.PeekMessageAsync();
        Assert.NotNull(peeked);
        Assert.Equal("pk", peeked.MessageId);

        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(msg);
        await receiver.RenewMessageLockAsync(msg);
        await receiver.DeferMessageAsync(msg);
        var deferred = await receiver.ReceiveDeferredMessageAsync(msg.SequenceNumber);
        Assert.Equal("pk", deferred.MessageId);

        await sender.SendMessageAsync(new ServiceBusMessage("poison") { MessageId = "dl" });
        var poison = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(poison);
        await receiver.DeadLetterMessageAsync(poison, "ws-reason", "ws-description");
        await using var dlq = client.CreateReceiver("ws-mgmt", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(dead);
        Assert.Equal("ws-reason", dead.DeadLetterReason);
        Assert.Equal("ws-description", dead.DeadLetterErrorDescription);
        await dlq.CompleteMessageAsync(dead);
    }

    [Fact]
    public async Task Transaction_CommitsCrossEntity_OverWebSockets()
    {
        var ctx = _fixture.GetNamespaceContext();
        ctx.CreateQueue("ws-txn-in");
        ctx.CreateQueue("ws-txn-out");

        await using var client = CreateClient(crossEntity: true);
        await using var inSender = client.CreateSender("ws-txn-in");
        await inSender.SendMessageAsync(new ServiceBusMessage("work") { MessageId = "w1" });

        await using var receiver = client.CreateReceiver("ws-txn-in");
        await using var outSender = client.CreateSender("ws-txn-out");
        var work = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(work);

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await receiver.CompleteMessageAsync(work);
            await outSender.SendMessageAsync(new ServiceBusMessage("result") { MessageId = "r1" });
            scope.Complete();
        }

        // A cross-entity client is pinned to its first entity; check the outcome on a fresh one.
        await using var checkClient = CreateClient();
        await using var outReceiver = checkClient.CreateReceiver("ws-txn-out");
        var result = await outReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(result);
        Assert.Equal("r1", result.MessageId);
        await using var inReceiver = checkClient.CreateReceiver("ws-txn-in");
        Assert.Null(await inReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500)));
    }

    [Fact]
    public async Task WebSocketAndTcpClients_ShareTheSameBroker()
    {
        _fixture.GetNamespaceContext().CreateQueue("ws-interop");

        await using var wsClient = CreateClient(ServiceBusTransportType.AmqpWebSockets);
        await using var tcpClient = CreateClient(ServiceBusTransportType.AmqpTcp);

        await using var wsSender = wsClient.CreateSender("ws-interop");
        await wsSender.SendMessageAsync(new ServiceBusMessage("from ws"));
        await using var tcpReceiver = tcpClient.CreateReceiver("ws-interop");
        var fromWs = await tcpReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("from ws", fromWs?.Body.ToString());
        await tcpReceiver.CompleteMessageAsync(fromWs!);

        await using var tcpSender = tcpClient.CreateSender("ws-interop");
        await tcpSender.SendMessageAsync(new ServiceBusMessage("from tcp"));
        await using var wsReceiver = wsClient.CreateReceiver("ws-interop");
        var fromTcp = await wsReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("from tcp", fromTcp?.Body.ToString());
        await wsReceiver.CompleteMessageAsync(fromTcp!);
    }

    [Fact]
    public async Task ManyConcurrentWebSocketConnections_AllComplete()
    {
        _fixture.GetNamespaceContext().CreateQueue("ws-concurrent");

        // Each client is its own connection; they connect at once, the case that once
        // deadlocked rhea over plain AMQP (see TcpMultiplexer.ProxyAmqpBidirectional).
        var clients = Enumerable.Range(0, 8).Select(_ => CreateClient()).ToList();
        try
        {
            await Task.WhenAll(clients.Select(async (c, i) =>
            {
                await using var sender = c.CreateSender("ws-concurrent");
                await sender.SendMessageAsync(new ServiceBusMessage($"c{i}"));
            })).WaitAsync(TimeSpan.FromSeconds(30));

            await using var receiver = clients[0].CreateReceiver("ws-concurrent", new ServiceBusReceiverOptions
            {
                ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete,
            });
            var bodies = new HashSet<string>();
            while (bodies.Count < clients.Count)
            {
                var batch = await receiver.ReceiveMessagesAsync(20, TimeSpan.FromSeconds(10));
                Assert.NotEmpty(batch);
                foreach (var m in batch)
                    bodies.Add(m.Body.ToString());
            }
            Assert.Equal(Enumerable.Range(0, clients.Count).Select(i => $"c{i}").ToHashSet(), bodies);
        }
        finally
        {
            foreach (var c in clients)
                await c.DisposeAsync();
        }
    }

    private static async Task<List<ServiceBusReceivedMessage>> ReceiveAllAsync(ServiceBusReceiver receiver, int count)
    {
        var all = new List<ServiceBusReceivedMessage>();
        while (all.Count < count)
        {
            var batch = await receiver.ReceiveMessagesAsync(count - all.Count, TimeSpan.FromSeconds(10));
            Assert.NotEmpty(batch);
            all.AddRange(batch);
        }
        return all;
    }
}
