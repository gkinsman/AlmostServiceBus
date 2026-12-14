using System.Collections.Concurrent;
using System.Diagnostics;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Xunit.Sdk;

namespace AlmostServiceBus.Conformance.Tests;

/// <summary>
/// Base class for conformance tests that run against both the emulator and real Azure Service Bus.
/// Each test creates its own entities (GUID-based names) and cleans them up after.
/// </summary>
public abstract partial class ConformanceTestBase : IAsyncLifetime
{
    protected ServiceBusClient Client { get; private set; } = null!;
    protected ServiceBusAdministrationClient AdminClient { get; private set; } = null!;

    private readonly string _uniqueId = Guid.NewGuid().ToString("N")[..12];
    private readonly List<string> _createdQueues = [];
    private readonly List<string> _createdTopics = [];

    /// <summary>
    /// When non-null, all tests in this class should be skipped with this reason.
    /// </summary>
    protected string? SkipReason { get; set; }

    /// <summary>
    /// The connection string the subclass used to build <see cref="Client"/>. Tests that need a
    /// client with non-default options (e.g. cross-entity transactions) build their own from this.
    /// </summary>
    protected string ConnectionString { get; set; } = null!;

    /// <summary>
    /// Subclasses provide the connection setup. Return null clients and set SkipReason
    /// to skip all tests.
    /// </summary>
    protected abstract Task<(ServiceBusClient? client, ServiceBusAdministrationClient? admin)> CreateClientsAsync();

    /// <summary>
    /// Throws <see cref="SkipException"/> if SkipReason is set.
    /// Call at the start of each test method.
    /// Note: xunit.runner.visualstudio 3.x may report dynamic skips as failures
    /// in the VSTest output, but the $XunitDynamicSkip$ message prefix is standard.
    /// </summary>
    protected void ThrowIfSkipped()
    {
        if (SkipReason is not null)
            throw SkipException.ForSkip(SkipReason);
    }

    public async Task InitializeAsync()
    {
        var (client, admin) = await CreateClientsAsync();
        if (client is not null)
            Client = client;
        if (admin is not null)
            AdminClient = admin;
    }

    public async Task DisposeAsync()
    {
        if (AdminClient is not null)
        {
            // Clean up entities in reverse order (subscriptions are deleted with topics)
            foreach (var topic in _createdTopics)
            {
                try { await AdminClient.DeleteTopicAsync(topic); } catch { /* best effort */ }
            }

            foreach (var queue in _createdQueues)
            {
                try { await AdminClient.DeleteQueueAsync(queue); } catch { /* best effort */ }
            }
        }

        if (Client is not null)
            await Client.DisposeAsync();
    }

    /// <summary>
    /// Creates a unique queue name and registers it for cleanup.
    /// </summary>
    protected async Task<string> CreateTestQueueAsync(CreateQueueOptions? options = null)
    {
        var name = $"ct-{_uniqueId}-q{_createdQueues.Count}";
        if (options is not null)
        {
            options.Name = name;
            await AdminClient.CreateQueueAsync(options);
        }
        else
        {
            await AdminClient.CreateQueueAsync(name);
        }

        _createdQueues.Add(name);
        return name;
    }

    /// <summary>
    /// Creates a unique topic name and registers it for cleanup.
    /// </summary>
    protected async Task<string> CreateTestTopicAsync()
    {
        var name = $"ct-{_uniqueId}-t{_createdTopics.Count}";
        await AdminClient.CreateTopicAsync(name);
        _createdTopics.Add(name);
        return name;
    }

    /// <summary>
    /// Creates a subscription on a topic, optionally with ForwardTo.
    /// </summary>
    protected async Task CreateTestSubscriptionAsync(string topicName, string subName, string? forwardTo = null)
    {
        var options = new CreateSubscriptionOptions(topicName, subName);
        if (forwardTo is not null)
            options.ForwardTo = forwardTo;
        await AdminClient.CreateSubscriptionAsync(options);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 1: PeekLock Settlement
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task PeekLock_Complete_RemovesMessage()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("complete-me"));

        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);
        Assert.Equal("complete-me", msg.Body.ToString());

        // Complete should succeed
        await receiver.CompleteMessageAsync(msg);

        // No more messages should be available
        var next = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(next);
    }

    [Fact]
    public async Task PeekLock_Abandon_RedeliversMessage()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("abandon-me"));

        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);
        Assert.Equal("abandon-me", msg.Body.ToString());
        Assert.Equal(1, msg.DeliveryCount);

        // Abandon the message
        await receiver.AbandonMessageAsync(msg);

        // Message should be re-delivered with incremented delivery count
        var redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal("abandon-me", redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);

        // Clean up
        await receiver.CompleteMessageAsync(redelivered);
    }

    [Fact]
    public async Task PeekLock_DeadLetter_MovesToDlq()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("deadletter-me"));

        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);

        // Dead-letter the message
        await receiver.DeadLetterMessageAsync(msg, "TestReason", "Test error description");

        // Original queue should be empty
        var next = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(next);

        // Message should appear in the DLQ
        await using var dlqReceiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
            SubQueue = SubQueue.DeadLetter
        });

        var dlqMsg = await dlqReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(dlqMsg);
        Assert.Equal("deadletter-me", dlqMsg.Body.ToString());
        Assert.Equal("TestReason", dlqMsg.DeadLetterReason);
        Assert.Equal("Test error description", dlqMsg.DeadLetterErrorDescription);

        await dlqReceiver.CompleteMessageAsync(dlqMsg);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 2: Lock Behavior
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task LockExpiry_CompleteFails_MessageRedelivered()
    {
        ThrowIfSkipped();
        // Create queue with a very short lock duration
        var options = new CreateQueueOptions($"placeholder")
        {
            LockDuration = TimeSpan.FromSeconds(5)
        };
        var queue = await CreateTestQueueAsync(options);

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("lock-test"));

        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);

        // Wait for the lock to expire
        await Task.Delay(TimeSpan.FromSeconds(6));

        // Try to complete after lock expiry.
        // Real Azure Service Bus: throws ServiceBusException with MessageLockLost reason.
        // Emulator: the complete is silently accepted but the message is re-enqueued
        // for redelivery (the emulator cannot reject individual AMQP dispositions
        // without detaching the link, so it accepts the disposition and re-enqueues).
        try
        {
            await receiver.CompleteMessageAsync(msg);
            // Emulator path: complete "succeeded" but message was re-enqueued
        }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessageLockLost)
        {
            // Real ASB path: lock-lost exception is expected
        }

        // The message should be re-delivered regardless of which path we took
        var redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal("lock-test", redelivered.Body.ToString());

        await receiver.CompleteMessageAsync(redelivered);
    }

    [Fact]
    public async Task RenewMessageLock_ExtendsLock_CompletionSucceedsAfterOriginalExpiry()
    {
        ThrowIfSkipped();
        var options = new CreateQueueOptions("placeholder")
        {
            LockDuration = TimeSpan.FromSeconds(5)
        };
        var queue = await CreateTestQueueAsync(options);

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("renew-test"));

        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);

        // Wait 3s (past half the lock), then renew
        await Task.Delay(TimeSpan.FromSeconds(3));
        await receiver.RenewMessageLockAsync(msg);

        // Wait another 4s — past the ORIGINAL lock expiry, but within the renewed window
        await Task.Delay(TimeSpan.FromSeconds(4));

        // Complete should succeed because the lock was renewed
        await receiver.CompleteMessageAsync(msg);

        // Queue should be empty — message was completed, not re-enqueued
        var next = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(next);
    }

    [Fact]
    public async Task Processor_AutoLockRenewal_CompletesAfterOriginalExpiry()
    {
        ThrowIfSkipped();
        var options = new CreateQueueOptions("placeholder")
        {
            LockDuration = TimeSpan.FromSeconds(5)
        };
        var queue = await CreateTestQueueAsync(options);

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("processor-renew-test"));

        var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var processor = Client.CreateProcessor(queue, new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = 1,
            AutoCompleteMessages = false,
            // Auto-renewal should keep the lock alive during long processing
            MaxAutoLockRenewalDuration = TimeSpan.FromMinutes(1),
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        processor.ProcessMessageAsync += async args =>
        {
            // Simulate long processing that exceeds the 5s lock duration
            await Task.Delay(TimeSpan.FromSeconds(8), args.CancellationToken);

            // This should succeed because auto-renewal kept the lock alive
            await args.CompleteMessageAsync(args.Message, args.CancellationToken);
            completed.TrySetResult(true);
        };

        processor.ProcessErrorAsync += args =>
        {
            completed.TrySetException(args.Exception);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync();

        var result = await Task.WhenAny(completed.Task, Task.Delay(TimeSpan.FromSeconds(30)));
        Assert.True(result == completed.Task, "Processor should have completed within 30s");
        Assert.True(await completed.Task);

        await processor.StopProcessingAsync();

        // Queue should be empty — message was completed, not re-enqueued
        await using var receiver = Client.CreateReceiver(queue);
        var next = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(next);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 3: Concurrent Message Delivery
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task Processor_MaxConcurrentCalls1_ProcessesSequentially()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        // Send 5 messages
        await using var sender = Client.CreateSender(queue);
        for (int i = 0; i < 5; i++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage($"seq-{i}"));
        }

        var timings = new ConcurrentBag<(DateTimeOffset Start, DateTimeOffset End, string Body)>();
        var allProcessed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var processor = Client.CreateProcessor(queue, new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = 1,
            AutoCompleteMessages = true,
            PrefetchCount = 0
        });

        processor.ProcessMessageAsync += async args =>
        {
            var start = DateTimeOffset.UtcNow;
            // Simulate some work to make timing measurable
            await Task.Delay(100);
            var end = DateTimeOffset.UtcNow;
            timings.Add((start, end, args.Message.Body.ToString()));

            if (timings.Count >= 5)
                allProcessed.TrySetResult();
        };

        processor.ProcessErrorAsync += args => Task.CompletedTask;

        await processor.StartProcessingAsync();

        // Wait for all messages or timeout
        var completed = await Task.WhenAny(allProcessed.Task, Task.Delay(TimeSpan.FromSeconds(30)));
        await processor.StopProcessingAsync();

        Assert.True(allProcessed.Task.IsCompletedSuccessfully, "Not all 5 messages were processed within 30s");
        Assert.Equal(5, timings.Count);

        // Assert no overlap: each message's start should be after the previous one's end
        var sorted = timings.OrderBy(t => t.Start).ToList();
        for (int i = 1; i < sorted.Count; i++)
        {
            Assert.True(sorted[i].Start >= sorted[i - 1].End,
                $"Message {i} started at {sorted[i].Start:O} but message {i - 1} ended at {sorted[i - 1].End:O} — overlap detected");
        }
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 4: Drain/Shutdown
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task Processor_Shutdown_CompletesWithinFiveSeconds()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("drain-test"));

        var messageReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var processor = Client.CreateProcessor(queue, new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = 1,
            AutoCompleteMessages = true,
            PrefetchCount = 0
        });

        processor.ProcessMessageAsync += args =>
        {
            messageReceived.TrySetResult();
            return Task.CompletedTask;
        };
        processor.ProcessErrorAsync += args => Task.CompletedTask;

        await processor.StartProcessingAsync();

        // Wait for the message to be processed
        var received = await Task.WhenAny(messageReceived.Task, Task.Delay(TimeSpan.FromSeconds(10)));
        Assert.True(messageReceived.Task.IsCompletedSuccessfully, "Message was not received within 10s");

        // Stop the processor and measure time
        var sw = Stopwatch.StartNew();
        await processor.StopProcessingAsync();
        sw.Stop();

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5),
            $"Processor stop took {sw.Elapsed.TotalSeconds:F1}s — expected less than 5s");
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 5: Multiple Messages Sequential Processing
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task Processor_ThreeMessages_AllReceivedNoDuplicates()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        var sentBodies = new[] { "msg-alpha", "msg-beta", "msg-gamma" };
        await using var sender = Client.CreateSender(queue);
        foreach (var body in sentBodies)
        {
            await sender.SendMessageAsync(new ServiceBusMessage(body));
        }

        var receivedBodies = new ConcurrentBag<string>();
        var allProcessed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var processor = Client.CreateProcessor(queue, new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = 1,
            AutoCompleteMessages = true,
            PrefetchCount = 0
        });

        processor.ProcessMessageAsync += args =>
        {
            receivedBodies.Add(args.Message.Body.ToString());
            if (receivedBodies.Count >= 3)
                allProcessed.TrySetResult();
            return Task.CompletedTask;
        };
        processor.ProcessErrorAsync += args => Task.CompletedTask;

        await processor.StartProcessingAsync();

        var completed = await Task.WhenAny(allProcessed.Task, Task.Delay(TimeSpan.FromSeconds(30)));
        await processor.StopProcessingAsync();

        Assert.True(allProcessed.Task.IsCompletedSuccessfully, "Not all 3 messages were processed within 30s");

        // Assert all messages received, no duplicates, no lost messages
        Assert.Equal(3, receivedBodies.Count);
        Assert.Equal(3, receivedBodies.Distinct().Count()); // No duplicates

        foreach (var body in sentBodies)
        {
            Assert.Contains(body, receivedBodies);
        }
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 6: Topic Fan-Out
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task TopicFanOut_TwoSubscriptions_BothReceiveMessage()
    {
        ThrowIfSkipped();
        var topic = await CreateTestTopicAsync();
        var queue1 = await CreateTestQueueAsync();
        var queue2 = await CreateTestQueueAsync();

        // Create two subscriptions, each forwarding to a different queue
        await CreateTestSubscriptionAsync(topic, "sub-1", forwardTo: queue1);
        await CreateTestSubscriptionAsync(topic, "sub-2", forwardTo: queue2);

        // Publish a message to the topic
        await using var sender = Client.CreateSender(topic);
        await sender.SendMessageAsync(new ServiceBusMessage("fan-out-test"));

        // Receive from both queues
        await using var receiver1 = Client.CreateReceiver(queue1, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });
        await using var receiver2 = Client.CreateReceiver(queue2, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var msg1 = await receiver1.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var msg2 = await receiver2.ReceiveMessageAsync(TimeSpan.FromSeconds(5));

        Assert.NotNull(msg1);
        Assert.NotNull(msg2);
        Assert.Equal("fan-out-test", msg1.Body.ToString());
        Assert.Equal("fan-out-test", msg2.Body.ToString());

        await receiver1.CompleteMessageAsync(msg1);
        await receiver2.CompleteMessageAsync(msg2);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 7: Message Properties Round-Trip
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task MessageProperties_RoundTrip_AllPreserved()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        var outgoing = new ServiceBusMessage("properties-body")
        {
            CorrelationId = "corr-abc-123",
            Subject = "test-subject",
            ContentType = "application/json",
        };
        outgoing.ApplicationProperties["custom-string"] = "hello";
        outgoing.ApplicationProperties["custom-int"] = 42;
        outgoing.ApplicationProperties["custom-bool"] = true;

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(outgoing);

        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);

        Assert.Equal("properties-body", msg.Body.ToString());
        Assert.Equal("corr-abc-123", msg.CorrelationId);
        Assert.Equal("test-subject", msg.Subject);
        Assert.Equal("application/json", msg.ContentType);

        Assert.Equal("hello", msg.ApplicationProperties["custom-string"]);
        Assert.Equal(42, msg.ApplicationProperties["custom-int"]);
        Assert.Equal(true, msg.ApplicationProperties["custom-bool"]);

        await receiver.CompleteMessageAsync(msg);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 10: Two messages via topic subscription to same queue (Helix pattern)
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task TwoMessages_ViaTopicSubscription_BothProcessedByProcessor()
    {
        ThrowIfSkipped();

        // Setup: topic → subscription → consumer queue (same as MassTransit pattern)
        var queue = await CreateTestQueueAsync();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "consumer-sub", forwardTo: queue);

        // Send two messages to the topic (simulates two events published by outbox)
        await using var sender = Client.CreateSender(topic);
        await sender.SendMessageAsync(new ServiceBusMessage("event-1") { MessageId = "msg-1" });
        await sender.SendMessageAsync(new ServiceBusMessage("event-2") { MessageId = "msg-2" });

        // Process with a ServiceBusProcessor (MaxConcurrentCalls=1, like MassTransit)
        var received = new ConcurrentBag<string>();
        var allReceived = new TaskCompletionSource<bool>();

        await using var processor = Client.CreateProcessor(queue, new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = 1,
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
            AutoCompleteMessages = false,
        });

        processor.ProcessMessageAsync += async args =>
        {
            var body = args.Message.Body.ToString();
            received.Add(body);
            await args.CompleteMessageAsync(args.Message);
            if (received.Count >= 2)
                allReceived.TrySetResult(true);
        };

        processor.ProcessErrorAsync += args =>
        {
            // Log but don't fail — we want to see what happens
            Console.WriteLine($"[CONFORMANCE] Processor error: {args.Exception.GetType().Name}: {args.Exception.Message}");
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync();

        // Wait for both messages — 10 second timeout
        var completed = await Task.WhenAny(allReceived.Task, Task.Delay(TimeSpan.FromSeconds(10)));
        await processor.StopProcessingAsync();

        Assert.True(completed == allReceived.Task, $"Expected 2 messages but got {received.Count}: [{string.Join(", ", received)}]");
        Assert.Contains("event-1", received);
        Assert.Contains("event-2", received);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 11: Multiple subscriptions on same topic — no cross-delivery
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task MultipleSubscriptions_SameTopic_EachQueueGetsExactlyOneCopy()
    {
        ThrowIfSkipped();

        // Setup: 1 topic, 3 subscriptions, each forwarding to a different queue
        var queue1 = await CreateTestQueueAsync();
        var queue2 = await CreateTestQueueAsync();
        var queue3 = await CreateTestQueueAsync();
        var topic = await CreateTestTopicAsync();

        await CreateTestSubscriptionAsync(topic, "sub1", forwardTo: queue1);
        await CreateTestSubscriptionAsync(topic, "sub2", forwardTo: queue2);
        await CreateTestSubscriptionAsync(topic, "sub3", forwardTo: queue3);

        // Publish ONE message to the topic
        await using var sender = Client.CreateSender(topic);
        await sender.SendMessageAsync(new ServiceBusMessage("single-event") { MessageId = "unique-msg" });

        // Each queue should get exactly ONE copy
        await using var receiver1 = Client.CreateReceiver(queue1);
        await using var receiver2 = Client.CreateReceiver(queue2);
        await using var receiver3 = Client.CreateReceiver(queue3);

        var msg1 = await receiver1.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var msg2 = await receiver2.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var msg3 = await receiver3.ReceiveMessageAsync(TimeSpan.FromSeconds(5));

        Assert.NotNull(msg1);
        Assert.NotNull(msg2);
        Assert.NotNull(msg3);

        Assert.Equal("single-event", msg1.Body.ToString());
        Assert.Equal("single-event", msg2.Body.ToString());
        Assert.Equal("single-event", msg3.Body.ToString());

        // Complete all
        await receiver1.CompleteMessageAsync(msg1);
        await receiver2.CompleteMessageAsync(msg2);
        await receiver3.CompleteMessageAsync(msg3);

        // Verify NO additional messages on any queue (no duplicates)
        var extra1 = await receiver1.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        var extra2 = await receiver2.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        var extra3 = await receiver3.ReceiveMessageAsync(TimeSpan.FromSeconds(2));

        Assert.Null(extra1);
        Assert.Null(extra2);
        Assert.Null(extra3);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 12: Many subscriptions forwarding to same queue — no duplicates
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task ManySubscriptions_OneForwardingToQueue_OnlyOneDelivery()
    {
        ThrowIfSkipped();

        // Simulate MassTransit pattern: topic has sub for real consumer + sub for test consumer
        // Only the test sub forwards to our queue. The other sub forwards elsewhere.
        var testQueue = await CreateTestQueueAsync();
        var otherQueue = await CreateTestQueueAsync();
        var topic = await CreateTestTopicAsync();

        await CreateTestSubscriptionAsync(topic, "test-sub", forwardTo: testQueue);
        await CreateTestSubscriptionAsync(topic, "other-sub", forwardTo: otherQueue);

        // Publish a message
        await using var sender = Client.CreateSender(topic);
        await sender.SendMessageAsync(new ServiceBusMessage("test-msg") { MessageId = "test-msg-1" });

        // testQueue should get exactly ONE message
        await using var testReceiver = Client.CreateReceiver(testQueue);
        var msg = await testReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);
        Assert.Equal("test-msg", msg.Body.ToString());
        await testReceiver.CompleteMessageAsync(msg);

        // No duplicate
        var dup = await testReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(dup);

        // otherQueue should also get exactly ONE message
        await using var otherReceiver = Client.CreateReceiver(otherQueue);
        var otherMsg = await otherReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(otherMsg);
        await otherReceiver.CompleteMessageAsync(otherMsg);

        var otherDup = await otherReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(otherDup);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 13: MassTransit-scale — many topics, each with a sub forwarding to
    // same consumer queue. Publish to ONE topic, verify only ONE delivery.
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task ManyTopics_OneSubEach_ForwardToSameQueue_NoDuplicates()
    {
        ThrowIfSkipped();

        // Create a consumer queue (like MassTransit's "test" endpoint)
        var consumerQueue = await CreateTestQueueAsync();

        // Create 20 topics, each with a subscription forwarding to the same queue
        // (simulates MassTransit's TestConsumer subscribing to many event types)
        var topics = new List<string>();
        for (int i = 0; i < 20; i++)
        {
            var topic = await CreateTestTopicAsync();
            await CreateTestSubscriptionAsync(topic, "consumer-sub", forwardTo: consumerQueue);
            topics.Add(topic);
        }

        // Publish ONE message to topic[5] only
        await using var sender = Client.CreateSender(topics[5]);
        await sender.SendMessageAsync(new ServiceBusMessage("targeted-event") { MessageId = "single-publish" });

        // Consumer queue should get exactly ONE message
        await using var receiver = Client.CreateReceiver(consumerQueue);
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);
        Assert.Equal("targeted-event", msg.Body.ToString());
        Assert.Equal("single-publish", msg.MessageId);
        await receiver.CompleteMessageAsync(msg);

        // No duplicate
        var dup = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3));
        Assert.Null(dup);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 14: Sustained throughput — 20 msg/sec for 30 seconds
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task SustainedThroughput_20PerSecond_AllReceived()
    {
        ThrowIfSkipped();

        var queue = await CreateTestQueueAsync();
        var totalMessages = 600; // 20/sec × 30 sec
        var sendDuration = TimeSpan.FromSeconds(30);
        var sendInterval = sendDuration / totalMessages; // 50ms between sends

        // Start processor first so it's ready to receive
        var received = new ConcurrentBag<string>();
        var allReceived = new TaskCompletionSource<bool>();

        await using var processor = Client.CreateProcessor(queue, new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = 10,
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
            AutoCompleteMessages = false,
        });

        processor.ProcessMessageAsync += async args =>
        {
            received.Add(args.Message.MessageId);
            await args.CompleteMessageAsync(args.Message);
            if (received.Count >= totalMessages)
                allReceived.TrySetResult(true);
        };

        processor.ProcessErrorAsync += args =>
        {
            Console.WriteLine($"[THROUGHPUT] Error: {args.Exception.GetType().Name}: {args.Exception.Message}");
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync();

        // Send messages at ~20/sec
        await using var sender = Client.CreateSender(queue);
        var sendStart = Stopwatch.StartNew();
        var sent = 0;

        for (int i = 0; i < totalMessages; i++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage($"msg-{i}") { MessageId = $"throughput-{i}" });
            sent++;

            // Pace to ~20/sec
            var elapsed = sendStart.Elapsed;
            var expectedElapsed = TimeSpan.FromMilliseconds(i * sendInterval.TotalMilliseconds);
            if (elapsed < expectedElapsed)
                await Task.Delay(expectedElapsed - elapsed);

            // Progress every 100
            if (sent % 100 == 0)
                Console.WriteLine($"[THROUGHPUT] Sent {sent}/{totalMessages}, received {received.Count}");
        }

        Console.WriteLine($"[THROUGHPUT] All {sent} sent in {sendStart.Elapsed.TotalSeconds:F1}s. Waiting for receive...");

        // Wait for all to be received — give 60 seconds after send completes
        var completed = await Task.WhenAny(allReceived.Task, Task.Delay(TimeSpan.FromSeconds(60)));
        await processor.StopProcessingAsync();

        var receivedCount = received.Count;
        var uniqueCount = received.Distinct().Count();
        Console.WriteLine($"[THROUGHPUT] Received: {receivedCount}, Unique: {uniqueCount}, Duplicates: {receivedCount - uniqueCount}");

        Assert.True(completed == allReceived.Task,
            $"Expected {totalMessages} messages but received {receivedCount} ({uniqueCount} unique) after 60s wait. Missing: {totalMessages - uniqueCount}");
        Assert.Equal(totalMessages, uniqueCount);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 15: Burst send — 60 messages as fast as possible, all received
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task BurstSend_60Messages_AllReceived()
    {
        ThrowIfSkipped();

        var queue = await CreateTestQueueAsync();
        var totalMessages = 60;

        // Start processor
        var received = new ConcurrentBag<string>();
        var allReceived = new TaskCompletionSource<bool>();

        await using var processor = Client.CreateProcessor(queue, new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = 10,
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
            AutoCompleteMessages = false,
        });

        processor.ProcessMessageAsync += async args =>
        {
            received.Add(args.Message.MessageId);
            await args.CompleteMessageAsync(args.Message);
            if (received.Count >= totalMessages)
                allReceived.TrySetResult(true);
        };

        processor.ProcessErrorAsync += args =>
        {
            Console.WriteLine($"[BURST] Error: {args.Exception.GetType().Name}: {args.Exception.Message}");
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync();

        // Burst send — all 60 as fast as possible
        await using var sender = Client.CreateSender(queue);
        var sw = Stopwatch.StartNew();
        for (int i = 0; i < totalMessages; i++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage($"burst-{i}") { MessageId = $"burst-{i}" });
        }
        Console.WriteLine($"[BURST] Sent {totalMessages} in {sw.ElapsedMilliseconds}ms");

        // Wait for all received
        var completed = await Task.WhenAny(allReceived.Task, Task.Delay(TimeSpan.FromSeconds(30)));
        await processor.StopProcessingAsync();

        var receivedCount = received.Count;
        var uniqueCount = received.Distinct().Count();
        Console.WriteLine($"[BURST] Received: {receivedCount}, Unique: {uniqueCount}");

        Assert.True(completed == allReceived.Task,
            $"Expected {totalMessages} but received {receivedCount} ({uniqueCount} unique)");
        Assert.Equal(totalMessages, uniqueCount);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 16: Scheduled Messages
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task ScheduledMessage_NotReceivedBeforeScheduledTime()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        await using var sender = Client.CreateSender(queue);

        // Send a message with ScheduledEnqueueTime set in the future.
        // When ScheduledEnqueueTime is set, the Azure SDK sets the
        // x-opt-scheduled-enqueue-time AMQP annotation, and the broker
        // should defer delivery until the scheduled time.
        var msg = new ServiceBusMessage("scheduled-body")
        {
            MessageId = "scheduled-1",
            ScheduledEnqueueTime = DateTimeOffset.UtcNow.AddSeconds(4)
        };

        await sender.SendMessageAsync(msg);

        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        // Should NOT be available immediately (wait 2 seconds, well before the 4s schedule)
        var early = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(early);

        // Should be available after the scheduled time (wait up to 10 seconds)
        var delayed = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(delayed);
        Assert.Equal("scheduled-body", delayed.Body.ToString());
        Assert.Equal("scheduled-1", delayed.MessageId);

        await receiver.CompleteMessageAsync(delayed);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 16b: ScheduleMessageAsync (entity-scoped $management link)
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task ScheduleMessageAsync_DeliversAtScheduledTime()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        await using var sender = Client.CreateSender(queue);
        await using var receiver = Client.CreateReceiver(queue);

        // Use the management-link-based scheduling API (not ScheduledEnqueueTime property)
        var seqNo = await sender.ScheduleMessageAsync(
            new ServiceBusMessage("mgmt-scheduled") { MessageId = "mgmt-sched-1" },
            DateTimeOffset.UtcNow.AddSeconds(3));

        Assert.True(seqNo > 0);

        // Should not be available immediately
        var early = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1));
        Assert.Null(early);

        // Should be available after the schedule time
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(msg);
        Assert.Equal("mgmt-scheduled", msg.Body.ToString());
        await receiver.CompleteMessageAsync(msg);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 16c: Scheduled messages on a topic are peekable via the topic path
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task ScheduledMessage_OnTopic_PeekableViaTopicReceiver()
    {
        // Real ASB parks a scheduled message on the topic until it fires, so subscriptions can't
        // see it. A receiver on the topic path can't receive, but it can peek those messages.
        ThrowIfSkipped();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "sub");

        var fireAt = DateTimeOffset.UtcNow.AddHours(1);
        await using var sender = Client.CreateSender(topic);
        var seqNo = await sender.ScheduleMessageAsync(
            new ServiceBusMessage("topic-scheduled") { MessageId = "topic-sched-1" },
            fireAt);

        await using var topicReceiver = Client.CreateReceiver(topic);
        var peeked = await topicReceiver.PeekMessagesAsync(10);

        var msg = Assert.Single(peeked);
        Assert.Equal(seqNo, msg.SequenceNumber);
        Assert.Equal(ServiceBusMessageState.Scheduled, msg.State);
        Assert.Equal("topic-sched-1", msg.MessageId);
        Assert.Equal("topic-scheduled", msg.Body.ToString());
        Assert.True((msg.ScheduledEnqueueTime - fireAt).Duration() < TimeSpan.FromSeconds(1));

        await using var subReceiver = Client.CreateReceiver(topic, "sub");
        Assert.Empty(await subReceiver.PeekMessagesAsync(10));
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 16d: Runtime properties report scheduled message counts
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task RuntimeProperties_ReportScheduledMessageCount_ForQueueAndTopic()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "sub");

        var fireAt = DateTimeOffset.UtcNow.AddHours(1);
        await using var queueSender = Client.CreateSender(queue);
        await using var topicSender = Client.CreateSender(topic);
        var queueSeq = await queueSender.ScheduleMessageAsync(new ServiceBusMessage("q"), fireAt);
        await topicSender.ScheduleMessageAsync(new ServiceBusMessage("t1"), fireAt);
        await topicSender.ScheduleMessageAsync(new ServiceBusMessage("t2"), fireAt);

        var queueProps = await EventuallyAsync(
            async () => (await AdminClient.GetQueueRuntimePropertiesAsync(queue)).Value,
            p => p.ScheduledMessageCount == 1);
        Assert.Equal(1, queueProps.ScheduledMessageCount);
        Assert.Equal(0, queueProps.ActiveMessageCount);

        var topicProps = await EventuallyAsync(
            async () => (await AdminClient.GetTopicRuntimePropertiesAsync(topic)).Value,
            p => p.ScheduledMessageCount == 2);
        Assert.Equal(2, topicProps.ScheduledMessageCount);
        Assert.Equal(1, topicProps.SubscriptionCount);

        // The paged listings carry the same counts.
        var listedQueue = await EventuallyAsync(
            () => FindAsync(AdminClient.GetQueuesRuntimePropertiesAsync(), q => q.Name == queue),
            p => p?.ScheduledMessageCount == 1);
        Assert.Equal(1, listedQueue?.ScheduledMessageCount);

        var listedTopic = await EventuallyAsync(
            () => FindAsync(AdminClient.GetTopicsRuntimePropertiesAsync(), t => t.Name == topic),
            p => p?.ScheduledMessageCount == 2);
        Assert.Equal(2, listedTopic?.ScheduledMessageCount);

        await queueSender.CancelScheduledMessageAsync(queueSeq);
        queueProps = await EventuallyAsync(
            async () => (await AdminClient.GetQueueRuntimePropertiesAsync(queue)).Value,
            p => p.ScheduledMessageCount == 0);
        Assert.Equal(0, queueProps.ScheduledMessageCount);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 16e: Runtime properties report active and dead-letter counts
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task RuntimeProperties_ReportActiveAndDeadLetterCounts()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "sub");

        await using (var sender = Client.CreateSender(queue))
        {
            await sender.SendMessagesAsync(
                [new ServiceBusMessage("a"), new ServiceBusMessage("b"), new ServiceBusMessage("c")]);
        }

        await using var receiver = Client.CreateReceiver(queue);
        var toDeadLetter = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(toDeadLetter);
        await receiver.DeadLetterMessageAsync(toDeadLetter);

        // A locked message still counts as active.
        var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(locked);

        var queueProps = await EventuallyAsync(
            async () => (await AdminClient.GetQueueRuntimePropertiesAsync(queue)).Value,
            p => p.ActiveMessageCount == 2 && p.DeadLetterMessageCount == 1);
        Assert.Equal(2, queueProps.ActiveMessageCount);
        Assert.Equal(1, queueProps.DeadLetterMessageCount);
        Assert.Equal(3, queueProps.TotalMessageCount);

        await using (var topicSender = Client.CreateSender(topic))
        {
            await topicSender.SendMessageAsync(new ServiceBusMessage("fan-out"));
        }

        var subProps = await EventuallyAsync(
            async () => (await AdminClient.GetSubscriptionRuntimePropertiesAsync(topic, "sub")).Value,
            p => p.ActiveMessageCount == 1);
        Assert.Equal(1, subProps.ActiveMessageCount);
        Assert.Equal(0, subProps.DeadLetterMessageCount);
        Assert.Equal(1, subProps.TotalMessageCount);
    }

    // Real ASB updates runtime counts asynchronously, so poll briefly before asserting.
    private static async Task<T> EventuallyAsync<T>(Func<Task<T>> read, Func<T, bool> done)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (true)
        {
            var value = await read();
            if (done(value) || DateTime.UtcNow > deadline)
                return value;
            await Task.Delay(250);
        }
    }

    private static async Task<T?> FindAsync<T>(Azure.AsyncPageable<T> pageable, Func<T, bool> match)
        where T : class
    {
        await foreach (var item in pageable)
        {
            if (match(item))
                return item;
        }
        return null;
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 17: Subscription SQL Filter
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task SubscriptionSqlFilter_OnlyMatchingMessagesDelivered()
    {
        ThrowIfSkipped();

        var topic = await CreateTestTopicAsync();
        var queue = await CreateTestQueueAsync();

        // Create a subscription with a SQL filter that only matches color = 'blue'
        var subOptions = new CreateSubscriptionOptions(topic, "filtered-sub")
        {
            ForwardTo = queue
        };
        await AdminClient.CreateSubscriptionAsync(subOptions);

        // Remove the default $Default rule and add a SQL filter
        await AdminClient.DeleteRuleAsync(topic, "filtered-sub", "$Default");
        var ruleOptions = new CreateRuleOptions("color-filter")
        {
            Filter = new SqlRuleFilter("color = 'blue'")
        };
        await AdminClient.CreateRuleAsync(topic, "filtered-sub", ruleOptions);

        await using var sender = Client.CreateSender(topic);

        // Send a matching message
        var blueMsg = new ServiceBusMessage("blue-msg") { MessageId = "blue-1" };
        blueMsg.ApplicationProperties["color"] = "blue";
        await sender.SendMessageAsync(blueMsg);

        // Send a non-matching message
        var redMsg = new ServiceBusMessage("red-msg") { MessageId = "red-1" };
        redMsg.ApplicationProperties["color"] = "red";
        await sender.SendMessageAsync(redMsg);

        // Only the blue message should be received
        await using var receiver = Client.CreateReceiver(queue);
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);
        Assert.Equal("blue-msg", msg.Body.ToString());

        await receiver.CompleteMessageAsync(msg);

        // No more messages
        var extra = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(extra);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 18: Subscription Correlation Filter
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task SubscriptionCorrelationFilter_OnlyMatchingMessagesDelivered()
    {
        ThrowIfSkipped();

        var topic = await CreateTestTopicAsync();
        var queue = await CreateTestQueueAsync();

        var subOptions = new CreateSubscriptionOptions(topic, "corr-sub")
        {
            ForwardTo = queue
        };
        await AdminClient.CreateSubscriptionAsync(subOptions);

        // Remove the default rule and add a correlation filter on Subject
        await AdminClient.DeleteRuleAsync(topic, "corr-sub", "$Default");
        var ruleOptions = new CreateRuleOptions("subject-filter")
        {
            Filter = new CorrelationRuleFilter { Subject = "important" }
        };
        await AdminClient.CreateRuleAsync(topic, "corr-sub", ruleOptions);

        await using var sender = Client.CreateSender(topic);

        // Send a matching message
        var matchMsg = new ServiceBusMessage("match") { Subject = "important" };
        await sender.SendMessageAsync(matchMsg);

        // Send a non-matching message
        var noMatchMsg = new ServiceBusMessage("no-match") { Subject = "trivial" };
        await sender.SendMessageAsync(noMatchMsg);

        // Only the matching message should be received
        await using var receiver = Client.CreateReceiver(queue);
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);
        Assert.Equal("match", msg.Body.ToString());
        await receiver.CompleteMessageAsync(msg);

        var extra = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(extra);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 19: Dead-letter on MaxDeliveryCount
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task Abandon_ExceedsMaxDeliveryCount_MovesToDeadLetterQueue()
    {
        ThrowIfSkipped();

        // Create a queue with MaxDeliveryCount = 2
        var queueOptions = new CreateQueueOptions("placeholder")
        {
            MaxDeliveryCount = 2
        };
        var queue = await CreateTestQueueAsync(queueOptions);

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("poison-pill") { MessageId = "poison-1" });

        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        // First delivery — abandon
        var msg1 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg1);
        Assert.Equal(1, msg1.DeliveryCount);
        await receiver.AbandonMessageAsync(msg1);

        // Second delivery — abandon again, triggering dead-letter
        var msg2 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg2);
        Assert.Equal(2, msg2.DeliveryCount);
        await receiver.AbandonMessageAsync(msg2);

        // Queue should now be empty
        var msg3 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(msg3);

        // Message should be in the DLQ
        await using var dlqReceiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
            SubQueue = SubQueue.DeadLetter
        });

        var dlqMsg = await dlqReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(dlqMsg);
        Assert.Equal("poison-pill", dlqMsg.Body.ToString());
        Assert.Equal("MaxDeliveryCountExceeded", dlqMsg.DeadLetterReason);

        await dlqReceiver.CompleteMessageAsync(dlqMsg);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test 20: Duplicate Detection
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task DuplicateDetection_SilentlyDropsDuplicateMessages()
    {
        ThrowIfSkipped();

        var queueOptions = new CreateQueueOptions("placeholder")
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5)
        };
        var queue = await CreateTestQueueAsync(queueOptions);

        await using var sender = Client.CreateSender(queue);

        // Send a message with a specific MessageId
        await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "dedup-1" });

        // Send the same MessageId again — should be silently dropped
        await sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "dedup-1" });

        // Send a different MessageId — should be delivered
        await sender.SendMessageAsync(new ServiceBusMessage("second") { MessageId = "dedup-2" });

        await using var receiver = Client.CreateReceiver(queue);

        var msg1 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg1);
        Assert.Equal("first", msg1.Body.ToString());
        Assert.Equal("dedup-1", msg1.MessageId);
        await receiver.CompleteMessageAsync(msg1);

        var msg2 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg2);
        Assert.Equal("second", msg2.Body.ToString());
        Assert.Equal("dedup-2", msg2.MessageId);
        await receiver.CompleteMessageAsync(msg2);

        // No more messages (the duplicate was dropped)
        var extra = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
        Assert.Null(extra);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test: Session send and receive — FIFO order
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task Session_SendAndReceive_FifoOrder()
    {
        ThrowIfSkipped();

        var queue = await CreateTestQueueAsync(new CreateQueueOptions($"ct-{_uniqueId}-sess1")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromMinutes(1)
        });

        await using var sender = Client.CreateSender(queue);
        for (int i = 0; i < 3; i++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage($"msg-{i}")
            {
                SessionId = "session-1",
                MessageId = $"sess-msg-{i}"
            });
        }

        await using var receiver = await Client.AcceptSessionAsync(queue, "session-1");

        var messages = new List<string>();
        for (int i = 0; i < 3; i++)
        {
            var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(msg);
            messages.Add(msg.Body.ToString());
            await receiver.CompleteMessageAsync(msg);
        }

        Assert.Equal(["msg-0", "msg-1", "msg-2"], messages);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test: Non-session messages to a session-required queue are refused up front
    // ══════════════════════════════════════════════════════════════════════════

    private Task<string> CreateSessionQueueAsync() =>
        CreateTestQueueAsync(new CreateQueueOptions("session-queue") { RequiresSession = true });

    [Fact]
    public async Task Session_SendWithoutSessionId_ThrowsInvalidOperation()
    {
        ThrowIfSkipped();
        var queue = await CreateSessionQueueAsync();
        await using var sender = Client.CreateSender(queue);

        await Assert.ThrowsAnyAsync<InvalidOperationException>(() =>
            sender.SendMessageAsync(new ServiceBusMessage("no-session")));
    }

    [Fact]
    public async Task Session_ScheduledEnqueueTimeWithoutSessionId_ThrowsInvalidOperation()
    {
        ThrowIfSkipped();
        var queue = await CreateSessionQueueAsync();
        await using var sender = Client.CreateSender(queue);

        await Assert.ThrowsAnyAsync<InvalidOperationException>(() =>
            sender.SendMessageAsync(new ServiceBusMessage("no-session")
            {
                ScheduledEnqueueTime = DateTimeOffset.UtcNow.AddMinutes(5)
            }));

        await using var receiver = Client.CreateReceiver(queue);
        Assert.Null(await receiver.PeekMessageAsync());
    }

    [Fact]
    public async Task Session_ScheduleMessageAsyncWithoutSessionId_ThrowsInvalidOperation()
    {
        ThrowIfSkipped();
        var queue = await CreateSessionQueueAsync();
        await using var sender = Client.CreateSender(queue);

        await Assert.ThrowsAnyAsync<InvalidOperationException>(() =>
            sender.ScheduleMessageAsync(new ServiceBusMessage("no-session"), DateTimeOffset.UtcNow.AddMinutes(5)));

        await using var receiver = Client.CreateReceiver(queue);
        Assert.Null(await receiver.PeekMessageAsync());

        // The sender link must still be usable after the refusal.
        var seqNo = await sender.ScheduleMessageAsync(
            new ServiceBusMessage("with-session") { SessionId = "s1" }, DateTimeOffset.UtcNow.AddMinutes(5));
        await sender.CancelScheduledMessageAsync(seqNo);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test: Multiple sessions — isolated delivery
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task Session_MultipleSessions_IsolatedDelivery()
    {
        ThrowIfSkipped();

        var queue = await CreateTestQueueAsync(new CreateQueueOptions($"ct-{_uniqueId}-sess2")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromMinutes(1)
        });

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("alpha") { SessionId = "A" });
        await sender.SendMessageAsync(new ServiceBusMessage("beta") { SessionId = "B" });
        await sender.SendMessageAsync(new ServiceBusMessage("gamma") { SessionId = "A" });

        await using var receiverA = await Client.AcceptSessionAsync(queue, "A");
        await using var receiverB = await Client.AcceptSessionAsync(queue, "B");

        var msgA1 = await receiverA.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var msgA2 = await receiverA.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var msgB1 = await receiverB.ReceiveMessageAsync(TimeSpan.FromSeconds(5));

        Assert.Equal("alpha", msgA1!.Body.ToString());
        Assert.Equal("gamma", msgA2!.Body.ToString());
        Assert.Equal("beta", msgB1!.Body.ToString());

        await receiverA.CompleteMessageAsync(msgA1);
        await receiverA.CompleteMessageAsync(msgA2);
        await receiverB.CompleteMessageAsync(msgB1);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Test: Session state — set and get
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task Session_SetAndGetSessionState()
    {
        ThrowIfSkipped();

        var queue = await CreateTestQueueAsync(new CreateQueueOptions($"ct-{_uniqueId}-sessstate")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromMinutes(1)
        });

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("state-test")
        {
            SessionId = "state-session-1"
        });

        await using var receiver = await Client.AcceptSessionAsync(queue, "state-session-1");

        // Initially session state should be empty
        var initialState = await receiver.GetSessionStateAsync();
        Assert.True(initialState is null || initialState.ToMemory().Length == 0);

        // Set session state
        var stateBytes = System.Text.Encoding.UTF8.GetBytes("hello-session-state");
        await receiver.SetSessionStateAsync(new BinaryData(stateBytes));

        // Get session state back
        var retrieved = await receiver.GetSessionStateAsync();
        Assert.NotNull(retrieved);
        Assert.Equal("hello-session-state", System.Text.Encoding.UTF8.GetString(retrieved.ToMemory().Span));

        // Clear session state
        await receiver.SetSessionStateAsync(null);
        var cleared = await receiver.GetSessionStateAsync();
        Assert.True(cleared is null || cleared.ToMemory().Length == 0);

        // Complete the message
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);
        await receiver.CompleteMessageAsync(msg);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Session Lock Renewal
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task Session_RenewSessionLock_ExtendsLock()
    {
        ThrowIfSkipped();
        var options = new CreateQueueOptions("placeholder")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(10)
        };
        var queue = await CreateTestQueueAsync(options);

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("session-renew-test")
        {
            SessionId = "renew-session-1"
        });

        await using var receiver = await Client.AcceptSessionAsync(queue, "renew-session-1");

        // Renew the session lock — should not throw
        await receiver.RenewSessionLockAsync();

        // Receive and complete the message — should work because lock is active
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(msg);
        await receiver.CompleteMessageAsync(msg);
    }

    [Fact]
    public async Task Session_ProcessorAutoRenewal_WithSetStateAndSchedule()
    {
        // Reproduces the MassTransit session saga pattern:
        // A session processor receives a message, sets session state, schedules a
        // future message, and auto-renews the session lock — all concurrently.
        // Uses a GUID session ID (like MassTransit's CorrelationId) and a short lock
        // duration to force auto-renewal during processing.
        ThrowIfSkipped();
        var options = new CreateQueueOptions("placeholder")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(5) // Short lock forces auto-renewal
        };
        var queue = await CreateTestQueueAsync(options);

        var sessionId = Guid.NewGuid().ToString("D");

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("saga-test")
        {
            SessionId = sessionId
        });

        var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var processor = Client.CreateSessionProcessor(queue, new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = 1,
            AutoCompleteMessages = false,
            MaxAutoLockRenewalDuration = TimeSpan.FromMinutes(1)
        });

        processor.ProcessMessageAsync += async args =>
        {
            // Simulate what MassTransit's session saga does:
            // 1. Get session state
            var state = await args.GetSessionStateAsync();

            // 2. Schedule a future message (via sender, simulating ScheduleMessageAsync)
            var seqNo = await sender.ScheduleMessageAsync(
                new ServiceBusMessage("timeout") { SessionId = args.SessionId },
                DateTimeOffset.UtcNow.AddSeconds(30));

            // 3. Set session state
            await args.SetSessionStateAsync(new BinaryData(
                System.Text.Encoding.UTF8.GetBytes("{\"state\":\"processing\"}")));

            // 4. Wait long enough that auto-renewal must fire (lock is 5s)
            await Task.Delay(TimeSpan.FromSeconds(7));

            // 5. Complete the message — should work if auto-renewal kept the lock alive
            await args.CompleteMessageAsync(args.Message);

            // 6. Cancel the scheduled message (cleanup)
            await sender.CancelScheduledMessageAsync(seqNo);

            completed.TrySetResult(true);
        };

        processor.ProcessErrorAsync += args =>
        {
            completed.TrySetException(args.Exception);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync();

        var result = await Task.WhenAny(completed.Task, Task.Delay(TimeSpan.FromSeconds(30)));
        Assert.True(result == completed.Task, "Session processor should have completed within 30s");
        Assert.True(await completed.Task);

        await processor.StopProcessingAsync();
    }

    [Fact]
    public async Task Session_ProcessorAutoRenewal_WithDefaultLock()
    {
        // Replicates MassTransit's session saga pattern with default lock duration.
        // The session processor auto-renews the session lock while processing.
        // This catches the "Session not found or not locked" failure seen in MT tests.
        ThrowIfSkipped();
        var options = new CreateQueueOptions("placeholder")
        {
            RequiresSession = true
            // Default lock duration (30s) — same as MassTransit
        };
        var queue = await CreateTestQueueAsync(options);

        var sessionId = Guid.NewGuid().ToString("D");

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("saga-test")
        {
            SessionId = sessionId
        });

        var renewSucceeded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var processor = Client.CreateSessionProcessor(queue, new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = 1,
            AutoCompleteMessages = false,
            MaxAutoLockRenewalDuration = TimeSpan.FromMinutes(1)
        });

        processor.ProcessMessageAsync += async args =>
        {
            // Explicitly renew the session lock (like MassTransit's auto-renewal does)
            await args.RenewSessionLockAsync();

            await args.CompleteMessageAsync(args.Message);
            renewSucceeded.TrySetResult(true);
        };

        processor.ProcessErrorAsync += args =>
        {
            renewSucceeded.TrySetException(args.Exception);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync();

        var result = await Task.WhenAny(renewSucceeded.Task, Task.Delay(TimeSpan.FromSeconds(15)));
        Assert.True(result == renewSucceeded.Task, "Session processor should have completed within 15s");
        Assert.True(await renewSucceeded.Task);

        await processor.StopProcessingAsync();
    }

    [Fact]
    public async Task Session_AutoRenewal_SurvivesMultipleRenewCycles()
    {
        // Very short lock (3s) with a 10-second hold. The SDK must auto-renew
        // the session lock at least 3 times to keep the lock alive.
        // Fails immediately if the management link's renew-session-lock path is broken.
        ThrowIfSkipped();
        var options = new CreateQueueOptions("placeholder")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(3)
        };
        var queue = await CreateTestQueueAsync(options);

        var sessionId = "renew-stress";

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("survive-renewal")
        {
            SessionId = sessionId
        });

        var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var processor = Client.CreateSessionProcessor(queue, new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = 1,
            AutoCompleteMessages = false,
            MaxAutoLockRenewalDuration = TimeSpan.FromMinutes(1)
        });

        processor.ProcessMessageAsync += async args =>
        {
            // Hold for 10 seconds — with a 3s lock, the SDK must auto-renew
            // at least 3 times during this window.
            await Task.Delay(TimeSpan.FromSeconds(10));

            // Complete should succeed if auto-renewal kept the lock alive
            await args.CompleteMessageAsync(args.Message);
            completed.TrySetResult(true);
        };

        processor.ProcessErrorAsync += args =>
        {
            completed.TrySetException(args.Exception);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync();

        var result = await Task.WhenAny(completed.Task, Task.Delay(TimeSpan.FromSeconds(30)));
        Assert.True(result == completed.Task, "Session processor should have completed within 30s");
        Assert.True(await completed.Task);

        await processor.StopProcessingAsync();
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Abandon Redelivery — Sequence Number Behavior
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task Abandon_Redelivery_SequenceNumberBehavior()
    {
        // Determines whether real ASB keeps or changes the SequenceNumber
        // when a message is abandoned and redelivered. This is critical for
        // MassTransit's ConsumerAgent, which uses SequenceNumber as the
        // transport dedup key.
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("seq-test"));

        await using var receiver = Client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        // First delivery
        var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        var firstSeqNo = first.SequenceNumber;
        var firstLockToken = first.LockToken;

        // Abandon — should re-enqueue for redelivery
        await receiver.AbandonMessageAsync(first);

        // Second delivery
        var second = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(second);
        var secondSeqNo = second.SequenceNumber;
        var secondLockToken = second.LockToken;

        // Log the results for comparison
        // Real ASB: SequenceNumber stays the same, LockToken changes
        // Emulator: need to verify
        Assert.Equal(2, second.DeliveryCount);

        // Real ASB keeps the same SequenceNumber on redelivery — the message
        // retains its identity in the queue. Verify the emulator matches.
        Assert.Equal(firstSeqNo, secondSeqNo);

        // Lock token should always be different (fresh lock per delivery)
        Assert.NotEqual(firstLockToken, secondLockToken);

        await receiver.CompleteMessageAsync(second);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Cross-entity transactions — receiver on a second entity is rejected
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task CrossEntityTransactions_SecondReceiverOnDifferentEntity_IsRejected()
    {
        // When EnableCrossEntityTransactions=true, the connection is pinned to the first
        // receiver's entity. A receiver on a *different* top-level entity is rejected by the
        // broker with "Local transactions cannot span multiple top-level entities" — even with
        // no active transaction. This is exactly the failure a shared cross-entity client hits
        // when reused to peek/receive across multiple queues.
        ThrowIfSkipped();

        var queueA = await CreateTestQueueAsync();
        var queueB = await CreateTestQueueAsync();

        await using var crossEntityClient = new ServiceBusClient(ConnectionString, new ServiceBusClientOptions
        {
            EnableCrossEntityTransactions = true,
            RetryOptions = new ServiceBusRetryOptions
            {
                MaxRetries = 0,
                TryTimeout = TimeSpan.FromSeconds(10)
            }
        });

        // Open and pin the connection's send-via entity to queue A. The receive opens the
        // consumer link; the empty queue just yields null after the timeout.
        await using var receiverA = crossEntityClient.CreateReceiver(queueA);
        await receiverA.ReceiveMessageAsync(TimeSpan.FromSeconds(1));

        // A receiver on a different entity must be rejected.
        await using var receiverB = crossEntityClient.CreateReceiver(queueB);
        var ex = await Assert.ThrowsAnyAsync<Exception>(
            async () => await receiverB.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));

        Assert.Contains("multiple top-level entities", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Auto-forwarding. Expected values come from a Standard namespace (12 Oct 2026);
    // several differ from Microsoft's documentation.
    // ══════════════════════════════════════════════════════════════════════════

    private static async Task<bool> EventuallyAsync(Func<Task<bool>> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(20));
        while (DateTime.UtcNow < deadline)
        {
            if (await condition())
                return true;
            await Task.Delay(250);
        }
        return await condition();
    }

    [Fact]
    public async Task AutoForward_SubscriptionToTopic_DeliversToTargetSubscriptions()
    {
        ThrowIfSkipped();
        var target = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(target, "counter");
        var source = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(source, "fwd", forwardTo: target);

        await using var sender = Client.CreateSender(source);
        await sender.SendMessageAsync(new ServiceBusMessage("x"));

        await using var receiver = Client.CreateReceiver(target, "counter");
        Assert.NotNull(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task AutoForward_ToMissingEntity_IsRefusedAtCreation()
    {
        ThrowIfSkipped();
        var source = await CreateTestTopicAsync();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            AdminClient.CreateSubscriptionAsync(new CreateSubscriptionOptions(source, "fwd") { ForwardTo = $"{source}-missing" }));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            CreateTestQueueAsync(new CreateQueueOptions("unused") { ForwardTo = $"{source}-missing" }));
    }

    [Fact]
    public async Task AutoForward_ReceiveOrPeekOnForwardingEntity_IsRefused()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var source = await CreateTestQueueAsync(new CreateQueueOptions("unused") { ForwardTo = target });

        await using var receiver = Client.CreateReceiver(source);
        var receive = await Assert.ThrowsAsync<InvalidOperationException>(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3)));
        Assert.Contains("auto-forwarding enabled", receive.Message);

        await using var browser = Client.CreateReceiver(source);
        await Assert.ThrowsAsync<InvalidOperationException>(() => browser.PeekMessageAsync());

        // The forwarding entity's own dead-letter queue stays readable.
        await using var dlq = Client.CreateReceiver(source, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        Assert.Null(await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(1)));
    }

    [Fact]
    public async Task AutoForward_DestinationDeleted_DeadLettersOnSource()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var source = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(source, "fwd", forwardTo: target);
        await AdminClient.DeleteQueueAsync(target);

        await using var sender = Client.CreateSender(source);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "lost" });

        await using var dlq = Client.CreateReceiver(source, "fwd", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(15));
        Assert.NotNull(dead);
        Assert.Equal("lost", dead!.MessageId);
        Assert.StartsWith("The transfer destination entity does not exist.", dead.DeadLetterReason);
        Assert.Null(dead.DeadLetterErrorDescription);
    }

    [Theory]
    [InlineData(4, true)]
    [InlineData(5, false)]
    public async Task AutoForward_HopLimit(int forwards, bool delivered)
    {
        ThrowIfSkipped();
        var names = new string[forwards + 1];
        names[forwards] = await CreateTestQueueAsync();
        for (var i = forwards - 1; i >= 0; i--)
            names[i] = await CreateTestQueueAsync(new CreateQueueOptions("unused") { ForwardTo = names[i + 1] });

        await using var sender = Client.CreateSender(names[0]);
        await sender.SendMessageAsync(new ServiceBusMessage("x"));

        await using var end = Client.CreateReceiver(names[forwards]);
        var received = await end.ReceiveMessageAsync(TimeSpan.FromSeconds(delivered ? 15 : 5));
        Assert.Equal(delivered, received is not null);

        if (!delivered)
        {
            await using var dlq = Client.CreateReceiver(names[forwards - 1], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
            Assert.Equal("Maximum transfer hop count is exceeded.", dead?.DeadLetterReason);
        }
    }

    [Fact]
    public async Task AutoForward_SessionlessMessageToSessionQueue_DeadLettersOnSource()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync(new CreateQueueOptions("unused") { RequiresSession = true });
        var source = await CreateTestQueueAsync(new CreateQueueOptions("unused") { ForwardTo = target });

        await using var sender = Client.CreateSender(source);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "no-session" });
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "with-session", SessionId = "s1" });

        await using var dlq = Client.CreateReceiver(source, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(15));
        Assert.Equal("no-session", dead?.MessageId);
        Assert.StartsWith("The SessionId was not set on a message", dead!.DeadLetterReason);

        Assert.True(await EventuallyAsync(async () =>
            (await AdminClient.GetQueueRuntimePropertiesAsync(target)).Value.ActiveMessageCount == 1));
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Topic with a session subscription, message without a session id
    // ══════════════════════════════════════════════════════════════════════════

    [Fact]
    public async Task TopicPublish_SessionlessMessage_DeadLettersOnSessionSubscriptionOnly()
    {
        ThrowIfSkipped();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "a-plain");
        await AdminClient.CreateSubscriptionAsync(new CreateSubscriptionOptions(topic, "b-session") { RequiresSession = true });
        await CreateTestSubscriptionAsync(topic, "c-plain");

        await using var sender = Client.CreateSender(topic);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "no-session" });

        foreach (var plain in new[] { "a-plain", "c-plain" })
        {
            Assert.True(await EventuallyAsync(async () =>
                (await AdminClient.GetSubscriptionRuntimePropertiesAsync(topic, plain)).Value.ActiveMessageCount == 1));
        }

        await using var dlq = Client.CreateReceiver(topic, "b-session", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("no-session", dead?.MessageId);
        Assert.Equal("Session id is null.", dead!.DeadLetterReason);
        Assert.Equal("Session enabled entity doesn't allow a message whose session identifier is null.", dead.DeadLetterErrorDescription);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // ForwardDeadLetteredMessagesTo (gkinsman/AlmostServiceBus#193)
    // ══════════════════════════════════════════════════════════════════════════

    private async Task DeadLetterOneAsync(string queue, string messageId)
    {
        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = messageId });
        await using var receiver = Client.CreateReceiver(queue);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(received);
        await receiver.DeadLetterMessageAsync(received!, "manual", "explicit dead-letter");
    }

    [Fact]
    public async Task ForwardDeadLetteredMessagesTo_Queue_ExplicitDeadLetterArrivesAtTarget()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var source = await CreateTestQueueAsync(new CreateQueueOptions("placeholder") { ForwardDeadLetteredMessagesTo = target });

        await DeadLetterOneAsync(source, "dl-queue");

        await using var receiver = Client.CreateReceiver(target);
        var forwarded = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("dl-queue", forwarded?.MessageId);
        Assert.Equal("manual", forwarded!.DeadLetterReason);
        Assert.Equal("explicit dead-letter", forwarded.DeadLetterErrorDescription);
        Assert.Equal(source, forwarded.DeadLetterSource);
        Assert.Equal(0, (await AdminClient.GetQueueRuntimePropertiesAsync(source)).Value.DeadLetterMessageCount);
    }

    [Fact]
    public async Task ForwardDeadLetteredMessagesTo_Subscription_MaxDeliveryArrivesAtTarget()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var topic = await CreateTestTopicAsync();
        await AdminClient.CreateSubscriptionAsync(new CreateSubscriptionOptions(topic, "sub")
        {
            ForwardDeadLetteredMessagesTo = target,
            MaxDeliveryCount = 1,
        });

        await using var sender = Client.CreateSender(topic);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "dl-sub" });
        await using (var subReceiver = Client.CreateReceiver(topic, "sub"))
        {
            var received = await subReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
            Assert.NotNull(received);
            await subReceiver.AbandonMessageAsync(received!);
        }

        await using var receiver = Client.CreateReceiver(target);
        var forwarded = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("dl-sub", forwarded?.MessageId);
        Assert.Equal("MaxDeliveryCountExceeded", forwarded!.DeadLetterReason);
        Assert.Equal("Message could not be consumed after 1 delivery attempts.", forwarded.DeadLetterErrorDescription);
        Assert.Equal($"{topic}/Subscriptions/sub", forwarded.DeadLetterSource);
    }

    [Fact]
    public async Task DeadLetter_WithoutForwarding_HasNoDeadLetterSource()
    {
        ThrowIfSkipped();
        // DeadLetterSource is only set once a dead-lettered message is forwarded on.
        var queue = await CreateTestQueueAsync();

        await DeadLetterOneAsync(queue, "dl-plain");

        await using var dlq = Client.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("dl-plain", dead?.MessageId);
        Assert.Null(dead!.DeadLetterSource);
    }

    [Fact]
    public async Task ForwardDeadLetteredMessagesTo_Topic_PublishesToSubscriptions()
    {
        ThrowIfSkipped();
        var topic = await CreateTestTopicAsync();
        await CreateTestSubscriptionAsync(topic, "all");
        var source = await CreateTestQueueAsync(new CreateQueueOptions("placeholder") { ForwardDeadLetteredMessagesTo = topic });

        await DeadLetterOneAsync(source, "dl-topic");

        await using var receiver = Client.CreateReceiver(topic, "all");
        var forwarded = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("dl-topic", forwarded?.MessageId);
        Assert.Equal("manual", forwarded!.DeadLetterReason);
    }

    [Fact]
    public async Task ForwardDeadLetteredMessagesTo_MissingDestination_IsRefused()
    {
        ThrowIfSkipped();
        var ex = await Assert.ThrowsAsync<ArgumentException>(() => CreateTestQueueAsync(
            new CreateQueueOptions("placeholder") { ForwardDeadLetteredMessagesTo = $"ct-{Guid.NewGuid():N}" }));
        Assert.Contains("The auto forwarding destination entity", ex.Message);
    }

    [Fact]
    public async Task ForwardDeadLetteredMessagesTo_SourceDeadLetterQueue_RefusesReceivers()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var source = await CreateTestQueueAsync(new CreateQueueOptions("placeholder") { ForwardDeadLetteredMessagesTo = target });

        await using var dlq = Client.CreateReceiver(source, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(2)));
        Assert.Contains("auto-forwarding enabled", ex.Message);
    }

    [Fact]
    public async Task ForwardDeadLetteredMessagesTo_DeletedDestination_KeepsMessageInSourceDeadLetterQueue()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var source = await CreateTestQueueAsync(new CreateQueueOptions("placeholder") { ForwardDeadLetteredMessagesTo = target });
        await AdminClient.DeleteQueueAsync(target);

        await DeadLetterOneAsync(source, "dl-orphan");

        Assert.True(await EventuallyAsync(async () =>
            (await AdminClient.GetQueueRuntimePropertiesAsync(source)).Value.DeadLetterMessageCount == 1));
    }

    [Fact]
    public async Task ForwardDeadLetteredMessagesTo_CountsTowardsTheHopLimit()
    {
        ThrowIfSkipped();
        // source -dead-letters-> q0 -> q1 -> q2 -> q3 -> q4. The dead-letter transfer is hop 1,
        // so q3's forward would be hop 5 and the message dead-letters on q3 instead.
        var chain = new string[5];
        chain[4] = await CreateTestQueueAsync();
        for (var i = 3; i >= 0; i--)
            chain[i] = await CreateTestQueueAsync(new CreateQueueOptions("placeholder") { ForwardTo = chain[i + 1] });
        var source = await CreateTestQueueAsync(new CreateQueueOptions("placeholder") { ForwardDeadLetteredMessagesTo = chain[0] });

        await DeadLetterOneAsync(source, "dl-hops");

        await using var dlq = Client.CreateReceiver(chain[3], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("dl-hops", dead?.MessageId);
        Assert.Equal("Maximum transfer hop count is exceeded.", dead!.DeadLetterReason);
        Assert.Equal("explicit dead-letter", dead.DeadLetterErrorDescription);
        Assert.Equal(source, dead.DeadLetterSource);
        Assert.Equal(0, (await AdminClient.GetQueueRuntimePropertiesAsync(chain[4])).Value.ActiveMessageCount);
    }

    // ══════════════════════════════════════════════════════════════════════════
    // Message time-to-live
    // ══════════════════════════════════════════════════════════════════════════

    private const string TtlExpiredReason = "TTLExpiredException";
    private const string TtlExpiredDescription = "The message expired and was dead lettered.";

    [Fact]
    public async Task Ttl_ReceivedMessageIsCappedAtEntityDefault_PeekShowsSentTtl()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { DefaultMessageTimeToLive = TimeSpan.FromSeconds(30) });

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "long", TimeToLive = TimeSpan.FromHours(1) });
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "none" });

        await using var receiver = Client.CreateReceiver(queue);
        var peeked = await receiver.PeekMessagesAsync(10);
        var received = await ReceiveAllAsync(receiver, 2);

        Assert.Equal([TimeSpan.FromHours(1), TimeSpan.MaxValue], peeked.OrderBy(m => m.SequenceNumber).Select(m => m.TimeToLive));
        Assert.All(received, m => Assert.Equal(TimeSpan.FromSeconds(30), m.TimeToLive));
    }

    [Fact]
    public async Task Ttl_ExpiredMessageIsDeadLetteredAndNotDelivered()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { DeadLetteringOnMessageExpiration = true });

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "expires", TimeToLive = TimeSpan.FromSeconds(3) });
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "stays" });
        await Task.Delay(TimeSpan.FromSeconds(4));

        await using var receiver = Client.CreateReceiver(queue);
        var received = await ReceiveAllAsync(receiver, 2, TimeSpan.FromSeconds(5));
        Assert.Equal(["stays"], received.Select(m => m.MessageId));

        await using var dlq = Client.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("expires", dead?.MessageId);
        Assert.Equal(TtlExpiredReason, dead!.DeadLetterReason);
        Assert.Equal(TtlExpiredDescription, dead.DeadLetterErrorDescription);
        // Only dead-letters forwarded elsewhere carry a source.
        Assert.Null(dead.DeadLetterSource);
    }

    [Fact]
    public async Task Ttl_ExpiredMessageIsForwardedToForwardDeadLetteredMessagesTo()
    {
        ThrowIfSkipped();
        var target = await CreateTestQueueAsync();
        var source = await CreateTestQueueAsync(new CreateQueueOptions("_")
        {
            DeadLetteringOnMessageExpiration = true,
            ForwardDeadLetteredMessagesTo = target,
        });

        await using var sender = Client.CreateSender(source);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "expires", TimeToLive = TimeSpan.FromSeconds(3) });
        await Task.Delay(TimeSpan.FromSeconds(4));

        // A receive on the source makes real Service Bus act on the expiry. The TTL restarts at the
        // destination, so read it there straight away.
        await using var sourceReceiver = Client.CreateReceiver(source);
        Assert.Null(await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1)));
        await using var targetReceiver = Client.CreateReceiver(target);
        var forwarded = await targetReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));

        Assert.Equal("expires", forwarded?.MessageId);
        Assert.Equal(TtlExpiredReason, forwarded!.DeadLetterReason);
        Assert.Equal(TtlExpiredDescription, forwarded.DeadLetterErrorDescription);
        Assert.Equal(source, forwarded.DeadLetterSource);
    }

    [Fact]
    public async Task Ttl_ExpiredDeferredMessageIsNotFoundThenDeadLettered()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { DeadLetteringOnMessageExpiration = true });

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "deferred", TimeToLive = TimeSpan.FromSeconds(3) });
        await using var receiver = Client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        await receiver.DeferMessageAsync(message);
        await Task.Delay(TimeSpan.FromSeconds(4));

        // Not swept: peek still shows it until someone tries to receive it.
        Assert.Equal("deferred", (await receiver.PeekMessageAsync(0))?.MessageId);
        var ex = await Assert.ThrowsAsync<ServiceBusException>(() => receiver.ReceiveDeferredMessageAsync(message.SequenceNumber));
        Assert.Equal(ServiceBusFailureReason.MessageNotFound, ex.Reason);

        await using var dlq = Client.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("deferred", dead?.MessageId);
        Assert.Equal(TtlExpiredReason, dead!.DeadLetterReason);
    }

    [Fact]
    public async Task Scheduled_EnqueuedTimeIsActivationTime()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();
        var scheduledFor = DateTimeOffset.UtcNow.AddSeconds(5);

        await using var sender = Client.CreateSender(queue);
        await sender.ScheduleMessageAsync(new ServiceBusMessage("x") { MessageId = "scheduled" }, scheduledFor);
        await using var receiver = Client.CreateReceiver(queue);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(15));

        Assert.Equal("scheduled", received?.MessageId);
        // Allow for clock skew against the service; the send was five seconds earlier.
        Assert.True(received!.EnqueuedTime >= scheduledFor.AddSeconds(-2),
            $"enqueued {received.EnqueuedTime:O}, scheduled for {scheduledFor:O}");
    }

    [Fact]
    public async Task Ttl_ExpiredMessageIsDroppedWithoutDeadLettering()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync();

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { TimeToLive = TimeSpan.FromSeconds(3) });
        await Task.Delay(TimeSpan.FromSeconds(4));

        await using var receiver = Client.CreateReceiver(queue);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3)));
        await using var dlq = Client.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        Assert.Null(await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(3)));
    }

    [Fact]
    public async Task Ttl_ExpiredSessionMessageIsDeadLetteredAndNotDelivered()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { RequiresSession = true, DeadLetteringOnMessageExpiration = true });

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "expires", SessionId = "s1", TimeToLive = TimeSpan.FromSeconds(3) });
        await sender.SendMessageAsync(new ServiceBusMessage("x") { MessageId = "stays", SessionId = "s1" });
        await Task.Delay(TimeSpan.FromSeconds(4));

        await using (var session = await Client.AcceptSessionAsync(queue, "s1"))
        {
            var first = await session.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("stays", first?.MessageId);
            await session.CompleteMessageAsync(first!);
        }

        await using var dlq = Client.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("expires", dead?.MessageId);
        Assert.Equal(TtlExpiredReason, dead!.DeadLetterReason);
    }

    [Fact]
    public async Task Ttl_ScheduledMessageClockStartsAtActivation()
    {
        // The TTL counts from activation, not from the send: a message whose TTL is shorter than
        // its scheduling delay is still delivered once it activates.
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { DeadLetteringOnMessageExpiration = true });

        await using var sender = Client.CreateSender(queue);
        await sender.ScheduleMessageAsync(
            new ServiceBusMessage("x") { MessageId = "scheduled", TimeToLive = TimeSpan.FromSeconds(4) },
            DateTimeOffset.UtcNow.AddSeconds(6));

        await using var receiver = Client.CreateReceiver(queue);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(15));
        Assert.Equal("scheduled", received?.MessageId);
    }

    [Fact]
    public async Task Ttl_LockedMessageCanBeCompletedAfterItsTtl()
    {
        ThrowIfSkipped();
        var queue = await CreateTestQueueAsync(new CreateQueueOptions("_") { LockDuration = TimeSpan.FromSeconds(30) });

        await using var sender = Client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("x") { TimeToLive = TimeSpan.FromSeconds(3) });
        await using var receiver = Client.CreateReceiver(queue);
        var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(locked);
        await Task.Delay(TimeSpan.FromSeconds(4));

        await receiver.CompleteMessageAsync(locked);
    }

    // ReceiveMessagesAsync may return fewer than asked for in one call, so keep asking until the
    // count is reached or a call comes back empty.
    private static async Task<List<ServiceBusReceivedMessage>> ReceiveAllAsync(ServiceBusReceiver receiver, int max, TimeSpan? wait = null)
    {
        var all = new List<ServiceBusReceivedMessage>();
        while (all.Count < max)
        {
            var batch = await receiver.ReceiveMessagesAsync(max - all.Count, wait ?? TimeSpan.FromSeconds(5));
            if (batch.Count == 0)
                break;
            all.AddRange(batch);
        }
        return all;
    }
}
