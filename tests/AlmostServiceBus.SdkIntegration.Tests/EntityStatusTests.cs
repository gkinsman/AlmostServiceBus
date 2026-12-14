using System.Net;
using System.Net.Sockets;
using Azure.Core.Pipeline;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using AlmostServiceBus.TestHost;

namespace AlmostServiceBus.SdkIntegration.Tests;

/// <summary>
/// Entity status set through <see cref="ServiceBusAdministrationClient"/> and enforced on the AMQP paths, with the
/// <see cref="ServiceBusFailureReason.MessagingEntityDisabled"/> errors real Service Bus raises.
/// </summary>
public class EntityStatusTests : IAsyncLifetime
{
    private readonly ServiceBusEmulatorFixture _fixture = new();
    private ServiceBusClient _client = null!;
    private ServiceBusAdministrationClient _admin = null!;

    public async Task InitializeAsync()
    {
        await _fixture.StartAsync();
        _client = new ServiceBusClient(_fixture.ConnectionString, new ServiceBusClientOptions
        {
            TransportType = ServiceBusTransportType.AmqpTcp,
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
        });

        var handler = new SocketsHttpHandler
        {
            ConnectCallback = async (context, ct) =>
            {
                var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                await socket.ConnectAsync(IPAddress.Loopback, context.DnsEndPoint.Port, ct);
                return new NetworkStream(socket, ownsSocket: true);
            }
        };
        _admin = new ServiceBusAdministrationClient(_fixture.ConnectionString,
            new ServiceBusAdministrationClientOptions { Transport = new HttpClientTransport(new HttpClient(handler)) });
    }

    public async Task DisposeAsync()
    {
        await _client.DisposeAsync();
        await _fixture.DisposeAsync();
    }

    private async Task SetQueueStatus(string queue, EntityStatus status)
    {
        var properties = (await _admin.GetQueueAsync(queue)).Value;
        properties.Status = status;
        await _admin.UpdateQueueAsync(properties);
    }

    private async Task SetTopicStatus(string topic, EntityStatus status)
    {
        var properties = (await _admin.GetTopicAsync(topic)).Value;
        properties.Status = status;
        await _admin.UpdateTopicAsync(properties);
    }

    private async Task SetSubscriptionStatus(string topic, string subscription, EntityStatus status)
    {
        var properties = (await _admin.GetSubscriptionAsync(topic, subscription)).Value;
        properties.Status = status;
        await _admin.UpdateSubscriptionAsync(properties);
    }

    private async Task Send(string entity, string body = "x", string? sessionId = null)
    {
        await using var sender = _client.CreateSender(entity);
        await sender.SendMessageAsync(new ServiceBusMessage(body) { SessionId = sessionId });
    }

    private static async Task AssertDisabled(Func<Task> action)
    {
        var ex = await Assert.ThrowsAsync<ServiceBusException>(action);
        Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, ex.Reason);
        Assert.Contains("is currently disabled", ex.Message);
    }

    [Fact]
    public async Task Admin_StatusRoundTripsOnCreateAndUpdate()
    {
        var created = await _admin.CreateQueueAsync(new CreateQueueOptions("q") { Status = EntityStatus.SendDisabled });
        Assert.Equal(EntityStatus.SendDisabled, created.Value.Status);

        await SetQueueStatus("q", EntityStatus.ReceiveDisabled);
        await _admin.CreateTopicAsync(new CreateTopicOptions("t") { Status = EntityStatus.Disabled });
        await _admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("t", "s") { Status = EntityStatus.ReceiveDisabled });

        Assert.Equal(EntityStatus.ReceiveDisabled, (await _admin.GetQueueAsync("q")).Value.Status);
        Assert.Equal(EntityStatus.Disabled, (await _admin.GetTopicAsync("t")).Value.Status);
        // Reported as Disabled while its topic is, then as its own status again.
        Assert.Equal(EntityStatus.Disabled, (await _admin.GetSubscriptionAsync("t", "s")).Value.Status);
        await SetTopicStatus("t", EntityStatus.Active);
        Assert.Equal(EntityStatus.ReceiveDisabled, (await _admin.GetSubscriptionAsync("t", "s")).Value.Status);
    }

    [Fact]
    public async Task Admin_TopicReceiveDisabledAndSubscriptionSendDisabled_AreRefused()
    {
        await _admin.CreateTopicAsync("t");

        await Assert.ThrowsAsync<ArgumentException>(() =>
            _admin.CreateTopicAsync(new CreateTopicOptions("t2") { Status = EntityStatus.ReceiveDisabled }));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            _admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("t", "s") { Status = EntityStatus.SendDisabled }));
        await Assert.ThrowsAsync<ArgumentException>(() => SetTopicStatus("t", EntityStatus.ReceiveDisabled));
    }

    [Fact]
    public async Task DisabledQueue_RefusesSendReceiveAndDeadLetterReceive_ButNotPeek()
    {
        await _admin.CreateQueueAsync("q");
        await Send("q");
        await SetQueueStatus("q", EntityStatus.Disabled);

        await AssertDisabled(() => Send("q"));
        await using var receiver = _client.CreateReceiver("q");
        await AssertDisabled(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2)));
        await using var browser = _client.CreateReceiver("q");
        Assert.NotNull(await browser.PeekMessageAsync());
        await using var deadLetters = _client.CreateReceiver("q", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        await AssertDisabled(() => deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task SendDisabledQueue_RefusesSendAndSchedule_ButStillDelivers()
    {
        await _admin.CreateQueueAsync("q");
        await Send("q", "before");
        await SetQueueStatus("q", EntityStatus.SendDisabled);

        await AssertDisabled(() => Send("q"));
        await using var sender = _client.CreateSender("q");
        await AssertDisabled(() => sender.ScheduleMessageAsync(new ServiceBusMessage("later"), DateTimeOffset.UtcNow.AddHours(1)));

        await using var receiver = _client.CreateReceiver("q");
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("before", message?.Body.ToString());
        await receiver.CompleteMessageAsync(message!);
    }

    [Fact]
    public async Task ReceiveDisabledQueue_AcceptsSendsAndPeeks_ButRefusesReceives()
    {
        await _admin.CreateQueueAsync("q");
        await SetQueueStatus("q", EntityStatus.ReceiveDisabled);

        await Send("q");
        await using var receiver = _client.CreateReceiver("q");
        await AssertDisabled(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2)));
        await using var browser = _client.CreateReceiver("q");
        Assert.NotNull(await browser.PeekMessageAsync());

        await SetQueueStatus("q", EntityStatus.Active);
        await using var after = _client.CreateReceiver("q");
        Assert.NotNull(await after.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task OpenLinks_FailOnceTheQueueIsDisabled()
    {
        await _admin.CreateQueueAsync("q");
        await using var sender = _client.CreateSender("q");
        await sender.SendMessageAsync(new ServiceBusMessage("warm-up"));
        await using var receiver = _client.CreateReceiver("q");
        Assert.NotNull(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));

        // A receiver waiting on an empty queue has its link detached at once (the SDK ends that wait empty-handed)
        // rather than when the wait runs out; its next receive raises the error.
        var waiting = receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(30));
        await Task.Delay(500);
        await SetQueueStatus("q", EntityStatus.Disabled);

        try
        {
            Assert.Null(await waiting.WaitAsync(TimeSpan.FromSeconds(10)));
        }
        catch (ServiceBusException ex)
        {
            Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, ex.Reason);
        }
        await AssertDisabled(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2)));
        await AssertDisabled(() => sender.SendMessageAsync(new ServiceBusMessage("refused")));
    }

    [Fact]
    public async Task LockedMessage_CannotBeSettledOrRenewedWhileReceivesAreDisabled()
    {
        await _admin.CreateQueueAsync("q");
        await Send("q");
        await using var receiver = _client.CreateReceiver("q");
        var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(locked);

        await SetQueueStatus("q", EntityStatus.ReceiveDisabled);

        await AssertDisabled(() => receiver.CompleteMessageAsync(locked));
        await AssertDisabled(() => receiver.RenewMessageLockAsync(locked));
    }

    [Fact]
    public async Task DisabledTopic_RefusesPublishAndItsSubscriptionsReceives()
    {
        await _admin.CreateTopicAsync("t");
        await _admin.CreateSubscriptionAsync("t", "s");
        await SetTopicStatus("t", EntityStatus.Disabled);

        await AssertDisabled(() => Send("t"));
        await using var receiver = _client.CreateReceiver("t", "s");
        await AssertDisabled(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task SendDisabledTopic_RefusesPublish_ButSubscriptionsStillReceive()
    {
        await _admin.CreateTopicAsync("t");
        await _admin.CreateSubscriptionAsync("t", "s");
        await Send("t", "before");
        await SetTopicStatus("t", EntityStatus.SendDisabled);

        await AssertDisabled(() => Send("t"));
        await using var receiver = _client.CreateReceiver("t", "s");
        Assert.Equal("before", (await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))?.Body.ToString());
    }

    [Theory]
    [InlineData("Disabled")]
    [InlineData("ReceiveDisabled")]
    public async Task DisabledSubscription_KeepsTakingCopies_RefusesReceives_AllowsPeek(string status)
    {
        await _admin.CreateTopicAsync("t");
        await _admin.CreateSubscriptionAsync("t", "s");
        await SetSubscriptionStatus("t", "s", new EntityStatus(status));

        await Send("t");

        Assert.Equal(1, (await _admin.GetSubscriptionRuntimePropertiesAsync("t", "s")).Value.ActiveMessageCount);
        await using var receiver = _client.CreateReceiver("t", "s");
        var ex = await Assert.ThrowsAsync<ServiceBusException>(() => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2)));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, ex.Reason);
        Assert.Contains(status == "ReceiveDisabled" ? "disabled for Receive operations" : "is currently disabled", ex.Message);
        await using var browser = _client.CreateReceiver("t", "s");
        Assert.NotNull(await browser.PeekMessageAsync());

        await SetSubscriptionStatus("t", "s", EntityStatus.Active);
        await using var after = _client.CreateReceiver("t", "s");
        Assert.NotNull(await after.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task ReceiveDisabledSessionQueue_RefusesSessionAccept()
    {
        await _admin.CreateQueueAsync(new CreateQueueOptions("sq") { RequiresSession = true });
        await Send("sq", sessionId: "s1");
        await SetQueueStatus("sq", EntityStatus.ReceiveDisabled);

        await AssertDisabled(() => _client.AcceptSessionAsync("sq", "s1"));
        await AssertDisabled(() => _client.AcceptNextSessionAsync("sq"));
    }

    [Fact]
    public async Task ForwardingIntoDisabledQueue_DeadLettersOnTheSource()
    {
        await _admin.CreateQueueAsync("target");
        await _admin.CreateQueueAsync(new CreateQueueOptions("source") { ForwardTo = "target" });
        await SetQueueStatus("target", EntityStatus.Disabled);

        await Send("source");

        await using var deadLetters = _client.CreateReceiver("source", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var message = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        Assert.StartsWith("BR0012Messaging entity '", message.DeadLetterReason);
        Assert.Contains(":Queue:target' is currently disabled.", message.DeadLetterReason);
    }
}
