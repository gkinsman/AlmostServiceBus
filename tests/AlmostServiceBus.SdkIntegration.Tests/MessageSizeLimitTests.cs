using Amqp;
using Amqp.Framing;
using Azure.Messaging.ServiceBus;
using AlmostServiceBus.TestHost;

namespace AlmostServiceBus.SdkIntegration.Tests;

/// <summary>
/// The broker advertises a 256 KB max-message-size on every attach and must enforce it
/// (issue #226). Azure Service Bus (Standard) measures the encoded transfer, refuses
/// anything over 262144 bytes by settling the delivery as <c>rejected</c> with
/// <c>amqp:link:message-size-exceeded</c>, and keeps the link attached. The .NET SDK
/// checks the limit itself, so these tests send raw AMQP (AMQPNetLite does not), the way
/// the Python SDK's single-message send reaches the broker.
/// </summary>
public class MessageSizeLimitTests : IAsyncLifetime
{
    private const int Limit = 256 * 1024;
    private readonly ServiceBusEmulatorFixture _fixture = new();

    public async Task InitializeAsync() => await _fixture.StartAsync();
    public async Task DisposeAsync() => await _fixture.DisposeAsync();

    [Fact]
    public async Task OversizedMessage_IsRejected_AndLinkStaysUsable()
    {
        const string queue = "size-limit-oversized";
        _fixture.GetDefaultNamespaceContext().CreateQueue(queue);
        var (connection, sender) = await OpenSenderAsync(queue);

        var ex = await Assert.ThrowsAsync<AmqpException>(
            () => sender.SendAsync(MessageWithBody("big", new byte[300 * 1024])));
        Assert.Equal("amqp:link:message-size-exceeded", (string)ex.Error.Condition);
        Assert.Contains("exceeds the limit (262144 bytes)", ex.Error.Description);

        // Azure rejects only the delivery; the same link keeps working.
        await sender.SendAsync(MessageWithBody("small", new byte[10]));
        await connection.CloseAsync();

        Assert.Equal(["small"], await ReceiveIdsAsync(queue));
    }

    [Fact]
    public async Task Limit_AppliesToTheEncodedTransfer()
    {
        const string queue = "size-limit-boundary";
        _fixture.GetDefaultNamespaceContext().CreateQueue(queue);
        var (connection, sender) = await OpenSenderAsync(queue);

        await sender.SendAsync(MessageEncodedTo("at-limit", Limit));
        var ex = await Assert.ThrowsAsync<AmqpException>(
            () => sender.SendAsync(MessageEncodedTo("over-limit", Limit + 1)));
        Assert.Equal("amqp:link:message-size-exceeded", (string)ex.Error.Condition);
        await connection.CloseAsync();

        Assert.Equal(["at-limit"], await ReceiveIdsAsync(queue));
    }

    private async Task<(Connection, SenderLink)> OpenSenderAsync(string queue)
    {
        var address = new Address("localhost", _fixture.PublicPort, null, null, "/", "AMQP");
        var factory = new ConnectionFactory();
        factory.SASL.Profile = Amqp.Sasl.SaslProfile.Anonymous;
        var connection = await factory.CreateAsync(address);
        var session = new Session(connection);
        return (connection, new SenderLink(session, $"{queue}-sender", queue));
    }

    private static Message MessageWithBody(string id, byte[] body) =>
        new(new Data { Binary = body }) { Properties = new Properties { MessageId = id } };

    /// <summary>A message whose AMQP encoding is exactly <paramref name="size"/> bytes.</summary>
    private static Message MessageEncodedTo(string id, int size)
    {
        // The Data section's length prefix grows with the body, so settle on a body length
        // by iterating; the overhead is stable once the body is large.
        var bodyLength = size;
        for (var i = 0; i < 5; i++)
        {
            var overhead = MessageWithBody(id, new byte[bodyLength]).Encode().Length - bodyLength;
            bodyLength = size - overhead;
        }

        var message = MessageWithBody(id, new byte[bodyLength]);
        Assert.Equal(size, message.Encode().Length);
        return message;
    }

    private async Task<string[]> ReceiveIdsAsync(string queue)
    {
        var cs = $"Endpoint=sb://localhost:{_fixture.PublicPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=emulator;UseDevelopmentEmulator=true";
        await using var client = new ServiceBusClient(cs);
        var receiver = client.CreateReceiver(queue);
        var received = await receiver.ReceiveMessagesAsync(10, TimeSpan.FromSeconds(3));
        return received.Select(m => m.MessageId).ToArray();
    }
}
