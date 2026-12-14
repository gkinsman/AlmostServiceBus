using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Transactions;
using Azure.Core.Pipeline;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using AlmostServiceBus.TestHost;
using AlmostServiceBus.Tests.TestHelpers;
using static AlmostServiceBus.Core.Diagnostics.AlmostServiceBusDiagnostics;

namespace AlmostServiceBus.SdkIntegration.Tests;

/// <summary>
/// The emulator's OpenTelemetry signals, driven by the real Azure SDK: broker spans join the
/// trace the client put on the message (Diagnostic-Id), and the counters move.
/// </summary>
public class TelemetryTests : IAsyncLifetime
{
    private readonly ServiceBusEmulatorFixture _fixture = new();
    private readonly TelemetryCapture _capture = new();
    private ServiceBusClient _client = null!;

    public async Task InitializeAsync()
    {
        await _fixture.StartAsync();
        _client = new ServiceBusClient(_fixture.ConnectionString, new ServiceBusClientOptions
        {
            TransportType = ServiceBusTransportType.AmqpTcp,
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
        });
    }

    public async Task DisposeAsync()
    {
        await _client.DisposeAsync();
        await _fixture.DisposeAsync();
        _capture.Dispose();
    }

    private string Namespace => _fixture.Namespace;

    private static (ActivityTraceId TraceId, ActivitySpanId SpanId, string TraceParent) NewTraceParent()
    {
        var traceId = ActivityTraceId.CreateRandom();
        var spanId = ActivitySpanId.CreateRandom();
        return (traceId, spanId, $"00-{traceId}-{spanId}-01");
    }

    private Activity Span(string name) => _capture.SpansIn(Namespace).Single(s => s.DisplayName == name);

    [Fact]
    public async Task SendReceiveComplete_BrokerSpansJoinTheSendersTrace()
    {
        _fixture.GetNamespaceContext().CreateQueue("traced");
        var (traceId, spanId, traceParent) = NewTraceParent();

        var message = new ServiceBusMessage("hello") { MessageId = "m1" };
        message.ApplicationProperties["Diagnostic-Id"] = traceParent;
        await _client.CreateSender("traced").SendMessageAsync(message);

        var receiver = _client.CreateReceiver("traced");
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(received);
        await receiver.CompleteMessageAsync(received);

        await TelemetryCapture.WaitUntilAsync(() => _capture.SpansIn(Namespace).Any(s => s.DisplayName == "complete traced"));

        foreach (var name in new[] { "send traced", "deliver traced", "complete traced" })
        {
            var span = Span(name);
            Assert.Equal(traceId, span.TraceId);
            Assert.Equal(spanId, span.ParentSpanId);
            Assert.Equal(ActivityKind.Server, span.Kind);
            Assert.Equal("m1", span.GetTagItem(Tags.MessageId));
            Assert.Equal("traced", span.GetTagItem(Tags.DestinationName));
        }
        Assert.Equal("send", Span("send traced").GetTagItem(Tags.OperationType));
        Assert.Equal("receive", Span("deliver traced").GetTagItem(Tags.OperationType));
        Assert.Equal("settle", Span("complete traced").GetTagItem(Tags.OperationType));

        Assert.Equal(1, _capture.MeasurementsOf(Metrics.MessagesSent, Namespace).Sum(m => m.Value));
        Assert.Equal(1, _capture.MeasurementsOf(Metrics.MessagesDelivered, Namespace).Sum(m => m.Value));
        Assert.Equal(1, _capture.MeasurementsOf(Metrics.MessagesCompleted, Namespace).Sum(m => m.Value));
    }

    [Fact]
    public async Task BatchSend_OneSpanParentedOnTheFirstMessageAndLinkedToTheOthers()
    {
        _fixture.GetNamespaceContext().CreateQueue("batched");
        var contexts = Enumerable.Range(0, 3).Select(_ => NewTraceParent()).ToList();

        await _client.CreateSender("batched").SendMessagesAsync(contexts.Select((c, i) =>
        {
            var message = new ServiceBusMessage($"m{i}");
            message.ApplicationProperties["Diagnostic-Id"] = c.TraceParent;
            return message;
        }));

        await TelemetryCapture.WaitUntilAsync(() => _capture.SpansIn(Namespace).Any(s => s.DisplayName == "send batched"));
        var send = Span("send batched");
        Assert.Equal(3, send.GetTagItem(Tags.BatchMessageCount));
        Assert.Equal(contexts[0].TraceId, send.TraceId);
        Assert.Equal(contexts.Select(c => c.TraceId), send.Links.Select(l => l.Context.TraceId));
        Assert.Equal(3, _capture.MeasurementsOf(Metrics.MessagesSent, Namespace).Sum(m => m.Value));
    }

    [Fact]
    public async Task ManagementApi_RecordsSpansAndFailsThemOnErrorStatus()
    {
        var handler = new SocketsHttpHandler
        {
            ConnectCallback = async (context, ct) =>
            {
                var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                await socket.ConnectAsync(IPAddress.Loopback, context.DnsEndPoint.Port, ct);
                return new NetworkStream(socket, ownsSocket: true);
            }
        };
        var admin = new ServiceBusAdministrationClient(_fixture.ConnectionString,
            new ServiceBusAdministrationClientOptions { Transport = new HttpClientTransport(new HttpClient(handler)) });

        await admin.CreateQueueAsync("managed");
        await Assert.ThrowsAsync<ServiceBusException>(() => admin.GetQueueAsync("absent"));

        var create = Span("create_or_update_entity managed");
        Assert.Equal(ActivityStatusCode.Unset, create.Status);
        Assert.Equal(201, create.GetTagItem("http.response.status_code"));

        var get = Span("get_entity absent");
        Assert.Equal(ActivityStatusCode.Error, get.Status);
        Assert.Equal("404", get.GetTagItem(Tags.ErrorType));
    }

    [Fact]
    public async Task PeekAndRenewLock_RecordManagementLinkSpans()
    {
        _fixture.GetNamespaceContext().CreateQueue("mgmt");
        await _client.CreateSender("mgmt").SendMessageAsync(new ServiceBusMessage("x"));
        var receiver = _client.CreateReceiver("mgmt");

        Assert.NotNull(await receiver.PeekMessageAsync());
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        await receiver.RenewMessageLockAsync(received);

        await TelemetryCapture.WaitUntilAsync(() => _capture.SpansIn(Namespace).Any(s => s.DisplayName == "renew_lock mgmt"));
        Assert.Equal(200, Span("peek_message mgmt").GetTagItem("almostservicebus.management.status_code"));
        Assert.Equal(ActivityStatusCode.Unset, Span("renew_lock mgmt").Status);
    }

    [Fact]
    public async Task SendToAnEntityDisabledAfterAttach_FailsTheSendSpan()
    {
        var queue = _fixture.GetNamespaceContext().CreateQueue("disabled");
        var sender = _client.CreateSender("disabled");
        await sender.SendMessageAsync(new ServiceBusMessage("attach"));
        queue.Status = AlmostServiceBus.Core.Broker.EntityStatus.SendDisabled;

        var error = await Assert.ThrowsAsync<ServiceBusException>(() => sender.SendMessageAsync(new ServiceBusMessage("refused")));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, error.Reason);

        await TelemetryCapture.WaitUntilAsync(() =>
            _capture.SpansIn(Namespace).Any(s => s.DisplayName == "send disabled" && s.Status == ActivityStatusCode.Error));
        var refused = _capture.SpansIn(Namespace).Single(s => s.DisplayName == "send disabled" && s.Status == ActivityStatusCode.Error);
        Assert.Equal(typeof(AlmostServiceBus.Core.Broker.EntityDisabledException).FullName, refused.GetTagItem(Tags.ErrorType));
        Assert.Equal(1, _capture.MeasurementsOf(Metrics.MessagesSent, Namespace).Sum(m => m.Value));
    }

    [Fact]
    public async Task TransactionCommit_RecordsDeclareAndCommitSpans()
    {
        _fixture.GetNamespaceContext().CreateQueue("txn");
        var sender = _client.CreateSender("txn");

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("in a transaction"));
            scope.Complete();
        }

        await TelemetryCapture.WaitUntilAsync(() => _capture.SpansIn(Namespace).Any(s => s.DisplayName == "commit transaction"));
        var commit = Span("commit transaction");
        Assert.Equal("committed", commit.GetTagItem(Tags.TransactionOutcome));
        // The SDK declares before its CBS token (which names the namespace) has arrived, so the
        // declare span is found by its transaction id.
        Assert.Single(_capture.Activities, a => a.DisplayName == "declare transaction"
                                                && Equals(a.GetTagItem(Tags.TransactionId), commit.GetTagItem(Tags.TransactionId)));
        // The send enlisted in the transaction, and was counted when it committed.
        Assert.Equal(commit.GetTagItem(Tags.TransactionId), Span("send txn").GetTagItem(Tags.TransactionId));
        Assert.Equal(1, _capture.MeasurementsOf(Metrics.MessagesSent, Namespace).Sum(m => m.Value));
    }

    [Fact]
    public async Task ConnectionsAndLinks_AreCountedWhileOpen()
    {
        _fixture.GetNamespaceContext().CreateQueue("counted");
        long LinkSum(string role) => _capture.MeasurementsOf(Metrics.ActiveLinks, Namespace)
            .Where(m => Equals(m.Tag(Tags.LinkRole), role)).Sum(m => m.Value);

        await using (var client = new ServiceBusClient(_fixture.ConnectionString,
                         new ServiceBusClientOptions { TransportType = ServiceBusTransportType.AmqpTcp }))
        {
            // A sender alone: one sending link in the namespace. The $cbs links that carry its
            // token belong to no namespace, so they don't show up here.
            await client.CreateSender("counted").SendMessageAsync(new ServiceBusMessage("x"));
            Assert.Equal(1, LinkSum("sender"));
            Assert.Equal(0, LinkSum("receiver"));

            await client.CreateReceiver("counted").ReceiveMessageAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, LinkSum("sender"));
            Assert.Equal(1, LinkSum("receiver"));
        }

        // Closing the client detaches both. Connections carry no namespace and listeners are
        // process-wide, so look for an open and a close rather than exact totals.
        await TelemetryCapture.WaitUntilAsync(() => LinkSum("sender") == 0 && LinkSum("receiver") == 0);
        Assert.Contains(_capture.Measurements, m => m.Instrument == Metrics.ActiveConnections && m.Value == 1);
        Assert.Contains(_capture.Measurements, m => m.Instrument == Metrics.ActiveConnections && m.Value == -1);
    }
}
