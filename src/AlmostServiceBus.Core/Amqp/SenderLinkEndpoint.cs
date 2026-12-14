using System.Diagnostics;
using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Listener;
using global::Amqp.Types;
using AlmostServiceBus.Core.Broker;
using AlmostServiceBus.Core.Diagnostics;
using Microsoft.Extensions.Logging;

namespace AlmostServiceBus.Core.Amqp;

/// <summary>
/// Server-side endpoint for receiving messages from clients.
/// When a client has a sender link, the server has a receiver endpoint.
/// </summary>
public class SenderLinkEndpoint : LinkEndpoint
{
    private static readonly ILogger Log = AmqpLog.CreateLogger<SenderLinkEndpoint>();
    private readonly NamespaceContext _context;
    private readonly ScheduledMessageProcessor? _scheduledProcessor;
    private readonly string _address;
    private readonly Broker.Transactions.TransactionManager? _transactions;
    // AMQPNetLite dispatches OnMessage on a thread-pool thread per Transfer frame, so
    // multiple Transfer frames on the same link can be processed concurrently. Without
    // serialization, NextSequenceNumber and Enqueue race: thread B's later frame can
    // get a lower sequence number than thread A's earlier one, breaking FIFO ordering
    // (this manifests as session messages being delivered out of send order). Real ASB
    // and the official emulator preserve send order per link, so we hold a per-link lock
    // around routing to enforce the same.
    private readonly Lock _routeLock = new();

    public SenderLinkEndpoint(NamespaceContext context, string address, ScheduledMessageProcessor? scheduledProcessor = null, Broker.Transactions.TransactionManager? transactions = null)
    {
        _context = context;
        _address = address;
        _scheduledProcessor = scheduledProcessor;
        _transactions = transactions;
    }

    public override void OnMessage(MessageContext messageContext)
    {
        if (EmulatorContainer.GetEncodedSize(messageContext.Message) is > ServiceBusLinkProcessor.MaxMessageSizeBytes and var size)
        {
            // Azure settles an oversized transfer as rejected and keeps the link attached.
            Log.LogDebug("RECV rejected on '{Address}': {Size} bytes exceeds the max message size", _address, size);
            Reject(messageContext, "amqp:link:message-size-exceeded",
                $"The received message (size:{size} bytes) exceeds the limit " +
                $"({ServiceBusLinkProcessor.MaxMessageSizeBytes} bytes) currently allowed on the link.");
            return;
        }

        Activity? activity = null;
        try
        {
            var rawMsg = messageContext.Message;

            // Decode the incoming transfer into one or more brokered messages. The Azure
            // SDKs' message batch arrives as a single transfer whose body is a Data[] of
            // complete AMQP-encoded inner messages.
            var brokeredMessages = new List<BrokeredMessage>();
            if (IsBatchTransfer(rawMsg, out var dataArray))
            {
                Log.LogDebug("RECV BATCH ({Count} messages) → '{Address}'", dataArray.Length, _address);
                foreach (var data in dataArray)
                {
                    var innerMsg = Message.Decode(new ByteBuffer(data.Binary, 0, data.Binary.Length, data.Binary.Length));
                    brokeredMessages.Add(ConvertToBrokeredMessage(innerMsg));
                }
            }
            else
            {
                brokeredMessages.Add(ConvertToBrokeredMessage(rawMsg));
            }

            activity = StartSendActivity(brokeredMessages, messageContext.DeliveryState as global::Amqp.Transactions.TransactionalState);

            if (SendDisabledMessage() is { } disabled)
            {
                // The entity was disabled after this link attached (an attach is refused outright).
                Log.LogDebug("RECV rejected on '{Address}': {Reason}", _address, disabled);
                BrokerTelemetry.SetError(activity, typeof(EntityDisabledException).FullName!, disabled);
                Reject(messageContext, "com.microsoft:entity-disabled", disabled);
                return;
            }

            // Transactional send: the transfer's delivery-state carries a txn-id. Buffer the
            // routing under that transaction so the messages only become visible on commit,
            // then echo a transactional disposition rather than a plain Accepted.
            if (messageContext.DeliveryState is global::Amqp.Transactions.TransactionalState txnState)
            {
                EnlistTransactionalSend(messageContext, txnState, brokeredMessages);
                return;
            }

            // Non-transactional path: route immediately. Hold the per-link lock for the
            // whole routing path so concurrent OnMessage dispatches don't reorder
            // NextSequenceNumber relative to Enqueue.
            lock (_routeLock)
            {
                foreach (var brokered in brokeredMessages)
                {
                    Log.LogDebug("RECV {MessageId} → '{Address}'", brokered.MessageId, _address);
                    RouteMessage(_address, brokered);
                }
            }

            messageContext.Complete();
        }
        catch (SessionRequiredException ex)
        {
            Log.LogDebug("RECV rejected on '{Address}': {Reason}", _address, ex.Message);
            BrokerTelemetry.SetError(activity, ex);
            Reject(messageContext, "amqp:not-allowed", ex.Message);
        }
        catch (Exception ex)
        {
            Log.LogWarning(ex, "RECV ERROR on '{Address}'", _address);
            BrokerTelemetry.SetError(activity, ex);

            Reject(messageContext, "amqp:internal-error", "Failed to process message");
        }
        finally
        {
            activity?.Dispose();
        }
    }

    /// <summary>
    /// Starts the span for one transfer: a single message, or a batch. The span is parented on
    /// the first message's trace context so it joins the sender's trace; a batch also links
    /// every message's context, as the semantic conventions ask of batch operations.
    /// </summary>
    private Activity? StartSendActivity(List<BrokeredMessage> messages, global::Amqp.Transactions.TransactionalState? transaction)
    {
        if (!BrokerTelemetry.Source.HasListeners())
            return null;

        var activity = BrokerTelemetry.StartMessageActivity(
            "send", "send", ActivityKind.Server, new TelemetryEntity(_context.Name, _address),
            messages.Count > 0 ? messages[0] : null);
        if (activity is not { IsAllDataRequested: true })
            return activity;

        if (messages.Count != 1)
        {
            activity.SetTag(AlmostServiceBusDiagnostics.Tags.BatchMessageCount, messages.Count);
            foreach (var message in messages)
            {
                var context = BrokerTelemetry.ExtractContext(message.ApplicationProperties);
                if (context != default)
                    activity.AddLink(new ActivityLink(context));
            }
        }

        if (transaction is not null)
            activity.SetTag(AlmostServiceBusDiagnostics.Tags.TransactionId, Convert.ToHexString(transaction.TxnId));
        return activity;
    }

    /// <summary>
    /// Buffers a transactional send: the routing is deferred until the client commits the
    /// transaction (so the messages' sequence numbers and visibility happen at commit time),
    /// and the transfer is settled with a transactional disposition echoing the txn-id.
    /// </summary>
    private void EnlistTransactionalSend(
        MessageContext messageContext,
        global::Amqp.Transactions.TransactionalState txnState,
        List<BrokeredMessage> brokeredMessages)
    {
        if (_transactions is null)
        {
            // Coordinator links are rejected when no manager is configured, so we should
            // never see a transactional transfer here — fail loudly rather than silently route.
            Log.LogWarning("Transactional send on '{Address}' but no transaction manager configured.", _address);
            Reject(messageContext, "amqp:not-implemented", "Transactions are not supported.");
            return;
        }

        try
        {
            foreach (var brokered in brokeredMessages)
            {
                var captured = brokered;
                Log.LogDebug("RECV {MessageId} → '{Address}' (txn {TxnId}, buffered)",
                    captured.MessageId, _address, Convert.ToHexString(txnState.TxnId));
                _transactions.Enlist(txnState.TxnId, commit: () =>
                {
                    lock (_routeLock)
                    {
                        RouteMessage(_address, captured);
                    }
                });
            }
        }
        catch (Broker.Transactions.TransactionNotFoundException)
        {
            messageContext.Link.DisposeMessage(messageContext.Message, new global::Amqp.Framing.Rejected
            {
                Error = new global::Amqp.Framing.Error(new Symbol("amqp:transaction-unknown-id"))
                {
                    Description = "Unknown or already-discharged transaction id."
                }
            }, true);
            return;
        }

        // Settle the transfer with a transactional outcome so the client knows the work is
        // enrolled in the transaction (it becomes durable only on discharge/commit).
        messageContext.Link.DisposeMessage(messageContext.Message, new global::Amqp.Transactions.TransactionalState
        {
            TxnId = txnState.TxnId,
            Outcome = new global::Amqp.Framing.Accepted()
        }, true);
    }

    /// <summary>Azure's error text when the link's queue or topic now refuses sends, else null.</summary>
    private string? SendDisabledMessage()
    {
        var (queue, topic) = _context.ResolveSendTarget(_address);
        if (queue?.IsSendDisabled == true)
            return $"Messaging entity '{_context.Name}:Queue:{queue.Name}' is currently disabled.";
        if (topic?.IsSendDisabled == true)
            return $"Messaging entity '{_context.Name}:Topic:{topic.Name}' is currently disabled.";
        return null;
    }

    /// <summary>
    /// Settles a transfer as rejected with an error. The error always carries an (empty)
    /// info map, as Azure's does: pyamqp (Python SDK) reads condition, description and info
    /// by position, so an error without the trailing info field crashes its send callback
    /// and the send never completes.
    /// </summary>
    private static void Reject(MessageContext messageContext, string condition, string description) =>
        messageContext.Complete(new global::Amqp.Framing.Error(new Symbol(condition))
        {
            Description = description,
            Info = new Fields(),
        });

    public override void OnFlow(FlowContext flowContext)
    {
        // No-op: sender link endpoints do not need to handle flow.
    }

    public override void OnDisposition(DispositionContext dispositionContext)
    {
        dispositionContext.Complete();
    }

    /// <summary>
    /// Converts an AMQP message to a <see cref="BrokeredMessage"/>.
    /// Exposed as public for testing.
    /// </summary>
    /// <summary>
    /// AMQP message-format for a Service Bus batch (a transfer carrying several complete
    /// messages as Data sections). Every Azure SDK stamps it on the transfer.
    /// </summary>
    internal const uint BatchMessageFormat = 0x80013700;

    /// <summary>
    /// Decides whether a transfer is a batch envelope rather than one message.
    /// The transfer's message-format is authoritative. The body-shape check is kept as a
    /// fallback for clients that hand-roll batches without setting the format. It must
    /// not look at the envelope's Properties: the .NET SDK sends a bare envelope, but the
    /// Node.js SDK copies the first message's properties (Subject included) onto it, and
    /// an envelope with a Subject was previously mistaken for a single message whose
    /// body was the raw encoded batch.
    /// AMQPNetLite surfaces a body with a single Data section as its raw bytes rather than
    /// a <see cref="Data"/>[], so a one-message batch (the Node.js SDK sends every array
    /// and <c>ServiceBusMessageBatch</c> as a batch) is recognised by its format alone.
    /// </summary>
    internal static bool IsBatchTransfer(Message message, out Data[] sections)
    {
        if (message.Body is Data[] { Length: > 0 } dataArray)
        {
            sections = dataArray;
            return message.Format == BatchMessageFormat || message.Properties?.Subject is null;
        }

        if (message.BodySection is Data single && message.Format == BatchMessageFormat)
        {
            sections = [single];
            return true;
        }

        sections = [];
        return false;
    }

    public static BrokeredMessage ConvertToBrokeredMessage(Message amqpMessage)
    {
        var brokered = new BrokeredMessage();

        // Extract body
        if (amqpMessage.Body is byte[] bodyBytes)
        {
            brokered.Body = bodyBytes;
        }
        else if (amqpMessage.Body is Data data)
        {
            brokered.Body = data.Binary;
        }
        else if (amqpMessage.Body is Data[] dataArray)
        {
            // Multiple AMQP Data sections — concatenate into a single byte array.
            // Microsoft.Azure.Amqp can send messages this way when the body is large
            // or when the message is part of a batch.
            var totalLen = 0;
            foreach (var d in dataArray) totalLen += d.Binary.Length;
            var combined = new byte[totalLen];
            var offset = 0;
            foreach (var d in dataArray)
            {
                Buffer.BlockCopy(d.Binary, 0, combined, offset, d.Binary.Length);
                offset += d.Binary.Length;
            }
            brokered.Body = combined;
        }
        else if (amqpMessage.Body is AmqpValue amqpValue)
        {
            // AmqpValue body — serialize the value. The Azure SDK sometimes uses this
            // encoding for string or simple value messages.
            if (amqpValue.Value is byte[] valueBytes)
                brokered.Body = valueBytes;
            else if (amqpValue.Value is string valueStr)
                brokered.Body = System.Text.Encoding.UTF8.GetBytes(valueStr);
            else if (amqpValue.Value is not null)
                brokered.Body = System.Text.Encoding.UTF8.GetBytes(amqpValue.Value.ToString()!);
        }

        // Extract standard properties
        if (amqpMessage.Properties is not null)
        {
            var props = amqpMessage.Properties;

            if (AmqpIdentifiers.MessageIdAsText(props) is { } messageId)
                brokered.MessageId = messageId;
            if (AmqpIdentifiers.CorrelationIdAsText(props) is { } correlationId)
                brokered.CorrelationId = correlationId;
            if (props.ContentType is not null)
                brokered.ContentType = props.ContentType;
            if (props.Subject is not null)
                brokered.Subject = props.Subject;
            if (props.ReplyTo is not null)
                brokered.ReplyTo = props.ReplyTo;
            if (props.To is not null)
                brokered.To = props.To;
            if (props.GroupId is not null)
                brokered.SessionId = props.GroupId;
            if (props.ReplyToGroupId is not null)
                brokered.ReplyToSessionId = props.ReplyToGroupId;
        }

        // Extract application properties
        if (amqpMessage.ApplicationProperties?.Map is not null)
        {
            foreach (var kvp in amqpMessage.ApplicationProperties.Map)
            {
                brokered.ApplicationProperties[kvp.Key.ToString()!] = kvp.Value;
            }
        }

        // Extract message annotations
        if (amqpMessage.MessageAnnotations?.Map is not null)
        {
            var annotations = amqpMessage.MessageAnnotations.Map;

            if (annotations.TryGetValue(new Symbol("x-opt-scheduled-enqueue-time"), out var scheduledTime))
            {
                brokered.ScheduledEnqueueTimeUtc = scheduledTime switch
                {
                    DateTimeOffset dto => dto,
                    DateTime dt => new DateTimeOffset(dt, TimeSpan.Zero),
                    _ => null
                };
            }

            if (annotations.TryGetValue(new Symbol("x-opt-partition-key"), out var partitionKey))
            {
                brokered.PartitionKey = partitionKey?.ToString();
            }
        }

        // Azure reports a session message's partition key as its session id when the sender set none.
        brokered.PartitionKey ??= brokered.SessionId;

        // Extract TTL from header
        if (amqpMessage.Header?.Ttl > 0)
        {
            brokered.TimeToLive = TimeSpan.FromMilliseconds(amqpMessage.Header.Ttl);
        }

        return brokered;
    }

    /// <summary>
    /// Routes a brokered message to the appropriate queue or topic.
    /// Exposed as public for testing.
    /// </summary>
    internal void RouteMessage(string address, BrokeredMessage message)
    {
        message.SequenceNumber = _context.NextSequenceNumber();
        message.EnqueuedTimeUtc = DateTimeOffset.UtcNow;

        // Check if the message should be scheduled
        if (message.ScheduledEnqueueTimeUtc.HasValue
            && message.ScheduledEnqueueTimeUtc.Value > DateTimeOffset.UtcNow
            && _scheduledProcessor is not null)
        {
            _scheduledProcessor.Schedule(address, message, _context);
        }
        else
        {
            var (queue, topic) = _context.ResolveSendTarget(address);

            if (queue is not null)
                queue.Enqueue(message);
            else if (topic is not null)
                topic.Publish(message);
            else
                throw new InvalidOperationException($"No queue or topic found for address '{address}'.");
        }

        BrokerTelemetry.Count(BrokerTelemetry.MessagesSent, new TelemetryEntity(_context.Name, address));
    }
}
