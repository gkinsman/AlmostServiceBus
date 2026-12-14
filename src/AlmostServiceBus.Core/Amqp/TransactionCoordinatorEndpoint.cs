using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Listener;
using global::Amqp.Transactions;
using global::Amqp.Types;
using AlmostServiceBus.Core.Broker.Transactions;
using AlmostServiceBus.Core.Diagnostics;
using Microsoft.Extensions.Logging;

namespace AlmostServiceBus.Core.Amqp;

/// <summary>
/// Server-side endpoint for a transaction coordinator link. The client opens
/// this link with a <see cref="Coordinator"/> target and sends it two kinds of
/// control messages:
///   • <see cref="Declare"/>   — start a transaction. We allocate an id and
///                                settle the delivery with a <see cref="Declared"/>
///                                outcome carrying that id.
///   • <see cref="Discharge"/> — finish a transaction. We commit (apply all
///                                buffered work) or roll back (discard it) and
///                                settle the delivery with <see cref="Accepted"/>.
///
/// The buffered work itself is captured elsewhere — <see cref="SenderLinkEndpoint"/>
/// (transactional sends) and the receiver endpoints (transactional settlements)
/// enlist delegates with the shared <see cref="TransactionManager"/>.
/// </summary>
public sealed class TransactionCoordinatorEndpoint : LinkEndpoint
{
    private static readonly ILogger Log = AmqpLog.CreateLogger<TransactionCoordinatorEndpoint>();

    private readonly TransactionManager _transactions;

    public TransactionCoordinatorEndpoint(TransactionManager transactions)
    {
        _transactions = transactions;
    }

    public override void OnMessage(MessageContext messageContext)
    {
        try
        {
            switch (UnwrapBody(messageContext.Message))
            {
                case Declare:
                {
                    using var activity = StartActivity("declare", messageContext);
                    var txnId = _transactions.Declare();
                    activity?.SetTag(AlmostServiceBusDiagnostics.Tags.TransactionId, Convert.ToHexString(txnId));
                    Log.LogDebug("TXN declare → {TxnId}", Convert.ToHexString(txnId));
                    messageContext.Link.DisposeMessage(messageContext.Message, new Declared { TxnId = txnId }, true);
                    break;
                }

                case Discharge discharge:
                {
                    // The buffered sends and settlements run inside this span when it commits.
                    using var activity = StartActivity(discharge.Fail ? "rollback" : "commit", messageContext);
                    activity?.SetTag(AlmostServiceBusDiagnostics.Tags.TransactionId, Convert.ToHexString(discharge.TxnId));

                    if (discharge.Fail)
                    {
                        var rolledBack = _transactions.Rollback(discharge.TxnId);
                        Log.LogDebug("TXN discharge {TxnId} fail=true found={Found}",
                            Convert.ToHexString(discharge.TxnId), rolledBack);
                        if (rolledBack)
                        {
                            activity?.SetTag(AlmostServiceBusDiagnostics.Tags.TransactionOutcome, "rolled_back");
                            messageContext.Link.DisposeMessage(messageContext.Message, new Accepted(), true);
                        }
                        else
                        {
                            BrokerTelemetry.SetError(activity, "amqp:transaction-unknown-id");
                            RejectDischarge(messageContext, "amqp:transaction-unknown-id", "Unknown or already-discharged transaction id.");
                        }
                        break;
                    }

                    var result = _transactions.Commit(discharge.TxnId);
                    Log.LogDebug("TXN discharge {TxnId} fail=false result={Result}",
                        Convert.ToHexString(discharge.TxnId), result);

                    switch (result)
                    {
                        case CommitResult.Committed:
                            activity?.SetTag(AlmostServiceBusDiagnostics.Tags.TransactionOutcome, "committed");
                            messageContext.Link.DisposeMessage(messageContext.Message, new Accepted(), true);
                            break;
                        case CommitResult.RolledBack:
                            // One or more buffered operations could not be committed (e.g. a
                            // lost message lock). Real ASB does not report such a discharge as
                            // committed — reject so the SDK raises instead of silently dropping.
                            activity?.SetTag(AlmostServiceBusDiagnostics.Tags.TransactionOutcome, "rolled_back");
                            BrokerTelemetry.SetError(activity, "amqp:transaction-rollback");
                            RejectDischarge(messageContext, "amqp:transaction-rollback",
                                "The transaction was rolled back: a buffered operation could not be committed.");
                            break;
                        default:
                            BrokerTelemetry.SetError(activity, "amqp:transaction-unknown-id");
                            RejectDischarge(messageContext, "amqp:transaction-unknown-id",
                                "Unknown or already-discharged transaction id.");
                            break;
                    }
                    break;
                }

                default:
                    Log.LogWarning("TXN coordinator received an unrecognised control message: {Body}",
                        messageContext.Message.Body?.GetType().Name ?? "null");
                    messageContext.Complete(new Error(new Symbol("amqp:not-implemented"))
                    {
                        Description = "Only declare and discharge are supported on a coordinator link."
                    });
                    break;
            }
        }
        catch (Exception ex)
        {
            Log.LogWarning(ex, "TXN coordinator failed to process a control message.");
            messageContext.Complete(new Error(new Symbol("amqp:internal-error"))
            {
                Description = "Failed to process transaction control message."
            });
        }
    }

    // A transaction isn't about one entity, so its spans are named "{operation} transaction".
    private static System.Diagnostics.Activity? StartActivity(string operation, MessageContext messageContext) =>
        BrokerTelemetry.Source.HasListeners()
            ? BrokerTelemetry.StartOperationActivity(operation, null, "transaction",
                CbsRequestProcessor.GetNamespaceForConnection(messageContext.Link.Session.Connection))
            : null;

    private static void RejectDischarge(MessageContext messageContext, string condition, string description) =>
        messageContext.Link.DisposeMessage(messageContext.Message, new Rejected
        {
            Error = new Error(new Symbol(condition)) { Description = description }
        }, true);

    // AMQPNetLite usually decodes the body's described type directly, but some
    // encoders wrap it in an AmqpValue / DescribedValue. Peel those so we always
    // compare against the concrete Declare/Discharge type.
    private static object? UnwrapBody(Message message)
    {
        var body = message.Body;
        if (body is AmqpValue value)
            body = value.Value;
        return body;
    }

    public override void OnFlow(FlowContext flowContext)
    {
        // No-op: the coordinator link is driven entirely by incoming control messages.
    }

    public override void OnDisposition(DispositionContext dispositionContext)
    {
        dispositionContext.Complete();
    }
}
