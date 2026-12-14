using System.Collections.Concurrent;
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
/// Handles $management node requests such as cancel-scheduled-message.
/// </summary>
public class ManagementLinkEndpoint : IRequestProcessor
{
    public int Credit => 100;

    private static readonly ILogger Log = AmqpLog.CreateLogger<ManagementLinkEndpoint>();

    private readonly NamespaceContext _context;
    private readonly NamespaceRegistry? _registry;
    private readonly ScheduledMessageProcessor? _scheduledProcessor;
    private readonly string? _scopedAddress;
    private readonly QueueEntity? _scopedQueue;
    private readonly ConcurrentDictionary<string, EmulatorContainer.SenderLinkTarget>? _senderLinkNames;

    public ManagementLinkEndpoint(NamespaceContext context, ScheduledMessageProcessor? scheduledProcessor = null, string? scopedAddress = null, QueueEntity? scopedQueue = null, ConcurrentDictionary<string, EmulatorContainer.SenderLinkTarget>? senderLinkNames = null, NamespaceRegistry? registry = null)
    {
        _context = context;
        _registry = registry;
        _scheduledProcessor = scheduledProcessor;
        _scopedAddress = scopedAddress;
        _scopedQueue = scopedQueue;
        _senderLinkNames = senderLinkNames;
    }

    /// <summary>
    /// Resolves the namespace context for the given request by looking up the AMQP connection's
    /// CBS-authenticated namespace. Falls back to <see cref="_context"/> when the registry is
    /// unavailable or no per-connection namespace has been registered.
    /// </summary>
    private NamespaceContext ResolveNamespace(RequestContext requestContext)
    {
        if (_registry is null)
            return _context;

        var connection = requestContext.Link.Session.Connection;
        var keyName = CbsRequestProcessor.GetNamespaceForConnection(connection);
        return keyName is not null ? _registry.GetOrCreate(keyName) : _context;
    }

    public void Process(RequestContext requestContext)
    {
        var operation = requestContext.Message.ApplicationProperties?["operation"]?.ToString();
        using var activity = StartActivity(requestContext, operation);
        try
        {
            switch (operation)
            {
                case "com.microsoft:cancel-scheduled-message":
                    HandleCancelScheduledMessage(requestContext);
                    break;

                case "com.microsoft:schedule-message":
                    HandleScheduleMessage(requestContext);
                    break;

                case "com.microsoft:renew-lock":
                    HandleRenewLock(requestContext);
                    break;

                case "com.microsoft:renew-session-lock":
                    HandleRenewSessionLock(requestContext);
                    break;

                case "com.microsoft:get-session-state":
                    HandleGetSessionState(requestContext);
                    break;

                case "com.microsoft:set-session-state":
                    HandleSetSessionState(requestContext);
                    break;

                case "com.microsoft:peek-message":
                    HandlePeekMessage(requestContext);
                    break;

                case "com.microsoft:receive-by-sequence-number":
                    HandleReceiveBySequenceNumber(requestContext);
                    break;

                case "com.microsoft:update-disposition":
                    HandleUpdateDisposition(requestContext);
                    break;

                case "com.microsoft:add-rule":
                    SendReply(requestContext, RuleManagementHandler.AddRule(FindScopedSubscription(requestContext), RequestBody(requestContext),
                        ResolveNamespace(requestContext).Name));
                    break;

                case "com.microsoft:remove-rule":
                    SendReply(requestContext, RuleManagementHandler.RemoveRule(FindScopedSubscription(requestContext), RequestBody(requestContext),
                        ResolveNamespace(requestContext).Name));
                    break;

                case "com.microsoft:enumerate-rules":
                    SendReply(requestContext, RuleManagementHandler.EnumerateRules(FindScopedSubscription(requestContext), RequestBody(requestContext)));
                    break;

                case "com.microsoft:get-message-sessions":
                {
                    var ns = ResolveNamespace(requestContext);
                    var queue = ResolveScopedQueue(requestContext, ns);
                    SendReply(requestContext, MessageSessionsHandler.GetMessageSessions(
                        queue, requestContext.Message.Body, ScheduledSessionIds(ns, queue)));
                    break;
                }

                default:
                    // TODO(#192 follow-up): an unknown operation should fail rather than reply OK.
                    ReplyOk(requestContext);
                    break;
            }
        }
        catch (EntityDisabledException ex)
        {
            BrokerTelemetry.SetError(activity, ex);
            SendErrorResponse(requestContext, 400, ex.Message, "com.microsoft:entity-disabled");
        }
        catch (Exception ex)
        {
            Log.LogError(ex, "MGMT exception handling operation={Operation}", operation);
            BrokerTelemetry.SetError(activity, ex);
            // Answer rather than leave the client waiting out its whole operation timeout.
            try
            {
                SendErrorResponse(requestContext, 500, ex.Message, errorCondition: "amqp:internal-error");
            }
            catch (Exception replyError)
            {
                Log.LogDebug(replyError, "MGMT could not send the error reply for operation={Operation}", operation);
            }
        }
    }

    /// <summary>Session ids of the messages scheduled on the scoped queue, which count as its sessions' messages.</summary>
    private IEnumerable<string> ScheduledSessionIds(NamespaceContext ns, QueueEntity? queue)
    {
        if (_scheduledProcessor is null || queue is null)
            return [];
        var owner = queue.DeadLetterParent ?? queue;
        return _scheduledProcessor.GetScheduledForEntity(ns.Name, owner.Name, 0)
            .Select(m => m.SessionId)
            .OfType<string>();
    }

    /// <summary>
    /// Starts the span for a $management request, named after the operation without its
    /// <c>com.microsoft:</c> prefix (<c>renew_lock</c>, <c>peek_message</c>, ...) and the entity
    /// the management link belongs to.
    /// </summary>
    private Activity? StartActivity(RequestContext requestContext, string? operation)
    {
        if (!BrokerTelemetry.Source.HasListeners())
            return null;

        var name = (operation ?? "unknown").Replace("com.microsoft:", "", StringComparison.Ordinal).Replace('-', '_');
        return BrokerTelemetry.StartOperationActivity(
            name, OperationType(name), _scopedAddress ?? "$management", ResolveNamespace(requestContext).Name);
    }

    // The semantic conventions' operation types, where one fits.
    private static string? OperationType(string operation) => operation switch
    {
        "schedule_message" => "send",
        "receive_by_sequence_number" => "receive",
        "update_disposition" => "settle",
        _ => null,
    };

    private void HandleScheduleMessage(RequestContext requestContext)
    {
        var sequenceNumbers = new List<long>();
        // Counted as sent once the whole request has succeeded: a failure cancels them all.
        var scheduledTo = new List<TelemetryEntity>();

        if (_scheduledProcessor is not null && requestContext.Message.Body is Map scheduleBody)
        {
            // Resolve the namespace for this request from the connection's CBS authentication.
            // The global $management endpoint uses a shared defaultContext, but each
            // per-namespace client has its entities in its own namespace. Using the connection's
            // namespace ensures entities are found and scheduled messages are delivered correctly.
            var scheduleContext = ResolveNamespace(requestContext);

            var entityName = requestContext.Message.ApplicationProperties?["associated-link-name"]?.ToString();

            if (TryGetMapValue(scheduleBody, "messages", out var messagesObj) && messagesObj is List messagesList)
            {
                foreach (var item in messagesList)
                {
                    if (item is not Map msgMap) continue;

                    // Extract the inner AMQP message
                    Message? innerMessage = null;
                    if (TryGetMapValue(msgMap, "message", out var msgBytes) && msgBytes is byte[] rawMessage)
                    {
                        innerMessage = Message.Decode(new ByteBuffer(rawMessage, 0, rawMessage.Length, rawMessage.Length));
                    }

                    // Extract the message-id
                    string? messageId = null;
                    if (TryGetMapValue(msgMap, "message-id", out var mid))
                        messageId = mid?.ToString();

                    if (innerMessage is not null)
                    {
                        var brokered = SenderLinkEndpoint.ConvertToBrokeredMessage(innerMessage);
                        if (messageId is not null)
                            brokered.MessageId = messageId;

                        // Resolve the entity to schedule on.
                        // The associated-link-name is typically a GUID sender link name (e.g.,
                        // "sender-abc123"), NOT the entity path. Attempt to resolve it as an
                        // entity path first; if that fails, look up the link name in the sender
                        // link registry, then fall back to the scoped queue on entity-level
                        // management links.
                        var candidateAddress = entityName?.TrimStart('/');
                        string? address = null;
                        if (!string.IsNullOrEmpty(candidateAddress))
                        {
                            var (resolvedQueue, resolvedTopic) = scheduleContext.ResolveSendTarget(candidateAddress);
                            if (resolvedQueue is not null || resolvedTopic is not null)
                                address = candidateAddress;
                        }

                        // If not resolved as an entity path, try the sender link name registry.
                        if (address is null
                            && !string.IsNullOrEmpty(entityName)
                            && _senderLinkNames is not null)
                        {
                            foreach (var senderLinkKey in EmulatorContainer.BuildSenderLinkRegistryKeys(requestContext.Link.Session.Connection, entityName))
                            {
                                if (_senderLinkNames.TryGetValue(senderLinkKey, out var registeredTarget))
                                {
                                    Log.LogDebug("schedule-message: resolved scoped link name '{LinkName}' → entity '{Entity}' in namespace '{Namespace}'", entityName, registeredTarget.Address, registeredTarget.NamespaceName);
                                    address = registeredTarget.Address;
                                    scheduleContext = _registry?.GetOrCreate(registeredTarget.NamespaceName) ?? scheduleContext;
                                    break;
                                }
                            }
                        }

                        if (address is null && !string.IsNullOrEmpty(brokered.To))
                        {
                            var explicitAddress = brokered.To.TrimStart('/');
                            var (resolvedQueue, resolvedTopic) = scheduleContext.ResolveSendTarget(explicitAddress);
                            if (resolvedQueue is not null || resolvedTopic is not null)
                                address = explicitAddress;
                        }

                        address ??= _scopedAddress ?? _scopedQueue?.Name;

                        if (string.IsNullOrEmpty(address))
                        {
                            Log.LogWarning("schedule-message: no entity address could be resolved (associated-link-name='{LinkName}', scopedQueue=null). Message dropped.", entityName);
                            continue;
                        }

                        Log.LogDebug("schedule-message: address={Address}, SessionId={SessionId}, MessageId={MessageId}, Subject={Subject}",
                            address, brokered.SessionId, brokered.MessageId, brokered.Subject);
                        long seqNo;
                        try
                        {
                            ThrowIfSendDisabled(scheduleContext, address);
                            seqNo = _scheduledProcessor.Schedule(address, brokered, scheduleContext);
                        }
                        catch (Exception ex) when (ex is SessionRequiredException or EntityDisabledException)
                        {
                            // The request fails as a whole, so undo the messages already scheduled from it.
                            foreach (var scheduled in sequenceNumbers)
                                _scheduledProcessor.CancelScheduled(scheduled, scheduleContext);
                            SendErrorResponse(requestContext, 400, ex.Message,
                                ex is EntityDisabledException ? "com.microsoft:entity-disabled" : "amqp:not-allowed");
                            return;
                        }
                        sequenceNumbers.Add(seqNo);
                        scheduledTo.Add(new TelemetryEntity(scheduleContext.Name, address));
                    }
                }
            }
        }

        foreach (var entity in scheduledTo)
            BrokerTelemetry.Count(BrokerTelemetry.MessagesSent, entity);

        // Return the sequence numbers as the response.
        // AMQPNetLite's WriteArray has a bug where encoding an empty long[] produces
        // malformed bytes (size=1 with no data). The Azure SDK's parser then throws
        // amqp:decode-error. Use Amqp.Types.List when empty; non-empty long[] is fine.
        object seqNumbersValue = sequenceNumbers.Count > 0
            ? (object)sequenceNumbers.ToArray()
            : new List();
        var responseBody = new Map
        {
            { "sequence-numbers", seqNumbersValue }
        };
        var response = new Message(responseBody)
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = 200,
                ["statusDescription"] = "OK"
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    /// <summary>Renews the lock if this entity holds it; refused while the entity does not allow receives.</summary>
    private static DateTimeOffset? RenewIn(QueueEntity queue, string lockToken)
    {
        var expiry = queue.RenewLock(lockToken);
        if (expiry.HasValue)
            queue.ThrowIfReceiveDisabled();
        return expiry;
    }

    /// <summary>Scheduling counts as a send: refused while the target queue or topic does not allow sends.</summary>
    private static void ThrowIfSendDisabled(NamespaceContext ns, string address)
    {
        var (queue, topic) = ns.ResolveSendTarget(address);
        if (queue?.IsSendDisabled == true)
            throw new EntityDisabledException($"Messaging entity '{ns.Name}:Queue:{queue.Name}' is currently disabled.");
        if (topic?.IsSendDisabled == true)
            throw new EntityDisabledException($"Messaging entity '{ns.Name}:Topic:{topic.Name}' is currently disabled.");
    }

    private void HandleRenewLock(RequestContext requestContext)
    {
        var expirations = new List<DateTime>();
        bool anyNotFound = false;
        Guid? notFoundToken = null;

        if (requestContext.Message.Body is Map renewBody
            && TryGetMapValue(renewBody, "lock-tokens", out var tokensObj)
            && tokensObj is Guid[] lockTokenGuids)
        {
            // Try to find the queue. The entity name may be in the associated-link-name
            // or we scan all queues for the lock token.
            foreach (var lockGuid in lockTokenGuids)
            {
                var lockToken = lockGuid.ToString();
                DateTimeOffset? newExpiry = null;

                // Scan all queues in the namespace for the lock token
                foreach (var queue in _context.GetQueues())
                {
                    newExpiry = RenewIn(queue, lockToken);
                    if (newExpiry.HasValue) break;

                    // Also check the queue's DLQ
                    newExpiry = RenewIn(queue.DeadLetterQueue, lockToken);
                    if (newExpiry.HasValue) break;
                }

                // Also check subscription queues
                if (!newExpiry.HasValue)
                {
                    foreach (var topic in _context.GetTopics())
                    {
                        foreach (var sub in topic.GetSubscriptions())
                        {
                            newExpiry = RenewIn(sub.Queue, lockToken);
                            if (newExpiry.HasValue) break;
                        }
                        if (newExpiry.HasValue) break;
                    }
                }

                if (newExpiry.HasValue)
                {
                    expirations.Add(newExpiry.Value.UtcDateTime);
                }
                else
                {
                    // Lock token not found — message was completed, abandoned, or its lock
                    // expired and it was re-enqueued with a new token. Surface this to the
                    // SDK as MessageLockLost so it stops trying to renew a dead lock and
                    // propagates the error to the consumer. Previously we returned a fake
                    // 5-minute expiration, which caused the SDK to believe renewal succeeded
                    // and then stop renewing — leading to R-DUPE when the actual message
                    // lock expired under load.
                    anyNotFound = true;
                    notFoundToken = lockGuid;
                    break;
                }
            }
        }

        if (anyNotFound)
        {
            // Status 410 (Gone) + com.microsoft:message-lock-lost condition tells the SDK
            // that the lock is definitively lost — the message was already settled, swept,
            // or its lock expired. The SDK propagates MessageLockLostException to the
            // consumer instead of continuing to renew a dead lock.
            Log.LogDebug("HandleRenewLock: lock token {Token} not found — returning MessageLockLost",
                notFoundToken);
            SendErrorResponse(requestContext, 410,
                $"The lock supplied is invalid. Either the lock expired, or the message has already been removed from the queue. Token: {notFoundToken}",
                errorCondition: "com.microsoft:message-lock-lost");
            return;
        }

        var responseBody = new Map
        {
            { "expirations", expirations.ToArray() }
        };
        var response = new Message(responseBody)
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = 200,
                ["statusDescription"] = "OK"
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    private void HandleCancelScheduledMessage(RequestContext requestContext)
    {
        if (_scheduledProcessor is not null && requestContext.Message.Body is Map body)
        {
            var scheduleContext = ResolveNamespace(requestContext);
            if (TryGetMapValue(body, "sequence-numbers", out var seqNumbers) && seqNumbers is long[] numbers)
            {
                foreach (var seqNo in numbers)
                {
                    _scheduledProcessor.CancelScheduled(seqNo, scheduleContext);
                }
            }
        }

        ReplyOk(requestContext);
    }

    private void HandleRenewSessionLock(RequestContext requestContext)
    {
        var sessionId = ExtractSessionId(requestContext);

        var sessionManager = FindSessionManager();
        Log.LogDebug(
            "HandleRenewSessionLock: sessionId={SessionId}, scopedAddress={ScopedAddress}, scopedQueue={ScopedQueue}, sessionManagerFound={Found}",
            sessionId, _scopedAddress, _scopedQueue?.Name, sessionManager is not null);

        if (sessionId is null || sessionManager is null)
        {
            SendErrorResponse(requestContext, 400, "Session ID required");
            return;
        }

        var lockedUntil = sessionManager.RenewSessionLock(sessionId);
        if (lockedUntil is null)
        {
            Log.LogWarning(
                "HandleRenewSessionLock: session '{SessionId}' not found or not locked. Known sessions: [{Sessions}]",
                sessionId, string.Join(", ", sessionManager.GetSessionIds()));
            // 410 (Gone) + com.microsoft:session-lock-lost condition is what real Azure
            // Service Bus returns when a session's lock has expired or been released.
            // The SDK parses the errorCondition ApplicationProperty to map to
            // ServiceBusFailureReason.SessionLockLost.
            SendErrorResponse(requestContext, 410,
                $"The session lock was lost. Session '{sessionId}' is no longer locked.",
                errorCondition: "com.microsoft:session-lock-lost");
            return;
        }

        var responseBody = new Map
        {
            { "expiration", lockedUntil.Value.UtcDateTime }
        };
        var response = new Message(responseBody)
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = 200,
                ["statusDescription"] = "OK"
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    private void HandleGetSessionState(RequestContext requestContext)
    {
        var sessionId = ExtractSessionId(requestContext);

        if (sessionId is null)
        {
            SendErrorResponse(requestContext, 400, "Session ID required");
            return;
        }

        var sessionManager = FindSessionManager();
        if (sessionManager is null)
        {
            SendErrorResponse(requestContext, 400, "Entity does not support sessions");
            return;
        }

        var state = sessionManager.GetSessionState(sessionId);
        Log.LogDebug("HandleGetSessionState: sessionId={SessionId}, scopedAddress={ScopedAddress}, stateLength={Length}",
            sessionId, _scopedAddress, state?.Length);
        var responseBody = new Map
        {
            { "session-state", state ?? (object)null! }
        };
        var response = new Message(responseBody)
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = 200,
                ["statusDescription"] = "OK"
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    private void HandleSetSessionState(RequestContext requestContext)
    {
        var sessionId = ExtractSessionId(requestContext);
        byte[]? state = null;

        if (requestContext.Message.Body is Map setBody)
        {
            if (TryGetMapValue(setBody, "session-state", out var stateObj))
            {
                state = stateObj switch
                {
                    byte[] bytes => bytes.Length > 0 ? bytes : null,
                    null => null,
                    _ => null
                };
            }
        }
        // Fallback: also check ApplicationProperties for compatibility
        sessionId ??= requestContext.Message.ApplicationProperties?["session-id"] as string;

        if (sessionId is null)
        {
            SendErrorResponse(requestContext, 400, "Session ID required");
            return;
        }

        var sessionManager = FindSessionManager();
        if (sessionManager is null)
        {
            SendErrorResponse(requestContext, 400, "Entity does not support sessions");
            return;
        }

        Log.LogDebug("HandleSetSessionState: sessionId={SessionId}, scopedAddress={ScopedAddress}, stateLength={Length}, scopedQueueSessionManager={SameManager}",
            sessionId, _scopedAddress, state?.Length, ReferenceEquals(sessionManager, _scopedQueue?.Sessions));
        sessionManager.SetSessionState(sessionId, state);

        var response = new Message()
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = 200,
                ["statusDescription"] = "OK"
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    /// <summary>
    /// Finds the SessionManager for session operations. Uses the scoped queue if available,
    /// Extracts a session ID from a management request message body or application properties.
    /// </summary>
    private static string? ExtractSessionId(RequestContext requestContext)
    {
        string? sessionId = null;
        if (requestContext.Message.Body is Map body)
        {
            if (TryGetMapValue(body, "session-id", out var sidObj))
                sessionId = sidObj?.ToString();
        }
        sessionId ??= requestContext.Message.ApplicationProperties?["session-id"] as string;
        return sessionId;
    }

    /// <summary>
    /// otherwise searches all queues in the namespace.
    /// </summary>
    private SessionManager? FindSessionManager()
    {
        if (_scopedQueue?.Sessions is not null)
            return _scopedQueue.Sessions;

        // Fallback: search all queues in the context for one with sessions
        foreach (var queue in _context.GetQueues())
        {
            if (queue.Sessions is not null)
                return queue.Sessions;
        }
        return null;
    }

    /// <summary>
    /// Handles com.microsoft:peek-message — returns active messages from the queue
    /// without removing them. Used by ServiceBusReceiver.PeekMessageAsync.
    /// On a topic it returns the scheduled messages parked there until they fire, which is
    /// how real Service Bus lets a receiver created with a topic name peek them.
    /// </summary>
    private void HandlePeekMessage(RequestContext requestContext)
    {
        var ns = ResolveNamespace(requestContext);
        var queue = ResolveScopedQueue(requestContext, ns);
        var entityName = queue?.Name ?? ResolveScopedTopic(ns)?.Name;
        if (entityName is null)
        {
            SendNoContentResponse(requestContext);
            return;
        }

        if (queue?.AutoForwards == true)
        {
            SendErrorResponse(requestContext, 400,
                "Cannot create a message browser on an entity with auto-forwarding enabled.", "amqp:not-allowed");
            return;
        }

        // Browsing works whatever the entity's status (real Service Bus answers peek-message on a Disabled queue);
        // clients that attach a receive link before peeking (Python) are refused at the attach.

        long fromSeq = 0;
        int messageCount = 1;
        string? sessionFilter = null;

        if (requestContext.Message.Body is Map peekBody)
        {
            if (TryGetMapValue(peekBody, "from-sequence-number", out var seqObj))
                fromSeq = Convert.ToInt64(seqObj ?? 0L);
            if (TryGetMapValue(peekBody, "message-count", out var ctObj))
                messageCount = Convert.ToInt32(ctObj ?? 1);
            if (TryGetMapValue(peekBody, "session-id", out var sidObj))
                sessionFilter = sidObj?.ToString();
        }

        var matches = new List<BrokeredMessage>();

        // Include scheduled messages so PeekMessageAsync(seq) returns them with State=Scheduled.
        if (_scheduledProcessor is not null)
        {
            foreach (var msg in _scheduledProcessor.GetScheduledForEntity(ns.Name, entityName, fromSeq))
            {
                if (sessionFilter is not null && msg.SessionId != sessionFilter) continue;
                matches.Add(msg);
            }
        }

        if (queue is not null)
        {
            foreach (var msg in queue.PeekFromSequence(fromSeq, messageCount, sessionFilter))
            {
                matches.Add(msg);
            }
        }

        // Apply final ordering and limit.
        matches.Sort((a, b) => a.SequenceNumber.CompareTo(b.SequenceNumber));
        if (matches.Count > messageCount)
            matches = matches.Take(messageCount).ToList();

        if (matches.Count == 0)
        {
            SendNoContentResponse(requestContext);
            return;
        }

        // Build the response: messages key contains a list of maps, each with a "message" key
        // containing the AMQP-encoded message bytes.
        var messageList = new List();
        foreach (var brokered in matches)
        {
            var amqpMessage = ReceiverLinkEndpoint.ConvertToAmqpMessage(brokered, peek: true);
            // Stamp the actual SequenceNumber via x-opt-sequence-number annotation
            // so PeekMessage can return the correct sequence info to the SDK.
            var encoded = amqpMessage.Encode();
            var bytes = new byte[encoded.Length];
            Array.Copy(encoded.Buffer, encoded.Offset, bytes, 0, encoded.Length);
            messageList.Add(new Map
            {
                { "message", bytes }
            });
        }

        var responseBody = new Map
        {
            { "messages", messageList }
        };
        var response = new Message(responseBody)
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = 200,
                ["statusDescription"] = "OK"
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    /// <summary>
    /// Handles com.microsoft:receive-by-sequence-number — used by
    /// ServiceBusReceiver.ReceiveDeferredMessagesAsync to retrieve deferred messages.
    /// </summary>
    private void HandleReceiveBySequenceNumber(RequestContext requestContext)
    {
        var ns = ResolveNamespace(requestContext);
        var queue = ResolveScopedQueue(requestContext, ns);
        if (queue is null)
        {
            SendErrorResponse(requestContext, 404, "Entity not found",
                errorCondition: "com.microsoft:message-not-found");
            return;
        }

        queue.ThrowIfReceiveDisabled();

        long[] sequenceNumbers = [];
        if (requestContext.Message.Body is Map body
            && TryGetMapValue(body, "sequence-numbers", out var seqObj))
        {
            sequenceNumbers = seqObj switch
            {
                long[] arr => arr,
                List list => list.OfType<long>().ToArray(),
                _ => []
            };
        }

        var found = new List<BrokeredMessage>();
        foreach (var seq in sequenceNumbers)
        {
            var msg = queue.ReceiveDeferred(seq);
            if (msg is not null)
                found.Add(msg);
        }

        // If any sequence number wasn't found, return MessageNotFound.
        if (found.Count != sequenceNumbers.Length)
        {
            SendErrorResponse(requestContext, 404,
                "One or more deferred messages were not found.",
                errorCondition: "com.microsoft:message-not-found");
            return;
        }

        var messageList = new List();
        foreach (var brokered in found)
        {
            var amqpMessage = ReceiverLinkEndpoint.ConvertToAmqpMessage(brokered);
            var encoded = amqpMessage.Encode();
            var bytes = new byte[encoded.Length];
            Array.Copy(encoded.Buffer, encoded.Offset, bytes, 0, encoded.Length);
            // The SDK reads the lock token from beside the message, not from inside it; without
            // it the message counts as peeked and can't be settled.
            var entry = new Map { { "message", bytes } };
            if (Guid.TryParse(brokered.LockToken, out var lockToken))
                entry["lock-token"] = lockToken;
            messageList.Add(entry);
        }

        var responseBody = new Map
        {
            { "messages", messageList }
        };
        var response = new Message(responseBody)
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = 200,
                ["statusDescription"] = "OK"
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    /// <summary>
    /// Handles com.microsoft:update-disposition — used by the SDK to settle messages
    /// that were peeked or fetched via receive-by-sequence-number (lock token settlement
    /// happens in the regular receiver link path).
    /// </summary>
    private void HandleUpdateDisposition(RequestContext requestContext)
    {
        var ns = ResolveNamespace(requestContext);
        var queue = ResolveScopedQueue(requestContext, ns);
        if (queue is null)
        {
            SendErrorResponse(requestContext, 404, "Entity not found");
            return;
        }

        queue.ThrowIfReceiveDisabled();

        Guid[] lockTokens = [];
        string dispositionStatus = "completed";
        Map? propertiesToModify = null;
        string? deadLetterReason = null;
        string? deadLetterDescription = null;

        if (requestContext.Message.Body is Map body)
        {
            if (TryGetMapValue(body, "lock-tokens", out var tokensObj) && tokensObj is Guid[] tokens)
                lockTokens = tokens;
            if (TryGetMapValue(body, "disposition-status", out var statusObj))
                dispositionStatus = statusObj?.ToString() ?? "completed";
            if (TryGetMapValue(body, "properties-to-modify", out var propsObj) && propsObj is Map propsMap)
                propertiesToModify = propsMap;
            if (TryGetMapValue(body, "deadletter-reason", out var reasonObj))
                deadLetterReason = reasonObj?.ToString();
            if (TryGetMapValue(body, "deadletter-description", out var descObj))
                deadLetterDescription = descObj?.ToString();
        }

        Dictionary<string, object>? propsDict = null;
        if (propertiesToModify is not null)
        {
            propsDict = new Dictionary<string, object>();
            foreach (var entry in propertiesToModify)
            {
                if (entry.Key is null) continue;
                propsDict[entry.Key.ToString()!] = entry.Value!;
            }
        }

        // A lost lock (expired, or the token is unknown because the message was already settled)
        // is refused with 410 Gone and message-lock-lost, or session-lock-lost on a session queue,
        // as on real Service Bus; an abandon is accepted even then.
        try
        {
            ApplyDispositions(queue, lockTokens, dispositionStatus, propsDict, deadLetterReason, deadLetterDescription);
        }
        catch (MessageLockLostException ex)
        {
            SendErrorResponse(requestContext, 410, ex.Message, errorCondition: ex.ErrorCondition);
            return;
        }

        ReplyOk(requestContext);
    }

    private static void ApplyDispositions(QueueEntity queue, Guid[] lockTokens, string dispositionStatus,
        Dictionary<string, object>? propsDict, string? deadLetterReason, string? deadLetterDescription)
    {
        foreach (var token in lockTokens)
        {
            var lockTokenStr = token.ToString();
            switch (dispositionStatus)
            {
                case "completed":
                    queue.Complete(lockTokenStr);
                    break;
                case "abandoned":
                    queue.Abandon(lockTokenStr, propsDict);
                    break;
                case "suspended":
                case "deadletter":
                    queue.DeadLetter(lockTokenStr, deadLetterReason, deadLetterDescription, propsDict);
                    break;
                case "defered":
                case "deferred":
                    queue.Defer(lockTokenStr, propsDict);
                    break;
            }
        }
    }

    /// <summary>
    /// Resolves the queue to use for this management request. Uses scoped queue when
    /// available, otherwise tries to look up the queue by associated-link-name in the
    /// request properties.
    /// </summary>
    private TopicEntity? ResolveScopedTopic(NamespaceContext ns) =>
        _scopedAddress is null ? null : ns.GetTopic(_scopedAddress);

    private QueueEntity? ResolveScopedQueue(RequestContext requestContext, NamespaceContext ns)
    {
        if (_scopedQueue is not null)
            return _scopedQueue;

        // Fall back to looking up by associated-link-name. Ths is used by global $management
        // links (where the link itself is not scoped to an entity).
        var linkName = requestContext.Message.ApplicationProperties?["associated-link-name"]?.ToString();
        if (!string.IsNullOrEmpty(linkName))
        {
            // Try as direct entity path first
            var queue = ns.ResolveQueue(linkName);
            if (queue is not null) return queue;

            // Try via the sender-link registry
            if (_senderLinkNames is not null)
            {
                foreach (var key in EmulatorContainer.BuildSenderLinkRegistryKeys(requestContext.Link.Session.Connection, linkName))
                {
                    if (_senderLinkNames.TryGetValue(key, out var target))
                    {
                        var ns2 = _registry?.GetOrCreate(target.NamespaceName) ?? ns;
                        var resolved = ns2.ResolveQueue(target.Address);
                        if (resolved is not null) return resolved;
                    }
                }
            }
        }
        return null;
    }

    private void SendNoContentResponse(RequestContext requestContext)
    {
        var response = new Message()
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = 204,
                ["statusDescription"] = "No Content"
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    private static Map RequestBody(RequestContext requestContext) => requestContext.Message.Body as Map ?? new Map();

    /// <summary>
    /// Splits "{topic}/Subscriptions/{subscription}" — the scope of a subscription's $management node — at the last
    /// "/Subscriptions/", since topic names may themselves contain '/'.
    /// </summary>
    internal static (string Topic, string Subscription)? ParseSubscriptionAddress(string address)
    {
        const string separator = "/Subscriptions/";
        var at = address.LastIndexOf(separator, StringComparison.OrdinalIgnoreCase);
        if (at <= 0)
            return null;
        var subscription = address[(at + separator.Length)..];
        return subscription.Length == 0 || subscription.Contains('/') ? null : (address[..at], subscription);
    }

    private SubscriptionEntity? FindScopedSubscription(RequestContext requestContext) =>
        _scopedAddress is not null && ParseSubscriptionAddress(_scopedAddress) is var (topic, subscription)
            ? ResolveNamespace(requestContext).GetSubscription(topic, subscription)
            : null;

    private static void SendReply(RequestContext requestContext, ManagementReply reply)
    {
        var response = reply.Body is null ? new Message() : new Message(reply.Body);
        response.ApplicationProperties = new ApplicationProperties
        {
            ["statusCode"] = reply.StatusCode,
            ["statusDescription"] = reply.Description
        };
        response.Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message);
        if (reply.ErrorCondition is not null)
            response.ApplicationProperties["errorCondition"] = new Symbol(reply.ErrorCondition);
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    private void SendErrorResponse(RequestContext requestContext, int statusCode, string description, string? errorCondition = null)
    {
        var response = new Message()
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = statusCode,
                ["statusDescription"] = description
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };

        // The Azure SDK reads ApplicationProperties["errorCondition"] to determine the
        // specific ServiceBusFailureReason (see AmqpResponseMessage.GetErrorCondition
        // + AmqpExceptionHelper.ToMessagingContractException in azure-sdk-for-net).
        // The value must be an AMQP Symbol matching a com.microsoft:* error string.
        if (errorCondition is not null)
        {
            response.ApplicationProperties["errorCondition"] = new global::Amqp.Types.Symbol(errorCondition);
        }

        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }

    /// <summary>
    /// Looks up a key in an AMQP Map, trying both Symbol and String key types.
    /// The Azure SDK's Microsoft.Azure.Amqp library encodes map keys as strings,
    /// while AMQPNetLite uses Symbols.
    /// </summary>
    private static bool TryGetMapValue(Map map, string key, out object? value)
    {
        if (map.TryGetValue(new Symbol(key), out value))
            return true;
        if (map.TryGetValue(key, out value))
            return true;
        value = null;
        return false;
    }

    private static void ReplyOk(RequestContext requestContext)
    {
        var response = new Message()
        {
            ApplicationProperties = new ApplicationProperties
            {
                ["statusCode"] = 200,
                ["statusDescription"] = "OK"
            },
            Properties = AmqpIdentifiers.CorrelateTo(requestContext.Message)
        };
        AmqpIdentifiers.CompleteRequest(requestContext, response);
    }
}
