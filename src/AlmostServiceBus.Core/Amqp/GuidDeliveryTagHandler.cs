using System.Reflection;
using Amqp;
using Amqp.Framing;
using Amqp.Handler;
using Amqp.Types;
using AlmostServiceBus.Core.Diagnostics;
using Microsoft.Extensions.Logging;
using EventId = Amqp.Handler.EventId;

namespace AlmostServiceBus.Core.Amqp;

/// <summary>
/// AMQPNetLite IHandler that:
/// 1. Rewrites outgoing delivery tags from 4-byte integers to 16-byte GUIDs
///    (the Azure SDK reads the delivery tag as LockTokenGuid — if it's not
///    16 bytes, the SDK treats the message as "peeked" and rejects settlement).
/// 2. Handles connection close events to clean up CBS connection tracking.
/// 3. Emits the trailing optional fields of the local Open, Begin and Attach performatives.
///    AMQP 1.0 allows a peer to leave them out, but the Python azure-servicebus client
///    (pyamqp) reads Open field 9, Begin field 7 and Attach field 13 by position with no
///    length check and raises IndexError, so it cannot connect at all unless the fields
///    are present.
/// 4. Prevents "OnDetach is not valid under state: Start/AttachSent" from killing
///    connections when clients send Detach for links whose Attach hasn't been
///    completed yet (e.g. session receivers waiting for a session to become available),
///    or during connection resets where links are locally closed in incomplete states.
/// 5. Counts open connections and attached links for the emulator's metrics
///    (<see cref="BrokerTelemetry.ActiveConnections"/>, <see cref="BrokerTelemetry.ActiveLinks"/>).
///
/// Uses reflection because AMQPNetLite's Delivery class and Link.state are internal.
/// </summary>
public class GuidDeliveryTagHandler : IHandler
{
    private static readonly ILogger Log = AmqpLog.CreateLogger<GuidDeliveryTagHandler>();

    private static readonly PropertyInfo? TagProperty;
    private static readonly PropertyInfo? MessageProperty;

    // Link.state is a private field of type LinkState. When a Detach frame arrives for
    // a link in Start state, AMQPNetLite throws AmqpException which kills the entire
    // connection. We intercept here (fires BEFORE the state machine check) to prevent it.
    private static readonly FieldInfo? LinkStateField =
        typeof(Link).GetField("state", BindingFlags.NonPublic | BindingFlags.Instance);

    // LinkState enum values from AMQP 1.0 spec / AMQPNetLite internals:
    //   Start=0, AttachSent=1, AttachReceived=2, Attached=3,
    //   DetachPipe=4, DetachSent=5, DetachReceived=6, End=7
    private const int LinkStateStart = 0;
    private const int LinkStateAttachSent = 1;
    // DetachSent = 5: semantically "we have sent Detach, waiting for response".
    // When AMQPNetLite's OnDetach runs on a link in this state, it transitions
    // directly to End WITHOUT sending a Detach response frame. This is crucial
    // for links whose Attach handshake never completed: the client may have
    // already End'd the whole AMQP session before our Detach response could
    // arrive, and any frame on an End'd session causes the client to throw
    // "session channel N cannot be found" and close the connection.
    private const int LinkStateDetachSent = 5;

    static GuidDeliveryTagHandler()
    {
        var deliveryType = typeof(Link).Assembly.GetType("Amqp.Delivery");
        TagProperty = deliveryType?.GetProperty("Tag");
        MessageProperty = deliveryType?.GetProperty("Message");
    }

    public bool CanHandle(EventId id) =>
        id == EventId.SendDelivery ||
        id == EventId.ConnectionLocalOpen ||
        id == EventId.SessionLocalOpen ||
        id == EventId.LinkLocalOpen ||
        id == EventId.ConnectionRemoteClose ||
        id == EventId.LinkRemoteClose ||
        id == EventId.LinkLocalClose ||
        id == EventId.ConnectionRemoteOpen ||
        id == EventId.LinkRemoteOpen;

    public void Handle(Event protocolEvent)
    {
        if (protocolEvent.Id == EventId.ConnectionLocalOpen ||
            protocolEvent.Id == EventId.SessionLocalOpen ||
            protocolEvent.Id == EventId.LinkLocalOpen)
        {
            EmitTrailingFields(protocolEvent.Context);
            return;
        }

        if (protocolEvent.Id == EventId.ConnectionRemoteOpen)
        {
            TrackConnection(protocolEvent.Connection);
            return;
        }

        if (protocolEvent.Id == EventId.LinkRemoteOpen)
        {
            TrackLink(protocolEvent.Link, protocolEvent.Context as Attach);
            return;
        }

        if (protocolEvent.Id == EventId.ConnectionRemoteClose)
        {
            HandleConnectionRemoteClose(protocolEvent);
            return;
        }

        if (protocolEvent.Id == EventId.LinkRemoteClose || protocolEvent.Id == EventId.LinkLocalClose)
        {
            HandleLinkClose(protocolEvent);
            return;
        }

        if (protocolEvent.Context is null || TagProperty is null) return;

        try
        {
            // Read the lock token from the message's x-opt-lock-token annotation
            var message = MessageProperty?.GetValue(protocolEvent.Context) as Message;
            if (message?.MessageAnnotations?[new Symbol("x-opt-lock-token")] is Guid lockGuid)
            {
                TagProperty.SetValue(protocolEvent.Context, lockGuid.ToByteArray());
            }
            else
            {
                TagProperty.SetValue(protocolEvent.Context, Guid.NewGuid().ToByteArray());
            }
        }
        catch { /* best effort — if this fails, delivery tag stays as 4-byte int */ }
    }

    // Counted from the client's Open until the connection closes, however it closes: the closed
    // callback also fires when the socket drops without a Close frame.
    private static void TrackConnection(Connection? connection)
    {
        if (connection is null)
            return;
        BrokerTelemetry.ConnectionOpened();
        connection.AddClosedCallback((_, _) => BrokerTelemetry.ConnectionClosed());
    }

    // Counted from the client's Attach until the link closes (a refused attach closes it at once).
    // The Attach here is our own (the reply to the client's), so its role is the broker's: role=true
    // means the broker receives, i.e. the client sends. The $cbs links carry the token that names
    // the namespace, so they belong to none; every other link counts in the namespace its entities
    // resolve in (root-key connections: "default").
    private static void TrackLink(Link? link, Attach? attach)
    {
        if (link is null || attach is null)
            return;
        var role = attach.Role ? "sender" : "receiver";
        var isCbs = IsCbsAddress((attach.Source as Source)?.Address) || IsCbsAddress((attach.Target as Target)?.Address);
        var ns = link.Session?.Connection is { } connection && !isCbs
            ? EmulatorContainer.ResolveNamespace(connection)
            : null;
        BrokerTelemetry.LinkAttached(role, ns);
        link.AddClosedCallback((_, _) => BrokerTelemetry.LinkDetached(role, ns));
    }

    private static bool IsCbsAddress(string? address) =>
        address is not null && address.TrimEnd('/').EndsWith("$cbs", StringComparison.OrdinalIgnoreCase);

    private static void HandleConnectionRemoteClose(Event protocolEvent)
    {
        try
        {
            // Clean up CBS connection tracking when a connection is closed remotely.
            if (protocolEvent.Context is Connection connection)
            {
                CbsRequestProcessor.RemoveConnection(connection);
            }
        }
        catch (Exception ex)
        {
            Log.LogDebug(ex, "HandleConnectionRemoteClose: error during CBS cleanup");
        }
    }

    /// <summary>
    /// Handles Detach frames (remote or local) for links in pre-Attached states
    /// (Start, AttachSent). This happens when:
    ///   - A client times out while waiting for a session receiver link's Attach to
    ///     complete (the server is polling for an available session).
    ///   - A connection reset tears down links that haven't completed the AMQP handshake.
    ///
    /// AMQPNetLite's state machine rejects Detach in these states with AmqpException,
    /// killing the entire connection.
    ///
    /// We transition to DetachSent (not Attached). In AMQPNetLite's OnDetach flow:
    ///   - Attached + receive Detach → DetachReceived → sends Detach response → End
    ///   - DetachSent + receive Detach → End (no response frame sent)
    ///
    /// Sending a response Detach is risky when the client has concurrently End'd the
    /// whole AMQP session: the response frame arrives at a channel the client has
    /// already removed from its map, causing "session channel N cannot be found" at
    /// the client, which tears down the connection. Using DetachSent avoids sending
    /// any frame and still allows AMQPNetLite to cleanly remove the link from the
    /// session's local channel map (Session.RemoveLink is called unconditionally).
    /// </summary>
    private static void HandleLinkClose(Event protocolEvent)
    {
        if (LinkStateField is null || protocolEvent.Link is not Link link)
            return;

        try
        {
            var currentState = (int)(LinkStateField.GetValue(link) ?? -1);

            if (currentState == LinkStateStart || currentState == LinkStateAttachSent)
            {
                LinkStateField.SetValue(link, (LinkState)LinkStateDetachSent);
                Log.LogDebug(
                    "Handled premature close for link '{LinkName}': state {OldState}→DetachSent (event={EventId})",
                    link.Name, currentState, protocolEvent.Id);
            }
        }
        catch (Exception ex)
        {
            Log.LogWarning(ex, "HandleLinkClose failed for link '{LinkName}' (event={EventId})",
                link.Name, protocolEvent.Id);
        }
    }

    /// <summary>
    /// Makes a local Open, Begin or Attach carry its full field list.
    /// </summary>
    /// <remarks>
    /// AMQP 1.0 lets a peer leave out the trailing optional fields of a performative, and
    /// AMQPNetLite does. The Python azure-servicebus client (pyamqp) reads Open field 9, Begin
    /// field 7 and Attach field 13 by position with no length check, and raises IndexError. Azure
    /// itself always sends the full list, so the client never meets this in production. Setting
    /// the last field of each performative to an empty map is enough, because only *trailing*
    /// nulls are dropped: give the last field a value and every field before it is encoded too.
    /// </remarks>
    internal static void EmitTrailingFields(object? performative)
    {
        switch (performative)
        {
            case Open open:
                open.Properties ??= new Fields();
                break;
            case Begin begin:
                begin.Properties ??= new Fields();
                break;
            case Attach attach:
                attach.Properties ??= new Fields();
                break;
        }
    }
}
