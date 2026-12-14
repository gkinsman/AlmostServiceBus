namespace AlmostServiceBus.Core.Broker;

/// <summary>
/// The operational status of a queue, topic or subscription, as Service Bus's <c>EntityStatus</c>.
/// </summary>
/// <remarks>
/// What each status blocks was recorded against a real namespace:
/// <list type="bullet">
/// <item>Queue: <c>Disabled</c> refuses sends and receives (the dead-letter queue's receives too); <c>SendDisabled</c>
/// refuses sends and scheduling only; <c>ReceiveDisabled</c> refuses receives, settlement and lock renewal, on the
/// queue and its dead-letter queue. Receive links are refused at attach, and open ones are detached. Browsing over
/// $management (.NET's peek) works in every status; clients that attach a receive link to peek (Python) are refused.</item>
/// <item>Topic: <c>Disabled</c> refuses publishes and disables every subscription's receives (they report
/// <c>Disabled</c> while it lasts, and their own status again afterwards); <c>SendDisabled</c> refuses publishes;
/// <c>ReceiveDisabled</c> cannot be set.</item>
/// <item>Subscription: <c>Disabled</c> and <c>ReceiveDisabled</c> refuse receives but still take their copy of
/// every publish; <c>SendDisabled</c> cannot be set.</item>
/// <item>Auto-forwarding into a <c>Disabled</c> or <c>SendDisabled</c> queue or topic dead-letters the message on the
/// source; a <c>ReceiveDisabled</c> target still accepts forwarded messages, and a disabled source still forwards.</item>
/// <item>Listing sessions works in every status.</item>
/// </list>
/// </remarks>
public enum EntityStatus
{
    Active,
    Disabled,
    SendDisabled,
    ReceiveDisabled,
}

/// <summary>Raised by a broker operation on an entity whose status forbids it; maps to <c>com.microsoft:entity-disabled</c>.</summary>
public sealed class EntityDisabledException(string message) : Exception(message);

public static class EntityStatusExtensions
{
    public static bool BlocksSend(this EntityStatus status) => status is EntityStatus.Disabled or EntityStatus.SendDisabled;

    public static bool BlocksReceive(this EntityStatus status) => status is EntityStatus.Disabled or EntityStatus.ReceiveDisabled;

    /// <summary>Parses the Atom XML / config spelling; null for anything else (Azure's transient states included).</summary>
    public static EntityStatus? Parse(string? value) => value switch
    {
        "Active" => EntityStatus.Active,
        "Disabled" => EntityStatus.Disabled,
        "SendDisabled" => EntityStatus.SendDisabled,
        "ReceiveDisabled" => EntityStatus.ReceiveDisabled,
        _ => null,
    };
}
