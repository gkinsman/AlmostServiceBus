namespace AlmostServiceBus.Core.Broker;

/// <summary>
/// Computes message and session lock expiries the way real Service Bus reports them.
/// </summary>
internal static class LockDeadline
{
    /// <summary>
    /// The deadline for a lock taken or renewed now: <c>now + duration</c> at millisecond precision
    /// (the resolution an AMQP timestamp carries, so what the client sees is what we enforce), and
    /// always strictly after <paramref name="previous"/>. Two renewals inside the same millisecond
    /// would otherwise report the same LockedUntil, and real Service Bus never does that.
    /// </summary>
    public static DateTimeOffset Next(DateTimeOffset previous, TimeSpan duration)
    {
        var ticks = DateTimeOffset.UtcNow.Add(duration).UtcTicks;
        var candidate = new DateTimeOffset(ticks - ticks % TimeSpan.TicksPerMillisecond, TimeSpan.Zero);
        return candidate > previous ? candidate : previous.AddMilliseconds(1);
    }
}
