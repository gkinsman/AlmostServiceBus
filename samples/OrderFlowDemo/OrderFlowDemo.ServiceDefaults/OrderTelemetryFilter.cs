using System.Diagnostics;
using System.Linq.Expressions;
using MassTransit;
using SerilogLogContext = Serilog.Context.LogContext;

namespace OrderFlowDemo.ServiceDefaults;

/// <summary>
/// Tags every consume with the order it belongs to: <c>order.id</c> on MassTransit's
/// consume span, and an <c>OrderId</c> property on every log event written while the
/// message is handled. Every OrderFlow message has an <c>OrderId</c> property; the
/// contracts deliberately share no interface, because MassTransit would publish to a topic
/// for that interface too.
/// </summary>
public sealed class OrderTelemetryFilter<T> : IFilter<ConsumeContext<T>> where T : class
{
    private static readonly Func<T, Guid>? GetOrderId = CompileOrderIdGetter();

    public async Task Send(ConsumeContext<T> context, IPipe<ConsumeContext<T>> next)
    {
        if (GetOrderId is null)
        {
            await next.Send(context);
            return;
        }

        var orderId = GetOrderId(context.Message);
        Activity.Current?.SetTag("order.id", orderId);
        using (SerilogLogContext.PushProperty("OrderId", orderId))
        {
            await next.Send(context);
        }
    }

    public void Probe(ProbeContext context) => context.CreateFilterScope("orderTelemetry");

    private static Func<T, Guid>? CompileOrderIdGetter()
    {
        var property = typeof(T).GetProperty("OrderId");
        if (property?.PropertyType != typeof(Guid))
            return null;

        var message = Expression.Parameter(typeof(T));
        return Expression.Lambda<Func<T, Guid>>(Expression.Property(message, property), message).Compile();
    }
}

public static class OrderTelemetryConfigurationExtensions
{
    /// <summary>Adds <see cref="OrderTelemetryFilter{T}"/> to every consumer and saga on the bus.</summary>
    public static void UseOrderTelemetry(this IBusFactoryConfigurator configurator, IRegistrationContext context) =>
        configurator.UseConsumeFilter(typeof(OrderTelemetryFilter<>), context);
}
