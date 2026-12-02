using System.Diagnostics;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Serilog;
using Serilog.Events;

namespace OrderFlowDemo.ServiceDefaults;

/// <summary>
/// Telemetry shared by the OrderFlow services. Aspire sets the standard OTEL_* variables
/// (endpoint, protocol, headers, service name) on every resource it launches, so both the
/// OpenTelemetry SDK (traces, metrics) and Serilog's OTLP sink (structured logs) export to
/// the Aspire dashboard with no per-service configuration. Run outside Aspire, they export
/// nothing and the services log to the console only.
/// </summary>
public static class Extensions
{
    /// <summary>
    /// The demo's own spans, such as the root of each order's journey. MassTransit's spans
    /// (publish, send, consume, saga) carry the trace context from message to message.
    /// </summary>
    public static readonly ActivitySource OrderFlowActivitySource = new("OrderFlowDemo");

    // Paths the dashboard UI polls every second or holds open (SSE). Tracing them would
    // bury the order journeys.
    private static readonly PathString[] UntracedPaths =
        ["/api/dashboard", "/assets", "/favicon"];

    public static IHostApplicationBuilder AddServiceDefaults(this IHostApplicationBuilder builder)
    {
        builder.ConfigureSerilog();
        builder.ConfigureOpenTelemetry();
        return builder;
    }

    private static bool OtlpConfigured(IHostApplicationBuilder builder) =>
        !string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]);

    private static void ConfigureSerilog(this IHostApplicationBuilder builder)
    {
        var serviceName = builder.Configuration["OTEL_SERVICE_NAME"] ?? builder.Environment.ApplicationName;
        var otlp = OtlpConfigured(builder);

        builder.Services.AddSerilog(lc =>
        {
            lc.ReadFrom.Configuration(builder.Configuration)
                .MinimumLevel.Information()
                // One line per request start/end, and the dashboard UI polls every second.
                .MinimumLevel.Override("Microsoft.AspNetCore", LogEventLevel.Warning)
                .MinimumLevel.Override("Microsoft.Extensions.Http", LogEventLevel.Warning)
                .MinimumLevel.Override("System.Net.Http", LogEventLevel.Warning)
                .Enrich.FromLogContext()
                .WriteTo.Console();

            if (otlp)
            {
                // Serilog records Activity.Current's trace and span ids on every event, so each
                // log line is linked to the span it was written in.
                lc.WriteTo.OpenTelemetry(options =>
                {
                    options.ResourceAttributes["service.name"] = serviceName;
                    // The sink's own export requests must not show up as HttpClient spans.
                    options.OnBeginSuppressInstrumentation = SuppressInstrumentationScope.Begin;
                });
            }
        });
    }

    private static void ConfigureOpenTelemetry(this IHostApplicationBuilder builder)
    {
        // No ConfigureResource: the SDK's default resource reads OTEL_SERVICE_NAME and
        // OTEL_RESOURCE_ATTRIBUTES, which carry the service.name and service.instance.id the
        // Aspire dashboard uses to attach telemetry to its resource. AddService() would
        // generate a different instance id and the telemetry would show up unattached.
        var otel = builder.Services.AddOpenTelemetry()
            .WithTracing(tracing => tracing
                .AddSource(OrderFlowActivitySource.Name)
                .AddSource("MassTransit")
                .AddAspNetCoreInstrumentation(o =>
                    o.Filter = ctx => !UntracedPaths.Any(p => ctx.Request.Path.StartsWithSegments(p)))
                .AddHttpClientInstrumentation())
            .WithMetrics(metrics => metrics
                .AddMeter("MassTransit")
                .AddAspNetCoreInstrumentation()
                .AddHttpClientInstrumentation()
                .AddRuntimeInstrumentation());

        if (OtlpConfigured(builder))
        {
            otel.UseOtlpExporter();
        }
    }
}
