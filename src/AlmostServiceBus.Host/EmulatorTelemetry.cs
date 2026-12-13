using System.Reflection;
using AlmostServiceBus.Core.Diagnostics;
using OpenTelemetry;
using OpenTelemetry.Exporter;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

/// <summary>
/// Exports the emulator's traces and metrics over OTLP when an endpoint is configured, and does
/// nothing otherwise (the broker's instrumentation then costs next to nothing).
/// </summary>
/// <remarks>
/// Two ways to turn it on:
/// <list type="bullet">
///   <item>The standard <c>OTEL_EXPORTER_OTLP_*</c> environment variables (endpoint, protocol,
///   headers). Aspire sets these, with <c>OTEL_SERVICE_NAME</c>, for the emulator resource, so its
///   spans and metrics show in the Aspire dashboard.</item>
///   <item>The <c>OtlpEndpoint</c> setting (<c>--OtlpEndpoint http://localhost:4317</c>), with
///   <c>OtlpProtocol</c> <c>grpc</c> (default) or <c>http/protobuf</c>. For http/protobuf give
///   the base URL; the exporter adds <c>/v1/traces</c> and <c>/v1/metrics</c>.</item>
/// </list>
/// </remarks>
internal static class EmulatorTelemetry
{
    internal const string DefaultServiceName = "almostservicebus";

    /// <summary>
    /// Registers OTLP export on <paramref name="builder"/>'s services. The listeners are
    /// process-wide, so the AMQP broker (outside this host) is covered too. Returns the endpoint
    /// it exports to, or <see langword="null"/> when export is off.
    /// </summary>
    public static string? AddEmulatorTelemetry(this WebApplicationBuilder builder)
    {
        var config = builder.Configuration;
        var endpoint = config.GetValue<string?>("OtlpEndpoint");
        var envEndpoint = config.GetValue<string?>("OTEL_EXPORTER_OTLP_ENDPOINT");
        if (string.IsNullOrWhiteSpace(endpoint) && string.IsNullOrWhiteSpace(envEndpoint))
            return null;

        var otel = builder.Services.AddOpenTelemetry()
            .ConfigureResource(resource =>
            {
                // OTEL_SERVICE_NAME (Aspire sets it to the resource name) wins over the default.
                if (string.IsNullOrWhiteSpace(config.GetValue<string?>("OTEL_SERVICE_NAME")))
                    resource.AddService(DefaultServiceName, serviceVersion: Version);
            })
            .WithTracing(tracing => tracing.AddSource(AlmostServiceBusDiagnostics.SourceName))
            .WithMetrics(metrics => metrics.AddMeter(AlmostServiceBusDiagnostics.SourceName));

        if (string.IsNullOrWhiteSpace(endpoint))
        {
            otel.UseOtlpExporter();
            return envEndpoint;
        }

        var protocol = config.GetValue<string?>("OtlpProtocol") switch
        {
            null or "" or "grpc" => OtlpExportProtocol.Grpc,
            "http/protobuf" or "http" => OtlpExportProtocol.HttpProtobuf,
            var other => throw new InvalidOperationException(
                $"OtlpProtocol must be 'grpc' or 'http/protobuf', not '{other}'."),
        };
        otel.UseOtlpExporter(protocol, new Uri(endpoint));
        return endpoint;
    }

    /// <summary>Exports what is still buffered, waiting at most <paramref name="timeout"/>.</summary>
    public static void Flush(IServiceProvider services, TimeSpan timeout)
    {
        var ms = (int)timeout.TotalMilliseconds;
        services.GetService<TracerProvider>()?.ForceFlush(ms);
        services.GetService<MeterProvider>()?.ForceFlush(ms);
    }

    private static string? Version =>
        typeof(AlmostServiceBusDiagnostics).Assembly
            .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
}
