using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using AlmostServiceBus.Aspire.Hosting;

namespace AlmostServiceBus.Aspire.Tests;

public class OtlpExporterTests
{
    // WithOtlpExporter marks the resource for Aspire, which then sets OTEL_EXPORTER_OTLP_* and
    // OTEL_SERVICE_NAME on it; the Host exports its broker telemetry when those are present.
    [Fact]
    public void Emulator_exports_telemetry_to_the_aspire_dashboard()
    {
        var builder = DistributedApplication.CreateBuilder(Array.Empty<string>());
        var resource = builder.AddServiceBusEmulator("servicebus").Resource;

        Assert.Single(resource.Annotations.OfType<OtlpExporterAnnotation>());
    }

    [Fact]
    public void Emulator_from_source_exports_telemetry_to_the_aspire_dashboard()
    {
        var builder = DistributedApplication.CreateBuilder(Array.Empty<string>());
        var resource = builder.AddServiceBusEmulator("servicebus", hostProjectPath: "AlmostServiceBus.Host.csproj").Resource;

        Assert.Single(resource.Annotations.OfType<OtlpExporterAnnotation>());
    }
}
