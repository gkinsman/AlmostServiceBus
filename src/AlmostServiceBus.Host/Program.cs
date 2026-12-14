using AlmostServiceBus.Core.Amqp;
using AlmostServiceBus.Core.Broker;
using AlmostServiceBus.Core.Dashboard;
using AlmostServiceBus.Core.Hosting;
using AlmostServiceBus.Core.Management;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Vite.AspNetCore;

// The startup banner uses Unicode box-drawing/block characters. Force UTF-8 output
// so they render correctly when stdout is captured (e.g. by Aspire), instead of the
// Windows OEM code page which mangles them into '�' replacement characters.
try { Console.OutputEncoding = System.Text.Encoding.UTF8; } catch { /* no console attached */ }

// Enable AMQPNetLite frame tracing for diagnostic builds. Set TRACE_AMQP=1 env var.
if (Environment.GetEnvironmentVariable("TRACE_AMQP") == "1")
{
    Console.Error.WriteLine("[TRACE] Enabling AMQP frame tracing");
    Amqp.Trace.TraceLevel = Amqp.TraceLevel.Frame;
    Amqp.Trace.TraceListener = (level, format, args) =>
    {
        try
        {
            var line = args != null && args.Length > 0 ? string.Format(format, args) : format;
            Console.Error.WriteLine($"[AMQP] {line}");
        }
        catch (Exception ex) { Console.Error.WriteLine($"[AMQP-TRACE-ERR] {ex.Message}"); }
    };
}

// ── Management API server (behind the TCP multiplexer) ──

var mgmtBuilder = WebApplication.CreateBuilder(args);
mgmtBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
mgmtBuilder.Logging.AddFilter("Microsoft.Hosting.Lifetime", LogLevel.Warning);

// Wire up logging for AMQP components (not DI-managed)
AmqpLog.Factory = LoggerFactory.Create(b => b
    .SetMinimumLevel(mgmtBuilder.Configuration.GetValue("Logging:LogLevel:AlmostServiceBus.Amqp", LogLevel.Warning))
    .AddConsole());

// OpenTelemetry: OTLP export of the broker's traces and metrics, when an endpoint is configured
// (OTEL_EXPORTER_OTLP_ENDPOINT, set by Aspire, or --OtlpEndpoint). Registered on this host, but
// the listeners are process-wide, so the AMQP broker is covered too.
var otlpEndpoint = mgmtBuilder.AddEmulatorTelemetry();

var publicPort = mgmtBuilder.Configuration.GetValue("Port", 5672);
var dashboardPort = mgmtBuilder.Configuration.GetValue("DashboardPort", 15672);
var publicHost = EmulatorNetwork.GetPublicHost();
var bindHost = EmulatorNetwork.GetBindHost();
var bindAddress = EmulatorNetwork.GetBindAddress();
// Microsoft emulator compatibility: admin HTTP on port 5300.
const int mgmtApiPort = 5300;
// TLS admin endpoint for clients that hard-code HTTPS (Node/Java/Python). Opt-in: off unless
// AdminTlsEnabled is set. When enabled, no cert exists yet, one is generated on first start.
var adminTlsEnabled = mgmtBuilder.Configuration.GetValue("AdminTlsEnabled", false);
var adminTlsPort = mgmtBuilder.Configuration.GetValue("AdminTlsPort", 5301);
var adminTlsCertDir = mgmtBuilder.Configuration.GetValue<string?>("AdminTlsCertDir")
    ?? Path.Combine(AppContext.BaseDirectory, "certs");
var connStr = $"Endpoint=sb://{publicHost}:{publicPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=emulator;UseDevelopmentEmulator=true";
var internalHttpPort = EmulatorInfrastructure.GetFreePort();
var internalAmqpPort = EmulatorInfrastructure.GetFreePort();

var eventBus = new MessageEventBus();
var registry = new NamespaceRegistry(eventBus);

EmulatorCertificate.CertificateBundle? tlsBundle = null;
if (adminTlsEnabled && adminTlsPort > 0)
{
    var certPath = mgmtBuilder.Configuration.GetValue<string?>("AdminTlsCertPath");
    var keyPath = mgmtBuilder.Configuration.GetValue<string?>("AdminTlsKeyPath");
    var certPassword = mgmtBuilder.Configuration.GetValue<string?>("AdminTlsCertPassword");
    var certBase64 = mgmtBuilder.Configuration.GetValue<string?>("AdminTlsCertBase64");

    if (!string.IsNullOrWhiteSpace(certBase64) || !string.IsNullOrWhiteSpace(certPath))
    {
        tlsBundle = EmulatorCertificate.FromUserCertificate(adminTlsCertDir, certPath, keyPath, certPassword, certBase64);
    }
    else
    {
        var sanHosts = new List<string> { publicHost };
        var extraHosts = mgmtBuilder.Configuration.GetValue<string?>("AdminTlsHosts");
        if (!string.IsNullOrWhiteSpace(extraHosts))
            sanHosts.AddRange(extraHosts.Split([',', ';', ' '], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));

        tlsBundle = EmulatorCertificate.GetOrCreate(adminTlsCertDir, sanHosts);
    }
}

mgmtBuilder.WebHost.ConfigureKestrel(k =>
{
    k.ListenLocalhost(internalHttpPort);
    if (tlsBundle is not null)
        Listen(k, adminTlsPort, lo => lo.UseHttps(tlsBundle.ServerCertificate));
});

// Created before the management API, which reports its scheduled message counts.
var defaultContext = registry.GetOrCreate("default");
var scheduledProcessor = new ScheduledMessageProcessor(defaultContext);
scheduledProcessor.StartBackground(TimeSpan.FromMilliseconds(500));
var expiryProcessor = new MessageExpiryProcessor(registry);
expiryProcessor.StartBackground(TimeSpan.FromSeconds(1));

var mgmtApp = mgmtBuilder.Build();
mgmtApp.MapServiceBusManagementApi(registry, scheduledProcessor);
await mgmtApp.StartAsync();

// ── Dashboard server (separate port, no route conflicts) ──

var dashBuilder = WebApplication.CreateBuilder(new WebApplicationOptions
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory,
});
dashBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
dashBuilder.Logging.AddFilter("Microsoft.Hosting.Lifetime", LogLevel.Warning);
dashBuilder.Services.AddViteServices();
dashBuilder.Services.AddCors();

dashBuilder.WebHost.ConfigureKestrel(k =>
{
    Listen(k, dashboardPort);
});

var dashApp = dashBuilder.Build();

dashApp.UseCors(policy => policy
    .AllowAnyOrigin()
    .AllowAnyMethod()
    .AllowAnyHeader());

if (dashApp.Environment.IsDevelopment())
{
    dashApp.UseViteDevelopmentServer();
}

dashApp.UseStaticFiles();
dashApp.MapDashboardApi(registry, new EmulatorInfo(connStr, publicPort, mgmtApiPort, dashboardPort));
dashApp.MapDashboardSse(eventBus);
dashApp.MapFallbackToFile("index.html");

await dashApp.StartAsync();

// ── AMQP server ──

var amqpServer = new AmqpServer(new AmqpServerOptions { Host = bindHost, Port = internalAmqpPort }, registry, scheduledProcessor);
amqpServer.Start();

// ── Connection multiplexers (plaintext — clients use UseDevelopmentEmulator=true) ──

var multiplexerCts = new CancellationTokenSource();

var multiplexer = new TcpMultiplexer(publicPort, internalAmqpPort, internalHttpPort, bindAddress);
_ = multiplexer.StartAsync(multiplexerCts.Token);

// Microsoft emulator compatibility: admin HTTP on port 5300 (mgmtApiPort declared above)
var mgmtMultiplexer = new TcpMultiplexer(mgmtApiPort, internalAmqpPort, internalHttpPort, bindAddress);
_ = mgmtMultiplexer.StartAsync(multiplexerCts.Token);

// ── Startup banner ──

const string cyan    = "\x1b[36m";
const string magenta = "\x1b[35m";
const string yellow  = "\x1b[33m";
const string green   = "\x1b[32m";
const string dim     = "\x1b[2m";
const string bold    = "\x1b[1m";
const string reset   = "\x1b[0m";

Console.WriteLine();
Console.WriteLine($"{magenta}   █████╗ ██╗     ███╗   ███╗ ██████╗ ███████╗████████╗{reset}");
Console.WriteLine($"{magenta}  ██╔══██╗██║     ████╗ ████║██╔═══██╗██╔════╝╚══██╔══╝{reset}");
Console.WriteLine($"{magenta}  ███████║██║     ██╔████╔██║██║   ██║███████╗   ██║   {reset}");
Console.WriteLine($"{cyan}  ██╔══██║██║     ██║╚██╔╝██║██║   ██║╚════██║   ██║   {reset}");
Console.WriteLine($"{cyan}  ██║  ██║███████╗██║ ╚═╝ ██║╚██████╔╝███████║   ██║   {reset}");
Console.WriteLine($"{cyan}  ╚═╝  ╚═╝╚══════╝╚═╝     ╚═╝ ╚═════╝ ╚══════╝   ╚═╝   {reset}");
Console.WriteLine($"{bold}        S E R V I C E   B U S   E M U L A T O R{reset}");
Console.WriteLine();

// Prints a boxed connection string for the given endpoint port under a titled frame.
void Listen(KestrelServerOptions k, int port, Action<ListenOptions>? configure = null)
{
    // ListenLocalhost covers IPv4 and IPv6 loopback but refuses port 0 (pick a free port).
    if (bindAddress.Equals(System.Net.IPAddress.Loopback) && port > 0)
        k.ListenLocalhost(port, configure ?? (_ => { }));
    else
        k.Listen(bindAddress, port, configure ?? (_ => { }));
}

void PrintConnStringBox(string title, int port)
{
    var cs = $"Endpoint=sb://{publicHost}:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=emulator;UseDevelopmentEmulator=true";
    var inner = cs.Length + 2;
    var label = $" {title} ";
    var topFill = new string('─', inner - label.Length - 1);
    var botFill = new string('─', inner);
    var padRight = new string(' ', inner - cs.Length - 1);
    Console.WriteLine($"  {dim}┌─{label}{topFill}┐{reset}");
    Console.WriteLine($"  {dim}│{reset} Endpoint=sb://{publicHost}:{yellow}{port}{reset};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=emulator;UseDevelopmentEmulator=true{padRight}{dim}│{reset}");
    Console.WriteLine($"  {dim}└{botFill}┘{reset}");
}

// ── Service Bus client ──
Console.WriteLine($"  {bold}Service Bus client{reset} {dim}— AMQP data plane{reset}");
Console.WriteLine($"  {green}●{reset} {publicHost}:{yellow}{publicPort}{reset} {dim}(AMQP){reset}");
Console.WriteLine();
PrintConnStringBox("connection string", publicPort);
Console.WriteLine();

// ── Service Bus admin ──
Console.WriteLine($"  {bold}Service Bus admin{reset} {dim}— entity management{reset}");
Console.WriteLine();

// Plaintext (HTTP) — the default admin endpoint, best for .NET.
Console.WriteLine($"  {green}●{reset} {bold}HTTP{reset}  {dim}plaintext, no cert — recommended for .NET{reset}");
PrintConnStringBox("HTTP admin", mgmtApiPort);

if (tlsBundle is not null)
{
    // TLS (HTTPS) — for clients that hard-code HTTPS (Node/Java/Python).
    Console.WriteLine();
    Console.WriteLine($"  {yellow}●{reset} {bold}HTTPS{reset} {dim}TLS — required by Node / Python / Java admin clients{reset}");
    PrintConnStringBox("HTTPS admin", adminTlsPort);
    Console.WriteLine();

    var caPath = Path.GetFullPath(tlsBundle.CaCertPath);
    var trustStorePath = Path.GetFullPath(tlsBundle.TrustStorePath);
    var certSource = tlsBundle.UserSupplied ? "supplied certificate" : "auto-generated CA";
    Console.WriteLine($"    {dim}Trust the {certSource} once so HTTPS clients accept the endpoint:{reset}");
    Console.WriteLine($"    {dim}Node   {reset} NODE_EXTRA_CA_CERTS={caPath}");
    Console.WriteLine($"    {dim}Python {reset} connection_verify=\"{caPath}\"");
    Console.WriteLine($"    {dim}Java   {reset} -Djavax.net.ssl.trustStore={trustStorePath} -Djavax.net.ssl.trustStorePassword={tlsBundle.TrustStorePassword}");
}
Console.WriteLine();

// ── Dashboard ──
if (dashboardPort > 0)
{
    Console.WriteLine($"  {bold}Dashboard{reset} {dim}— diagnostics UI{reset}");
    Console.WriteLine($"  {green}●{reset} {cyan}http://{publicHost}:{dashboardPort}{reset}");
    Console.WriteLine();
}

// ── Telemetry ──
if (otlpEndpoint is not null)
{
    Console.WriteLine($"  {bold}Telemetry{reset} {dim}— OpenTelemetry traces and metrics (OTLP){reset}");
    Console.WriteLine($"  {green}●{reset} {otlpEndpoint}");
    Console.WriteLine();
}

Console.WriteLine($"  {dim}press Ctrl+C to shut down{reset}");
Console.WriteLine();

// Block until Ctrl+C or process exit, then shut everything down quickly
var shutdownCts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; shutdownCts.Cancel(); };
AppDomain.CurrentDomain.ProcessExit += (_, _) => { shutdownCts.Cancel(); };
// SIGTERM never reaches ProcessExit: each WebApplication's ConsoleLifetime cancels the signal and
// only requests a stop, which nothing awaits since the apps are started with StartAsync. Aspire
// stops resources with SIGTERM on Linux and macOS, so ignoring it left the emulator running.
mgmtApp.Lifetime.ApplicationStopping.Register(shutdownCts.Cancel);
dashApp.Lifetime.ApplicationStopping.Register(shutdownCts.Cancel);

try { await Task.Delay(Timeout.Infinite, shutdownCts.Token); } catch (OperationCanceledException) { }

Console.WriteLine("Shutting down...");
multiplexerCts.Cancel();
scheduledProcessor.Dispose();
expiryProcessor.Dispose();
amqpServer.Stop();

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
await Task.WhenAll(
    mgmtApp.StopAsync(timeout.Token),
    dashApp.StopAsync(timeout.Token)
);
EmulatorTelemetry.Flush(mgmtApp.Services, TimeSpan.FromSeconds(1));
