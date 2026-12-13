<img width="2013" height="1421" alt="image" src="https://github.com/user-attachments/assets/65a33f77-94c3-4ff8-8124-9172c5778fdc" />


# AlmostServiceBus

A local Azure Service Bus emulator compatible with the official Azure SDKs for .NET (`Azure.Messaging.ServiceBus`), Python, Node.js and Java, and with MassTransit, Wolverine, and NServiceBus. Every SDK and framework listed is exercised against the emulator in CI — see [Compatibility](#compatibility).

AlmostServiceBus is flexible in how you run it:

- **Embedded in your test suite** — runs in-process with per-test namespace isolation, so your integration tests run in parallel without interfering with each other
- **Standalone for local dev** — run as a dotnet tool or via Aspire, and point your app at it, just like the real thing
- **In a container** — ships with a Dockerfile; run it standalone or alongside your app in Docker Compose, with automatic container-host detection

## Features

- **No required infrastructure** — runs in-process or as a CLI tool with no SQL Server and no container needed (Docker is available if you want it)
- **Namespace isolation** —  `SharedAccessKeyName` can be passed an arbitrary value which will create an isolated namespace.
- **Full AMQP 1.0 protocol** via AMQPNetLite — no HTTP polling or fakes
- **AMQP over WebSockets** — `ServiceBusTransportType.AmqpWebSockets` works on the same port as plain AMQP (`ws://localhost:5672/$servicebus/websocket/`); see [AMQP over WebSockets](#amqp-over-websockets)
- **Queues** with PeekLock, dead-lettering, duplicate detection, and max delivery count
- **Topics & Subscriptions** with SQL and correlation filters, forwarding, fan-out
- **Sessions** (FIFO) with session locking, next-available-session, isolated delivery, session state, and session listing (`GetMessageSessionsAsync` / `listMessageSessions` / `listSessions` / `list_queue_sessions`)
- **Entity status** — `Active`, `Disabled`, `SendDisabled` and `ReceiveDisabled` on queues, topics and subscriptions, enforced with the same `MessagingEntityDisabled` errors as Azure
- **Scheduled messages** with enqueue-time semantics
- **AMQP transactions** — `System.Transactions.TransactionScope` works end-to-end, including cross-entity transactions (`EnableCrossEntityTransactions`); commit applies all operations atomically, rollback applies none
- **Batch message support** — correctly decodes Azure SDK `ServiceBusMessageBatch` transfers
- **Management API** — Atom XML REST API for queue/topic/subscription CRUD
- **Plaintext, MS-emulator compatible** — clients connect with `UseDevelopmentEmulator=true`, the same flag used with Microsoft's official Service Bus emulator. No TLS or dev cert needed for .NET. For the Node.js/Java/Python admin clients that require HTTPS, an **opt-in** TLS admin endpoint (port 5301, enabled with `--AdminTlsEnabled true`) is available with a generate-once CA or a certificate you supply.
- **Container-ready** — ships with a Dockerfile and auto-detects when it runs in a container: binds `0.0.0.0`, advertises its container hostname, and maps it (plus configurable aliases via `ASB_HOST`) to the `default` namespace
- **Vue diagnostic dashboard** on port 15672, with a live cross-namespace Metrics page: five-minute charts of message rates, queue depth, connections and links
- **OpenTelemetry** — broker spans (send, publish, deliver, settle, management, transactions) that join the client's trace through the message's `Diagnostic-Id`, and metrics (message counts, connections, links, queue depth). Shown in the Aspire dashboard out of the box; see [OpenTelemetry](#opentelemetry)


## Installation

Available as NuGet packages:

```bash
# CLI tool — quickest way to get started
dotnet tool install --global AlmostServiceBus.Tool

# Core emulator (standalone or embedded)
dotnet add package AlmostServiceBus

# Test host with per-test namespace isolation
dotnet add package AlmostServiceBus.TestHost

# Aspire integration
dotnet add package AlmostServiceBus.Aspire.Hosting
```

## Quick Start

### Run standalone

```bash
# If installed as a global tool:
almost-servicebus
```

Connection string:
```
Endpoint=sb://localhost:5672;SharedAccessKeyName=<my-namespace>;SharedAccessKey=emulator;UseDevelopmentEmulator=true
```
*Note: using "RootManageSharedAccessKey" as the SharedAccessKeyName will map to the 'default' namespace.*

### Run with Docker

The emulator ships as a container image. Build it with the helper script and run it, exposing the
AMQP (5672), admin HTTP (5300), admin HTTPS (5301), and dashboard (15672) ports:

```bash
./docker/build-docker.sh              # builds almostservicebus:local
docker run --rm -p 5672:5672 -p 5300:5300 -p 5301:5301 -p 15672:15672 almostservicebus:local
```

From the host, connect to `localhost:5672` exactly as with the standalone tool. The emulator also
auto-detects when it runs in a container (binds `0.0.0.0`, advertises its container hostname), so
another container on the same network can reach it by service name.

See [`docker/README.md`](docker/README.md) for build details, prerequisites, Docker Compose, and
configuration (`ASB_HOST` and friends).

### Integration tests (in-process)

Add `AlmostServiceBus.TestHost` to your test project and use `ServiceBusEmulatorFixture`:

```csharp
var fixture = new ServiceBusEmulatorFixture();
await fixture.StartAsync();

var client = new ServiceBusClient(fixture.ConnectionString, new ServiceBusClientOptions
{
    TransportType = ServiceBusTransportType.AmqpTcp,
    CustomEndpointAddress = new Uri($"sb://localhost:{fixture.PublicPort}")
});

// Use client normally...
await fixture.DisposeAsync();
```

Each fixture gets a unique namespace, so tests run in parallel without interference.

### Aspire integration

Add `AlmostServiceBus.Aspire.Hosting` to your Aspire host project:

```csharp
var builder = DistributedApplication.CreateBuilder(args);
var serviceBus = builder.AddServiceBusEmulator("servicebus");
```

`WithReference(serviceBus)` works from projects and containers alike. The connection string's host
resolves per consumer: projects get `localhost`, containers get Aspire's container tunnel host
(`aspire.dev.internal`), or `host.docker.internal` if the tunnel is turned off
(`ASPIRE_ENABLE_CONTAINER_TUNNEL=false`). The emulator still listens on loopback only, because the
tunnel connects to it over loopback. If containers can't reach it without the tunnel (native Docker
on Linux, for example), widen the bind address with `.WithEnvironment("ASB_BIND_HOST", "0.0.0.0")`.

Need the HTTPS admin endpoint (for the Node.js/Python/Java admin SDKs)? Chain `WithAdminTls()`. It
enables the endpoint and serves it with the **ASP.NET Core HTTPS development certificate** — the same
cert Aspire uses for its own HTTPS endpoints — so there is nothing extra to generate:

```csharp
var serviceBus = builder.AddServiceBusEmulator("servicebus")
    .WithAdminTls();                       // HTTPS admin on port 5301, using the dev cert
```

`WithAdminTls` exports the dev cert (`dotnet dev-certs https`), registers an `https` endpoint, and
passes the cert to the emulator. Options:

- `WithAdminTls(port: 443)` — bind a different port (the Java admin SDK only reaches the endpoint on 443).
- `WithAdminTls(certPath: "cert.pfx", certPassword: "…")` — serve your own certificate instead of the dev cert.

The dev cert's SAN is `localhost`, so connect as `localhost`. .NET needs nothing further (it uses the
plaintext admin port). Node.js/Python/Java clients still trust the emitted CA once — see the
[HTTPS admin endpoint](#https-admin-endpoint-nodejs-java-python) section. If the export fails, run
`dotnet dev-certs https --trust` to create the dev cert.

The emulator sends its traces and metrics to the Aspire dashboard (the resource gets Aspire's
`OTEL_EXPORTER_OTLP_*` settings), so its spans show inside your services' traces. See
[OpenTelemetry](#opentelemetry).

## When to Use (and When Not To)

**Good fit:**
- **Integration tests** — per-test namespace isolation means your tests run in parallel without interfering. No Docker, no SQL Server, sub-second startup.
- **Local development** — `almost-servicebus` and go. Point your app at `localhost:5672` and iterate without an Azure subscription.
- **CI pipelines** — no Docker-in-Docker, no container orchestration. Just `dotnet tool install` and run.
- **Aspire apps** — drop-in `AddServiceBusEmulator()` resource, works like the real thing.

**Not a good fit:**
- **Performance/load testing** — this is an in-memory emulator, not a distributed broker. Backpressure and throughput characteristics don't match real ASB.
- **Production** — this should go without saying, but: don't.

**Framework coverage:** MassTransit has the deepest testing (runs against MassTransit's own ASB test suite). Wolverine and NServiceBus have conformance-level coverage. Contributions for additional framework tests, fixes, and new framework support are welcome.


## Architecture

```
Client (Azure SDK / MassTransit / Wolverine / NServiceBus)
UseDevelopmentEmulator=true in the connection string
    │
    ▼
TcpMultiplexer (port 5672, plaintext) ─── first-byte sniffing
    ├── 0x41 (AMQP)  → plain AMQP backend
    ├── GET /$servicebus/websocket/ upgrade → WebSocket payload → plain AMQP backend
    └── other HTTP    → plain HTTP backend
    │
    ├── AMQPNetLite + EmulatorContainer (message send/receive)
    └── Kestrel (management API + dashboard)
    │
    ▼
NamespaceRegistry (shared in-memory broker)
    ├── QueueEntity (channels, pending locks, DLQ)
    ├── TopicEntity → SubscriptionEntity (filters, forwarding)
    └── SessionManager (per-queue session partitioning)
```

The emulator is plaintext-only and compatible with Microsoft's official
Service Bus emulator: clients use the same `UseDevelopmentEmulator=true`
connection-string flag, which makes `Azure.Messaging.ServiceBus` use plain
AMQP for data and plain HTTP for admin.

The emulator uses AMQPNetLite as the AMQP server (Microsoft.Azure.Amqp's server API is internal). A custom `EmulatorContainer` (replacing AMQPNetLite's `ContainerHost`) handles delivery tag rewriting, batch message decoding, and transaction coordinator links (a server-side coordinator buffers transactional work and applies it on commit). Message delivery uses channel-based waiting for instant wake-up on enqueue.

## Compatibility

Everything in these tables runs against the emulator in CI on every commit, so the claims below are only as strong as the linked suites.

### Client SDKs

| SDK | Data plane | Management plane | Verified by |
|-----|------------|------------------|-------------|
| .NET `Azure.Messaging.ServiceBus` | **Full** — PeekLock, sessions, scheduled messages, processors, batch sends, transactions | **Full** — `ServiceBusAdministrationClient` honours `UseDevelopmentEmulator=true` (plain HTTP on 5300) | Internal suites + the framework suites below |
| Python `azure-servicebus` (pyamqp) | **Smoke-tested** — send/receive, properties, peek, lock renewal, abandon, dead-letter, sessions + state, topics, scheduled | **Full** — `ServiceBusAdministrationClient` over the opt-in TLS admin endpoint (5301)¹, or REST | [`tests/client-sdk-smoke/python`](tests/client-sdk-smoke) |
| Node.js `@azure/service-bus` (rhea) | **Smoke-tested** — same scenario | **Full** — `ServiceBusAdministrationClient` 7.10.0+ honours `UseDevelopmentEmulator=true` (plain HTTP on 5300); older versions need the opt-in TLS admin endpoint (5301)¹ | [`tests/client-sdk-smoke/node`](tests/client-sdk-smoke) |
| Java `azure-messaging-servicebus` (proton-j) | **Smoke-tested** — same scenario | **Full** — via the SDK `ServiceBusAdministrationClient`, which only reaches the emulator when the TLS admin endpoint is bound on port 443² | [`tests/client-sdk-smoke/java`](tests/client-sdk-smoke) |

¹ The Python and Java admin clients (and Node.js before `@azure/service-bus` 7.10.0) only speak HTTPS. The emulator (like Microsoft's) is plaintext on the data plane, and the HTTPS admin endpoint is **off by default** — you must opt in with **`--AdminTlsEnabled true`** to bind the **HTTPS admin endpoint on port 5301** and generate a CA (see [HTTPS admin endpoint](#https-admin-endpoint-nodejs-java-python)). Once enabled, the **Python** `ServiceBusAdministrationClient` (and Node.js before 7.10.0) works directly against `https://localhost:5301` after it trusts the generated (or your own) CA — CI exercises full queue/topic/subscription/rule CRUD over TLS for Python, and over plain HTTP on 5300 for Node.js 7.10.0+. Without opting in, create entities through the Atom XML REST API on port 5300 directly — the smoke tests show how — or from .NET. The Atom XML the emulator emits is verified to parse in the Java and Node.js SDKs.

² The **Java** `ServiceBusAdministrationClient` strips the endpoint port and always dials the host on **443**, so the SDK admin client only reaches the emulator when the TLS admin endpoint is bound on port 443 (`--AdminTlsPort 443`, portless connection string). Its admin test therefore runs the SDK admin client against port 443 — see [`certs/java.md`](certs/java.md).

### Frameworks

| Framework | Status | Notes |
|-----------|--------|-------|
| MassTransit | **Full** | Tested against MassTransit's own ASB test suite |
| Wolverine | **High** | 149/155 tests pass; tracking correlation edge cases excluded |
| NServiceBus | **Partial** | AMQP transactions now supported (no longer requires `ReceiveOnly` transport mode) |

## Test Results

| Suite | Passed | Total |
|-------|--------|-------|
| Internal unit + integration | 207 | 207 |
| Conformance (emulator) | 34 | 34 |
| MassTransit ASB test suite | 26 | 27 |
| Wolverine ASB test suite | 149 | 155 |

## Configuration

| CLI argument | Default | Description |
|-------------|---------|-------------|
| `--Port` | 5672 | Main public port (plain AMQP, AMQP over WebSockets and plain HTTP, multiplexed) |
| `--DashboardPort` | 15672 | Vue dashboard port (0 to disable) |
| `--AdminTlsEnabled` | `false` | Opt-in switch for the HTTPS admin endpoint. When `false` (default) no TLS listener is bound and no certificate is generated. Set to `true` to enable it. |
| `--AdminTlsPort` | 5301 | HTTPS admin port for clients that hard-code TLS (Node.js/Java/Python). Only used when `--AdminTlsEnabled true`; `0` also disables it. |
| `--AdminTlsCertDir` | `<app>/certs` | Directory where the emulator writes/reads its TLS material (CA, server PFX, Java truststore). Mount a volume here to keep the CA stable across restarts. |
| `--AdminTlsCertPath` | — | Path to your own certificate: a PKCS#12/PFX file, or a PEM certificate (pair with `--AdminTlsKeyPath`). |
| `--AdminTlsKeyPath` | — | Path to a PEM private key, when `--AdminTlsCertPath` points at a PEM certificate. |
| `--AdminTlsCertPassword` | — | Password for the supplied PFX (file or base64). |
| `--AdminTlsCertBase64` | — | Base64-encoded PFX, for supplying a certificate via configuration/env var (see Docker). |
| `--AdminTlsHosts` | — | Extra comma/space-separated hostnames/IPs to add to the auto-generated certificate's SANs. |
| `--OtlpEndpoint` | — | Export traces and metrics over OTLP to this URL. The standard `OTEL_EXPORTER_OTLP_ENDPOINT` variable does the same. Off when neither is set. |
| `--OtlpProtocol` | `grpc` | `grpc` or `http/protobuf` (give the base URL; `/v1/traces` and `/v1/metrics` are added). |

Additional ports bound automatically:
- **5300** — admin HTTP, the port `Azure.Messaging.ServiceBus` uses for management when `UseDevelopmentEmulator=true`
- **5301** — admin HTTPS, for the Node.js/Java/Python admin clients that only speak TLS, **only when `--AdminTlsEnabled true`** (see [HTTPS admin endpoint](#https-admin-endpoint-nodejs-java-python))

### Environment variables

Mostly useful when running in a container. All are optional.

| Variable | Default | Description |
|----------|---------|-------------|
| `ASB_HOST` | container hostname (in a container), else `localhost` | The host clients use to reach the emulator (for example a Docker service name). Advertised as the public host and treated as the `default` namespace, so `RootManageSharedAccessKey` resolves to `default`. |
| `ASB_BIND_HOST` | `0.0.0.0` (in a container), else `localhost` | Network interface every listener (AMQP/HTTP port, 5300, 5301 and the dashboard) binds to. Outside a container the emulator is reachable from this machine only; set `0.0.0.0` to accept connections from other machines or from containers via `host.docker.internal`. |
| `ASB_DEFAULT_NAMESPACE_HOSTS` | — | Extra comma/space-separated hostnames that should also map to the `default` namespace. |
| `ASB_RUNNING_IN_CONTAINER` | — | Set to `true` to force container mode when the standard `DOTNET_RUNNING_IN_CONTAINER` flag isn't present (for example on a non–.NET base image). |

`DOTNET_RUNNING_IN_CONTAINER=true` is set automatically by Microsoft's official .NET base images, so container mode is usually detected without any configuration. Loopback addresses (`localhost`, `127.0.0.1`, `0.0.0.0`, `::1`) and `host.docker.internal` always map to the `default` namespace.

## AMQP over WebSockets

Clients that set the WebSocket transport (`ServiceBusTransportType.AmqpWebSockets` in .NET) reach
the emulator on its **normal public port**. There is no extra listener. With
`UseDevelopmentEmulator=true` the SDK dials `ws://<host>:<port>/$servicebus/websocket/` (plain
`ws://`, sub-protocol `AMQPWSB10`), the multiplexer accepts the upgrade, and the WebSocket payload is
handled exactly like a plain AMQP connection, so every feature that works over TCP works here.

The port comes from the connection string's `Endpoint`, so **keep the port in it**
(`Endpoint=sb://localhost:5672;…`, as the emulator prints). Without one, a WebSocket client dials
port 80.

| SDK | How to use it | Verified by |
|-----|---------------|-------------|
| .NET `Azure.Messaging.ServiceBus` | `new ServiceBusClient(cs, new ServiceBusClientOptions { TransportType = ServiceBusTransportType.AmqpWebSockets })` | `WebSocketTransportTests` (queues, batches, processor, sessions, topics, `$management` operations, transactions) |
| Python `azure-servicebus` | `transport_type=TransportType.AmqpOverWebsocket, custom_endpoint_address="sb://localhost:5672"`. pyamqp drops the `Endpoint` port for WebSockets, so it needs the custom endpoint; install `websocket-client` too. | `ASB_TRANSPORT=websockets python smoke.py` in CI |
| Node.js `@azure/service-bus` | `webSocketOptions: { webSocket: PlainWebSocket }`, where `PlainWebSocket` extends the `ws` package's `WebSocket` and replaces `wss:` with `ws:` in the URL. `@azure/core-amqp` always builds a `wss://` URL, even with `UseDevelopmentEmulator=true`. See [`transport.mjs`](tests/client-sdk-smoke/node/transport.mjs). | `ASB_TRANSPORT=websockets node smoke.mjs` and `concurrent-connections.mjs` in CI |
| Java `azure-messaging-servicebus` | **Not supported.** The Java SDK always puts TLS under its WebSocket layer, and the emulator's data plane is plaintext. Use `AmqpTransportType.AMQP`. | — |

## HTTPS admin endpoint (Node.js, Java, Python)

The data plane is always plain AMQP (`UseDevelopmentEmulator=true`), and the .NET
`ServiceBusAdministrationClient` uses plain HTTP on port 5300 — so .NET needs no certificates. The
Node.js, Java and Python **admin** clients only speak HTTPS, so the emulator can also expose an HTTPS
admin endpoint on **port 5301**. It is **opt-in** — enable it with `--AdminTlsEnabled true` (or
`AdminTlsEnabled=true`); by default no TLS listener is bound and no certificate is generated.

When enabled, on first start it generates a local development CA and server certificate (reused on
every later start, so you trust the CA **once**) and writes three files to the cert directory:

| File | Purpose |
|------|---------|
| `emulator-ca.crt` | PEM CA — for Node.js, Python and curl |
| `emulator-truststore.p12` | PKCS#12 truststore (password `changeit`) — for Java |
| `emulator-admin.pfx` | server certificate used by the emulator itself |

Point your admin client at `https://localhost:5301`, trust the CA, and create entities as usual. You
can also **bring your own certificate** (`--AdminTlsCertPath`, `--AdminTlsKeyPath`,
`--AdminTlsCertPassword`, or `--AdminTlsCertBase64`). Leave `--AdminTlsEnabled` unset (the default)
to keep TLS off entirely.

Using **Aspire**? Call `.WithAdminTls()` on the emulator resource to enable this endpoint and serve
it with the ASP.NET Core dev cert automatically — see [Aspire integration](#aspire-integration).

Per-language trust setup lives in its own guide — [Node.js](certs/nodejs.md),
[Python](certs/python.md), [Java](certs/java.md) (note: the Java SDK admin client only works on port
443) and [.NET](certs/dotnet.md). **See [`certs/README.md`](certs/README.md)** for what the emulator
generates, bring-your-own-certificate instructions, and the full list of certificate options.

## OpenTelemetry

The broker emits traces and metrics through an `ActivitySource` and a `Meter`, both named
`AlmostServiceBus`, using only `System.Diagnostics`: nothing to install in the core package, and
next to no cost while nothing listens.

- **Traces.** `send`, `publish` (topic fan-out), `deliver`, settle (`complete`, `abandon`, `defer`,
  `dead_letter`, `release`), `$management` and HTTP management operations, and transaction
  `declare`/`commit`/`rollback`. Spans follow the OpenTelemetry messaging conventions
  (`messaging.system` = `servicebus`) and are parented on the trace context the client put on the
  message (the Azure SDK's `Diagnostic-Id`, or `traceparent`), so they sit inside the client's trace.
- **Metrics.** `almostservicebus.messages.{sent,delivered,completed,abandoned,released,deferred,dead_lettered,expired}`,
  `almostservicebus.connections.active`, `almostservicebus.links.active` and the
  `almostservicebus.queue.depth` gauge (active, deferred and dead-lettered messages per entity).

Where it goes:

- **Aspire**: to the dashboard, automatically.
- **CLI tool / Docker**: set `OTEL_EXPORTER_OTLP_ENDPOINT` (and the other standard `OTEL_*`
  variables), or pass `--OtlpEndpoint http://localhost:4317`.
- **In-process** (`AlmostServiceBus.TestHost`): add the source and meter to your own pipeline,
  `.WithTracing(t => t.AddSource(AlmostServiceBusDiagnostics.SourceName))` and
  `.WithMetrics(m => m.AddMeter(AlmostServiceBusDiagnostics.SourceName))`.

Every span, attribute and instrument is listed in [docs/opentelemetry.md](docs/opentelemetry.md).

## Known Limitations

- **Wolverine tracking** — `tracking_correlation_id_on_everything` compliance tests time out. Standalone tests confirm correct AMQP behavior; the timeout is caused by Wolverine's internal handler pipeline, not the emulator. See `tests/ms-emulator-comparison/` for a harness to verify against Microsoft's official emulator.

## Development

```bash
# Run all tests
dotnet test AlmostServiceBus.sln --filter "FullyQualifiedName!~RealAsbConformanceTests"

# Run conformance tests against real Azure Service Bus. The connection string comes from the
# ASB_CONNECTION_STRING environment variable, or else from user secrets:
#   dotnet user-secrets set ASB_CONNECTION_STRING "Endpoint=sb://..." --id almostservicebus-conformance
dotnet test tests/AlmostServiceBus.Conformance.Tests \
  --filter "FullyQualifiedName~RealAsbConformanceTests"

# Run Wolverine tests (emulator must be running on port 5673)
dotnet run --project src/AlmostServiceBus.Host -- --Port 5673 --DashboardPort 0 &
dotnet test external/wolverine/src/Transports/Azure/Wolverine.AzureServiceBus.Tests -f net10.0

# Compare against Microsoft's official emulator
cd tests/ms-emulator-comparison && ./run-wolverine-against-ms-emulator.sh
```

## License

See [LICENSE](LICENSE) for details.
