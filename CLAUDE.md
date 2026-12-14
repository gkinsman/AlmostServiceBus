# Azure Service Bus Emulator — Session Handoff

## What This Is

A from-scratch Azure Service Bus emulator that runs locally, compatible with the real Azure SDK (`Azure.Messaging.ServiceBus`), MassTransit, Wolverine, and NServiceBus. Includes a Vue diagnostic dashboard and Aspire integration.

## Architecture

```
Client (Azure SDK / MassTransit / etc.) — UseDevelopmentEmulator=true
    |
Port 5672 (public AMQP/HTTP), Port 5300 (admin HTTP, MS-emulator compat)
    |
TcpMultiplexer (first-byte sniffing — plaintext only)
    ├── 0x41 (AMQP)    → plain AMQP backend
    ├── GET /$servicebus/websocket/ upgrade → WebSocket payload → plain AMQP backend
    └── other HTTP     → plain HTTP backend
    |
┌───────────────────┐    ┌──────────────────┐
│ AMQPNetLite        │    │ Kestrel HTTP      │
│ ConnectionListener │    │ (management API)  │
│ + EmulatorContainer│    │ (dashboard API)   │
└───────────────────┘    └──────────────────┘
         |                        |
    NamespaceRegistry (shared in-memory broker)
```

The emulator is plaintext-only — it matches Microsoft's official Service Bus
emulator, which clients reach via `UseDevelopmentEmulator=true` in the
connection string. That flag tells `Azure.Messaging.ServiceBus` to use plain
AMQP for data and plain HTTP for admin. No TLS, no certificates, no
privileged port binding.

### Key Components

- **TcpMultiplexer** (`src/.../Hosting/TcpMultiplexer.cs`) — single port serves plain AMQP, AMQP over WebSockets and plain HTTP, routed by first-byte sniffing (plus the request line for HTTP). Bound to loopback, it listens on both `127.0.0.1` and `::1`
- **AmqpWebSocketUpgrade** (`src/.../Hosting/AmqpWebSocketUpgrade.cs`) — answers the `/$servicebus/websocket/` upgrade (RFC 6455, sub-protocol `AMQPWSB10`) and exposes the WebSocket as a byte stream (`WebSocketByteStream`) for the multiplexer's AMQP proxy
- **EmulatorContainer** (`src/.../Amqp/EmulatorContainer.cs`) — custom `IContainer` replacing AMQPNetLite's `ContainerHost` (fixes transaction coordinator crash)
- **ReceiverLinkEndpoint** (`src/.../Amqp/ReceiverLinkEndpoint.cs`) — message pump with channel-based delivery (`WaitToReadAsync`), AMQP drain support, credit checking via reflection
- **SessionReceiverLinkEndpoint** (`src/.../Amqp/SessionReceiverLinkEndpoint.cs`) — session-aware variant
- **GuidDeliveryTagHandler** (`src/.../Amqp/GuidDeliveryTagHandler.cs`) — `IHandler` that rewrites 4-byte delivery tags to 16-byte GUIDs (Azure SDK requires this for PeekLock)
- **SessionManager** (`src/.../Broker/SessionManager.cs`) — per-queue session partitioning
- **ManagementLinkEndpoint** (`src/.../Amqp/ManagementLinkEndpoint.cs`) — handles `$management` AMQP operations; rule operations (`add-rule`/`remove-rule`/`enumerate-rules`) live in `RuleManagementHandler`
- **SQL filters and actions** (`src/.../Broker/Sql/`) — Superpower tokenizer + grammars → AST; `SqlBinder` applies Azure's creation-time checks; `SqlEvaluator`/`SqlValues` evaluate lazily with Azure's semantics (missing property = unknown, C# `null` and operator rules, `SqlEvaluationException` → `FilterException`/`RuleActionException` dead-letters). `RuleEntity` compiles once; `SubscriptionEntity.DeliverMessage` makes one copy per matching action rule plus one plain copy
- **ManagementApiEndpoints** (`src/.../Management/ManagementApiEndpoints.cs`) — Atom XML REST API with catch-all routes for slashed entity names
- **Dashboard** (`src/AlmostServiceBus.Dashboard/`) — Vue 3 app on port 15672. `#/metrics` is the cross-namespace Metrics page and `#/metrics/<namespace>` one namespace's (hand-rolled SVG charts, `components/metrics/`), fed by `GET /api/dashboard/metrics[?since=][&namespace=]`: `BrokerMetricsCollector` is one in-process `MeterListener` on the broker's Meter, and `BrokerMetricsSampler` (started by `MapDashboardApi`, stopped with the app) samples it every 2s into a 5-minute ring buffer (overall and per namespace) with server-side rates
- **OpenTelemetry** (`src/.../Diagnostics/`) — `BrokerTelemetry` holds the `AlmostServiceBus` ActivitySource/Meter and helpers; public names live on `AlmostServiceBusDiagnostics`. Settle spans and counters sit in `QueueEntity`'s settle methods (so link and `$management` settlements both count), send in `SenderLinkEndpoint`, deliver in `ReceiverLinkEndpoint.Deliver`, connection/link counts in `GuidDeliveryTagHandler`. Spans parent on the message's `Diagnostic-Id`. Core has no OTel SDK dependency; the Host's `EmulatorTelemetry` adds OTLP export (`OTEL_EXPORTER_OTLP_ENDPOINT` / `--OtlpEndpoint`), and Aspire calls `WithOtlpExporter()`. Telemetry tests filter by their own namespace: listeners are process-wide. See `docs/opentelemetry.md`

### Namespace Isolation

Namespace is extracted from `SharedAccessKeyName` in the connection string (NOT the hostname). `RootManageSharedAccessKey` maps to `"default"` namespace. Any other key name becomes the namespace. This allows GUIDs as namespace identifiers for test isolation.

## Test Results (1529 in-repo + frameworks, 2026-12-12)

| Suite | Passed | Total |
|-------|--------|-------|
| Emulator internal (incl. the 478-case SQL table) | 1229 | 1229 |
| SDK integration (incl. AMQP over WebSockets) | 105 | 105 |
| SDK live | 84 | 84 |
| Conformance (emulator; Azure-gated cases run when a connection string is configured) | 71 | 71 |
| MassTransit integration (in-repo) | 29 | 29 |
| Aspire | 11 | 11 |
| MassTransit own ASB tests (CI filter) | 101 | 101 |
| Wolverine ASB tests (CI filter) | 104 | 104 |
| NServiceBus emulator acceptance tests | 3 | 3 |

NServiceBus `Emulator.AcceptanceTests` need the emulator to own port 5300 as well as the AMQP port: the transport rewrites any `UseDevelopmentEmulator=true` connection string to admin port 5300 (`InjectEmulatorAdminPort`). If 5300 belongs to another process, the installers create the topology there and the publish test fails with `MessagingEntityNotFound`.

## Sessions

### What works
- Session send/receive with FIFO ordering ✅
- Multiple sessions with isolated delivery ✅
- Session locking (one receiver per session) ✅
- Session filter detection on AMQP receiver links ✅
- Next-available-session (`AcceptNextSessionAsync`) ✅ — session ID returned via Source filter-set in AMQP attach response
- Wolverine session tests (3/3 pass) ✅

- `SetSessionStateAsync` / `GetSessionStateAsync` ✅ — now working

## AMQP Batch Messages

Azure SDK's `ServiceBusMessageBatch` sends messages as a single AMQP transfer where the body contains `Data[]` sections, each being a complete AMQP-encoded inner message. The emulator detects this format and decodes individual messages, preserving all properties (Subject, ApplicationProperties, etc.). Verified by 15 dedicated integration tests covering batch+processor, plain AMQP, two-client, and cascading-send scenarios.

## AMQP Transactions

Supported. The emulator runs a server-side transaction coordinator so the Azure
SDK's `TransactionScope` works end-to-end, including cross-entity transactions
(`ServiceBusClientOptions.EnableCrossEntityTransactions = true`).

- **TransactionManager** (`src/.../Broker/Transactions/TransactionManager.cs`) — broker-agnostic. `Declare()` issues a GUID `txn-id`; callers `Enlist` commit/rollback delegates; `Commit` applies them in order, `Rollback` discards. Globally-unique ids mean one flat table spans all connections and entities.
- **TransactionCoordinatorEndpoint** (`src/.../Amqp/TransactionCoordinatorEndpoint.cs`) — accepts the `Coordinator` link (previously rejected) and services `declare`/`discharge`, replying with `Declared`/`Accepted`.
- **Buffering** — `SenderLinkEndpoint` buffers transactional sends (delivery-state is `TransactionalState`), the receiver endpoints buffer transactional settlements. Both echo a transactional disposition; the work applies on commit. On rollback, sends are discarded and uncommitted completes simply let the lock expire (redelivery bumps `DeliveryCount`).
- Verified by `TransactionManagerTests` (unit) and `TransactionTests` (real Azure SDK: commit/rollback, single- and cross-entity).

## Known Gaps

- **Forwarding to a session-required queue** — a topic subscription that auto-forwards to a `RequiresSession` queue makes the emulator reject the *publish* of any message without a `SessionId` (`QueueEntity.Enqueue` throws inside `TopicEntity.Publish`, which also skips the remaining subscriptions). This is why MassTransit's `Sending_a_message_to_a_session` stays excluded in CI: the subscription it leaves behind breaks later `PingMessage` publishers.
- **Wolverine `BufferedSendingAndReceivingCompliance`** — upstream marks it `Flaky` and it is still intermittent here (two of five runs each failed one test), so CI keeps it excluded via `Category!=Flaky`.

## Running

```bash
# Start emulator
cd src/AlmostServiceBus.Host && dotnet run

# Run all tests
dotnet test AlmostServiceBus.sln --filter "FullyQualifiedName!~RealAsbConformanceTests" --verbosity quiet

# Run against real ASB for comparison. The connection string comes from the ASB_CONNECTION_STRING
# environment variable, else user secrets (set once; never commit it):
dotnet user-secrets set ASB_CONNECTION_STRING "Endpoint=sb://..." --id almostservicebus-conformance
dotnet test tests/AlmostServiceBus.Conformance.Tests --filter "FullyQualifiedName~RealAsbConformanceTests"
# SQL filter/action table against the emulator and Azure; ASB_COMPAT_RECORD=1 writes Azure's answers back
dotnet test tests/AlmostServiceBus.Conformance.Tests --filter "FullyQualifiedName~SqlCompatTests"

# Run external framework tests (emulator must be running)
cd external/wolverine && dotnet test src/Transports/Azure/Wolverine.AzureServiceBus.Tests --no-build -f net9.0
cd external/MassTransit && MT_ASB_EMULATOR=1 MT_ASB_KEYNAME=RootManageSharedAccessKey MT_ASB_KEYVALUE=emulator dotnet test tests/MassTransit.Azure.ServiceBus.Core.Tests --no-build
```

## Versioning & Releasing

See [RELEASING.md](RELEASING.md). In short: versions come from `v*` git tags via MinVer (no version numbers in csproj files); add the `CHANGELOG.md` section, tag `main`, push the tag, and CI tests and publishes the four NuGet packages.

## Key Design Decisions

1. **AMQPNetLite not Microsoft.Azure.Amqp** — Microsoft.Azure.Amqp's server-side API is internal/undocumented. AMQPNetLite works but needs workarounds (delivery tags, credit reflection).
2. **Custom IContainer** — replaced `ContainerHost` to handle `Coordinator` targets without crashing.
3. **Plaintext-only, MS-emulator compatible** — no TLS, no dev cert, no privileged ports. Clients connect via `UseDevelopmentEmulator=true`, which makes the Azure SDK speak plain AMQP (port 5672) and plain HTTP (port 5300) — the same wire-level behaviour as Microsoft's official emulator.
4. **Channel-based message pump** — `TryDequeueImmediate` + `WaitToReadAsync` (channel reader). Wakes instantly when a message is enqueued or abandoned. The only micro-delay is 1ms when waiting for AMQP link credit from the client.
5. **Clone() doesn't copy LockToken or SequenceNumber** — each queue assigns fresh values on enqueue. Copying caused R-DUPE in MassTransit.
6. **Link teardown is not settlement** — when AMQPNetLite aborts a link (client detach, session end, connection loss) it synthesises `Released`/`Rejected` outcomes for every unsettled outgoing delivery. `ReceiverLinkEndpoint.IsTeardownOutcome` filters these out (the link is already `IsClosed` when they arrive). Treating them as abandons redelivered in-flight messages to the reconnected consumer (MassTransit `R-DUPE`). Like real ASB, a lost link leaves messages locked until `LockDuration` expires; session messages are reclaimed on the next session accept.
7. **Pending session accepts honour `com.microsoft:timeout`** — for next-available-session the SDK sends its wait budget in the Attach and expects the *service* to time out first. `ServiceBusLinkProcessor.PendingSessionAttach` waits at most that long (capped at 65s) and never sends a frame after the client has closed the link. Sending a late Attach on an ended AMQP session makes the SDK close the whole connection ("The session channel 'N' cannot be found"), taking every other link down with it.
8. **Settlement replies echo the client's outcome type** — `ReceiverLinkEndpoint.SettleWithClientOutcome` answers `Modified`→`Modified`, `Released`→`Released`, `Rejected`→bare `Rejected`, else `Accepted`. AMQPNetLite's `DispositionContext.Complete()` always says `Accepted`, which the Java SDK rejects as an outcome mismatch; a `Rejected` *with an error* is what the .NET SDK treats as a refused settlement, so the dead-letter reply must not carry the client's error map.
9. **Non-.NET clients are the conformance oracle for AMQP edge cases** — `tests/client-sdk-smoke` (Python/Node/Java, run in CI) found: string-keyed AMQP maps (enumerate `Map` entries, never index `Fields` by key), pyamqp restating an identical Flow (AMQPNetLite zeroes credit on a zero delta; `ReceiverLinkEndpoint.CreditShadow` restores it), sender links registered by raw URI address (normalise before the schedule-message registry), AMQPNetLite's `CompleteDrain` replying `drain=false` (rhea waits 200ms for `drain=true`, then detaches the link — on a session receiver that loses the session lock; `ReceiverLinkEndpoint.CompleteDrain` echoes it), and the Java SDK reusing one reply-to address on every connection (request-processor reply links are keyed by connection + reply-to). When touching AMQP framing, run those three scripts, not just the .NET suites.
10. **Only the .NET and Node (7.10.0+) admin clients can reach a plaintext management endpoint** — both honour `UseDevelopmentEmulator=true` and speak plain HTTP to port 5300. The Python and Java admin clients hard-code HTTPS and need the opt-in TLS endpoint (5301 / 443). Corollary: a Node admin connection string with `UseDevelopmentEmulator=true` can never reach 5301 — it gets `socket hang up`.
11. **The proxy gates the server's AMQP header on the client's** — `TcpMultiplexer.ProxyAmqpBidirectional` withholds the backend's `AMQP\0\1\0\0` header (and everything after it) until the client's header has been forwarded. AMQPNetLite pipelines header + `open` right after `sasl-outcome`; rhea (Node) stops parsing at the outcome frame and parks the remainder of the chunk until the next data event, so coalesced bytes deadlock the handshake (`tests/client-sdk-smoke/node/concurrent-connections.mjs` reproduces it). Prefer fixes in our proxy/container layer over vendoring a patched AMQPNetLite: everything the emulator ships — NuGet, dotnet tool, TestHost, Docker — goes through the multiplexer.
12. **A client-sent `released` is not an abandon** — `QueueEntity.Release` re-enqueues at once and un-counts the delivery; only `Abandon` (the SDK's `modified`) waits the 1s redelivery delay and moves towards `MaxDeliveryCount`. The .NET SDK releases messages that land on an idle receiver link (one whose `ReceiveMessagesAsync` returned empty but was never disposed — Wolverine's queue purge leaves one per purged queue). Treating those as abandons made a Wolverine request/reply bounce for seconds and miss its 5s timeout (`correct_scheme_on_reply_uri`). Session links still use `Abandon` for `released`: switching them stalls `MassTransitSessionLoadTests`.
13. **SQL semantics follow the Azure-recorded table** — `tests/shared/sql-compat-cases.json` holds real Azure's answer for 478 filter/action cases (`SqlCaseTableTests` runs it at broker level, `SqlCompatTests` through the SDK and, with a connection string, against Azure; `ASB_COMPAT_RECORD=1` records cases not yet verified, `=all` re-records everything). Change SQL behaviour only with a recorded Azure case: the docs are wrong in places (bare `TRUE` is a syntax error, `NULL = NULL` is true, unprefixed names are user properties, `SET sys.To` loses to a sender-set `To`, doubles print with 15 digits as on .NET Framework). The cases were recorded by a throwaway probe against a real namespace; add new ones with `ASB_COMPAT_RECORD=1`.
14. **AMQP over WebSockets is served by the multiplexer, on the public port** — with `UseDevelopmentEmulator=true` the .NET SDK dials `ws://{Endpoint host}:{Endpoint port}/$servicebus/websocket/` (port 80 if the `Endpoint` has none). The multiplexer reads the HTTP request line; only a `GET` for that path is upgraded (everything read is forwarded unchanged to Kestrel otherwise). After the handshake the WebSocket is a byte stream fed through `ProxyAmqpBidirectional`, so the AMQP header gate (note 11) applies and a backend EOF becomes a WebSocket close. Do not move this into Kestrel: it would bypass that gate. SDK quirks: pyamqp drops the `Endpoint` port for WebSockets (pass `custom_endpoint_address`) and gives the connect 1 s; `@azure/core-amqp` hard-codes `wss://` (pass a `webSocket` constructor that dials `ws://`); Java always layers TLS under WebSockets and can't connect.
15. **The multiplexer also binds `::1` when bound to loopback** — `localhost` resolves to `::1` first, and Windows takes ~2 s to refuse a connect there before clients fall back to IPv4. That was a 2 s tax on every SDK connection, and pyamqp's 1 s WebSocket connect never got through. Binding `::1` is best effort (skipped silently if the port is taken there).
16. **Lock deadlines follow Azure, recorded in `ConformanceTestBase.LockDeadlines.cs`** — renewals move `LockedUntil` strictly forward at millisecond precision (`LockDeadline.Next`). Complete/dead-letter/defer against an expired or unknown lock token throw `MessageLockLostException` (`SessionLockLostException` on session queues), on the link and via `$management` (410), without waiting for the sweep. Abandon after expiry is accepted on non-session queues only. A transactional settle checks the lock when the disposition arrives and then holds the message until discharge (`QueueEntity.TryHoldForTransaction`, lapsing after 2 min), so a commit after the lock ran out still applies. A session receiver is detached with `session-lock-lost` when its session lock runs out (`SessionReceiverLinkEndpoint.WatchSessionLock`). `RawManagementClient` in the conformance tests settles via `$management` against both Azure and the emulator, which the .NET SDK can only do for deferred messages.
17. **Entity status follows what a real namespace did, not the docs** — the rules are listed on `Broker/EntityStatus.cs` and checked by the `Status_*` conformance cases (emulator and Azure). Surprises: .NET's peek (management only) works on a `Disabled` queue while Python's peek, which attaches a receive link first, is refused; a disabled subscription still takes its copy of every publish; a `Disabled` topic disables its subscriptions' receives and reports them `Disabled`; forwarding into a `SendDisabled` target dead-letters on the source (`BR0012… disabled for Send operations.`). Azure force-detaches every open link on an entity whenever the entity is updated, so conformance tests open fresh links after changing a status. Receive links are closed through `QueueEntity.StatusChanged` (`ServiceBusLinkProcessor.CloseWhenReceiveDisabled`); the .NET SDK ends a pending receive empty-handed and raises `MessagingEntityDisabled` on the next one.
18. **Session listing order is two groups** — `SessionManager.ListSessions`: sessions with state, in the order their state was first set (clearing it drops them), then sessions with any message (available, locked, deferred or scheduled) in the order they gained one. Results are not sorted by id. A non-`MaxValue` `last-updated-time` lists only state set after it; messages never count. Missing body fields or `top <= 0` are Azure's `500 amqp:internal-error`, no body is `501`. `AcceptSessionAsync` on a session with no messages locks it at once (that is how state is set on a new session).
