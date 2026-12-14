# OpenTelemetry

The emulator emits traces and metrics with the standard .NET primitives,
`System.Diagnostics.ActivitySource` and `System.Diagnostics.Metrics.Meter`. Both are called
**`AlmostServiceBus`** (`AlmostServiceBusDiagnostics.SourceName`). The core package doesn't
depend on the OpenTelemetry SDK, and while nothing listens the instrumentation costs next to
nothing: spans check `ActivitySource.HasListeners()` before they read a message's trace context,
and counters check `Instrument.Enabled` before they build tags.

## Seeing it

**Aspire.** `AddServiceBusEmulator` calls `WithOtlpExporter()`, so the emulator's spans and
metrics show in the Aspire dashboard with nothing to configure.

**Standalone (CLI tool, Docker, `dotnet run`).** The Host exports over OTLP when either is set:

- the standard `OTEL_EXPORTER_OTLP_ENDPOINT` (with `OTEL_EXPORTER_OTLP_PROTOCOL`,
  `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_SERVICE_NAME`, `OTEL_METRIC_EXPORT_INTERVAL` and the
  other standard variables), or
- `--OtlpEndpoint <url>`, with `--OtlpProtocol grpc` (the default) or `http/protobuf`. For
  http/protobuf give the base URL (`http://localhost:4318`); the exporter adds `/v1/traces` and
  `/v1/metrics`.

```bash
almost-servicebus --OtlpEndpoint http://localhost:4317
```

The service name is `almostservicebus` unless `OTEL_SERVICE_NAME` says otherwise. With neither
setting, the Host exports nothing.

**In-process (`AlmostServiceBus.TestHost`, or `AlmostServiceBus` embedded in your own host).**
The source and meter are process-wide, so add them to your own pipeline:

```csharp
services.AddOpenTelemetry()
    .WithTracing(t => t.AddSource(AlmostServiceBusDiagnostics.SourceName))
    .WithMetrics(m => m.AddMeter(AlmostServiceBusDiagnostics.SourceName));
```

## Trace propagation

The Azure SDKs put the message's trace context in the `Diagnostic-Id` application property, as
a W3C `traceparent`. The broker parents its spans for that message on it, so send, publish,
deliver and settle appear inside the client's trace, between the producer's send and the
consumer's processing. The broker also reads a `traceparent` (and `tracestate`) application
property, for clients that use those names. Values that aren't W3C trace parents (the legacy
hierarchical ids) are ignored, and the span starts a trace of its own.

The .NET SDK only writes `Diagnostic-Id` while its own diagnostics are on, that is, while
something listens to the SDK's `Azure.Messaging.ServiceBus` activities (for example Aspire's
`Aspire.Azure.Messaging.ServiceBus` client integration, or `AddSource("Azure.Messaging.ServiceBus.*")`
with the `Azure.Experimental.EnableActivitySource` switch). A message sent without one gets
broker spans that start their own trace. You can also set the property yourself.

## Spans

Names follow the OpenTelemetry messaging conventions: `{operation} {destination}`.

| Span | Kind | When | Parent |
|------|------|------|--------|
| `send {entity}` | Server | A transfer arrives on a sender link: one message, or a batch (`messaging.batch.message_count`, with a link to each message's context) | The (first) message's context |
| `publish {topic}` | Internal | A topic fans a message out to its subscriptions (`almostservicebus.fanout.subscriptions`); filters, rule actions and dead-lettering on arrival run inside it | The current span (the send or forward), else the message's context |
| `deliver {entity}` | Server | A locked message is sent to a receiver link | The message's context |
| `complete` / `abandon` / `defer` / `dead_letter` / `release {entity}` | Server | A message is settled, by a disposition on the receive link or over `$management` | The message's context |
| `{operation} {entity}` | Server | A `$management` request (`peek_message`, `renew_lock`, `schedule_message`, `receive_by_sequence_number`, `update_disposition`, `add_rule`, ...) | |
| `create_or_update_entity` / `get_entity` / `delete_entity {path}` | Server | An HTTP management (Atom) request | The ASP.NET Core request span, if one is recorded |
| `declare` / `commit` / `rollback transaction` | Server | AMQP transaction coordinator requests. A commit applies the buffered sends and settlements inside its span | |

A failed operation sets the span status to `Error` with `error.type`: a settle against an
expired or unknown lock (`MessageLockLostException`, or `SessionLockLostException` on a session
queue), a send to a disabled entity (`EntityDisabledException`), a send to a session queue
without a session id, an error reply on `$management`, a 4xx/5xx on HTTP management, a
transaction that rolled back on commit. A message dead-lettered by the broker
(past `MaxDeliveryCount`, on expiry, refused on arrival) adds a `dead_lettered` event to the
span that caused it.

### Attributes

| Attribute | Value |
|-----------|-------|
| `messaging.system` | `servicebus` |
| `messaging.operation.name` | `send`, `publish`, `deliver`, `complete`, ..., or the management operation |
| `messaging.operation.type` | `send`, `receive` or `settle`, where one fits |
| `messaging.destination.name` | Queue or topic name. A dead-letter queue reports its full path (`orders/$deadletterqueue`) |
| `messaging.destination.subscription.name` | Subscription name, for a subscription's messages |
| `messaging.message.id` | Message id |
| `messaging.message.conversation_id` | Correlation id |
| `messaging.servicebus.message.delivery_count` | Delivery count, once delivered |
| `messaging.servicebus.disposition_status` | `complete`, `abandon`, `defer`, `dead_letter` or `release` |
| `almostservicebus.namespace` | The emulator namespace (the connection string's key name; `default` for `RootManageSharedAccessKey`) |
| `almostservicebus.session.id` | Session id, when set |
| `almostservicebus.message.sequence_number` | Sequence number, once assigned |
| `almostservicebus.dead_letter.reason` | Reason a client gave when it dead-lettered |
| `almostservicebus.transaction.id`, `almostservicebus.transaction.outcome` | On transactional sends and transaction spans (`committed`, `rolled_back`) |

All keys are constants on `AlmostServiceBusDiagnostics.Tags`.

## Metrics

Entity metrics carry `messaging.system`, `messaging.destination.name`,
`messaging.destination.subscription.name` (for subscriptions) and `almostservicebus.namespace`.

| Instrument | Type | Unit | Notes |
|------------|------|------|-------|
| `almostservicebus.messages.sent` | Counter | `{message}` | Accepted from senders, scheduled ones included. Transactional sends count when they commit |
| `almostservicebus.messages.delivered` | Counter | `{message}` | Sent to receivers, redeliveries and deferred receives included |
| `almostservicebus.messages.completed` | Counter | `{message}` | |
| `almostservicebus.messages.abandoned` | Counter | `{message}` | |
| `almostservicebus.messages.released` | Counter | `{message}` | Released unprocessed by the client (redelivered without counting a delivery) |
| `almostservicebus.messages.deferred` | Counter | `{message}` | |
| `almostservicebus.messages.dead_lettered` | Counter | `{message}` | `almostservicebus.dead_letter.cause`: `client`, `max_delivery_count`, `expired` or `on_arrival` (forwarding failed, filter or action error, missing session id) |
| `almostservicebus.messages.expired` | Counter | `{message}` | Dropped when their time-to-live passed (dead-lettered ones count as dead-lettered) |
| `almostservicebus.connections.active` | UpDownCounter | `{connection}` | Open AMQP connections |
| `almostservicebus.links.active` | UpDownCounter | `{link}` | Attached AMQP links, by `almostservicebus.link.role` (the client's role: `sender` or `receiver`) and `almostservicebus.namespace` (none for the `$cbs` token links) |
| `almostservicebus.queue.depth` | ObservableGauge | `{message}` | Per queue and subscription, by `almostservicebus.message.state`: `active` (waiting or locked), `deferred`, `dead_lettered` |

The instrument names are constants on `AlmostServiceBusDiagnostics.Metrics`.
