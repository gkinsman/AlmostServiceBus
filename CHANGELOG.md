# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/), and this project follows
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.10.0] - 2026-12-14

### Added
- **OpenTelemetry.** The broker emits traces and metrics through an
  `ActivitySource` and a `Meter` named `AlmostServiceBus`, using only
  `System.Diagnostics`, and costs next to nothing while nothing listens.
  Spans cover send, topic fan-out, deliver, settle, `$management` and HTTP
  management operations, and transactions, following the OpenTelemetry
  messaging conventions. Refused operations (a lost lock, a disabled
  entity) end their span with an error. Spans are parented on the message's
  `Diagnostic-Id` (or `traceparent`), so they appear inside the client's
  trace. Metrics
  count messages sent, delivered, completed, abandoned, released, deferred,
  dead-lettered (by cause) and expired, open connections and links, and
  report queue depth per entity. Under Aspire the emulator exports to the
  dashboard with nothing to configure. The Host exports over OTLP when
  `OTEL_EXPORTER_OTLP_ENDPOINT` or the new `--OtlpEndpoint` is set.
  See [docs/opentelemetry.md](docs/opentelemetry.md). (#251)
- **Metrics page in the dashboard.** A *Metrics* entry beside the namespace
  selector (`#/metrics`) charts the last five minutes across all namespaces:
  messages sent, delivered, completed, abandoned and dead-lettered per second;
  active, scheduled and dead-letter messages; and open connections and links.
  Hover a chart (or focus it and use the arrow keys) for a crosshair and the
  exact values at that moment, and click a legend entry to hide a series.
  Compact tiles above the charts give the current values, and a table below
  breaks them down by namespace. Clicking a row drills into that namespace's
  own charts (`#/metrics/<namespace>`), with a link back to all namespaces and
  a smaller link to its entities; connections aren't tied to a namespace, so
  that view shows links only. The emulator samples these figures every
  2 seconds and keeps five minutes of history, so the charts are full the
  moment the page opens, even after a reload. The page reads the new
  `GET /api/dashboard/metrics` (with `?since=` for only the newer samples and
  `?namespace=` for one namespace's history), which takes its numbers from
  the broker's own `Meter` in-process; `GET /api/dashboard/diagnostics` now
  includes the current figures under `broker`. (#251)
- **AMQP over WebSockets.** Clients using the WebSocket transport
  (`ServiceBusTransportType.AmqpWebSockets` in .NET) now connect. With
  `UseDevelopmentEmulator=true` the SDKs dial
  `ws://<host>:<port>/$servicebus/websocket/` on the emulator's normal public
  port (5672). The multiplexer accepts that upgrade itself and treats the
  WebSocket payload as a plain AMQP connection, so there is no extra port and
  everything that works over TCP works over WebSockets. Keep the port in the
  connection string's `Endpoint`, or WebSocket clients dial port 80. The .NET
  SDK works as is. Python needs `custom_endpoint_address`, and Node.js needs a
  WebSocket constructor that dials `ws://` (see the README). The Java SDK
  always uses TLS for WebSockets, so it can't connect this way. (#248)
- **Entity status.** Queues, topics and subscriptions take a `Status` of
  `Active`, `Disabled`, `SendDisabled` or `ReceiveDisabled`, set through
  `ServiceBusAdministrationClient` (the Atom XML `Status` element) or the
  entities' `Status` property in code. It is enforced as a real namespace
  does, with `com.microsoft:entity-disabled` (`MessagingEntityDisabled` in the
  SDKs): sends and scheduling are refused on a `Disabled`/`SendDisabled`
  queue or topic; receives, session accepts, settlement and lock renewal on a
  `Disabled`/`ReceiveDisabled` queue (and its dead-letter queue) or
  subscription. Links are refused at attach, an open sender's next transfer
  is rejected, and an open receiver is detached as soon as its entity stops
  allowing receives. A disabled topic also disables its subscriptions'
  receives and reports them as `Disabled`. A disabled subscription still
  takes its copy of every publish, and peeking over `$management` works in
  any status. Auto-forwarding into a `Disabled` or `SendDisabled` target
  dead-letters the message on the source. Azure refuses `ReceiveDisabled` on
  a topic and `SendDisabled` on a subscription, and so does the emulator. (#252)
- **Session listing.** The `$management` operation
  `com.microsoft:get-message-sessions`, behind .NET's
  `ServiceBusClient.GetMessageSessionsAsync`, Node's `listMessageSessions`,
  Java's `listSessions` and Python's `list_queue_sessions` /
  `list_subscription_sessions`. It lists sessions with state, then sessions
  with any message (available, locked, deferred or scheduled), in the order a
  real namespace does, and with a "state updated after" time only the
  sessions whose state was set since. Paging, the 204 end-of-list reply and
  the error replies match Azure's. (#252)

### Changed
Lock deadlines now follow a real namespace, checked by new conformance tests
that run against both the emulator and Azure Service Bus. Like 0.7.0 and
0.9.0, this can surface errors that used to be hidden.

- **Settling a message whose lock has run out fails at once.** Complete,
  dead-letter and defer refuse an expired lock with `MessageLockLost`, on the
  receive link and through `$management`, even before the lock sweep has
  reclaimed the message, and the message goes straight back to the queue.
  Previously only a link complete checked the deadline. An abandon is still
  accepted after expiry, as Azure accepts it. (#250)
- **Unknown or already-settled lock tokens fail with `MessageLockLost`.**
  Completing, dead-lettering or deferring a lock token the queue doesn't hold
  (settled twice, or already settled through `$management`) used to succeed
  silently. (#250)
- **A session receiver whose session lock runs out is detached** with
  `com.microsoft:session-lock-lost`. The .NET SDK then treats the receiver as
  closed, and receive, settle and renew throw `ObjectDisposedException`. A
  settle through `$management` gets `SessionLockLost`, abandon included.
  Previously the receiver kept working on a lock it no longer held. (#250)
- **Transactions check the lock when the settle arrives, not at commit.** A
  transactional settle against an expired lock fails with `MessageLockLost`,
  and the transaction's commit then fails too. A settle accepted while the lock
  held now commits even if the lock runs out before the commit; it used to be
  rolled back. (#250)
- **Dependency updates.** Test only: the NServiceBus transport submodule
  (#253). No behaviour changes.

### Fixed
- **Running tests on Windows no longer asks for admin rights.** The internal
  AMQP listener bound every network interface (AMQPNetLite treats the host
  name `localhost` as "listen everywhere"), so Windows Firewall raised a
  UAC prompt each time a newly built test binary or Host started. It now
  binds loopback outside a container. (#249)
- **No more 2-second connect delay on Windows.** When the public port (and
  5300) is bound to loopback, the emulator now listens on `::1` as well as
  `127.0.0.1`, as the dashboard and HTTPS admin listeners already did. Before,
  every client connecting to `localhost` first tried `::1` and waited about
  2 seconds for Windows to refuse. The Python SDK's WebSocket transport, which
  gives the connect 1 second, could not reach `localhost` at all. (#248)
- **Renewing a lock always moves `LockedUntil` forward.** Message and session
  locks renewed within the same millisecond used to report the same expiry.
  Expiries now carry the millisecond precision clients see. (#250)
- **`$management` settles get a reply when the lock is lost.** An
  `update-disposition` against a lost lock threw inside the handler and never
  answered, so the client waited out its whole timeout. It now answers 410
  with `message-lock-lost` (`session-lock-lost` on a session queue). Any other
  failure in a management operation now gets a 500 reply instead of silence. (#250)
- **Deferred messages fetched by sequence number can be settled.** The reply
  lacked the lock token, so the .NET SDK treated the message as peeked and
  refused to settle it. Completing a deferred message now also removes it, and
  abandoning it or letting its lock expire leaves it deferred instead of
  returning it to the active queue. (#250)
- **A session's messages keep their order after a lost lock.** A message
  reclaimed from an expired or closed session receiver went back after a
  one-second delay, so the session's next message could be delivered first. (#250)
- **A receiver closing after its session lock expired no longer releases the
  lock that another receiver has since taken.** (#250)
- **Accepting a named session that has no messages yet succeeds at once.** It
  used to wait for a message and time out, so a client could not set state on
  a new session; real Service Bus locks the empty session straight away. (#252)

## [0.9.0] - 2026-12-12

### Changed
This brings the emulator closer to a real namespace, but it can surface an
error that used to be hidden.

- **Sends over 256 KB are rejected.** The broker advertised a 262,144-byte
  `max-message-size` but never checked it, so an oversized message was stored
  and delivered. Like Standard-tier Service Bus, it now measures the encoded
  transfer and refuses anything over the limit with
  `amqp:link:message-size-exceeded`; the link stays attached, so later sends
  on it still work. The .NET SDK already checked the limit itself, so this
  affects clients that don't: the Python SDK's single-message send (now
  `MessageSizeExceededError`) and raw AMQP clients. Keep payloads under
  256 KB, as you must against Azure. (#226, #232)
- **Dependency updates.** System.Security.Cryptography.Pkcs 10.0.16 (#244) and
  the dashboard's frontend packages: vue 3.5.47, vite 8.4.2, vue-tsc 3.4.1,
  @vitejs/plugin-vue 6.1.0 (#221, #223, #229, #237, #238, #240, #242, #243).
  Test, sample and CI only: test SDKs, the NServiceBus transport submodule,
  client smoke-test packages, GitHub Actions and the OrderFlowDemo sample
  (#124, #206, #219, #220, #222, #224, #225, #227, #228, #239, #241, #245).
  No behaviour changes.

### Fixed
- **A message sent right at the limit is delivered.** Links the broker sends on
  now advertise 1 MB, as Azure's do. A message sent at about 256 KB grows once
  the broker adds its annotations, and the .NET SDK refused it on delivery, so
  it was accepted but never received. (#232)
- **Python clients no longer hang on a rejected send.** Every sender-link
  rejection now carries an empty `info` map, as Azure's do; pyamqp reads it by
  position and hung without it. This also affected the existing rejection for
  a missing `SessionId` on a session queue. (#232)
- **A completed message no longer peeks as active.** A receiver could take and
  complete a message before the send that enqueued it had listed it for peeks;
  the late listing then put it back, so peek showed the settled message as
  active forever, and a test waiting for an empty queue never saw one. Sends
  now list a message before handing it to receivers, on plain and session
  queues alike, which also stops the active count dipping below zero meanwhile.
  Contributed by @jvalkeejarvi (#246).

### Added
- **The OrderFlowDemo sample exports OpenTelemetry** tracing, metrics and
  structured logs to the Aspire dashboard, uses the Aspire 17 project style,
  and is now built in CI (#230, #233, #235).

## [0.8.2] - 2026-11-18

### Fixed
- **Duplicate detection on topics and session queues.** A topic with
  `RequiresDuplicateDetection` now drops a message whose `MessageId` it has seen
  within `DuplicateDetectionHistoryTimeWindow`, for every subscription; it used
  to deliver every copy. Session queues now check for duplicates too. A send
  rejected for a missing `SessionId` doesn't record its id, so a corrected retry
  still goes through. If you publish the same `MessageId` twice to such a topic
  or session queue, the second copy is now dropped, as on real Service Bus.
  Contributed by @mfazekas (#216).

### Changed
- **Dependency updates.** The dashboard's `@vitejs/plugin-vue` 6.0.11 (#213).
  Test only: coverlet.collector 10.1.1 (#215) and the NServiceBus transport
  submodule (#214). No behaviour changes.

## [0.8.1] - 2026-11-11

### Changed
- **The emulator runs on newer .NET runtimes.** The Host (the dll the Aspire
  package launches, and the `almost-servicebus` tool) now rolls forward to the
  newest installed runtime, including later major versions. It used to need a
  .NET 10 runtime, so an AppHost on a machine with only .NET 11 couldn't start
  it: `dotnet exec` exited at once and clients saw `Connection refused` on
  5672. It still targets `net10.0`, and runs on .NET 10 as before.
- **Dependency updates.** Aspire.Hosting 13.6.5 (#204), the .NET 10.0.15
  packages (#209) and the dashboard's vite 8.3.8 and vue 3.5.45 (#199, #202,
  #210, #200). Test and sample only: Microsoft.NET.Test.Sdk 18.12.0 (#205,
  #211), exec-maven-plugin 3.7.0 (#203), the NServiceBus transport submodule
  (#201) and the OrderFlowDemo sample (#208). No behaviour changes.

### Security
- The OrderFlowDemo sample's Aspire.Hosting.AppHost is 13.6.5, for
  CVE-2026-120006 (#208). Sample only; not shipped in any package.

## [0.8.0] - 2026-11-04

### Added
- **Messages now expire.** `TimeToLive`, `DefaultMessageTimeToLive` and
  `DeadLetteringOnMessageExpiration` used to be stored but ignored. They now
  behave as they do on a real namespace (checked against Azure):
  - A message's TTL is capped at the entity's `DefaultMessageTimeToLive`, and a
    message without a TTL gets the default. On a topic, the topic's default and
    then the subscription's both apply. Received messages report the capped TTL
    and the matching `ExpiresAt`. Peek reports the TTL the message was sent with.
  - An expired message is never delivered, in PeekLock, ReceiveAndDelete or
    session receives. A background sweep also expires messages that nobody
    receives.
  - With `DeadLetteringOnMessageExpiration`, the message is dead-lettered with
    reason `TTLExpiredException` and description `The message expired and was
    dead lettered.`, and `ForwardDeadLetteredMessagesTo` applies. Without it,
    the message is dropped. Messages in a dead-letter queue never expire.
  - A locked message isn't expired until its lock is released or lapses.
    Completing it after its TTL still succeeds.
  - An expired deferred message isn't swept and still shows in peek. Receiving
    it fails with `MessageNotFound`, and that attempt expires it.
  - A scheduled message's TTL counts from when it activates. An
    auto-forwarded message's TTL (`ForwardTo` or
    `ForwardDeadLetteredMessagesTo`) counts from its arrival at the
    destination.
  - The dashboard marks dropped messages as expired and leaves them out of the
    active count.
- **SQL rule actions.** `SET` and `REMOVE` run on the copy a rule delivers,
  as on Azure:
  - The copy gets a `RuleName` property.
  - Statements run in order.
  - `SET` on an existing property converts the value to that property's type.
  - Each matching rule with an action produces its own copy.
- **SQL parameters** (`@name`) on filters and actions, through the admin
  client. Like Azure, the AMQP rule manager can't send them.
- **Filter and action exceptions.** A filter or action that fails on a message
  dead-letters it, as Azure does, with `FilterException` or
  `RuleActionException` and source `FilteringEngine`. With
  `DeadLetteringOnFilterEvaluationExceptions` off, the message is dropped.
- **Azure comparison tests** read the connection string from the
  `ASB_CONNECTION_STRING` environment variable or from user secrets:
  `dotnet user-secrets set ASB_CONNECTION_STRING "..." --id almostservicebus-conformance`.

### Changed
These match real Azure, but may change routing for existing rules.
- **Unprefixed property names are user properties.** `label = 'x'` no longer
  reads the system `Label`; write `sys.Label`. `To`, `MessageId`,
  `CorrelationId` and the other system names work the same way.
- **Invalid expressions are rejected when the rule is created**, with Azure's
  error text. The admin client raises `ArgumentException`, the rule manager a
  `GeneralError`.
  - This covers syntax errors, unknown `sys.` names (including
    `sys.Subject`), unknown functions, and unbound or unused parameters.
  - It also covers bare values used as a predicate (`b`, `TRUE`) and empty or
    whitespace-only expressions.
- **Type mismatches dead-letter the message** instead of being quietly
  coerced or matched. For example, a numeric string compared with a number
  (`n = 27` where `n` is `"27"`), or `<`/`>` between strings.
- **A missing property makes comparisons unknown.** So `color <> 'red'`
  doesn't match a message without `color`, while `NULL = NULL` and
  null-valued properties follow C# equality.
- **`LIKE` and `=` are case-sensitive.** Property and function names are
  case-insensitive.
- **Creating a rule that already exists answers 409**
  (`MessagingEntityAlreadyExists`) instead of overwriting it. Updates with
  `If-Match` still replace it.
- **Dependency updates.** AMQPNetLite 2.5.5 (#188), Aspire.Hosting 13.6.4
  (#185), the .NET 10.0.14 packages (#186) and the dashboard's vue-tsc 3.3.14
  (#189). Test and sample only: the Java SDK 7.19.1 and JDK 21.0.13 for the
  client smoke tests (#194, #182), the NServiceBus transport submodule (#187,
  #191) and the OrderFlowDemo sample (#190). No behaviour changes.

### Fixed
- **A scheduled message's enqueued time is when it activated**, not when it was
  sent, as on a real namespace.
- **`ForwardDeadLetteredMessagesTo` is honoured on queues and subscriptions.**
  (#193)
  - The emulator used to ignore the setting: the management API did not read
    or return it, and messages always stayed in the source's dead-letter queue.
  - A message dead-lettered explicitly, or after `MaxDeliveryCount` (on
    abandon or lock expiry), now goes to the configured queue or topic. It
    keeps its `DeadLetterReason` and description.
  - As with `ForwardTo`, creating or updating an entity whose dead-letter
    destination doesn't exist is refused. If the destination is deleted later,
    the message stays in the source's dead-letter queue. The transfer counts
    towards the same four-hop limit as `ForwardTo`.
  - The source's dead-letter queue refuses receivers and peeks while
    forwarding is on, as Service Bus does.
  - Checked against a real Service Bus namespace by new conformance tests.
- **`DeadLetterSource` now reaches clients, and only when Service Bus sets it.**
  - The emulator sent it under the wrong AMQP annotation name, so the SDK
    always saw `null`.
  - It is now set only on messages forwarded out of a dead-letter queue, as in
    Service Bus. An ordinary dead-lettered message has none.
- **Dead-letter descriptions match Service Bus.**
  - Max-delivery dead-lettering now says "Message could not be consumed after
    N delivery attempts.", the text Service Bus uses.
  - When a forwarded dead-letter fails its next transfer, the hop-limit reason
    replaces the original reason but the description is kept.
- **SQL filters no longer match unrelated messages.** (#192)
  - `IN`, `"quoted"` and `[bracketed]` property names, and combinations of
    them, used to fall through to a catch-all that matched every message.
  - The regex-based evaluator is replaced by a full parser for the Service
    Bus SQL grammar, built with Superpower. It covers every operator,
    `LIKE … ESCAPE`, `IN`, `IS [NOT] NULL`, `EXISTS`, arithmetic, `newid()`,
    `property()`, the `sys.`/`user.` scopes and all three identifier forms.
  - Behaviour matches real Azure. A table of 478 cases, recorded against a
    real namespace, runs in CI against the emulator
    (`tests/shared/sql-compat-cases.json`). This includes how values turn into
    text in `LIKE` and concatenation: doubles to 15 digits, as Azure prints them.
- **`ServiceBusRuleManager` works.** `add-rule`, `remove-rule` and
  `enumerate-rules` on `$management` used to answer OK without doing
  anything, so `CreateRuleAsync` "succeeded" without adding a rule.

## [0.7.3] - 2026-10-23

### Fixed
- **A batch holding one message is delivered as that message.** (#176)
  - The Node.js SDK sends every `sendMessages([...])` array and every
    `ServiceBusMessageBatch` as a batch, even with a single entry. The
    receiver got the raw AMQP encoding of the message as its body.
  - Batches of two or more, and non-batched sends, were not affected.
- **A session receive that waits past the last message keeps the session
  lock.** (#178)
  - When `receiveMessages(n)` asked for more than the session held, the
    Node.js SDK drained the link at the timeout. The emulator's reply left out
    `drain=true`, so the SDK gave up waiting and detached the link, which
    released the session.
  - Renewing the session lock, and settling the messages that receive
    returned, then failed with `SessionLockLost`.
  - The emulator now answers a drain the way Service Bus does, for session
    and non-session receivers.

### Changed
- **Dependency updates.** Aspire.Hosting 13.6.3 (#179, #181) and the
  dashboard's Vite 8.3.5 (#180). No behaviour changes.

## [0.7.2] - 2026-10-15

### Fixed
- **The emulator exits on SIGTERM.**
  - Aspire stops executable resources with SIGTERM on Linux and macOS, so
    when an AppHost shut down, the emulator it launched kept running,
    holding its ports and memory until it was killed by hand.
  - The Host only shut down on Ctrl+C or process exit. The console lifetime
    of its two web apps swallowed SIGTERM and only requested a stop, which
    nothing waited on.
  - The Host now also shuts down when either web app is asked to stop.

## [0.7.1] - 2026-10-13

### Changed
- **Dependency updates.** `System.Security.Cryptography.Pkcs` 10.0.13 (#171)
  and the dashboard's Vue 3.5.44 (#170). No behaviour changes.

## [0.7.0] - 2026-10-13

### Changed
These bring the emulator closer to a real namespace, but they can surface
errors that used to be hidden.

- **Sending to an entity that doesn't exist fails with
  `MessagingEntityNotFound`.**
  - This used to create a queue of that name, which hid mistakes such as
    publishing to a topic that was never created.
  - Receiving from, and scheduling to, a missing entity fail the same way.
  - Create entities before using them, through the admin client or, in tests,
    the TestHost `NamespaceContext`. (#161)
- **The emulator listens on loopback unless it runs in a container.**
  - Its public listeners used to bind every interface: the AMQP/HTTP port,
    `5300`, the dashboard and the TLS admin endpoint. On Windows each newly
    built Host or test binary then prompted for a firewall exception.
  - They now bind `ASB_BIND_HOST`, which defaults to `localhost` outside a
    container and `0.0.0.0` inside one, as the README already described.
  - Container mode is detected from `DOTNET_RUNNING_IN_CONTAINER`, which the
    official .NET images (including ours) set, or from
    `ASB_RUNNING_IN_CONTAINER`.
  - To accept connections from other machines, set `ASB_BIND_HOST=0.0.0.0`.
    (#163)
- **Scheduling a message without a session id to a session queue is refused**
  with `InvalidOperationException` when it is scheduled, as on a real
  namespace. (#162)
- **The Aspire integration gives containers a host they can reach.**
  - The connection string used to hard-code `localhost`, so a container
    resource referencing the emulator could never connect.
  - Each consumer now gets the emulator's per-consumer host: projects get
    `localhost`, and containers get `aspire.dev.internal`, through Aspire's
    container tunnel.
  - `aspire.dev.internal` maps to the default namespace. (#163)

### Fixed
- **Auto-forwarding to a topic.** A queue or subscription whose `ForwardTo`
  named a topic kept every message instead of forwarding it, and queue
  `ForwardTo` was ignored entirely. MassTransit builds its publish topology
  from subscription-to-topic forwards, so consumers of a base type or
  interface received nothing published as a derived type. `ForwardTo` now
  delivers to a queue or a topic, resolved by name on each delivery, so a
  destination created later or recreated is picked up. (#158, #159)
- **Auto-forwarding edge cases now match a real namespace**, checked against a
  Standard tier namespace rather than the documentation, which differs:
  - A message that can't be forwarded goes to the source's dead-letter queue,
    not the transfer dead-letter queue. This happens when the destination no
    longer exists, on a fifth forward, or when a message without a session id
    is forwarded to a session queue. The dead-letter reasons are the ones
    Service Bus sets, e.g. `Maximum transfer hop count is exceeded.`
  - Creating or updating a queue or subscription whose `ForwardTo`
    destination doesn't exist fails with `ArgumentException`.
  - Receiving from or peeking an entity with `ForwardTo` fails with
    `InvalidOperationException`. Its dead-letter queue is still readable.
  - Updating a subscription without `ForwardTo` now clears it.

  The dashboard shows a forwarding subscription's own message count rather
  than its destination's. MassTransit's `Publish_with_complex_hierarchy` test
  runs in CI again. (#159)
- **A topic with a session subscription no longer rejects messages without a
  session id.**
  - The publish used to throw, and the subscriptions after the session one got
    nothing.
  - As on a real namespace, the publish now succeeds, the other subscriptions
    get their copies, and the session subscription dead-letters its copy with
    `Session id is null.`
  - A direct send to a session queue is still refused. (#160)
- **One bad scheduled message no longer stops all scheduled delivery.**
  - A due message that couldn't be enqueued ended the background loop, so
    nothing scheduled was delivered again until restart, and that message was
    lost.
  - Each due message is now delivered on its own. One that fails, or whose
    target has been deleted, is logged and dropped. (#162)
- **Released messages come straight back.**
  - A receiver that hands a message back unprocessed (AMQP `released`) used to
    trigger the same 1 s delay and delivery-count increase as an abandon.
  - With idle receivers holding credit, as Wolverine leaves them, request-reply
    could then miss its timeout.
  - On non-session queues, released messages are now redelivered at once and
    don't count as a delivery. (#164)
- **Test-only:**
  - The NServiceBus emulator acceptance tests now run in CI. (#166)
  - 9 MassTransit and 15 Wolverine tests that used to be excluded run again.
    (#167)
  - Wolverine's `check_negative` smoke test is fixed, and the framework
    patches now apply on Windows checkouts. (#164)
  - Duplicate detection of scheduled and auto-forwarded messages is pinned to
    real Service Bus behaviour by new tests. (#165)

## [0.6.2] - 2026-09-30

### Added
- **Runtime message counts in the admin API.** Queue, topic and subscription
  entries now carry `MessageCount` and `CountDetails`, so
  `GetQueueRuntimePropertiesAsync`, `GetTopicRuntimePropertiesAsync`,
  `GetSubscriptionRuntimePropertiesAsync` and their paged listings report
  real `ActiveMessageCount` (locked messages included, as in Service Bus),
  `DeadLetterMessageCount` and `ScheduledMessageCount` instead of zeros.
  Topics also report `SubscriptionCount`. (#137)
- **Peeking scheduled messages on a topic.** Scheduled messages sent to a topic
  stay on the topic until they fire. A receiver created with the topic name can
  now peek them (`State == Scheduled`), which is the workaround Service Bus
  documents for them. (#137)

### Changed
- `AlmostServiceBus.Aspire.Hosting` now depends on `Aspire.Hosting` 13.6.0
  (#140).
- Dependency updates for the test suites and dashboard build (no change to the
  shipped packages): `Azure.Messaging.ServiceBus` 7.21.0 (#133),
  `Microsoft.NET.Test.Sdk` 18.10.1 in the Aspire tests (#127),
  `coverlet.collector` 10.1.0 (#136), `vite` 8.3.1 (#132), and for the Java
  smoke tests `azure-messaging-servicebus` 7.18.0 (#134) and `slf4j-simple`
  2.0.20 (#131); the `external/NServiceBus.Transport.AzureServiceBus`
  submodule to `e35643a` (#130).

### Fixed
- **Intermittent CI failures in the unit tests.** The concurrency tests parked
  up to 50 thread-pool threads at a `Barrier`, starving the pool for seconds
  and stalling timers in the lock-expiry and renewal tests running alongside;
  that blocking work now runs on dedicated threads. The multiplexer header
  tests wait for the bytes they expect instead of reading a fixed window, and
  `RenewLock_PreventsExpirySweep_NoDoubleDelivery` no longer fails whenever
  the sweep wins the race. Test-only. (#138, #139)

## [0.6.1] - 2026-09-18

### Added
- **HTTPS admin endpoint for Node.js, Python and Java (opt-in TLS).** The
  official `@azure/service-bus`, `azure-servicebus` and
  `azure-messaging-servicebus` `ServiceBusAdministrationClient`s always speak
  HTTPS, so they could not reach the plaintext-only management API and only
  the .NET admin client worked. The emulator can now serve the
  management API over TLS on a separate port, so those clients can create and
  manage entities against it. A self-signed CA and server certificate are
  generated and persisted on first start and reused on restart, or you can
  bring your own (PEM/PFX via path, or base64, with an optional password); the
  Aspire dev certificate is picked up automatically when running under Aspire.
  It is **off by default** — enable it with `AdminTlsEnabled=true`; the port is
  `AdminTlsPort` (default `5301`) and the certificate directory is
  `AdminTlsCertDir`. The AMQP data plane (`5672`) and the plaintext admin API
  (`5300`) are unchanged, so this is fully backward compatible. The Java admin
  client ignores the port in the endpoint and always dials `443`, so bind the
  endpoint there for Java (`AdminTlsPort=443` or `WithAdminTls(port: 443)`,
  portless connection string); see `certs/java.md`. Contributed by
  @alt-Rational (#117).

### Changed
- Dependency updates (no functional change): `Microsoft.NET.Test.Sdk` 18.10.1
  (#122), `Aspire.Hosting` 13.5.4 (#123), `System.Security.Cryptography.Pkcs`
  10.0.12 (#128), `vue` 3.5.43 and `@vitejs/plugin-vue` 6.0.9 (dashboard)
  (#126, #120), `java-jdk` 21.0.12+101.0.LTS (#121) and the
  Maven `exec-maven-plugin` 3.6.4 (#118) for the client-SDK smoke tests, and
  the `external/NServiceBus.Transport.AzureServiceBus` submodule to `2b73ed3`
  (#119).

### Fixed
- **Atom-XML management responses the Node.js and Python SDKs reject** (found
  while making their admin clients work over TLS, #117): entity `<id>` and
  `link href` now carry the full `{topic}/Subscriptions/{subscription}` (and
  `.../Rules/{rule}`) path so the SDKs can parse entity identities;
  subscription descriptions now emit `DeadLetteringOnFilterEvaluationExceptions`,
  `Status`, `AutoDeleteOnIdle` and `EntityAvailabilityStatus`, which those SDKs
  throw on when absent; and listing rules no longer 404s on the trailing slash
  the SDK appends.

## [0.6.0] - 2026-09-11

### Added
- **Docker image.** `docker/build-docker.sh` publishes the host (dashboard
  included) and packages it into a minimal runtime image; `docker/README.md`
  covers `docker run` and a Compose example. Inside a container the emulator
  binds `0.0.0.0`, advertises its container hostname in the printed connection
  string, and treats that hostname (or `ASB_HOST`, which also accepts
  comma-separated aliases) as the `default` namespace, so
  `RootManageSharedAccessKey` keeps working when other containers reach it by
  service name. `ASB_BIND_HOST` overrides the bind interface. Contributed by
  @alt-Rational (#108).
- **Subscription dead-letter queues in the dashboard.** Subscriptions have
  their own dead-letter queue in the broker, but the dashboard could not reach
  it: subscription rows carried no dead-letter count and had no click target,
  and topics whose only messages were dead-lettered were hidden from the
  sidebar. Subscriptions now open their own Messages and Dead Letter views,
  backed by subscription-scoped API routes, and their queues are attached to
  the live event stream so the views and sidebar badges update without a
  refresh. Contributed by @johnkors (#112).
- **Dashboard icons.** The sidebar, entity header, tabs and message rows use
  [lucide](https://lucide.dev) icons (`lucide-vue-next`) for queues, topics,
  subscriptions, dead-letter queues and message state instead of hand-picked
  text glyphs, and the count badges have tooltips. One `EntityIcon` component
  decides which icon stands for which kind of entity. (#114)

### Changed
- **Dashboard API routes are one route per operation.** The dashboard's JSON
  API used catch-all routes (`/queues/{**path}`) that inspected the tail of the
  path to decide between `/messages`, `/deadletter` and `/properties`. Each
  operation is now its own route, with subscriptions addressed as
  `/topics/{topic}/subscriptions/{subscription}/...`. Entity names, which may
  contain slashes, travel percent-encoded as a single path segment
  (`orders%2Feu` rather than `orders/eu`). The dashboard was updated to match;
  scripts that call the API directly need the same encoding.

### Fixed
- **Node.js connections hung for ~60 s when several were opened at once.**
  AMQPNetLite's listener pipelines its AMQP header and `open` straight after
  the `sasl-outcome`; rhea (the Node transport) stops parsing at the
  `sasl-outcome` and parks the rest of that TCP chunk until the next socket
  data event, which never comes. The emulator's proxy now withholds the
  server's AMQP header until the client's header has been forwarded, so it
  always lands in a later chunk. Diagnosed, with a regression test, by
  @alt-Rational (#109); moved from a patched AMQPNetLite into the proxy in
  #113, and the equivalent listener-side change is proposed upstream in
  Azure/amqpnetlite#651.
- **Batch sends from the Node.js SDK lost all but a garbled first message.** A
  batch is one AMQP transfer whose body is a list of encoded messages. The
  emulator recognised it only when the envelope had no `Subject`, which holds
  for the .NET SDK but not for `@azure/service-bus`, whose `sendMessages(array)`
  copies the first message's properties onto the envelope. Batches are now
  detected by the transfer's message-format (`0x80013700`), which every SDK
  sets. The Node.js, Python and Java smoke tests each gained a subject-bearing
  batch step. (#115)

## [0.5.0] - 2026-09-10

### Added
- **Queue Properties tab** in the dashboard, backed by a new
  `GET /api/dashboard/namespaces/{ns}/queues/{name}/properties` endpoint:
  lock duration, max delivery count, session and duplicate-detection settings,
  TTL, auto-delete, forwarding, user metadata, and live counts.
- **Dead-letter reason and description** are returned by the dashboard API
  (`deadLetterReason`, `deadLetterErrorDescription`, `deadLetterSource`) and
  shown on dead-lettered rows and in the message detail pane.
- `Enqueued` dashboard events now carry the message's application properties,
  subject and correlation id, so rows that appear live show them without a
  refresh.
- **Node.js and Java SDK management-plane compatibility.** Atom XML entity
  descriptions now always carry `EnablePartitioning`, `EnableExpress`,
  `RequiresDuplicateDetection`, `EnableSubscriptionPartitioning` and
  `SupportOrdering`, entries include an Atom `<id>` and self `<link>`, and error
  payloads use a numeric `<Code>` — all of which those SDKs require when
  parsing. Contributed by @alt-Rational (#101).
- **Client SDK smoke tests in CI** (`tests/client-sdk-smoke`). The official
  Python (`azure-servicebus`), Node.js (`@azure/service-bus`) and Java
  (`azure-messaging-servicebus`) SDKs now run an end-to-end scenario against
  the emulator on every build: send/receive with application properties, peek,
  lock renewal, abandon, dead-letter and DLQ receive, sessions with session
  state, topic → subscription, scheduled messages. Entities are created over
  the plain-HTTP Atom API because only the .NET SDK's admin client supports a
  plaintext endpoint. Writing them surfaced the five protocol fixes below.

### Fixed
- **Dashboard purge endpoints now actually remove messages.** `DELETE .../messages`
  and `DELETE .../deadletter` only locked the messages, so they reappeared with a
  higher delivery count once the lock expired. They are now completed.
- **Settlement replies now echo the client's outcome type** (`Modified` for
  abandon/defer, bare `Rejected` for dead-letter, `Accepted` for complete)
  instead of always `Accepted`. The Java SDK fails an abandon or dead-letter
  whose reply type differs from its request; the .NET SDK does not check the
  type but treats a `Rejected` reply *with an error* as a refused settlement,
  so the dead-letter reply must not echo the client's error map.
- **Dead-letter maps with string keys** (as sent by the Node.js SDK's rhea
  transport) no longer throw inside the disposition handler; previously the
  settlement was never sent and `deadLetterMessage` timed out.
- **A restated Flow no longer zeroes link credit.** The Python SDK re-sends an
  identical Flow on each `receive_messages` call; AMQPNetLite treats the zero
  delta as a credit reduction, so the receiver waited forever for a message
  that was in the queue.
- **Sender links are registered by entity path.** The Python SDK attaches its
  sender to `amqps://host:port/queue`; a scheduled message resolved through
  the sender-link registry was routed to an entity literally named that.
- **Request-processor reply links are keyed per connection.** The Java SDK uses
  the same reply-to (`cbs-client-reply-to`) on every connection; closing one
  connection removed the reply link another connection still needed and its
  next CBS token refresh — and the `scheduleMessage` waiting on it — hung.
- **Explicitly dead-lettered messages were invisible.** `DeadLetterMessageAsync`
  stamped the shared message object as dead-lettered before enqueuing it in the
  DLQ, so the dashboard's Dead Letter tab and the SDK's peek of the dead-letter
  sub-queue (`SubQueue.DeadLetter`) both filtered it out. Receiving from the DLQ
  still worked, which made the count and the list disagree. The source queue's
  history now keeps a snapshot and the DLQ copy stays active.
- Messages dead-lettered by exceeding `MaxDeliveryCount` were left in the source
  queue's live view (dashboard and SDK peek) as well as appearing in the DLQ.
- Application properties showed as "No application properties" on dashboard
  rows created from the live stream until the entity was re-selected.
- **Connection kills under sustained load.** A `ServiceBusSessionProcessor`
  with more session slots than sessions long-polls for "next available
  session". The SDK tells the service how long it will wait (the
  `com.microsoft:timeout` attach property) so the service answers first; the
  emulator ignored it and waited a fixed 65 s against the SDK's 60 s default.
  The client gave up, ended its AMQP session, and the emulator's late Attach
  landed on a channel that no longer existed — Microsoft.Azure.Amqp then closed
  the whole connection ("The session channel 'N' cannot be found") and every
  link on it went down. In MassTransit this surfaced as bursts of `R-DUPE`
  and `T-FAULT` across unrelated queues every ~60 s. The emulator now honours
  the client's timeout (capped at 65 s like the real service) and never sends
  a frame on a pending session attach once the client has closed the link.
- **Messages in flight were redelivered when a receive link dropped.** When a
  link is aborted (detach, session end, connection loss) AMQPNetLite
  synthesises a `Released` outcome for every unsettled delivery; the emulator
  treated these as client abandons and re-enqueued everything the consumer
  had prefetched or was still processing, producing duplicate deliveries and
  premature dead-lettering. Real Service Bus keeps the lock until it expires.
  Teardown outcomes are now ignored; for session queues the messages are
  reclaimed when a receiver next accepts the session.
- **Session queue `MessageCount` never went down.** Session dequeues bypassed
  the queue's counter, so the dashboard showed a session queue growing forever
  even while it was being drained.
- Settled messages are no longer kept in memory indefinitely; each queue keeps
  a bounded history (200) for the dashboard. `TotalMessageCount` /
  `ConsumedCount` are plain counters instead of scans.
- Removed a per-message `Console.Error` write on session-queue enqueue.
- OrderFlow demo: the fulfillment worker now has a retry policy, so the
  `ShipOrderConsumer`'s "will retry" is true and Black Friday runs drain
  completely instead of parking ~2% of orders in `logistics-dispatch_error`.
- OrderFlow demo dashboard: the browser tab no longer freezes under Black
  Friday load. Counters and pipeline state are polled from the API once a
  second (and resynced when the SSE stream reconnects) instead of being
  counted from events, so dropped bursts no longer skew the numbers; the
  throughput chart uses a fixed 60-bucket ring instead of re-filtering every
  event; SSE events are applied on a 250 ms tick with chart animation off; the
  server batches SSE writes, sends keep-alives and buffers 4096 events per
  subscriber.

## [0.4.0] - 2026-09-10

### Added
- **Python `azure-servicebus` client support.** The emulator now accepts the
  Python SDK's `pyamqp` transport: local `open`/`begin`/`attach` performatives
  carry their full field lists, management responses keep the type of the
  request's message-id (pyamqp sends uuids), and link addresses given as a full
  URI (`amqps://host/entity`) resolve to the entity path. Diagnosed and
  contributed by @dmitrymizernik (#79, #80).
- **Aspire readiness health check.** The `servicebus` endpoint exposes a TCP
  readiness check so `WaitFor` blocks until the emulator actually accepts
  connections, not just until the process starts.
- **Dashboard connection string panel.** The sidebar shows a copyable
  connection string, backed by a new `/api/dashboard/info` endpoint that also
  reports the emulator's ports.

### Changed
- Updated dependencies, notably **Aspire.Hosting 9 → 13** (now 13.5.3).
  Consumers of `AlmostServiceBus.Aspire.Hosting` must move their Aspire stack
  to 13.
- AMQPNetLite 2.5.1 → 2.5.4, Azure.Messaging.ServiceBus → 7.20.2.
- Proxy sockets now use `TCP_NODELAY`, shaving Nagle/delayed-ACK latency off
  the many small round-trips in the AMQP handshake.
- Benign peer resets (health probes, port scans, mid-handshake disconnects)
  are logged at Debug instead of Warning.
- Console output is forced to UTF-8 so the startup banner renders correctly
  when stdout is captured (e.g. under Aspire).

### Fixed
- Emulator now rejects a receiver on a second top-level entity over a
  cross-entity-transaction connection, matching real Azure Service Bus
  ("Local transactions cannot span multiple top-level entities") (#33).
- **Aspire: non-default ports work.** `AddServiceBusEmulator` no longer passes
  `--no-launch-profile` to `dotnet exec`; the Host's command-line parser was
  swallowing the `--Port` value that followed it, so the emulator listened on
  5672 while the connection string advertised the requested port. Found and
  fixed by @dmitrymizernik (#80).
- Messages with a non-string AMQP `message-id` or `correlation-id` (uuid,
  ulong, binary) no longer throw on receive; the id is preserved as text.
  Fixed by @dmitrymizernik (#80).

### Security
- Resolved a high-severity `MessagePack` advisory (pulled transitively via
  `Aspire.Hosting`).
- Dashboard build tooling: `vite` bumped to 6.4.3 for a security advisory
  (#53). Build-time only; not shipped in any package.

## [0.3.1] - 2026-06-03

Earlier releases are described in the GitHub release notes.
