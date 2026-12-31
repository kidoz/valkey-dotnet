# Changelog

## [1.4.0] - 2027-01-01

### Added

- `RespValue.ToMetadataString()` for describing reply type and size without displaying values.
- Opt-in TLS integration tests for commands, tracking, subscriptions, and three-primary routing.
- How-to guide for deploying a client update, covering canary preparation, comparison with the
  previous build, and rollback.

### Changed

- **Upgrade note** — If any seed uses `MaxPendingRequests = 1`, raise it to at least two for
  `ASKING` and the redirected command, or set `MaxRedirects = 0` to disable redirects. With
  redirects enabled, validation rejects a single pending slot before connecting. The default of
  1,024 is unchanged.
- Each cluster seed's `ConnectTimeout` now includes discovery. Explicit topology refresh has the
  same budget. Allow time for setup and discovery, including the `CLUSTER SLOTS` fallback.
- `MOVED` updates copy only the affected slot page and its index.
- Migration integration probes use the cluster router's `ASKING` pair.

### Fixed

- Preserve delivery uncertainty when canceling partially dispatched cluster pipelines and when
  replacement setup fails after an ambiguous command. Check `DeliveryStatus` before retrying. A
  command marked `MayHaveBeenSent` may already have taken effect.
- Include script preparation and key routing in the original operation deadline.
- Retry transient transport failures while an owned benchmark or integration server starts; protocol
  errors and unexpected replies still fail immediately.
- Keep redaction regression assertions independent of checkout paths.

## [1.3.0] - 2026-12-12

### Changed

- Authenticated clusters now require `ValkeyClusterOptions.EndpointAuthorizer` to approve announced
  destinations beyond the successful seed, including mapped endpoints and sharded subscribers.
- Cluster calls reject transaction controls. Standalone transactions require one complete `MULTI`
  through `EXEC` or `DISCARD` pipeline. The client waits for `MULTI` approval before writing the
  body and retires the connection if transaction exit is uncertain. Separate transaction commands,
  `WATCH` and `UNWATCH` are unsupported.
- xUnit v3 and TraceEvent package dependencies are updated to their latest stable versions.

### Fixed

- Preserve earlier delivery and the full operation timeout on redirected commands and scripts.
- Count enumeration and encoding against pipeline deadlines and stop at the first excess command.
- Dispose failed discovery connections and reclaim closed node capacity across topology changes.
- Accept shards without slots and honor null or empty preferred endpoints during discovery.

## [1.2.1] - 2026-11-18

### Added

- .NET 11 build alongside .NET 10, with the unit suite run on both frameworks.

### Fixed

- Settle pending commands and pipelines when request admission overlaps connection shutdown.
- Validate all cluster pipeline group sizes before dispatch and account for sibling writes when
  reporting a timeout.
- Redact server error text during authenticated connection setup and require an exact `SELECT`
  acknowledgment.
- Parse chained RESP3 attributes with allocation proportional to the number of entries.

## [1.2.0] - 2026-10-29

### Added

- Fail-closed Linux descriptor measurements for concurrent recovery tests, with bounded procfs
  observations, baseline/maximum/final counts, and required Linux evidence in the manual workflow.
- Opt-in concurrent recovery/resource test and manual workflow for four owners and four subscribers,
  with exact-ID fault targeting, 64 concurrent callers, accepted-connection accounting, and resource
  samples.
- Independently timed successful lock acquisition and owner-checked release workloads in the 32-row
  round-trip profile, with distinct preplanned keys and full ownership/TTL correctness checks.
- Bounded publish-throughput and default/BCAST invalidation-latency benchmarks, with acknowledgment
  versus delivery percentiles/rates, raw samples, separate correctness tests, and a manual workflow.

### Fixed

- Align public feature availability, subscription recovery evidence, and rejected command lists with
  1.1.0.
- Lock project NuGet dependency graphs and enforce locked restores in CI and release workflows.
- Keep synchronized node connections and pending neighbors usable after ambiguous `ASKING` errors;
  `ValkeyAskingException` preserves delivery ambiguity without reporting a transport failure.
- Isolate shared cluster node connects from individual callers' cancellation and deadlines.
- Dispatch command-client push events outside the reader through a bounded 256-frame queue, with
  `DroppedPushCount` for overflow and isolated handler exceptions.
- Bound and escape server-error exception previews; omit malformed RESP payloads from protocol
  errors.
- Reject runtime `AUTH`, `SELECT`, `READONLY`, `READWRITE`, and raw `ASKING` on shared command
  connections.
- Open cluster node connections outside the shared pool lock, counting in-flight reservations
  against connection limits and releasing them on failure or disposal.
- Preserve successful command replies after a pipelined `ASKING` error; report ambiguous command
  errors without redirect or script-cache replay.
- Recover scripts only for exact server `NOSCRIPT` cache-miss messages; never repeat an `EVAL`
  fallback.

## [1.1.0] - 2026-09-06

### Added

- Focused `GET`/pipeline allocation workloads, offline EventPipe allocation-stack reports, and
  paired codec controls that distinguish parser temporaries from the owned reply graph.
- Bounded standalone cache/lock round-trip benchmark profile and manual workflow: RESP2/RESP3,
  one/eight callers, request latency percentiles, throughput, process-wide managed allocations, raw
  samples, owned-container cleanup, and separate live workload correctness tests.
- Opt-in atomic cutover writer runner and manual workflow: observe two exact writers blocked during
  migration write pause, then verify acknowledgments, binary values, expiration, and original
  sharded streams after handoff, with bounded cleanup and explicit failure-outcome accounting.
- Opt-in atomic migration concurrent-writer runner and manual workflow: acknowledge 64 bounded
  binary updates after snapshot import, then verify final values, unchanged expiration, and original
  RESP2/RESP3 sharded streams after cutover.
- Opt-in bulk `RESTORE` acknowledgment-loss runner and manual workflow: confirm one key transfer,
  withhold the second restore reply, and independently reconcile moved/duplicate binary keys,
  expirations, and original RESP2/RESP3 sharded streams without replay or cutover.
- Opt-in two-key bulk `MIGRATE` conflict runner and manual workflow: reconcile a successful transfer
  alongside an unchanged conflicting key in both batch orders and RESP2/RESP3, without replay,
  overwrite, or cutover; verify binary values, expirations, routing, and original sharded streams.
- Opt-in `RESTORE` acknowledgment-loss runner and manual workflow: withhold one confirmed
  destination success reply, observe received `IOERR` and both retained binary copies/expirations,
  and preserve RESP2/RESP3 sharded streams without replay, overwrite, or cutover.
- Opt-in source-only `MIGRATE` `IOERR` runner and manual workflow: observe a blocked destination
  restore, require transfer-socket closure before unpause, independently reconcile placement, and
  preserve data/expiration and RESP2/RESP3 streams without replay or cutover.
- Opt-in `MIGRATE` `BUSYKEY` runner and manual workflow: verify a wrapped destination conflict,
  preserved binary copies/expirations, one migration attempt, reusable command connection, and
  unchanged RESP2/RESP3 sharded streams without overwrite, replay, or cutover.
- Opt-in bounded resubscribe soak runner and manual workflow: retain RESP2/RESP3 sharded streams
  through repeated relocation, check exact settled connection/registration counts, and record
  post-warm-up heap, handle, working-set, and thread-pool resource samples.
- Opt-in `MIGRATE` reply-loss runner and manual workflow: discard one confirmed success reply,
  verify delivery ambiguity and physical-client invalidation, reconcile node-local placement without
  replay, and retain data/expiration and same-stream sharded cutover in RESP2/RESP3.
- Opt-in atomic migration rollback runner and manual workflow: close one verified export link after
  snapshot import, verify failed jobs and provisional-key cleanup, and preserve source data/sharded
  streams. Local-only migration debug is confined to the new owned rollback fixture.
- Opt-in pre-transfer atomic migration cancellation runner and manual workflow, checking
  active-to-canceled job identity, unchanged source keys/expiration/slot maps, and uninterrupted
  RESP2/RESP3 sharded streams.
- Opt-in atomic slot-migration runner and manual workflow checking correlated `EXPORT`/`IMPORT` job
  completion, binary keys and absolute expiration, and same-stream sharded relocation in
  RESP2/RESP3.
- Opt-in nonempty-key migration runner and manual workflow verifying binary `MIGRATE` transfers,
  expiration metadata, intermediate `ASK`/`TRYAGAIN` behavior, and same-stream sharded cutover.
- Opt-in native `ASK`-migration runner and manual workflow covering repeated command `ASK`/`ASKING`,
  binary values, source-local sharded subscriptions during migration, and same-stream cutover.
- Opt-in four-node primary-failover runner covering RESP2/RESP3 stream recovery with healthy and
  unavailable discovery seeds, replica-readiness/membership checks, and a manual Primary failover
  workflow.
- Opt-in owned three-primary slot-migration runner, bounded RESP2/RESP3 same-stream recovery checks,
  random loopback ports, ownership-verified cleanup, and a manual Slot migration workflow. Live
  execution remains explicitly opt-in.
- Opt-in established sharded subscription topology recovery with the same handle and bounded queue,
  serialized temporary discovery, bounded known-primary fallback, restoration `MOVED`/`ASK`
  handling, and loss/attempt/relocation counters, with deterministic lifecycle, TLS, and
  resource-bound coverage; live empty-slot migration and single-primary failover passed on Valkey
  9.1.2.
- Bounded initial sharded subscription `ASK` handling with slot/endpoint validation, same-socket
  `ASKING` before `SSUBSCRIBE`, seed TLS/ACL preservation, and unchanged slot ownership.
  Same-endpoint recovery repeats `ASKING`; live `ASK` migration evidence remains pending.
- RESP2/RESP3 sharded subscriber mode and a bounded cluster subscriber with dedicated slot-routed
  streams, endpoint mapping, initial `MOVED`-triggered topology refresh, and explicit topology-loss
  failures by default, with optional topology recovery.
- Sharded lifecycle regressions and gated three-primary live `SPUBLISH`/`SSUBSCRIBE` integration
  cases.
- Standalone RESP3 tracking client with binary invalidations, `NOLOOP`, `BCAST`/`PREFIX`, tracking
  re-enablement on replacement, and bounded async delivery with invalidate-all on overflow or loss.
- Tracking lifecycle regressions and gated live invalidation/recovery cases; no local cache or
  cluster-tracking consistency claim is included.
- Opt-in subscriber recovery with bounded equal-jitter backoff, a total recovery deadline, restored
  channel/pattern streams, local unsubscribe during restoration, and loss/attempt/success counters.
- Subscriber recovery regressions covering ambiguous changes, restoration races, repeated losses,
  TLS/session settings, parsing bounds, and disposal; an explicitly gated live connection-kill test.
- Dedicated RESP2/RESP3 subscriber with binary channel/pattern streams, independent local handles,
  bounded drop-incoming queues and drop counters, bounded acknowledgment lifecycle, and terminal
  cancellation/disposal semantics. Sharded subscriptions use a separate mode; RESP3 tracking uses
  its own command-client API.
- Bounded RESP2/RESP3 concurrent connection-loss regressions and recovery from a non-listening
  loopback endpoint without replaying an unsent write.
- Opt-in, ownership-validated Docker stop/start runner with configurable cycles, resource samples,
  independent cleanup, and a manual Resilience workflow. Live restart execution remains opt-in.
- Opt-in connection-owner metrics and activity tracing using only BCL APIs, with fixed-cardinality
  operation/error tags, reconnect/attempt counts, durations, and an active-operation gauge.
- Listener exception isolation, privacy, and ambient-trace regression tests, and live recovery
  telemetry assertions; no command text, keys, values, credentials, or endpoint labels are recorded.
- Standalone connection ownership with shared bounded connection attempts, capped exponential
  backoff and jitter, fail-fast admission, lifecycle health, and explicit per-operation retry
  opt-in.
- Owner command, pipeline, and script deadlines covering connection acquisition and execution while
  preserving delivery ambiguity across authorized retries; ordinary writes are never replayed.
- Deterministic recovery/cancellation/admission coverage and live repeated connection-loss recovery
  with restored RESP2/RESP3, database, client-name, and script-cache state.
- Binary-safe structured Lua scripts with separate keys and arguments, cached `EVALSHA` execution,
  coordinated `NOSCRIPT` recovery, isolated deadlines, and source-bearing pipeline commands.
- Cluster script routing with cross-slot validation and fresh `ASKING` for every recovery attempt.
- Live script-cache recovery and owner-checked lease release/extension coverage.
- Explicit command delivery status for server, protocol, transport, cancellation, and
  operation-timeout failures.
- Isolated per-operation deadline methods for standalone and cluster generic commands and pipelines;
  late replies remain in the bounded FIFO and are drained without invalidating healthy connections.
- Configurable response-drain timeout that terminates a connection when a reply retained after an
  isolated deadline never arrives, settling all pending work without reassigning FIFO reply slots.

### Changed

- Parsing complete unsigned decimal bulk-length headers directly from the bounded reader buffer
  avoids temporary length arrays/strings. The 1 KiB reply codec control saves 64 B/reply; signed,
  null, streamed, fragmented, and malformed headers retain the existing parser path.

### Fixed

- Skip failed/loading former primaries during cluster discovery when a promoted primary is
  available. Keep opt-in subscription recovery waiting within its existing budget while no primary
  is available; ordinary command transport failures are still not replayed.
- Separate subscriber acknowledgment deadlines/caller cancellation from reader shutdown. Pending
  completions report terminal loss or disposal; socket disposal still interrupts outstanding I/O.
  Add cross-mode disposal, cancellation, and deadline regression coverage.
- Preserve completed subscriber acknowledgments and sanitized server rejections when an immediate
  remote close races with the lifecycle caller. Confirmed handles retain buffered messages; closing
  before acknowledgment still fails the operation.

## [1.0.0] - 2026-09-04

First stable release of ValkeyDotNet.

### Added

- Dependency-free RESP2 and RESP3 client implemented entirely with the .NET base class library.
- Binary-safe generic command API and typed helpers for common string, counter, and hash operations.
- TCP and TLS connections, ACL authentication, client naming, and logical database selection.
- Command pipelining and concurrent single-socket multiplexing with FIFO reply matching.
- Continuous RESP3 push-frame delivery outside subscription mode.
- Primary-routed Valkey Cluster support using `CLUSTER SHARDS` with `CLUSTER SLOTS` fallback.
- CRC16 hash-slot and hash-tag routing, endpoint mapping, bounded `MOVED` and `ASK` handling, and
  slot-grouped cluster pipelines.
- Configurable bounded connections per cluster node for response head-of-line isolation.

### Reliability and security

- Response byte, decoded-element, nesting-depth, and pending-request limits.
- Connection invalidation after ambiguous cancellation, transport failure, or protocol failure.
- Rejection of commands that would silently change connection state or reply framing.
- Platform TLS certificate validation by default and credential-safe exception behavior.

### Compatibility

- Verified against Valkey 9.1, 8.1, and 7.2.
- Includes deterministic protocol, transport, cancellation, concurrency, TLS, and cluster tests plus
  disposable live standalone and three-primary cluster suites.
