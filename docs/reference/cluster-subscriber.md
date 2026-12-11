# Sharded Pub/Sub

`ValkeyClusterSubscriber` discovers cluster primaries and routes each binary shard channel using
the same CRC16/hash-tag slot calculation as command keys. Every returned `ValkeyShardedSubscription`
owns a separate dedicated subscriber socket and bounded async stream. Discovery and publishing
connections never enter subscription mode.

## Routing and delivery modes

| API | Wire commands | Routing |
|---|---|---|
| `ValkeySubscriber` default mode | SUBSCRIBE/PSUBSCRIBE, UNSUBSCRIBE/PUNSUBSCRIBE | Caller-selected endpoint; global channels and patterns. |
| `ValkeySubscriber` with `UseShardedPubSub=true` | SSUBSCRIBE/SUNSUBSCRIBE | Caller-selected endpoint; no automatic cluster discovery. Only `SubscribeShardedAsync` is accepted. |
| `ValkeyClusterSubscriber.SubscribeAsync` | SSUBSCRIBE/SUNSUBSCRIBE | Discovered slot primary; independent connection per handle, including duplicate channel names. |
| `ValkeyClusterClient.ExecuteAsync(channel, new ValkeyCommand("SPUBLISH", channel, payload), token)` | SPUBLISH | Existing bounded command routing and redirect handling. |

Sharded and global Pub/Sub use separate channel namespaces. There are no sharded patterns. Global
and sharded subscriptions cannot be mixed on one `ValkeySubscriber`. `ValkeyPubSubMessage.IsSharded`
identifies `smessage`; its `Pattern` is null. Channels and payloads remain binary-safe.

The server forwards sharded publications within the owning shard, unlike global publications.
See the official [SSUBSCRIBE command](https://valkey.io/commands/ssubscribe/) and
[sharded Pub/Sub specification](https://valkey.io/topics/pubsub/#sharded-pubsub).

## Cluster subscriber options

| Option | Default | Bound or behavior |
|---|---|---|
| `Cluster` | New `ValkeyClusterOptions` | SHARDS/SLOTS discovery, endpoint mapping, and seed transport/security/parser settings. Database must be zero. |
| `MaxSubscriptions` | 256 | 1–16,384 retained handles/dedicated sockets. Terminal handles retain capacity until disposed. |
| `MaxConcurrentOperations` | 64 | 1–1,048,576 admitted lifecycle operations; excess calls fail with `ValkeyCapacityException`. |
| `QueueCapacity` | 128 | 1–1,048,576 buffered messages per handle. Incoming overflow is dropped and counted. |
| `MaxChannelBytes` | 16 KiB | 1 byte–1 MiB configured ceiling; empty channel names remain valid. |
| `OperationTimeout` | 10 seconds | Total admission, connect, topology-refresh, and acknowledgement budget. |
| `EnableReconnect` | false | Opt-in restoration on the same endpoint after transport loss. |
| `EnableTopologyRecovery` | false | Refreshes routing after transport loss or a valid server shard removal; implies reconnect. Preserves the handle and queue. |
| `MaxTopologyRefreshEndpoints` | 4 | 1–32 distinct discovery endpoints per refresh: original seed, then known primaries. |
| `MaxReconnectAttempts` | 3 | 1–100 attempts per recovery cycle. Each attempt allows at most `Cluster.MaxRedirects` restoration redirects. |
| `InitialReconnectDelay` / `MaxReconnectDelay` | 100 ms / 2 seconds | Bounded equal-jitter exponential backoff. |
| `RecoveryTimeout` | 30 seconds | Total recovery budget, including backoff, discovery admission, connections, redirects, and restoration acknowledgements. |

Retained discovery uses at most `Cluster.MaxNodeConnections` ordinary connections. With topology
recovery enabled, refresh uses at most **one additional temporary discovery socket** per cluster
subscriber, serialized separately from lifecycle operations. These are separate from the dedicated
subscription limit. Lifecycle writes are serialized, while socket readers and
consumer streams operate independently. No extra message-forwarding worker or application callback
runs on a socket reader. A single channel can also share local handles within a node-level
`ValkeySubscriber`; only its last handle sends SUNSUBSCRIBE.

## Initial routing and topology changes

An initial `MOVED` rejection closes the attempted subscriber, refreshes topology through the existing
validated discovery parser, and retries the channel's current primary. The initial attempt plus at
most `Cluster.MaxRedirects` redirects (MOVED and ASK combined) share one operation deadline.
Endpoint text from a MOVED rejection is discarded, not followed.

Initial `ASK` closes the rejected socket, validates the reported slot against the binary channel,
and opens a dedicated connection to the mapped redirect endpoint. After HELLO/session setup, it
sends `ASKING`, requires a simple-string `OK`, and sends SSUBSCRIBE next on that same socket.
There is no intervening application command or shared command connection. ASK does not update slot
ownership; later subscriptions still begin at the known primary. This follows the
[ASKING contract](https://valkey.io/commands/asking/) and
[cluster redirect semantics](https://valkey.io/topics/cluster-spec/#ask-redirection).

ASK redirect text is limited to 1,024 ASCII bytes in addition to the normal RESP limits. Invalid
slots, ports, host syntax, control bytes, and extra fields fail with sanitized cluster errors.
DNS names, IPv4, bracketed/unbracketed IPv6, and empty-host redirects are supported; an empty host
uses the source connection's host. `EndpointMapper` applies before connecting. The cluster applies
the [cluster endpoint authorization policy](valkey-cluster-client.md#options) to mapped
destinations during discovery, ASK and recovery. The mapper and server-announced addresses must
remain within the cluster's trusted network boundary: redirected
connections reuse seed TLS, certificate validation, ACL, protocol, client-name, and parser settings.
Raw redirect text is not included in public exception messages or inner exceptions.

When opted-in same-endpoint recovery replaces an ASK-established socket, it repeats ASKING before
restoring the one shard registration. Without topology recovery, a new redirect during restoration
remains terminal. The node-level `ValkeySubscriber` alone does not follow ASK.
`RefreshTopologyAsync` changes routing for future subscriptions only; it does not move, duplicate,
or recreate existing streams.

Native Valkey legacy migration does not normally issue ASK for SSUBSCRIBE/SPUBLISH: sharded
channels remain on the source until SETSLOT NODE completes ownership transfer. Subscriber ASK
handling is defensive compatibility behavior, verified through scripted loopback replies. The
[native routing source](https://github.com/valkey-io/valkey/blob/9.1/src/cluster.c#L1126-L1139)
distinguishes this from missing-key command ASK; the
[ASK-migration runner](../how-to/run-ask-migration-tests.md) checks both behaviors without fabricating
subscriber redirects.

## Established subscription recovery

Set `EnableTopologyRecovery = true` to keep the same handle, enumerator, bounded queue, and
`Completion` task across recoverable topology changes. A transport loss or a well-formed unsolicited
SUNSUBSCRIBE for the confirmed channel retires the old socket and starts the existing subscriber's
single recovery loop. It refreshes the slot map and restores SSUBSCRIBE at the current primary.
Restoration MOVED responses trigger another validated refresh; ASK uses the dedicated ASKING
sequence above without changing ownership. No message-forwarding queue or second reader is added.

Each refresh tries the original seed followed by distinct known primaries, capped by
`MaxTopologyRefreshEndpoints`. Each candidate has the seed's `ConnectTimeout` budget covering both
connection and discovery, within the total recovery deadline. Transport failure or candidate timeout
can try the next node; authentication, permission, TLS validation, invalid topology, and malformed
RESP failures are terminal. Temporary discovery connections are disposed before trying another
candidate. All discovered connections retain seed security and parser settings. A cluster with no
reachable known primary cannot recover through this policy; it does not discover unknown replicas
or provide Sentinel discovery.

Without this option, unsolicited shard removal remains a terminal `ValkeyClusterException`.
Malformed acknowledgements and deliveries remain terminal `ValkeyProtocolException` in either mode.
Exhausted recovery/redirect budgets complete the stream with a terminal failure; the handle must
still be disposed to release capacity. During recovery, unsubscribe removes local intent and closes
the handle without waiting for the server; disposal cancels and joins discovery/restoration.

This is reactive recovery, not proactive topology polling or silent-partition detection. Missed
messages are not replayed or counted; this API provides no durable delivery, cache-state
reconstruction, or exactly-once guarantee. Consumers must reconcile application state after loss.

`CLUSTER SHARDS` discovery ignores primaries marked `fail` or `loading`, including a failed former
primary still listed beside its promoted replica. Missing health remains accepted for compatibility;
unknown health values are rejected. If only unavailable primaries are advertised, subscription
recovery retries discovery within its configured endpoint/attempt/deadline limits. Initial discovery
and ordinary explicit topology refresh fail instead of installing that unavailable map. This does
not add automatic retries of command writes. Health semantics follow the
[Valkey command contract](https://valkey.io/commands/cluster-shards/).

## Handle lifecycle

`ReadAllAsync` exposes the bounded binary stream; multiple enumerators compete, and cancelling
enumeration does not unsubscribe. `DroppedMessages`, `IsConnected`, `IsReconnecting`,
`ConnectionLosses`, `ReconnectAttempts`, `SuccessfulReconnects`, `SuccessfulRelocations`, `Failure`,
and `Completion` describe the underlying subscriber lifetime. Losses include valid server shard
removal; successful relocations count recoveries to a different mapped host or port. Attempts count
outer recovery attempts, not individual redirect sockets. Local overflow alone increments drops.
State is a snapshot, not a silent-partition detector. Polling counters are not Meter instruments.

`UnsubscribeAsync` sends SUNSUBSCRIBE and then closes the handle's dedicated socket. Once admitted,
failure or cancellation also closes that handle. Cancellation before admission leaves it active.
Operation deadline expiry is typed as `ValkeyCommandTimeoutException`; a written lifecycle command
is delivery-ambiguous. Caller cancellation after writing retains `ValkeyCommandCanceledException`.

`DisposeAsync` on a handle closes its socket directly without waiting for an acknowledgement or
lifecycle admission, and releases capacity only after the physical reader/recovery stops. Disposing
the cluster subscriber cancels acquisition, closes every retained stream, and disposes discovery
connections. Duplicate channel handles on separate sockets remain independent.

## Verification scope

The [cutover writer runner](../how-to/run-cutover-writes-tests.md) passed RESP2/RESP3 on Valkey 9.1.2
on 2026-09-06. Two exact writer connections were observed blocked during migration write pause;
their updates were acknowledged after handoff, with binary values and original expiration retained.
Paired updates before and after the queued phase also passed. The original sharded stream relocated
once with zero drops; the stationary stream had no loss or drops. This is bounded healthy cutover,
not sustained contention, simultaneous transport failure, or uninterrupted publishing. See the
[execution record](resilience-evidence.md#atomic-cutover-queued-writes--2026-09-06).

The [atomic writer runner](../how-to/run-atomic-writes-tests.md) passed RESP2/RESP3 on Valkey 9.1.2
on 2026-09-05. Two logical writers acknowledged 64 updates after snapshot import and before write
pause; the destination retained final binary values and exact expiration after successful cutover.
The original stream relocated once and delivered again with zero drops; the stationary stream
had no loss or drops. This does not prove writes spanning cutover or uninterrupted publishing.
See the [execution record](resilience-evidence.md#atomic-migration-post-snapshot-writes--2026-09-05).

The [bulk acknowledgment-loss runner](../how-to/run-bulk-ack-loss-tests.md) passed RESP2/RESP3 on
Valkey 9.1.2 on 2026-09-05. One confirmed key transfer followed by a withheld second RESTORE reply
produced IOERR and independently observed destination-only/duplicate-copy placement. Values and
expiration metadata were preserved, maps stayed source-owned, and original streams survived with
zero losses/attempts/relocations/drops. No replay, overwrite, cutover, or winner policy ran. This is
a two-key timeout observation, not concurrent-writer or uninterrupted-publishing evidence. See the
[execution record](resilience-evidence.md#bulk-restore-acknowledgment-loss--2026-09-05).

The [bulk MIGRATE conflict runner](../how-to/run-bulk-conflict-tests.md) passed all four RESP2/RESP3
and batch-order cases on Valkey 9.1.2 on 2026-09-05. One key moved despite the batch's received
BUSYKEY error; both copies of the conflicting key retained their distinct values and TTL semantics.
Independent placement checks, ASK/TRYAGAIN, and source-owned slot maps were verified. Original
source-local and stationary streams survived with zero losses/attempts/relocations/drops, without
replay, overwrite, or cutover. This is two-key received-conflict evidence, not bulk IOERR, concurrent
mutation, or a production winner policy. See the
[execution record](resilience-evidence.md#bulk-migrate-partial-success--2026-09-05).

The [RESTORE acknowledgment-loss runner](../how-to/run-restore-ack-loss-tests.md) passed RESP2/RESP3
on Valkey 9.1.2 on 2026-09-05. A relay withheld one confirmed destination success reply until source
MIGRATE returned IOERR. Independent observations found both intact binary copies with stable expiry;
source maps and original streams were preserved with zero losses/attempts/relocations/drops. No
replay, overwrite, cutover, or production conflict policy ran. This is single-key duplicate-copy
evidence, not bulk partial success, concurrent mutation, or uninterrupted publishing during the
source stall. See the [execution record](resilience-evidence.md#restore-acknowledgment-loss--2026-09-05).

The [source-only MIGRATE IOERR runner](../how-to/run-migrate-ioerr-tests.md) passed RESP2/RESP3
on Valkey 9.1.2 on 2026-09-05. A blocked destination restore caused one received IOERR; its socket
closed before unpause, and independent reads confirmed unchanged source data and an empty target.
Original streams and slot ownership remained source-local, with zero losses/attempts/relocations/
drops. No replay or cutover occurred. This is before-restore source-only evidence, not duplicate-copy
reconciliation or uninterrupted publishing during the source stall. See the
[execution record](resilience-evidence.md#source-only-migrate-ioerr--2026-09-05).

The [MIGRATE BUSYKEY runner](../how-to/run-busykey-tests.md) passed RESP2/RESP3 on Valkey 9.1.2
on 2026-09-05. A received destination conflict preserved both binary values/expirations, source
ownership, and the same source-local and stationary streams with zero losses/attempts/relocations/
drops. No overwrite, replay, or cutover occurred. This is conflict rejection, not IOERR or a
production reconciliation policy. See the
[execution record](resilience-evidence.md#migrate-busykey-conflict--2026-09-05).

The [bounded resubscribe soak](../how-to/run-resubscribe-soak-tests.md) passed RESP2/RESP3 on
Valkey 9.1.2 on 2026-09-05: four warm-up plus 30 measured relocations per protocol, unchanged
streams, one reconnect attempt per relocation, zero local drops, exact settled server connection
and registration counts, and bounded post-GC heap. All six owned containers/two networks were
removed. This is a short sequential run, not prolonged soak, peak-socket/task-count evidence,
or TLS/storm certification; macOS handle counts were unsupported. See the
[resource measurements](resilience-evidence.md#bounded-resubscribe-soak--2026-09-05).

The [MIGRATE reply-loss runner](../how-to/run-migrate-reply-loss-tests.md) passed RESP2/RESP3 on
Valkey 9.1.2 on 2026-09-05. A successful transfer's reply was withheld, the caller reported delivery
ambiguity, and independent reads reconciled key placement without replay. Sharded delivery stayed
source-local until planned cutover, then the same stream relocated once with zero drops. This is
client-facing reply loss, not server-to-server IOERR or duplicate-copy resolution. See the
[execution record](resilience-evidence.md#migrate-reply-loss-reconciliation--2026-09-05).

The [post-snapshot rollback runner](../how-to/run-atomic-rollback-tests.md) passed RESP2/RESP3 on
Valkey 9.1.2 on 2026-09-05. Two provisional destination keys were observed before closing the exact
export link. Both jobs failed and imported keys disappeared; source values/expiration, ownership,
registrations, and the same sharded stream survived with zero losses, attempts, relocations, or drops.
This is pre-cutover link failure, not interruption inside a partial snapshot or post-handoff recovery.
See the [execution record](resilience-evidence.md#post-snapshot-atomic-rollback--2026-09-05).

The [pre-transfer cancellation runner](../how-to/run-atomic-cancellation-tests.md) passed RESP2/RESP3
on Valkey 9.1.2 on 2026-09-05. An observed active export became cancelled before transfer; source
ownership, binary keys/expiration, registrations, and the original sharded stream stayed unchanged,
with zero connection losses, attempts, relocations, or drops. This does not cover partial-import
rollback or late cancellation. See the
[execution record](resilience-evidence.md#pre-transfer-atomic-cancellation--2026-09-05).

The [atomic slot-migration runner](../how-to/run-atomic-migration-tests.md) passed RESP2/RESP3 on
Valkey 9.1.2 on 2026-09-05. Correlated EXPORT/IMPORT jobs completed successfully; two binary strings
retained exact values and absolute expiration metadata. The same stream relocated once with zero
drops; slot maps, source/destination registrations, unrelated-channel isolation, and cleanup passed.
This is healthy quiescent migration, not migration-failure or concurrent-write evidence. See the
[execution record](resilience-evidence.md#atomic-slot-migration--2026-09-05).

The [nonempty-key migration runner](../how-to/run-key-transfer-tests.md) passed RESP2/RESP3 on
Valkey 9.1.2 on 2026-09-05. Two binary keys per case moved with MIGRATE while sharded delivery
remained on the source; cutover preserved the same stream and produced one relocation with zero
drops. Binary values, expiration metadata, partial-migration ASK/TRYAGAIN, server registrations,
and cleanup passed. This is healthy single-key legacy migration, not atomic migration or transfer
failure recovery. See the [execution record](resilience-evidence.md#nonempty-key-migration--2026-09-05).

On 2026-09-05, the native ASK-migration cases passed RESP2/RESP3 on Valkey 9.1.2: repeated key-command
ASK/ASKING, binary values, unchanged routing during migration, source-local existing/new shard
registrations, and same-stream relocation after cutover. This supplies native migration behavior
evidence, not live subscriber-ASK injection or nonempty-key transfer. See the
[execution record](resilience-evidence.md#native-ask-migration--2026-09-05).

The [isolated primary-failover runner](../how-to/run-primary-failover-tests.md) passed four cases on
Valkey 9.1.2 on 2026-09-05: RESP2/RESP3 with a healthy seed and with the stopped primary as the only
seed. Natural replica promotion, unchanged handles/streams, resumed binary delivery, one promoted
registration, unrelated-channel isolation, zero queue drops, and cleanup all passed. The experiment
exposed and fixed selection of a failed former primary ahead of its promoted replica. Seven new
regressions and all 442 Debug/Release unit cases passed. These runs use an explicit recovery budget;
they do not certify default budgets or sustained resource stability. See the
[execution record](resilience-evidence.md#primary-failover-runner--2026-09-05).

An opt-in [isolated slot-migration runner](../how-to/run-slot-migration-tests.md) now exercises
real legacy empty-slot moves while retaining established handles. On 2026-09-05, both RESP2/RESP3
cases passed on Valkey 9.1.2: three moves per protocol, six successful relocations, zero local queue
drops, and verified cleanup of the two fresh clusters. Binary delivery, server registration
ownership, unchanged streams, and unrelated-channel isolation passed. This is legacy empty-slot
migration evidence, not primary-failover, forced-ASK, or soak evidence. See the
[execution record and limits](resilience-evidence.md#slot-migration-runner).

The topology-recovery increment adds 32 scripted loopback cases covering RESP2/RESP3 same-stream
relocation after transport loss or server shard removal, restoration MOVED/ASK, redirect limits,
invalid/denied replies, seed fallback and endpoint caps, discovery timeout, disposal/unsubscribe,
TLS/ACL/client-name/parser-bound preservation, and three relocation cycles with one retained queue.
These tests do not establish live migration/failover compatibility, long-duration resource stability,
or throughput/allocation performance. Maintainer security review of recovery endpoint handling is
required before release.

On 2026-09-05, `just ci` and the full Release suite passed all 435 cases with no failures or skips;
Debug/Release builds and formatting were clean. Five additional Release runs of all 77 cluster
subscriber cases also passed. Release/repeat results are under
`artifacts/resilience/sharded-relocation/`. No live topology experiment was run for this increment.

The initial ASK increment passed all 403 unit cases locally on 2026-09-05, including 33 new cases
for RESP2/RESP3 binary routing, unchanged slot ownership, endpoint mapping, bounded redirect loops,
ASK-to-MOVED transitions, malformed/oversized redirects, ASKING rejection, timeout/cancellation/
disposal, TLS/ACL preservation, and repeated ASKING on same-endpoint recovery. These are scripted
loopback and parser tests; no live ASK/slot-migration experiment was run for this increment.
The full Release suite also passed all 403 cases, and five repeated runs of the 45 cluster-subscriber
cases passed without failures or skips. Formatting and Debug/Release builds were clean. Results
are recorded locally under `artifacts/resilience/sharded-ask/`. Redirect parsing and endpoint trust
handling require maintainer security review before release.

Deterministic cases cover RESP2/RESP3 binary and fragmented delivery, separate modes, duplicate
handles, endpoint mapping, initial MOVED refresh, bounded/sanitized redirect failures, unsolicited
unsubscription, same-endpoint restoration, queue overflow, parser bounds, admission cancellation,
deadlines, and disposal. These tests do not establish live cluster compatibility or topology migration.

The live `ShardedPubSubRoutesAcrossThreePrimariesWithIndependentDuplicateHandles` cases are gated by
`VALKEYDOTNET_CLUSTER_ENDPOINTS` and optional `VALKEYDOTNET_CLUSTER_MAPPED_HOST`. They exercise
RESP2/RESP3 channels covering three primary slot ranges, SPUBLISH, binary payloads, independent
duplicate handles, and final unsubscription. Both cases passed locally on 2026-09-05 against a fresh
three-primary Valkey 9.1.2 cluster, with no failures or skips. Announced node hostnames were mapped
to localhost-published ports. The host was macOS arm64 with SDK 10.0.400 and runtime .NET 10.0.11;
servers ran Linux aarch64 without TLS. Each node had a 128 MiB memory limit and one CPU budget.
All 16,384 slots were healthy before testing. Afterward every node had zero keys, no shard channels,
and no remaining application client connections. All three owned containers and their network were
removed after ownership-label checks; existing containers were untouched. The local result is
`artifacts/resilience/sharded-mto9sn1m/sharded.trx`.

This live success is separate from overall unit-suite readiness: immediate-close acknowledgement
and rejection regressions failed intermittently during that verification session. A subsequent
shutdown-isolation change passed the expanded unit suite and repeated runs. See
[subscriber verification evidence](subscriber.md#verification-evidence).
Other atomic failure timing/late cancellation, server-to-server transfer-error reconciliation, TLS recovery, prolonged soak, and performance
evidence remain separate work.
