# `ValkeyClusterClient`

For key-routed Lua scripts, see the [script API reference](scripts.md). Script methods validate that
all keys share a slot and recover the script cache on the selected physical connection.

An asynchronous key-routed client for Valkey Cluster. Implements `IAsyncDisposable`.

Namespace: `ValkeyDotNet`.

## Unreleased changes

- Each seed gets one `ConnectTimeout` for opening the socket, setup, discovery and fallback.
  Expiry closes that attempt and advances to the next seed. Caller cancellation ends discovery.
  Explicit refresh uses the successful seed's budget across acquisition and discovery. Expiry
  leaves the previous map published and late replies follow the normal drain policy.
- With `MaxRedirects > 0`, every seed must set `MaxPendingRequests >= 2` for the
  `ASKING` pair. Validation occurs before any socket opens. With redirects disabled, one slot is valid.
- Cancelling a pipeline after any node group completed or may have sent commands raises
  `ValkeyCommandCanceledException` with `MayHaveBeenSent`. A group that already completed
  keeps its connection. Cancellation before admission of every group remains ordinary cancellation.

## Lifecycle

```csharp
public static Task<ValkeyClusterClient> ConnectAsync(
    ValkeyClusterOptions? options = null,
    CancellationToken cancellationToken = default)
```

Tries seed nodes in order. The first seed that completes the `HELLO` handshake and returns a valid,
complete `CLUSTER SHARDS` response supplies the initial 16,384-slot primary map. If the server
rejects `CLUSTER SHARDS`, discovery falls back to `CLUSTER SLOTS`. The connected seed is retained;
connections to other primaries are opened lazily and reused.

SHARDS ignores shards with an empty slot list. The remaining ranges must cover every slot.
A null or empty preferred endpoint uses the discovery host with the advertised port. A missing
endpoint field permits fallback to hostname or IP. An explicit `?` rejects discovery.

SHARDS discovery skips primaries marked `fail` or `loading`, so a failed former master is not
selected ahead of its promoted online replacement. Missing health is accepted for compatibility;
unknown health is rejected. Initial discovery and explicit refresh reject a map with no available
primary for a shard rather than installing it. Only opt-in
[sharded subscription recovery](cluster-subscriber.md#established-subscription-recovery) retries
unavailable-primary discovery within its existing recovery budget; command writes are not replayed.

```csharp
public ValueTask DisposeAsync()
```

Idempotent. Closes every node connection opened by the cluster client.

## Options

`ValkeyClusterOptions` controls discovery, connection limits and routing.

| Member | Default | Meaning |
|---|---|---|
| `SeedNodes` | one default `ValkeyClientOptions` | Nodes tried during discovery. The successful seed's TLS, authentication, protocol, database, connect and response-drain timeouts, pending-request limit, and parser settings are copied to discovered node connections. |
| `MaxRedirects` | `5` | Maximum `MOVED` or `ASK` redirects followed for one command. Valid range: 0–16. |
| `MaxNodeConnections` | `256` | Maximum retained and in-flight reserved node connections, bounding file-descriptor and memory growth as endpoints change. Valid range: 1–16,384. |
| `ConnectionsPerNode` | `1` | Multiplexed connections opened per active node. Values above one reduce response head-of-line blocking between independent workloads. Valid range: 1–16 and no greater than `MaxNodeConnections`. |
| `EndpointMapper` | `null` | Optional translation from an announced host and port to a reachable or TLS-valid endpoint. The returned endpoint is validated before use. |
| `EndpointAuthorizer` | `null` | Approves a normalized destination after mapping. With a password, the default restricts announcements to the successful seed. |

`EndpointAuthorizer` is an optional `Func<ValkeyClusterEndpoint, bool>`.
It runs after mapping and validation for each proposed route, including SHARDS, SLOTS, MOVED,
ASK and sharded subscription recovery. The callback receives the normalized host (uppercase,
without IPv6 brackets or a trailing dot) and port. Returning false rejects the route with
`ValkeyClusterException` before publication or connection. Explicit seed connections use their
own configured trust settings. The callback can run concurrently and applies when routes are
created. Changes to the callback's backing data do not revoke existing routes or connections.

With no callback, a seed configured with a password authorizes only its own normalized host
and port. A passwordless seed retains automatic discovery. A mapper alone does not authorize
a destination. See [Configure trusted destinations](../how-to/use-cluster.md#authorize-cluster-destinations).

At least one seed is required. Every seed is validated before networking begins. Lazy node connections
reserve capacity before connecting outside the shared pool lock. Calls to the same node share its
pending acquisition; another node's connect does not block existing routes or topology refresh.
Each caller's cancellation or deadline ends only its own acquisition wait. Shared connects use the
cluster lifetime token and the configured `ConnectTimeout`, and can complete even if every waiter
has left. Failed attempts release their reservations and sockets.
At capacity, the client reclaims closed connections across all pools, including retired endpoints.
Disposal cancels and joins pending connects.

## Routing

```csharp
public Task<RespValue> ExecuteAsync(
    ValkeyArgument routingKey,
    ValkeyCommand command,
    CancellationToken cancellationToken = default)

public Task<RespValue> ExecuteWithDeadlineAsync(
    ValkeyArgument routingKey,
    ValkeyCommand command,
    TimeSpan timeout,
    CancellationToken cancellationToken = default)
```

The routing key is hashed with CRC16/XMODEM and reduced to one of 16,384 slots. A non-empty substring
inside the first `{...}` pair is used as the hash tag. The caller must supply a routing key belonging
to the command and must keep every key in a multi-key command in that same slot. Server `CROSSSLOT`
errors are propagated as `ValkeyServerException`.

`MOVED` redirects update the reported slot assignment before retrying. `ASK` redirects do not update
the slot map; the client pipelines `ASKING` and the redirected command on the same node connection.
Both pipelined replies are consumed. The redirected command's successful reply is returned even if
`ASKING` returned an error. If both replies are errors, `ValkeyAskingException` reports
`MayHaveBeenSent` and carries the command error as its inner exception; no redirect or script-cache
recovery follows that result. The socket remains in the pool and pending callers keep their reply
slots. Missing replies retain the transport/deadline ambiguity rules.
Session-changing commands are rejected as on [`ValkeyClient`](valkey-client.md).
Cluster calls also reject all `MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH` commands
before dispatch, including complete transaction pipelines.

Redirect endpoints with an empty host reuse the current host, and IPv6 endpoints are split at the
last colon. A redirect reporting a slot different from the routing key is rejected. Malformed
redirects throw `ValkeyClusterException`.

`ExecuteWithDeadlineAsync` applies one deadline across lazy node connection, the initial command,
and all bounded redirects. A timeout after any command attempt reports `MayHaveBeenSent`; the
affected node connection drains a late reply. If the reply does not arrive within the seed's
`ResponseDrainTimeout`, the physical connection is retired and replaced for the next command; the
ambiguous timed-out command is not replayed.

```csharp
public Task RefreshTopologyAsync(CancellationToken cancellationToken = default)
```

Reloads and atomically replaces the complete slot map from the original seed endpoint.

## Cluster pipelines

```csharp
public Task<IReadOnlyList<RespValue>> ExecutePipelineAsync(
    IEnumerable<ValkeyClusterCommand> commands,
    CancellationToken cancellationToken = default)

public Task<IReadOnlyList<RespValue>> ExecutePipelineWithDeadlineAsync(
    IEnumerable<ValkeyClusterCommand> commands,
    TimeSpan timeout,
    CancellationToken cancellationToken = default)
```

Each `ValkeyClusterCommand` pairs a command with its routing key. The client groups commands by the
current primary, pipelines each node group, and executes independent groups concurrently. Replies
retain the caller's input order. Ordinary server errors remain in place; `MOVED` and `ASK` replies
are followed individually only after their initial node pipeline has been drained.
The client checks every node group's size against `MaxPendingRequests` before dispatch.
The deadline method shares one deadline across all node groups and redirect work. A pipeline
timeout reports `NotSent` only when every group can establish that it sent no command.
If any group completed or delivery is uncertain, it reports `MayHaveBeenSent`.

## Convenience methods

The cluster client provides key-routed forms of `GET`, `SET`, `DEL` for one key, `INCRBY`, `HSET`, and
`HGET`, plus `PingAsync` against the seed connection. Their return types and expiry semantics match
the corresponding `ValkeyClient` methods.

## Scope

The current cluster layer routes commands to primaries. It does not yet provide replica reads,
cluster-wide scans, automatic command-key discovery, cross-slot command splitting, Sentinel
discovery, general-purpose connection pooling, or transport retries. A transport failure is never retried
automatically because the library cannot know whether a write reached the server.
