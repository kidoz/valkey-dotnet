# Use a Valkey Cluster

Configure one or more seed nodes; multiple seeds improve initial discovery availability. Every seed
should use the same authentication and TLS policy because the successful seed's connection settings
are reused for discovered primaries.

```csharp
await using var cluster = await ValkeyClusterClient.ConnectAsync(
    new ValkeyClusterOptions
    {
        SeedNodes =
        [
            new ValkeyClientOptions { Host = "valkey-a.example.com", Port = 6379, UseTls = true },
            new ValkeyClientOptions { Host = "valkey-b.example.com", Port = 6379, UseTls = true },
        ],
        MaxRedirects = 5,
        MaxNodeConnections = 256,
        ConnectionsPerNode = 2,
    }
);

await cluster.SetStringAsync("user:42", "online", TimeSpan.FromMinutes(5));
var value = await cluster.GetStringAsync("user:42");
```

One connection per node already multiplexes concurrent commands. Increase `ConnectionsPerNode` when
separate workloads—especially blocking commands—need isolation from FIFO response head-of-line
blocking; it is not required for ordinary request concurrency.

## Upgrade from 1.3.0

Check every seed before deploying 1.4.0. If you have set `MaxPendingRequests = 1`, raise it
to at least two so the client can send `ASKING` and the redirected command together. To keep
one pending slot, set `MaxRedirects = 0` and handle `ValkeyClusterException` when a redirect arrives.
The default settings already meet the new requirement.

Allow enough time in each seed's `ConnectTimeout` for TLS, authentication and topology discovery,
including a possible fallback from `CLUSTER SHARDS` to `CLUSTER SLOTS`. Test explicit refresh
under typical load. A timed-out refresh leaves the previous map in use.

If a pipeline is cancelled after dispatch, inspect `ValkeyCommandCanceledException.DeliveryStatus`.
Reconcile any writes that may have reached a node before retrying the batch.

## Send a generic command

Supply the routing key separately. It tells the client which slot and primary should receive the
command.

```csharp
var key = (ValkeyArgument)"user:42";
var reply = await cluster.ExecuteAsync(key, new ValkeyCommand("HGETALL", key));
```

For a multi-key operation, use a hash tag so every key belongs to the same slot:

```csharp
var source = (ValkeyArgument)"{account:42}:pending";
var destination = (ValkeyArgument)"{account:42}:complete";

var moved = await cluster.ExecuteAsync(
    source,
    new ValkeyCommand("LMOVE", source, destination, "LEFT", "RIGHT")
);
```

The client follows bounded `MOVED` and `ASK` redirects automatically. It does not retry transport
failures, because a failed write may already have been applied.

## Pipeline across primaries

Pair every command with its routing key. Replies retain this input order even when node groups run
concurrently:

```csharp
var replies = await cluster.ExecutePipelineAsync(
    [
        new ValkeyClusterCommand("user:1", new ValkeyCommand("GET", "user:1")),
        new ValkeyClusterCommand("user:2", new ValkeyCommand("GET", "user:2")),
    ]
);

foreach (var reply in replies)
    reply.ThrowIfError();
```

## Authorize cluster destinations

Configure `EndpointAuthorizer` when a password-bearing seed advertises
other hosts or ports. List every trusted primary, including permissible failover and migration
targets. Use exact host and port pairs after any mapping. Keep the list immutable while in use.

```csharp
var options = new ValkeyClusterOptions
{
    SeedNodes =
    [
        new ValkeyClientOptions
        {
            Host = "valkey-a.example.com",
            UseTls = true,
            Username = "app",
            Password = Environment.GetEnvironmentVariable("VALKEY_PASSWORD"),
        },
    ],
    EndpointAuthorizer = endpoint => endpoint.Port == 6379
        && endpoint.Host is "VALKEY-A.EXAMPLE.COM" or "VALKEY-B.EXAMPLE.COM" or "VALKEY-C.EXAMPLE.COM",
};
```

The client normalizes host names to uppercase. Explicit seeds are trusted independently.
Keep platform certificate validation enabled and use trusted DNS. The allowlist checks the
destination name and port before connection. TLS verifies the identity of the peer.

## Translate announced endpoints

Clusters behind containers, private networks, port forwarding, or TLS gateways may announce an
endpoint the application cannot use directly. Translate only the host and port; authentication,
TLS validation, parser bounds, and timeouts still come from the successful seed:

```csharp
var options = new ValkeyClusterOptions
{
    SeedNodes = [new ValkeyClientOptions { Host = "cluster.example.com", UseTls = true }],
    EndpointMapper = announced => new ValkeyClusterEndpoint(
        announced.Host.Replace(".internal", ".example.com", StringComparison.OrdinalIgnoreCase),
        announced.Port),
};
```

Treat the mapper as part of the cluster trust boundary. It must not translate server-controlled
announcements to hosts outside the intended cluster, because discovered connections reuse the
successful seed's credentials and TLS policy.

All announced primary endpoints must be reachable from the application. When TLS or ACL credentials
are used, every discovered primary must support the same policy as the successful seed.
