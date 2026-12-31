using System.Globalization;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using ValkeyDotNet.Cluster;

namespace ValkeyDotNet;

/// <summary>
/// Routes key-based commands across a Valkey Cluster using the cluster hash-slot map. Connections
/// are opened lazily and reused per primary node; MOVED and ASK redirects are followed with a
/// bounded retry count.
/// </summary>
public sealed partial class ValkeyClusterClient : IAsyncDisposable
{
    private readonly record struct ClusterRedirect(bool Asking, int Slot, ClusterEndpoint Endpoint);

    private readonly record struct PipelineItem(int Index, int Slot, ClusterEndpoint Endpoint, ValkeyCommand Command);

    private readonly ValkeyClusterOptions _options;
    private readonly EndpointPolicy _endpoints;
    private readonly ValkeyClientOptions _nodeTemplate;
    private readonly ClusterEndpoint _seedEndpoint;
    private readonly Dictionary<ClusterEndpoint, NodePool> _pools = [];
    private readonly SemaphoreSlim _clientGate = new(1, 1);
    private ClusterTopology _slots;
    private readonly CancellationTokenSource _connectionShutdown = new();
    private int _connectionCount;
    private int _disposed;

    private ValkeyClusterClient(
        ValkeyClusterOptions options,
        ValkeyClientOptions nodeTemplate,
        EndpointPolicy endpoints,
        ValkeyClient seedClient,
        ClusterTopology slots
    )
    {
        _options = options;
        _nodeTemplate = nodeTemplate;
        _endpoints = endpoints;
        _seedEndpoint = endpoints.Seed;
        var seedPool = new NodePool();
        seedPool.Clients.Add(seedClient);
        _pools.Add(_seedEndpoint, seedPool);
        _connectionCount = 1;
        _slots = slots;
    }

    /// <summary>Connects to the first usable seed and loads the complete primary slot map.</summary>
    public static async Task<ValkeyClusterClient> ConnectAsync(
        ValkeyClusterOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        options ??= new ValkeyClusterOptions();
        var seeds = options.ValidateAndCopySeeds();
        Exception? lastFailure = null;

        foreach (var seed in seeds)
        {
            ValkeyClient? client = null;
            try
            {
                var deadline = new OperationDeadline(seed.ConnectTimeout);
                client = await ValkeyClient.ConnectAsync(seed, cancellationToken).ConfigureAwait(false);
                var endpoints = new EndpointPolicy(options, seed);
                var slots = await ReadTopologyAsync(
                        client,
                        endpoints.Seed,
                        endpoints,
                        seed.UseTls,
                        cancellationToken,
                        deadline
                    )
                    .ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                deadline.AfterSend().Remaining();
                var cluster = new ValkeyClusterClient(options, seed, endpoints, client, slots);
                client = null; // Only a fully constructed cluster takes ownership of the seed.
                return cluster;
            }
            catch (Exception exception)
                when (exception
                        is ValkeyException
                            or IOException
                            or SocketException
                            or TimeoutException
                            or AuthenticationException
                )
            {
                lastFailure = exception;
            }
            finally
            {
                if (client is not null)
                {
                    await client.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        throw new ValkeyClusterException(
            "None of the configured seed nodes returned a usable cluster topology.",
            lastFailure!
        );
    }

    /// <summary>Calculates the Valkey Cluster slot for a binary key, including hash-tag handling.</summary>
    public static int GetHashSlot(ReadOnlySpan<byte> key) => ClusterHashSlot.Calculate(key);

    /// <summary>Calculates the Valkey Cluster slot for a UTF-8 key, including hash-tag handling.</summary>
    public static int GetHashSlot(string key)
    {
        ArgumentNullException.ThrowIfNull(key);
        return ClusterHashSlot.Calculate(Encoding.UTF8.GetBytes(key));
    }

    /// <summary>
    /// Executes a command on the node responsible for <paramref name="routingKey"/>. Every key in a
    /// multi-key command must hash to that same slot; CROSSSLOT errors are returned by the server.
    /// </summary>
    public async Task<RespValue> ExecuteAsync(
        ValkeyArgument routingKey,
        ValkeyCommand command,
        CancellationToken cancellationToken = default
    ) => await ExecuteCoreAsync(routingKey, command, default, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Executes a routed command with one isolated deadline across connection acquisition and every
    /// bounded redirect attempt.
    /// </summary>
    public async Task<RespValue> ExecuteWithDeadlineAsync(
        ValkeyArgument routingKey,
        ValkeyCommand command,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    ) =>
        await ExecuteCoreAsync(routingKey, command, new OperationDeadline(timeout), cancellationToken)
            .ConfigureAwait(false);

    private async Task<RespValue> ExecuteCoreAsync(
        ValkeyArgument routingKey,
        ValkeyCommand command,
        OperationDeadline deadline,
        CancellationToken cancellationToken,
        ValkeyScript? script = null
    )
    {
        ArgumentNullException.ThrowIfNull(command);
        ValkeyClient.EnsureCommandSupported(command);
        ThrowIfDisposed();

        var slot = ClusterHashSlot.Calculate(routingKey.Bytes.Span);
        var endpoint =
            Volatile.Read(ref _slots)[slot]
            ?? throw new ValkeyClusterException($"No primary node is known for cluster slot {slot}.");
        var asking = false;

        for (var redirects = 0; ; redirects++)
        {
            var client = await GetClientWithinDeadlineAsync(endpoint, deadline, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                RespValue response;
                deadline.Remaining();
                if (script is not null)
                {
                    response = await client
                        .ExecuteScriptCoreAsync(script, command, asking, deadline, cancellationToken)
                        .ConfigureAwait(false);
                }
                else if (asking)
                {
                    response = await client
                        .SendAskingCommandAsync(command, deadline, cancellationToken)
                        .ConfigureAwait(false);
                    response.ThrowIfError();
                }
                else
                {
                    response = await client
                        .ExecuteCoreAsync(command, deadline, cancellationToken)
                        .ConfigureAwait(false);
                }
                return response;
            }
            catch (ValkeyServerException exception) when (exception.ErrorCode is "MOVED" or "ASK")
            {
                if (redirects >= _options.MaxRedirects)
                {
                    throw new ValkeyClusterException(
                        $"The command exceeded the configured limit of {_options.MaxRedirects} cluster redirects.",
                        exception
                    );
                }

                deadline = deadline.AfterSend();
                var redirect = ParseRedirect(exception, endpoint, _endpoints);
                ValidateRedirectSlot(redirect, slot, exception);
                endpoint = redirect.Endpoint;
                asking = redirect.Asking;
                if (!asking)
                {
                    ClusterTopology.UpdateSlot(ref _slots, slot, endpoint);
                }
            }
            catch (Exception exception) when (exception is ValkeyConnectionException or ValkeyProtocolException)
            {
                await RemoveClientAsync(endpoint, client).ConfigureAwait(false);
                throw;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                if (client.IsDisposed)
                {
                    await RemoveClientAsync(endpoint, client).ConfigureAwait(false);
                }

                if (deadline.PreviouslySent)
                {
                    throw new ValkeyCommandCanceledException(cancellationToken);
                }
                throw;
            }
            catch (ObjectDisposedException disposedException)
            {
                await RemoveClientAsync(endpoint, client).ConfigureAwait(false);
                throw new ValkeyConnectionException("The cluster node connection was unavailable.", disposedException);
            }
        }
    }

    /// <summary>
    /// Groups commands by their current primary, pipelines each group, and runs independent node
    /// groups concurrently. Results retain input order and server errors remain in place. MOVED and
    /// ASK replies are followed individually after their initial node group has been fully drained.
    /// </summary>
    public async Task<IReadOnlyList<RespValue>> ExecutePipelineAsync(
        IEnumerable<ValkeyClusterCommand> commands,
        CancellationToken cancellationToken = default
    ) => await ExecutePipelineCoreAsync(commands, default, cancellationToken).ConfigureAwait(false);

    /// <summary>Executes all routed node groups and redirects within one isolated deadline.</summary>
    public async Task<IReadOnlyList<RespValue>> ExecutePipelineWithDeadlineAsync(
        IEnumerable<ValkeyClusterCommand> commands,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    ) =>
        await ExecutePipelineCoreAsync(commands, new OperationDeadline(timeout), cancellationToken)
            .ConfigureAwait(false);

    private async Task<IReadOnlyList<RespValue>> ExecutePipelineCoreAsync(
        IEnumerable<ValkeyClusterCommand> commands,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(commands);
        ThrowIfDisposed();
        var slotMap = Volatile.Read(ref _slots);
        var groups = new Dictionary<ClusterEndpoint, List<PipelineItem>>();
        var count = 0;
        cancellationToken.ThrowIfCancellationRequested();
        foreach (var clusterCommand in commands)
        {
            cancellationToken.ThrowIfCancellationRequested();
            deadline.Remaining();
            if (clusterCommand is null)
            {
                throw new ArgumentException("A cluster pipeline cannot contain a null command.", nameof(commands));
            }
            ValkeyClient.EnsureCommandSupported(clusterCommand.Command);
            var slot = ClusterHashSlot.Calculate(clusterCommand.RoutingKey.Bytes.Span);
            var endpoint =
                slotMap[slot] ?? throw new ValkeyClusterException($"No primary node is known for cluster slot {slot}.");
            if (!groups.TryGetValue(endpoint, out var group))
            {
                group = [];
                groups.Add(endpoint, group);
            }
            if (group.Count == _nodeTemplate.MaxPendingRequests)
            {
                throw new ArgumentException(
                    $"A pipeline node group cannot exceed the configured {_nodeTemplate.MaxPendingRequests} pending requests.",
                    nameof(commands)
                );
            }
            group.Add(new PipelineItem(count++, slot, endpoint, clusterCommand.Command));
        }

        cancellationToken.ThrowIfCancellationRequested();
        deadline.Remaining();
        if (count == 0)
        {
            return Array.Empty<RespValue>();
        }
        var responses = new RespValue[count];
        var tasks = groups
            .Values.Select(group => ExecutePipelineGroupAsync(group, responses, deadline, cancellationToken))
            .ToArray();
        try
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch (ValkeyCommandTimeoutException) when (deadline.Timeout is { } duration)
        {
            // Every group has settled. A local admission timeout proves nothing about sibling writes.
            var allUnsent = tasks.All(static task =>
                task.Exception?.InnerException
                    is IValkeyCommandFailure { DeliveryStatus: ValkeyCommandDeliveryStatus.NotSent }
            );
            throw new ValkeyCommandTimeoutException(
                duration,
                allUnsent ? ValkeyCommandDeliveryStatus.NotSent : ValkeyCommandDeliveryStatus.MayHaveBeenSent
            );
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // WhenAll propagates just one cancellation. A different group may have written.
            foreach (var group in tasks)
            {
                if (group.IsCompletedSuccessfully)
                {
                    throw new ValkeyCommandCanceledException(cancellationToken);
                }
                try
                {
                    await group.ConfigureAwait(false);
                }
                catch (ValkeyCommandCanceledException)
                {
                    throw new ValkeyCommandCanceledException(cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    // This group was cancelled before admission.
                }
            }
            throw;
        }
        return responses;
    }

    /// <summary>Reloads all 16,384 slot assignments from the original seed endpoint.</summary>
    public async Task RefreshTopologyAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        var deadline = new OperationDeadline(_nodeTemplate.ConnectTimeout);
        var client = await GetClientWithinDeadlineAsync(_seedEndpoint, deadline, cancellationToken)
            .ConfigureAwait(false);
        try
        {
            var slots = await ReadTopologyAsync(
                    client,
                    _seedEndpoint,
                    _endpoints,
                    _nodeTemplate.UseTls,
                    cancellationToken,
                    deadline
                )
                .ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            deadline.AfterSend().Remaining();
            Volatile.Write(ref _slots, slots);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            if (client.IsDisposed)
            {
                await RemoveClientAsync(_seedEndpoint, client).ConfigureAwait(false);
            }

            throw;
        }
        catch (Exception exception) when (exception is ValkeyConnectionException or ValkeyProtocolException)
        {
            await RemoveClientAsync(_seedEndpoint, client).ConfigureAwait(false);
            throw;
        }
        catch (ObjectDisposedException exception)
        {
            await RemoveClientAsync(_seedEndpoint, client).ConfigureAwait(false);
            throw new ValkeyConnectionException("The cluster seed connection was unavailable.", exception);
        }
    }

    public async Task<string> PingAsync(CancellationToken cancellationToken = default)
    {
        var client = await GetClientAsync(_seedEndpoint, cancellationToken).ConfigureAwait(false);
        try
        {
            return await client.PingAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            if (client.IsDisposed)
            {
                await RemoveClientAsync(_seedEndpoint, client).ConfigureAwait(false);
            }

            throw;
        }
        catch (Exception exception) when (exception is ValkeyConnectionException or ValkeyProtocolException)
        {
            await RemoveClientAsync(_seedEndpoint, client).ConfigureAwait(false);
            throw;
        }
        catch (ObjectDisposedException exception)
        {
            await RemoveClientAsync(_seedEndpoint, client).ConfigureAwait(false);
            throw new ValkeyConnectionException("The cluster seed connection was unavailable.", exception);
        }
    }

    public async Task<byte[]?> GetAsync(string key, CancellationToken cancellationToken = default)
    {
        ValkeyArgument routingKey = key;
        var value = await ExecuteAsync(routingKey, new ValkeyCommand("GET", routingKey), cancellationToken)
            .ConfigureAwait(false);
        return value.IsNull ? null : value.AsBytes().ToArray();
    }

    public async Task<string?> GetStringAsync(string key, CancellationToken cancellationToken = default)
    {
        ValkeyArgument routingKey = key;
        return (
            await ExecuteAsync(routingKey, new ValkeyCommand("GET", routingKey), cancellationToken)
                .ConfigureAwait(false)
        ).AsString();
    }

    public async Task<bool> SetAsync(
        string key,
        ReadOnlyMemory<byte> value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool onlyIfExists = false,
        CancellationToken cancellationToken = default
    )
    {
        ValkeyArgument routingKey = key;
        var command = ValkeyCommand.CreateSet(routingKey, value, expiry, onlyIfNotExists, onlyIfExists);
        var response = await ExecuteAsync(routingKey, command, cancellationToken).ConfigureAwait(false);
        return !response.IsNull;
    }

    public Task<bool> SetStringAsync(
        string key,
        string value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool onlyIfExists = false,
        CancellationToken cancellationToken = default
    ) =>
        SetAsync(
            key,
            Encoding.UTF8.GetBytes(value ?? throw new ArgumentNullException(nameof(value))),
            expiry,
            onlyIfNotExists,
            onlyIfExists,
            cancellationToken
        );

    public async Task<long> DeleteAsync(string key, CancellationToken cancellationToken = default)
    {
        ValkeyArgument routingKey = key;
        return (
            await ExecuteAsync(routingKey, new ValkeyCommand("DEL", routingKey), cancellationToken)
                .ConfigureAwait(false)
        ).AsInt64();
    }

    public async Task<long> IncrementAsync(string key, long amount = 1, CancellationToken cancellationToken = default)
    {
        ValkeyArgument routingKey = key;
        return (
            await ExecuteAsync(routingKey, new ValkeyCommand("INCRBY", routingKey, amount), cancellationToken)
                .ConfigureAwait(false)
        ).AsInt64();
    }

    public async Task<bool> HashSetAsync(
        string key,
        string field,
        ReadOnlyMemory<byte> value,
        CancellationToken cancellationToken = default
    )
    {
        ValkeyArgument routingKey = key;
        return (
                await ExecuteAsync(
                        routingKey,
                        new ValkeyCommand("HSET", routingKey, field, new ValkeyArgument(value)),
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            ).AsInt64() == 1;
    }

    public async Task<byte[]?> HashGetAsync(string key, string field, CancellationToken cancellationToken = default)
    {
        ValkeyArgument routingKey = key;
        var value = await ExecuteAsync(routingKey, new ValkeyCommand("HGET", routingKey, field), cancellationToken)
            .ConfigureAwait(false);
        return value.IsNull ? null : value.AsBytes().ToArray();
    }

    private async Task ExecutePipelineGroupAsync(
        IReadOnlyList<PipelineItem> group,
        RespValue[] responses,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        var endpoint = group[0].Endpoint;
        var client = await GetClientWithinDeadlineAsync(endpoint, deadline, cancellationToken).ConfigureAwait(false);
        IReadOnlyList<RespValue> groupedResponses;
        try
        {
            groupedResponses = await client
                .ExecutePipelineCoreAsync(group.Select(static item => item.Command), deadline, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is ValkeyConnectionException or ValkeyProtocolException)
        {
            await RemoveClientAsync(endpoint, client).ConfigureAwait(false);
            throw;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            if (client.IsDisposed)
            {
                await RemoveClientAsync(endpoint, client).ConfigureAwait(false);
            }

            throw;
        }
        catch (ObjectDisposedException exception)
        {
            await RemoveClientAsync(endpoint, client).ConfigureAwait(false);
            throw new ValkeyConnectionException("The cluster node connection was unavailable.", exception);
        }

        for (var index = 0; index < group.Count; index++)
        {
            var item = group[index];
            var response = groupedResponses[index];
            responses[item.Index] = IsRedirect(response)
                ? await FollowPipelineRedirectAsync(item, response, deadline.AfterSend(), cancellationToken)
                    .ConfigureAwait(false)
                : response;
        }
    }

    private async Task<RespValue> FollowPipelineRedirectAsync(
        PipelineItem item,
        RespValue response,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        var endpoint = item.Endpoint;
        for (var redirects = 0; IsRedirect(response); redirects++)
        {
            var exception = response.ToServerException();
            if (redirects >= _options.MaxRedirects)
            {
                throw new ValkeyClusterException(
                    $"The command exceeded the configured limit of {_options.MaxRedirects} cluster redirects.",
                    exception
                );
            }

            var redirect = ParseRedirect(exception, endpoint, _endpoints);
            ValidateRedirectSlot(redirect, item.Slot, exception);
            endpoint = redirect.Endpoint;
            if (!redirect.Asking)
            {
                ClusterTopology.UpdateSlot(ref _slots, item.Slot, endpoint);
            }

            var client = await GetClientWithinDeadlineAsync(endpoint, deadline, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                deadline.Remaining();
                if (redirect.Asking)
                {
                    response = await client
                        .SendAskingCommandAsync(item.Command, deadline, cancellationToken)
                        .ConfigureAwait(false);
                }
                else
                {
                    var replies = await client
                        .ExecutePipelineCoreAsync([item.Command], deadline, cancellationToken)
                        .ConfigureAwait(false);
                    response = replies[0];
                }
            }
            catch (Exception failure) when (failure is ValkeyConnectionException or ValkeyProtocolException)
            {
                await RemoveClientAsync(endpoint, client).ConfigureAwait(false);
                throw;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                if (client.IsDisposed)
                {
                    await RemoveClientAsync(endpoint, client).ConfigureAwait(false);
                }

                if (deadline.PreviouslySent)
                {
                    throw new ValkeyCommandCanceledException(cancellationToken);
                }
                throw;
            }
            catch (ObjectDisposedException disposedException)
            {
                await RemoveClientAsync(endpoint, client).ConfigureAwait(false);
                throw new ValkeyConnectionException("The cluster node connection was unavailable.", disposedException);
            }
        }
        return response;
    }

    private static bool IsRedirect(RespValue response) =>
        response.Type is RespType.SimpleError or RespType.BlobError
        && response.ToServerException().ErrorCode is "MOVED" or "ASK";

    private static async Task<ClusterTopology> ReadTopologyAsync(
        ValkeyClient client,
        ClusterEndpoint source,
        EndpointPolicy endpoints,
        bool useTls,
        CancellationToken cancellationToken,
        OperationDeadline deadline = default,
        bool subscriptionRecovery = false
    )
    {
        RespValue response;
        try
        {
            response = await client
                .ExecuteCoreAsync(new ValkeyCommand("CLUSTER", "SHARDS"), deadline, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (ValkeyServerException error) when (!subscriptionRecovery || error.ErrorCode == "ERR")
        {
            try
            {
                response = await client
                    .ExecuteCoreAsync(new ValkeyCommand("CLUSTER", "SLOTS"), deadline.AfterSend(), cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ValkeyServerException exception)
            {
                if (subscriptionRecovery)
                {
                    throw;
                }
                throw new ValkeyClusterException(
                    "The seed node rejected both CLUSTER SHARDS and CLUSTER SLOTS discovery.",
                    exception
                );
            }

            return ClusterTopology.ParseSlotsTopology(response, source, endpoints);
        }

        return ClusterTopology.ParseShardsTopology(response, source, endpoints, useTls, subscriptionRecovery);
    }

    private static ClusterRedirect ParseRedirect(
        ValkeyServerException exception,
        ClusterEndpoint source,
        EndpointPolicy endpoints
    )
    {
        if (exception.Message.Length > ClusterEndpoint.MaxCharacters)
        {
            throw new ValkeyClusterException("The server returned an oversized cluster redirect.", exception);
        }

        var parts = exception.Message.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (
            parts.Length != 3
            || !int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var slot)
            || slot is < 0 or >= ClusterHashSlot.Count
        )
        {
            throw new ValkeyClusterException("The server returned a malformed cluster redirect.", exception);
        }

        var separator = parts[2].AsSpan().LastIndexOf(':');
        if (
            separator < 0
            || !int.TryParse(
                parts[2].AsSpan(separator + 1),
                NumberStyles.None,
                CultureInfo.InvariantCulture,
                out var port
            )
            || port is < 1 or > 65535
        )
        {
            throw new ValkeyClusterException("The server returned a malformed cluster redirect endpoint.", exception);
        }

        var host = parts[2][..separator];
        if (host.Length == 0)
        {
            host = source.Host;
        }

        if (string.IsNullOrWhiteSpace(host) || host == "?")
        {
            throw new ValkeyClusterException("The server redirected to an unknown cluster endpoint.", exception);
        }

        return new ClusterRedirect(
            string.Equals(exception.ErrorCode, "ASK", StringComparison.Ordinal),
            slot,
            endpoints.Resolve(host, port)
        );
    }

    private static void ValidateRedirectSlot(
        ClusterRedirect redirect,
        int expectedSlot,
        ValkeyServerException exception
    )
    {
        if (redirect.Slot != expectedSlot)
        {
            throw new ValkeyClusterException(
                $"The server redirected slot {redirect.Slot}, but the routing key hashes to slot {expectedSlot}.",
                exception
            );
        }
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
}
