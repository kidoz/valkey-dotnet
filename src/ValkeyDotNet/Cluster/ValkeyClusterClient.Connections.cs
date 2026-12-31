using ValkeyDotNet.Cluster;

namespace ValkeyDotNet;

public sealed partial class ValkeyClusterClient
{
    private sealed class NodePool
    {
        private int _next;

        public List<ValkeyClient> Clients { get; } = [];
        public TaskCompletionSource? Connecting { get; set; }

        public ValkeyClient Select()
        {
            var selected = Clients[_next];
            _next = (_next + 1) % Clients.Count;
            return selected;
        }

        public int RemoveDisposed()
        {
            var removed = Clients.RemoveAll(static client => client.IsDisposed);
            _next = Clients.Count == 0 ? 0 : _next % Clients.Count;
            return removed;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _connectionShutdown.CancelAsync().ConfigureAwait(false);
        await _clientGate.WaitAsync().ConfigureAwait(false);
        ValkeyClient[] clients;
        Task[] connecting;
        try
        {
            clients = _pools.Values.SelectMany(static pool => pool.Clients).ToArray();
            connecting = _pools
                .Values.Where(static pool => pool.Connecting is not null)
                .Select(static pool => pool.Connecting!.Task)
                .ToArray();
            _pools.Clear();
            _connectionCount = 0;
        }
        finally
        {
            _clientGate.Release();
        }

        foreach (var client in clients)
        {
            await client.DisposeAsync().ConfigureAwait(false);
        }
        try
        {
            await Task.WhenAll(connecting).ConfigureAwait(false);
        }
        catch
        {
            // Every attempt releases its sockets before completing its shared notification.
        }
    }

    private async Task<ValkeyClient> GetClientAsync(ClusterEndpoint endpoint, CancellationToken cancellationToken)
    {
        while (true)
        {
            ThrowIfDisposed();
            TaskCompletionSource connecting;
            NodePool pool;
            var missing = 0;
            await _clientGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                ThrowIfDisposed();
                if (!_pools.TryGetValue(endpoint, out pool!))
                {
                    pool = new NodePool();
                    _pools.Add(endpoint, pool);
                }
                _connectionCount -= pool.RemoveDisposed();
                if (pool.Connecting is { } existing)
                {
                    connecting = existing;
                }
                else
                {
                    missing = _options.ConnectionsPerNode - pool.Clients.Count;
                    if (missing == 0)
                    {
                        return pool.Select();
                    }
                    if (missing > _options.MaxNodeConnections - _connectionCount)
                    {
                        ReclaimDisposedConnections(pool);
                    }
                    if (missing > _options.MaxNodeConnections - _connectionCount)
                    {
                        if (pool.Clients.Count == 0)
                        {
                            _pools.Remove(endpoint);
                        }
                        throw new ValkeyClusterException(
                            $"Opening {_options.ConnectionsPerNode} connections for a cluster node would exceed the "
                                + $"configured total limit of {_options.MaxNodeConnections}."
                        );
                    }
                    connecting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    pool.Connecting = connecting;
                    _connectionCount += missing; // Reservations count before any network operation starts.
                }
            }
            finally
            {
                _clientGate.Release();
            }
            if (missing > 0)
            {
                _ = PopulatePoolAsync(endpoint, pool, missing, connecting);
            }
            await connecting.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    // Called under _clientGate only under capacity pressure. A retired endpoint may never be routed again.
    private void ReclaimDisposedConnections(NodePool requested)
    {
        foreach (var (endpoint, pool) in _pools)
        {
            if (ReferenceEquals(pool, requested))
            {
                continue;
            }
            _connectionCount -= pool.RemoveDisposed();
            if (pool.Clients.Count == 0 && pool.Connecting is null)
            {
                _pools.Remove(endpoint);
            }
        }
    }

    private async Task PopulatePoolAsync(
        ClusterEndpoint endpoint,
        NodePool pool,
        int reserved,
        TaskCompletionSource completion
    )
    {
        var clients = new List<ValkeyClient>(reserved);
        Exception? failure = null;
        try
        {
            // Each caller cancels only its wait. Shared network work belongs to the cluster lifetime.
            for (var i = 0; i < reserved; i++)
            {
                clients.Add(
                    await ValkeyClient
                        .ConnectAsync(CreateNodeOptions(endpoint), _connectionShutdown.Token)
                        .ConfigureAwait(false)
                );
            }
        }
        catch (Exception exception)
        {
            failure = exception;
        }

        await _clientGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            if (failure is null && Volatile.Read(ref _disposed) == 0 && IsPoolCurrent(endpoint, pool))
            {
                pool.Clients.AddRange(clients);
                pool.Connecting = null;
                completion.TrySetResult();
                return; // Reservations become retained connections; ownership has transferred.
            }
            failure ??= new ObjectDisposedException(nameof(ValkeyClusterClient));
        }
        finally
        {
            _clientGate.Release();
        }
        foreach (var client in clients)
        {
            await client.DisposeAsync().ConfigureAwait(false);
        }
        await _clientGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            if (IsPoolCurrent(endpoint, pool))
            {
                _connectionCount -= reserved;
                pool.Connecting = null;
                if (pool.Clients.Count == 0)
                {
                    _pools.Remove(endpoint);
                }
            }
            completion.TrySetException(failure);
            _ = completion.Task.Exception; // Observe even if every acquisition waiter cancelled.
        }
        finally
        {
            _clientGate.Release();
        }
    }

    private bool IsPoolCurrent(ClusterEndpoint endpoint, NodePool pool) =>
        _pools.TryGetValue(endpoint, out var current) && ReferenceEquals(current, pool);

    private async Task<ValkeyClient> GetClientWithinDeadlineAsync(
        ClusterEndpoint endpoint,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        using var timeout = deadline.Timeout.HasValue
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
            : null;
        if (timeout is not null)
        {
            timeout.CancelAfter(deadline.Remaining()!.Value);
        }
        try
        {
            return await GetClientAsync(endpoint, timeout?.Token ?? cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested && deadline.PreviouslySent)
        {
            throw new ValkeyCommandCanceledException(cancellationToken);
        }
        catch (OperationCanceledException)
            when (timeout?.IsCancellationRequested == true && !cancellationToken.IsCancellationRequested)
        {
            throw deadline.Expired();
        }
    }

    private async ValueTask RemoveClientAsync(ClusterEndpoint endpoint, ValkeyClient client)
    {
        await _clientGate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_pools.TryGetValue(endpoint, out var pool) && pool.Clients.Remove(client))
            {
                _connectionCount--;
                if (pool.Clients.Count == 0 && pool.Connecting is null)
                {
                    _pools.Remove(endpoint);
                }
            }
        }
        finally
        {
            _clientGate.Release();
        }
        await client.DisposeAsync().ConfigureAwait(false);
    }

    private ValkeyClientOptions CreateNodeOptions(ClusterEndpoint endpoint) =>
        new()
        {
            Host = endpoint.Host,
            Port = endpoint.Port,
            Username = _nodeTemplate.Username,
            Password = _nodeTemplate.Password,
            ClientName = _nodeTemplate.ClientName,
            Database = _nodeTemplate.Database,
            Protocol = _nodeTemplate.Protocol,
            UseTls = _nodeTemplate.UseTls,
            CertificateValidationCallback = _nodeTemplate.CertificateValidationCallback,
            ConnectTimeout = _nodeTemplate.ConnectTimeout,
            ResponseDrainTimeout = _nodeTemplate.ResponseDrainTimeout,
            MaxPendingRequests = _nodeTemplate.MaxPendingRequests,
            MaxResponseBytes = _nodeTemplate.MaxResponseBytes,
            MaxResponseElements = _nodeTemplate.MaxResponseElements,
            MaxNestingDepth = _nodeTemplate.MaxNestingDepth,
        };
}
