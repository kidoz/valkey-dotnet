using System.Collections.Concurrent;
using System.Threading.Channels;
using ValkeyDotNet.Protocol;

namespace ValkeyDotNet;

/// <summary>
/// An asynchronous, dependency-free client for a single Valkey node.
/// The connection is safe for concurrent callers and matches multiplexed replies in wire order.
/// </summary>
public sealed partial class ValkeyClient : IAsyncDisposable
{
    private readonly ValkeyClientOptions _options;
    private readonly TrackingSession? _tracking;
    private readonly PhysicalConnection _connection;
    private readonly Lock _admissionLock = new();
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private readonly SemaphoreSlim _pendingCapacity;
    private readonly ConcurrentQueue<TaskCompletionSource<RespValue>> _pendingResponses = new();
    private readonly CancellationTokenSource _readerShutdown = new();
    private readonly Channel<RespValue> _pushes = Channel.CreateBounded<RespValue>(
        new BoundedChannelOptions(256) { AllowSynchronousContinuations = false }
    );
    private long _droppedPushCount;
    private Task? _responseLoop;
    private int _disposed;

    private ValkeyClient(PhysicalConnection connection, TrackingSession? tracking)
    {
        _connection = connection;
        _options = connection.Options;
        _tracking = tracking;
        _pendingCapacity = new SemaphoreSlim(_options.MaxPendingRequests, _options.MaxPendingRequests);
    }

    /// <summary>The server metadata returned by the initial HELLO command.</summary>
    public RespValue ServerInfo => _connection.ServerInfo;

    /// <summary>The protocol the server reported in its HELLO reply, which may be a downgrade.</summary>
    public ValkeyProtocol NegotiatedProtocol => _connection.Protocol;

    internal bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    /// <summary>
    /// Raised when a RESP3 push frame is encountered while reading command responses.
    /// The client reads pushes continuously after the handshake completes. Handlers run sequentially
    /// on a background worker, outside the reader. A full 256-frame queue drops incoming pushes.
    /// Handler exceptions are ignored. Disposal discards queued pushes; an active handler may finish.
    /// </summary>
    public event Action<RespValue>? PushReceived;

    /// <summary>The number of incoming push events dropped because the notification queue was full.</summary>
    public long DroppedPushCount => Interlocked.Read(ref _droppedPushCount);

    public static async Task<ValkeyClient> ConnectAsync(
        ValkeyClientOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        return await ConnectCoreAsync(options ?? new ValkeyClientOptions(), null, cancellationToken)
            .ConfigureAwait(false);
    }

    internal static async Task<ValkeyClient> ConnectCoreAsync(
        ValkeyClientOptions options,
        TrackingSession? tracking,
        CancellationToken cancellationToken
    )
    {
        var connection = await PhysicalConnection
            .OpenCommandAsync(options, tracking, cancellationToken)
            .ConfigureAwait(false);
        var client = new ValkeyClient(connection, tracking);
        client.StartResponseLoop();
        return client;
    }

    /// <summary>Executes any Valkey command and throws when the server returns an error reply.</summary>
    public async Task<RespValue> ExecuteAsync(ValkeyCommand command, CancellationToken cancellationToken = default) =>
        await ExecuteCoreAsync(command, default, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Executes any Valkey command with an isolated deadline. Once the command is enqueued, expiry
    /// stops waiting for its reply after outstanding socket writes finish. The reader drains that reply. The
    /// connection terminates if draining exceeds <see cref="ValkeyClientOptions.ResponseDrainTimeout"/>.
    /// </summary>
    public async Task<RespValue> ExecuteWithDeadlineAsync(
        ValkeyCommand command,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    ) => await ExecuteCoreAsync(command, new OperationDeadline(timeout), cancellationToken).ConfigureAwait(false);

    internal async Task<RespValue> ExecuteCoreAsync(
        ValkeyCommand command,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(command);
        EnsureSupported(command);
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();
        var response = await SendMultiplexedAsync(RespWriter.Encode(command), deadline, cancellationToken)
            .ConfigureAwait(false);
        response.ThrowIfError();
        return response;
    }

    /// <summary>
    /// Writes a contiguous batch and returns positional errors. A complete MULTI to EXEC or DISCARD
    /// batch waits for MULTI approval first. Rejection throws without sending the transaction body.
    /// </summary>
    public async Task<IReadOnlyList<RespValue>> ExecutePipelineAsync(
        IEnumerable<ValkeyCommand> commands,
        CancellationToken cancellationToken = default
    ) => await ExecutePipelineCoreAsync(commands, default, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// One deadline includes enumeration, encoding, admission and execution. Ordinary batches drain
    /// late replies within <see cref="ValkeyClientOptions.ResponseDrainTimeout"/>. An unresolved
    /// MULTI transaction terminates the connection so later callers cannot join it.
    /// </summary>
    public async Task<IReadOnlyList<RespValue>> ExecutePipelineWithDeadlineAsync(
        IEnumerable<ValkeyCommand> commands,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    ) =>
        await ExecutePipelineCoreAsync(commands, new OperationDeadline(timeout), cancellationToken)
            .ConfigureAwait(false);

    internal Task<IReadOnlyList<RespValue>> ExecutePipelineCoreAsync(
        IEnumerable<ValkeyCommand> commands,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    ) => ExecuteBatchAsync(commands, deadline, asking: false, cancellationToken);

    private async Task<IReadOnlyList<RespValue>> ExecuteBatchAsync(
        IEnumerable<ValkeyCommand> commands,
        OperationDeadline deadline,
        bool asking,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(commands);
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();
        var limit = _options.MaxPendingRequests;
        var commandList = new List<ValkeyCommand>(
            commands.TryGetNonEnumeratedCount(out var count) ? Math.Min(count, limit) : 0
        );
        foreach (var command in commands)
        {
            cancellationToken.ThrowIfCancellationRequested();
            deadline.Remaining();
            if (command is null)
            {
                throw new ArgumentException("A pipeline cannot contain a null command.", nameof(commands));
            }
            if (commandList.Count == limit)
            {
                throw new ArgumentException(
                    $"A pipeline cannot exceed the configured {limit} pending requests.",
                    nameof(commands)
                );
            }
            commandList.Add(command);
        }

        cancellationToken.ThrowIfCancellationRequested();
        deadline.Remaining();
        if (commandList.Count == 0)
        {
            return Array.Empty<RespValue>();
        }
        var transaction =
            !asking
            && commandList.Count >= 2
            && commandList[0].Name == "MULTI"
            && commandList[0].Arguments.Count == 0
            && commandList[^1].Name is "EXEC" or "DISCARD"
            && commandList[^1].Arguments.Count == 0;
        var payloads = new byte[commandList.Count][];
        for (var i = 0; i < commandList.Count; i++)
        {
            // Only the router can supply ASKING. Only a complete transaction owns both boundaries.
            if (!(asking && i == 0) && !(transaction && (i == 0 || i == commandList.Count - 1)))
            {
                EnsureSupported(commandList[i]);
            }
            cancellationToken.ThrowIfCancellationRequested();
            deadline.Remaining();
            payloads[i] = RespWriter.Encode(commandList[i]);
        }

        return transaction
            ? await SendTransactionAsync(payloads, commandList[^1].Name == "DISCARD", deadline, cancellationToken)
                .ConfigureAwait(false)
            : await SendMultiplexedAsync(payloads, deadline, cancellationToken).ConfigureAwait(false);
    }

    internal async Task<RespValue> SendAskingCommandAsync(
        ValkeyCommand command,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        var replies = await ExecuteBatchAsync(
                [new ValkeyCommand("ASKING"), command],
                deadline,
                asking: true,
                cancellationToken
            )
            .ConfigureAwait(false);
        var response = replies[1];
        if (
            replies[0].Type is RespType.SimpleError or RespType.BlobError
            && response.Type is RespType.SimpleError or RespType.BlobError
        )
        {
            // Both commands were written. An ASKING rejection cannot prove that the following
            // command did not execute, and must not authorize redirect or script-cache replay.
            throw new ValkeyAskingException(response.ToServerException());
        }
        return response;
    }

    public async Task<string> PingAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(new ValkeyCommand("PING"), cancellationToken).ConfigureAwait(false)).AsString()!;

    public async Task<byte[]?> GetAsync(string key, CancellationToken cancellationToken = default)
    {
        var value = await ExecuteAsync(new ValkeyCommand("GET", key), cancellationToken).ConfigureAwait(false);
        return value.IsNull ? null : value.AsBytes().ToArray();
    }

    public async Task<string?> GetStringAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(new ValkeyCommand("GET", key), cancellationToken).ConfigureAwait(false)).AsString();

    public async Task<bool> SetAsync(
        string key,
        ReadOnlyMemory<byte> value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool onlyIfExists = false,
        CancellationToken cancellationToken = default
    )
    {
        var command = ValkeyCommand.CreateSet(key, value, expiry, onlyIfNotExists, onlyIfExists);
        var response = await ExecuteAsync(command, cancellationToken).ConfigureAwait(false);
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
            System.Text.Encoding.UTF8.GetBytes(value),
            expiry,
            onlyIfNotExists,
            onlyIfExists,
            cancellationToken
        );

    public async Task<long> DeleteAsync(IEnumerable<string> keys, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(keys);
        var arguments = keys.Select(static key => (ValkeyArgument)key).ToArray();
        if (arguments.Length == 0)
        {
            return 0;
        }

        return (
            await ExecuteAsync(new ValkeyCommand("DEL", arguments), cancellationToken).ConfigureAwait(false)
        ).AsInt64();
    }

    public async Task<long> IncrementAsync(
        string key,
        long amount = 1,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(new ValkeyCommand("INCRBY", key, amount), cancellationToken).ConfigureAwait(false)
        ).AsInt64();

    public async Task<bool> HashSetAsync(
        string key,
        string field,
        ReadOnlyMemory<byte> value,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(new ValkeyCommand("HSET", key, field, new ValkeyArgument(value)), cancellationToken)
                .ConfigureAwait(false)
        ).AsInt64() == 1;

    public async Task<byte[]?> HashGetAsync(string key, string field, CancellationToken cancellationToken = default)
    {
        var value = await ExecuteAsync(new ValkeyCommand("HGET", key, field), cancellationToken).ConfigureAwait(false);
        return value.IsNull ? null : value.AsBytes().ToArray();
    }

    public async ValueTask DisposeAsync()
    {
        InvalidateConnection(new ObjectDisposedException(nameof(ValkeyClient)));
        var responseLoop = Volatile.Read(ref _responseLoop);
        if (responseLoop is not null)
        {
            await responseLoop.ConfigureAwait(false);
        }
    }

    internal static TimeSpan ValidateOperationTimeout(TimeSpan timeout)
    {
        if (timeout <= TimeSpan.Zero || timeout.TotalMilliseconds > uint.MaxValue - 1)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout));
        }
        return timeout;
    }

    internal Task<RespValue> SendAskingCommandAsync(
        ValkeyCommand command,
        TimeSpan? timeout,
        CancellationToken cancellationToken
    ) =>
        SendAskingCommandAsync(
            command,
            timeout is { } budget ? new OperationDeadline(budget) : default,
            cancellationToken
        );
}
