using System.Runtime.ExceptionServices;
using ValkeyDotNet.Diagnostics;
using ValkeyDotNet.Protocol;

namespace ValkeyDotNet;

/// <summary>
/// Owns and replaces a standalone physical connection. Admission is bounded; ordinary commands,
/// scripts, and pipelines are never replayed. Connection establishment is shared by concurrent callers.
/// </summary>
public sealed partial class ValkeyConnectionOwner : IAsyncDisposable
{
    private readonly ValkeyConnectionOwnerOptions _options;
    private readonly TrackingSession? _tracking;
    private readonly object _sync = new();
    private readonly CancellationTokenSource _shutdown = new();
    private ValkeyClient? _client;
    private Task<ValkeyClient>? _connecting;
    private Task? _disposal;
    private ExceptionDispatchInfo? _terminalFailure;
    private ValkeyConnectionState _state;
    private bool _everConnected;
    private int _activeOperations;
    private int _failures;
    private long _lastFailureAt;
    private TimeSpan _reconnectDelay;

    /// <summary>Validates settings without opening a socket. Connections are opened on demand.</summary>
    public ValkeyConnectionOwner(ValkeyConnectionOwnerOptions? options = null)
    {
        _options = options ?? new ValkeyConnectionOwnerOptions();
        _options.Validate();
    }

    internal ValkeyConnectionOwner(ValkeyConnectionOwnerOptions options, TrackingSession tracking)
        : this(options)
    {
        _tracking = tracking;
    }

    /// <summary>Lifecycle snapshot, not a guarantee that the next network operation will succeed.</summary>
    public ValkeyConnectionState State
    {
        get
        {
            lock (_sync)
            {
                return _state == ValkeyConnectionState.Connected && _client?.IsDisposed == true
                    ? ValkeyConnectionState.Disconnected
                    : _state;
            }
        }
    }

    public string Host => _options.Connection.Host;
    public int Port => _options.Connection.Port;

    /// <summary>Warms the connection using bounded shared connection attempts.</summary>
    public async Task ConnectAsync(CancellationToken cancellationToken = default) =>
        _ = await RunAsync(static (_, _, _) => Task.FromResult(true), default, false, "connect", cancellationToken)
            .ConfigureAwait(false);

    public Task<RespValue> ExecuteAsync(ValkeyCommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        return RunAsync(
            (client, deadline, token) => client.ExecuteCoreAsync(command, deadline, token),
            default,
            false,
            "command",
            cancellationToken
        );
    }

    /// <summary>One isolated deadline covers acquisition and execution. The command is not replayed.</summary>
    public Task<RespValue> ExecuteWithDeadlineAsync(
        ValkeyCommand command,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(command);
        return RunAsync(
            (client, deadline, token) => client.ExecuteCoreAsync(command, deadline, token),
            new OperationDeadline(timeout),
            false,
            "command",
            cancellationToken
        );
    }

    /// <summary>
    /// Authorizes replay after an ambiguous transport failure, up to MaxCommandRetries. Use only
    /// when the caller has established that repeating this exact operation is safe. No command-name
    /// classification is performed. Cancellation, protocol errors, timeouts and server errors are not retried.
    /// </summary>
    public Task<RespValue> ExecuteRetryableAsync(ValkeyCommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        return RunAsync(
            (client, deadline, token) => client.ExecuteCoreAsync(command, deadline, token),
            default,
            true,
            "command",
            cancellationToken
        );
    }

    /// <summary>Authorizes bounded transport replay within one acquisition-and-execution deadline.</summary>
    public Task<RespValue> ExecuteRetryableWithDeadlineAsync(
        ValkeyCommand command,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(command);
        return RunAsync(
            (client, deadline, token) => client.ExecuteCoreAsync(command, deadline, token),
            new OperationDeadline(timeout),
            true,
            "command",
            cancellationToken
        );
    }

    /// <summary>Runs a pipeline once. A failed pipeline is never replayed.</summary>
    public Task<IReadOnlyList<RespValue>> ExecutePipelineAsync(
        IEnumerable<ValkeyCommand> commands,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(commands);
        return RunAsync(
            (client, deadline, token) => client.ExecutePipelineCoreAsync(commands, deadline, token),
            default,
            false,
            "pipeline",
            cancellationToken
        );
    }

    public Task<RespValue> ExecuteScriptAsync(
        ValkeyScript script,
        IReadOnlyList<ValkeyArgument> keys,
        IReadOnlyList<ValkeyArgument> arguments,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(script);
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(arguments);
        return RunAsync(
            (client, deadline, token) => client.ExecuteScriptAsync(script, keys, arguments, deadline, token),
            default,
            false,
            "script",
            cancellationToken
        );
    }

    /// <summary>Runs a pipeline once with one deadline covering acquisition and execution.</summary>
    public Task<IReadOnlyList<RespValue>> ExecutePipelineWithDeadlineAsync(
        IEnumerable<ValkeyCommand> commands,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(commands);
        return RunAsync(
            (client, deadline, token) => client.ExecutePipelineCoreAsync(commands, deadline, token),
            new OperationDeadline(timeout),
            false,
            "pipeline",
            cancellationToken
        );
    }

    /// <summary>Runs a script without transport replay, with one acquisition-and-execution deadline.</summary>
    public Task<RespValue> ExecuteScriptWithDeadlineAsync(
        ValkeyScript script,
        IReadOnlyList<ValkeyArgument> keys,
        IReadOnlyList<ValkeyArgument> arguments,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(script);
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(arguments);
        return RunAsync(
            (client, deadline, token) => client.ExecuteScriptAsync(script, keys, arguments, deadline, token),
            new OperationDeadline(timeout),
            false,
            "script",
            cancellationToken
        );
    }

    private Task<T> RunAsync<T>(
        Func<ValkeyClient, OperationDeadline, CancellationToken, Task<T>> operation,
        OperationDeadline deadline,
        bool retryable,
        string kind,
        CancellationToken cancellationToken
    ) =>
        _options.EnableTelemetry
            ? RunWithTelemetryAsync(operation, deadline, retryable, kind, cancellationToken)
            : RunCoreAsync(operation, deadline, retryable, cancellationToken);

    private Task<T> RunWithTelemetryAsync<T>(
        Func<ValkeyClient, OperationDeadline, CancellationToken, Task<T>> operation,
        OperationDeadline deadline,
        bool retryable,
        string kind,
        CancellationToken cancellationToken
    ) =>
        OwnerDiagnostics.TrackOperationAsync(
            kind,
            () => RunCoreAsync(operation, deadline, retryable, cancellationToken)
        );

    private async Task<T> RunCoreAsync<T>(
        Func<ValkeyClient, OperationDeadline, CancellationToken, Task<T>> operation,
        OperationDeadline deadline,
        bool retryable,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_sync)
        {
            ThrowIfDisposed();
            if (_activeOperations >= _options.MaxConcurrentOperations)
            {
                throw new ValkeyCapacityException();
            }

            _activeOperations++;
        }
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdown.Token);
        try
        {
            for (var retry = 0; ; retry++)
            {
                linked.Token.ThrowIfCancellationRequested();
                var client = await AcquireAsync(deadline, linked.Token).ConfigureAwait(false);
                try
                {
                    deadline.Remaining();
                    return await operation(client, deadline, linked.Token).ConfigureAwait(false);
                }
                catch (Exception exception)
                    when (!_shutdown.IsCancellationRequested
                        && (
                            exception is ValkeyConnectionException
                            || (exception is ObjectDisposedException && client.IsDisposed)
                        )
                    )
                {
                    if (
                        exception is IValkeyCommandFailure
                        {
                            DeliveryStatus: ValkeyCommandDeliveryStatus.MayHaveBeenSent
                        }
                    )
                    {
                        deadline = deadline.AfterSend();
                    }
                    await RetireAsync(client).ConfigureAwait(false);
                    if (retryable && retry < _options.MaxCommandRetries)
                    {
                        continue;
                    }

                    if (exception is ObjectDisposedException)
                    {
                        throw new ValkeyConnectionException(
                            "The Valkey connection closed before command admission.",
                            exception,
                            deadline.PreviouslySent
                                ? ValkeyCommandDeliveryStatus.MayHaveBeenSent
                                : ValkeyCommandDeliveryStatus.NotSent
                        );
                    }

                    throw;
                }
                catch
                {
                    if (client.IsDisposed)
                    {
                        await RetireAsync(client).ConfigureAwait(false);
                    }

                    throw;
                }
            }
        }
        catch (OperationCanceledException) when (_shutdown.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(ValkeyConnectionOwner));
        }
        catch (OperationCanceledException) when (deadline.PreviouslySent)
        {
            throw new ValkeyCommandCanceledException(cancellationToken);
        }
        finally
        {
            lock (_sync)
            {
                _activeOperations--;
            }
        }
    }

    public ValueTask DisposeAsync()
    {
        TaskCompletionSource completion;
        ValkeyClient? client;
        Task<ValkeyClient>? connecting;
        lock (_sync)
        {
            if (_disposal is not null)
            {
                return new ValueTask(_disposal);
            }

            completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _disposal = completion.Task;
            _state = ValkeyConnectionState.Disposed;
            client = _client;
            _client = null;
            connecting = _connecting;
        }
        _ = DisposeCoreAsync(completion, client, connecting);
        return new ValueTask(completion.Task);
    }

    private async Task DisposeCoreAsync(
        TaskCompletionSource completion,
        ValkeyClient? client,
        Task<ValkeyClient>? connecting
    )
    {
        try
        {
            await _shutdown.CancelAsync().ConfigureAwait(false);
            if (client is not null)
            {
                await client.DisposeAsync().ConfigureAwait(false);
            }

            if (connecting is not null)
            {
                await ObserveAsync(connecting).ConfigureAwait(false);
            }

            completion.TrySetResult();
        }
        catch (Exception exception)
        {
            completion.TrySetException(exception);
        }
    }

    private static async Task ObserveAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch
        { /* Every waiter observes its own failure; abandoned shared attempts are also observed. */
        }
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposal is not null, this);
}
