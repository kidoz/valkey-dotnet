using System.Diagnostics;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Security.Authentication;
using System.Security.Cryptography;
using ValkeyDotNet.Diagnostics;

namespace ValkeyDotNet;

public sealed partial class ValkeyConnectionOwner
{
    private async Task<ValkeyClient> AcquireAsync(OperationDeadline deadline, CancellationToken token)
    {
        try
        {
            deadline.Remaining();
            var connection = GetConnectionTask();
            return deadline.Remaining() is { } remaining
                ? await connection.WaitAsync(remaining, token).ConfigureAwait(false)
                : await connection.WaitAsync(token).ConfigureAwait(false);
        }
        catch (TimeoutException) when (deadline.Timeout.HasValue)
        {
            throw deadline.Expired();
        }
        catch (Exception error)
            when (deadline.PreviouslySent
                && error is not OperationCanceledException
                && !_shutdown.IsCancellationRequested
            )
        {
            // A setup reply belongs to HELLO/SELECT, never to the earlier application command.
            throw new ValkeyConnectionException("Valkey recovery failed after an earlier command attempt.", error);
        }
    }

    private Task<ValkeyClient> GetConnectionTask()
    {
        TaskCompletionSource<ValkeyClient> completion;
        lock (_sync)
        {
            ThrowIfDisposed();
            _terminalFailure?.Throw();
            if (_client is { IsDisposed: false } healthy)
            {
                return Task.FromResult(healthy);
            }

            if (_connecting is not null)
            {
                return _connecting;
            }

            if (_client is not null)
            {
                _client = null;
                RecordFailure();
            }
            completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _connecting = completion.Task;
            _state = _everConnected ? ValkeyConnectionState.Reconnecting : ValkeyConnectionState.Connecting;
        }
        _ = EstablishAsync(completion);
        _ = ObserveAsync(completion.Task);
        return completion.Task;
    }

    private async Task EstablishAsync(TaskCompletionSource<ValkeyClient> completion)
    {
        try
        {
            for (var attempt = 0; ; attempt++)
            {
                TimeSpan delay;
                lock (_sync)
                {
                    delay = _reconnectDelay - Stopwatch.GetElapsedTime(_lastFailureAt);
                }

                if (delay > TimeSpan.Zero)
                {
                    await Task.Delay(delay, _shutdown.Token).ConfigureAwait(false);
                }

                _shutdown.Token.ThrowIfCancellationRequested();
                ValkeyClient candidate;
                try
                {
                    candidate = _options.EnableTelemetry
                        ? await OwnerDiagnostics.TrackConnectionAsync(ConnectPhysicalAsync).ConfigureAwait(false)
                        : await ConnectPhysicalAsync().ConfigureAwait(false);
                }
                catch (Exception exception)
                    when (exception is IOException or SocketException or TimeoutException or ValkeyConnectionException)
                {
                    lock (_sync)
                    {
                        RecordFailure();
                    }

                    if (attempt + 1 >= _options.MaxConnectAttempts)
                    {
                        throw new ValkeyConnectionException(
                            "The Valkey connection attempts were exhausted.",
                            exception,
                            ValkeyCommandDeliveryStatus.NotSent
                        );
                    }

                    continue;
                }
                bool accepted;
                bool reconnected;
                lock (_sync)
                {
                    reconnected = _everConnected;
                    accepted = _disposal is null && !candidate.IsDisposed;
                    if (accepted)
                    {
                        _client = candidate;
                        _everConnected = true;
                        _failures = 0;
                        _reconnectDelay = TimeSpan.Zero;
                        _state = ValkeyConnectionState.Connected;
                        _connecting = null;
                        completion.TrySetResult(candidate);
                    }
                }
                if (accepted)
                {
                    if (reconnected && _options.EnableTelemetry)
                    {
                        OwnerDiagnostics.Reconnected();
                    }

                    return;
                }
                await candidate.DisposeAsync().ConfigureAwait(false);
                _shutdown.Token.ThrowIfCancellationRequested();
                lock (_sync)
                {
                    RecordFailure();
                }

                if (attempt + 1 < _options.MaxConnectAttempts)
                {
                    continue;
                }

                throw new ValkeyConnectionException(
                    "The Valkey connection closed during initialization.",
                    new IOException("Connection closed."),
                    ValkeyCommandDeliveryStatus.NotSent
                );
            }
        }
        catch (Exception exception)
        {
            lock (_sync)
            {
                _connecting = null;
                if (_disposal is null)
                {
                    var terminal =
                        exception
                        is AuthenticationException
                            or ValkeyServerException
                            or ValkeyProtocolException
                            or ArgumentException;
                    if (terminal)
                    {
                        _terminalFailure = ExceptionDispatchInfo.Capture(exception);
                    }

                    _state = terminal ? ValkeyConnectionState.Faulted : ValkeyConnectionState.Disconnected;
                }
                completion.TrySetException(exception);
            }
        }
    }

    private Task<ValkeyClient> ConnectPhysicalAsync() =>
        ValkeyClient.ConnectCoreAsync(_options.Connection, _tracking, _shutdown.Token);

    private async Task RetireAsync(ValkeyClient client)
    {
        lock (_sync)
        {
            if (ReferenceEquals(_client, client))
            {
                _client = null;
                RecordFailure();
                if (_disposal is null)
                {
                    _state = ValkeyConnectionState.Disconnected;
                }
            }
        }
        await client.DisposeAsync().ConfigureAwait(false);
    }

    // Called under _sync. The capped equal-jitter delay persists between failed acquisition cycles.
    private void RecordFailure()
    {
        _failures = Math.Min(_failures + 1, 31);
        var cap = Math.Min(
            _options.MaxReconnectDelay.TotalMilliseconds,
            _options.InitialReconnectDelay.TotalMilliseconds * Math.Pow(2, _failures - 1)
        );
        _reconnectDelay = TimeSpan.FromMilliseconds(
            cap * (0.5 + RandomNumberGenerator.GetInt32(1_000_000) / 2_000_000d)
        );
        _lastFailureAt = Stopwatch.GetTimestamp();
    }
}
