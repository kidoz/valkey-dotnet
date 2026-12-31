using System.Net.Sockets;

namespace ValkeyDotNet;

public sealed partial class ValkeyClient
{
    private void StartResponseLoop()
    {
        _ = Task.Run(DispatchPushesAsync);
        _responseLoop = ReadResponsesAsync();
    }

    private async Task DispatchPushesAsync()
    {
        await foreach (var push in _pushes.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            if (IsDisposed)
            {
                continue;
            }
            try
            {
                PushReceived?.Invoke(push);
            }
            catch
            {
                // Application handlers cannot corrupt wire state or stop notification delivery.
            }
        }
    }

    private async Task<RespValue> SendMultiplexedAsync(
        byte[] payload,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        using var timeoutCancellation = deadline.Remaining() is { } duration
            ? new CancellationTokenSource(duration)
            : null;
        using var admissionCancellation = timeoutCancellation is null
            ? null
            : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCancellation.Token);
        var admissionToken = admissionCancellation?.Token ?? cancellationToken;
        var pending = new TaskCompletionSource<RespValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        CancellationTokenRegistration cancellationRegistration = default;
        var capacityAcquired = false;
        var enqueued = false;
        var writeGateAcquired = false;

        try
        {
            await _writeGate.WaitAsync(admissionToken).ConfigureAwait(false);
            writeGateAcquired = true;
            await _pendingCapacity.WaitAsync(admissionToken).ConfigureAwait(false);
            capacityAcquired = true;
            lock (_admissionLock)
            {
                ThrowIfDisposed();
                cancellationToken.ThrowIfCancellationRequested();
                deadline.Remaining();
                timeoutCancellation?.Token.ThrowIfCancellationRequested();
                _pendingResponses.Enqueue(pending);
                enqueued = true;
            }
            if (cancellationToken.CanBeCanceled)
            {
                cancellationRegistration = cancellationToken.Register(
                    static state => ((SinglePendingCancellation)state!).Cancel(),
                    new SinglePendingCancellation(this, pending, cancellationToken)
                );
            }

            try
            {
                await _connection.Stream.WriteAsync(payload, cancellationToken).ConfigureAwait(false);
                await _connection.Stream.FlushAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                CancelPending(pending, cancellationToken);
            }
            catch (IOException exception)
            {
                InvalidateConnection(new ValkeyConnectionException("The Valkey connection failed.", exception));
            }
            catch (SocketException exception)
            {
                InvalidateConnection(new ValkeyConnectionException("The Valkey connection failed.", exception));
            }
            catch (ObjectDisposedException) when (Volatile.Read(ref _disposed) != 0)
            {
                // Disposal has already completed every pending response with its terminal failure.
            }
        }
        catch (OperationCanceledException)
            when (!enqueued
                && timeoutCancellation?.IsCancellationRequested == true
                && !cancellationToken.IsCancellationRequested
            )
        {
            throw deadline.Expired();
        }
        finally
        {
            if (!enqueued && capacityAcquired)
            {
                _pendingCapacity.Release();
            }

            if (writeGateAcquired)
            {
                _writeGate.Release();
            }
        }

        try
        {
            return deadline.Timeout.HasValue
                ? await AwaitWithDeadlineAsync(pending.Task, deadline.AfterSend()).ConfigureAwait(false)
                : await pending.Task.ConfigureAwait(false);
        }
        finally
        {
            await cancellationRegistration.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task<IReadOnlyList<RespValue>> SendMultiplexedAsync(
        byte[][] payloads,
        OperationDeadline deadline,
        CancellationToken cancellationToken,
        bool ownsWriteGate = false
    )
    {
        using var timeoutCancellation = deadline.Remaining() is { } duration
            ? new CancellationTokenSource(duration)
            : null;
        using var admissionCancellation = timeoutCancellation is null
            ? null
            : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCancellation.Token);
        var admissionToken = admissionCancellation?.Token ?? cancellationToken;
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();

        var pending = new TaskCompletionSource<RespValue>[payloads.Length];
        for (var i = 0; i < pending.Length; i++)
        {
            pending[i] = new TaskCompletionSource<RespValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        CancellationTokenRegistration cancellationRegistration = default;
        var capacityAcquired = 0;
        var enqueued = false;
        var writeGateAcquired = false;
        try
        {
            if (!ownsWriteGate)
            {
                await _writeGate.WaitAsync(admissionToken).ConfigureAwait(false);
                writeGateAcquired = true;
            }
            for (; capacityAcquired < pending.Length; capacityAcquired++)
            {
                await _pendingCapacity.WaitAsync(admissionToken).ConfigureAwait(false);
            }
            lock (_admissionLock)
            {
                ThrowIfDisposed();
                cancellationToken.ThrowIfCancellationRequested();
                deadline.Remaining();
                timeoutCancellation?.Token.ThrowIfCancellationRequested();
                foreach (var response in pending)
                {
                    _pendingResponses.Enqueue(response);
                }
                enqueued = true;
            }
            if (cancellationToken.CanBeCanceled)
            {
                cancellationRegistration = cancellationToken.Register(
                    static state => ((PendingCancellation)state!).Cancel(),
                    new PendingCancellation(this, pending, cancellationToken)
                );
            }

            try
            {
                foreach (var payload in payloads)
                {
                    await _connection.Stream.WriteAsync(payload, cancellationToken).ConfigureAwait(false);
                }

                await _connection.Stream.FlushAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                CancelPending(pending, cancellationToken);
            }
            catch (IOException exception)
            {
                InvalidateConnection(new ValkeyConnectionException("The Valkey connection failed.", exception));
            }
            catch (SocketException exception)
            {
                InvalidateConnection(new ValkeyConnectionException("The Valkey connection failed.", exception));
            }
            catch (ObjectDisposedException) when (Volatile.Read(ref _disposed) != 0)
            {
                // Disposal has already completed every pending response with its terminal failure.
            }
        }
        catch (OperationCanceledException)
            when (!enqueued
                && timeoutCancellation?.IsCancellationRequested == true
                && !cancellationToken.IsCancellationRequested
            )
        {
            throw deadline.Expired();
        }
        finally
        {
            if (!enqueued && capacityAcquired > 0)
            {
                _pendingCapacity.Release(capacityAcquired);
            }

            if (writeGateAcquired)
            {
                _writeGate.Release();
            }
        }

        try
        {
            if (deadline.Timeout.HasValue)
            {
                var responseTasks = new Task<RespValue>[pending.Length];
                for (var i = 0; i < pending.Length; i++)
                {
                    responseTasks[i] = pending[i].Task;
                }

                return await AwaitWithDeadlineAsync(Task.WhenAll(responseTasks), deadline.AfterSend())
                    .ConfigureAwait(false);
            }

            var responses = new RespValue[pending.Length];
            for (var i = 0; i < pending.Length; i++)
            {
                responses[i] = await pending[i].Task.ConfigureAwait(false);
            }

            return responses;
        }
        finally
        {
            await cancellationRegistration.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task ReadResponsesAsync()
    {
        try
        {
            while (true)
            {
                var response = await ReadNonPushAsync(_readerShutdown.Token).ConfigureAwait(false);
                if (!_pendingResponses.TryDequeue(out var pending))
                {
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        return;
                    }

                    throw new ValkeyProtocolException("The server returned a reply with no pending command.");
                }
                _pendingCapacity.Release();
                pending.TrySetResult(response);
            }
        }
        catch (OperationCanceledException) when (_readerShutdown.IsCancellationRequested)
        {
            // Connection disposal owns completion of every request still in the queue.
        }
        catch (ObjectDisposedException) when (Volatile.Read(ref _disposed) != 0)
        {
            // Disposing the stream may win the race with cancellation of its active read.
        }
        catch (IOException exception)
        {
            InvalidateConnection(new ValkeyConnectionException("The Valkey connection failed.", exception));
        }
        catch (SocketException exception)
        {
            InvalidateConnection(new ValkeyConnectionException("The Valkey connection failed.", exception));
        }
        catch (ValkeyProtocolException exception)
        {
            InvalidateConnection(exception);
        }
        catch (Exception exception)
        {
            InvalidateConnection(new ValkeyConnectionException("The Valkey response reader failed.", exception));
        }
    }

    private async Task<RespValue> ReadNonPushAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            var response = await _connection.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            if (response.Type != RespType.Push)
            {
                return response;
            }

            _tracking?.OnPush(response);
            if (PushReceived is not null && !_pushes.Writer.TryWrite(response))
            {
                Interlocked.Increment(ref _droppedPushCount);
            }
        }
    }

    private void CancelPending(TaskCompletionSource<RespValue>[] pending, CancellationToken cancellationToken)
    {
        var cancelledAny = false;
        foreach (var response in pending)
        {
            cancelledAny |= response.TrySetException(new ValkeyCommandCanceledException(cancellationToken));
        }

        if (cancelledAny)
        {
            InvalidateConnection(
                new ValkeyConnectionException(
                    "A cancelled command made the Valkey connection unusable.",
                    new OperationCanceledException(cancellationToken)
                )
            );
        }
    }

    private void CancelPending(TaskCompletionSource<RespValue> pending, CancellationToken cancellationToken)
    {
        if (pending.TrySetException(new ValkeyCommandCanceledException(cancellationToken)))
        {
            InvalidateConnection(
                new ValkeyConnectionException(
                    "A cancelled command made the Valkey connection unusable.",
                    new OperationCanceledException(cancellationToken)
                )
            );
        }
    }

    private async Task<T> AwaitWithDeadlineAsync<T>(Task<T> response, OperationDeadline deadline)
    {
        try
        {
            return await response.WaitAsync(deadline.Remaining()!.Value).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _ = DrainTimedOutResponseAsync(response);
            throw deadline.Expired();
        }
    }

    private async Task DrainTimedOutResponseAsync(Task response)
    {
        try
        {
            await response.WaitAsync(_options.ResponseDrainTimeout, _readerShutdown.Token).ConfigureAwait(false);
            return;
        }
        catch (TimeoutException)
        {
            if (!response.IsCompleted)
            {
                InvalidateConnection(
                    new ValkeyConnectionException(
                        "The Valkey connection was terminated because a timed-out command reply did not arrive.",
                        new TimeoutException(
                            $"The retained response did not drain within {_options.ResponseDrainTimeout}."
                        )
                    )
                );
            }
        }
        catch (OperationCanceledException) when (_readerShutdown.IsCancellationRequested)
        {
            // Connection termination settles the retained response below.
        }
        catch
        {
            // The retained response reached another terminal state and its failure is now observed.
            return;
        }

        try
        {
            await response.ConfigureAwait(false);
        }
        catch
        {
            // The caller already observed its deadline. This continuation observes the eventual
            // terminal failure after connection invalidation settles the retained FIFO entry.
        }
    }

    private void InvalidateConnection(Exception failure)
    {
        // Closing admission before draining prevents writers from stranding new FIFO entries.
        lock (_admissionLock)
        {
            if (_disposed != 0)
            {
                return;
            }
            Volatile.Write(ref _disposed, 1);
        }

        _tracking?.InvalidateAll();
        _pushes.Writer.TryComplete();
        while (_pushes.Reader.TryRead(out _))
        {
            // Do not retain queued frames behind a blocked application handler after termination.
        }
        _readerShutdown.Cancel();
        try
        {
            _connection.Dispose();
        }
        finally
        {
            while (_pendingResponses.TryDequeue(out var pending))
            {
                _pendingCapacity.Release();
                pending.TrySetException(failure);
            }
        }
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

    private sealed class PendingCancellation(
        ValkeyClient client,
        TaskCompletionSource<RespValue>[] pending,
        CancellationToken cancellationToken
    )
    {
        public void Cancel() => client.CancelPending(pending, cancellationToken);
    }

    private sealed class SinglePendingCancellation(
        ValkeyClient client,
        TaskCompletionSource<RespValue> pending,
        CancellationToken cancellationToken
    )
    {
        public void Cancel() => client.CancelPending(pending, cancellationToken);
    }
}
