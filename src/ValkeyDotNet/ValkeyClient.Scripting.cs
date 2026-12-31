namespace ValkeyDotNet;

public sealed partial class ValkeyClient
{
    // Fixed-size, connection-owned stripes coordinate even distinct script objects with the same
    // source. No dictionary retains an unbounded collection of caller-provided scripts.
    private readonly SemaphoreSlim?[] _scriptRecoveryGates = new SemaphoreSlim?[16];

    /// <summary>Executes EVALSHA with coordinated, bounded NOSCRIPT recovery on this connection.</summary>
    public Task<RespValue> ExecuteScriptAsync(
        ValkeyScript script,
        IReadOnlyList<ValkeyArgument> keys,
        IReadOnlyList<ValkeyArgument> arguments,
        CancellationToken cancellationToken = default
    )
    {
        return ExecuteScriptAsync(script, keys, arguments, default(OperationDeadline), cancellationToken);
    }

    /// <summary>Applies one isolated deadline across script execution, recovery waits, and fallback.</summary>
    public Task<RespValue> ExecuteScriptWithDeadlineAsync(
        ValkeyScript script,
        IReadOnlyList<ValkeyArgument> keys,
        IReadOnlyList<ValkeyArgument> arguments,
        TimeSpan timeout,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(script);
        var command = script.CreateCommand(keys, arguments, useHash: true);
        return ExecuteScriptCoreAsync(script, command, false, new OperationDeadline(timeout), cancellationToken);
    }

    internal Task<RespValue> ExecuteScriptAsync(
        ValkeyScript script,
        IReadOnlyList<ValkeyArgument> keys,
        IReadOnlyList<ValkeyArgument> arguments,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(script);
        var command = script.CreateCommand(keys, arguments, useHash: true);
        return ExecuteScriptCoreAsync(script, command, false, deadline, cancellationToken);
    }

    internal async Task<RespValue> ExecuteScriptCoreAsync(
        ValkeyScript script,
        ValkeyCommand hashCommand,
        bool asking,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await SendScriptAttemptAsync(hashCommand, asking, deadline, cancellationToken).ConfigureAwait(false);
        }
        catch (ValkeyServerException exception) when (IsScriptCacheMiss(exception))
        {
            // Only the exact server cache-miss form permits recovery.
            deadline = deadline.AfterSend();
        }

        var bucket = script.RecoveryBucket;
        var gate = Volatile.Read(ref _scriptRecoveryGates[bucket]);
        if (gate is null)
        {
            var candidate = new SemaphoreSlim(1, 1);
            gate = Interlocked.CompareExchange(ref _scriptRecoveryGates[bucket], candidate, null);
            if (gate is null)
            {
                gate = candidate;
            }
            else
            {
                candidate.Dispose();
            }
        }

        var acquired = false;
        try
        {
            await deadline.EnterAsync(gate, cancellationToken).ConfigureAwait(false);
            acquired = true;
            // A successful recheck is this caller's invocation. Never replay it.
            try
            {
                return await SendScriptAttemptAsync(hashCommand, asking, deadline, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ValkeyServerException exception) when (IsScriptCacheMiss(exception))
            {
                return await SendScriptAttemptAsync(script.WithSource(hashCommand), asking, deadline, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            if (acquired)
            {
                gate.Release();
            }
        }
    }

    private async Task<RespValue> SendScriptAttemptAsync(
        ValkeyCommand command,
        bool asking,
        OperationDeadline deadline,
        CancellationToken cancellationToken
    )
    {
        deadline.Remaining();
        if (!asking)
        {
            return await ExecuteCoreAsync(command, deadline, cancellationToken).ConfigureAwait(false);
        }
        var response = await SendAskingCommandAsync(command, deadline, cancellationToken).ConfigureAwait(false);
        response.ThrowIfError();
        return response;
    }

    private static bool IsScriptCacheMiss(ValkeyServerException exception) =>
        exception.Message is "NOSCRIPT No matching script." or "NOSCRIPT No matching script. Please use EVAL.";

    internal Task<RespValue> ExecuteScriptCoreAsync(
        ValkeyScript script,
        ValkeyCommand hashCommand,
        bool asking,
        TimeSpan? timeout,
        CancellationToken cancellationToken
    ) =>
        ExecuteScriptCoreAsync(
            script,
            hashCommand,
            asking,
            timeout is { } budget ? new OperationDeadline(budget) : default,
            cancellationToken
        );
}
