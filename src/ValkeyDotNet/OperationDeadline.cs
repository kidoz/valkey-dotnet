using System.Diagnostics;

namespace ValkeyDotNet;

/// <summary>One monotonic budget shared by all attempts. The default value has no deadline.</summary>
internal readonly struct OperationDeadline
{
    private readonly long _startedAt;
    internal TimeSpan? Timeout { get; }
    internal bool PreviouslySent { get; }

    internal OperationDeadline(TimeSpan timeout)
    {
        if (timeout <= TimeSpan.Zero || timeout.TotalMilliseconds > uint.MaxValue - 1)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout));
        }
        Timeout = timeout;
        _startedAt = Stopwatch.GetTimestamp();
    }

    private OperationDeadline(OperationDeadline original)
    {
        _startedAt = original._startedAt;
        Timeout = original.Timeout;
        PreviouslySent = true;
    }

    // Copies preserve the original budget and keep independent pipeline groups isolated.
    internal OperationDeadline AfterSend() => new(this);

    internal ValkeyCommandTimeoutException Expired() =>
        new(
            Timeout!.Value,
            PreviouslySent ? ValkeyCommandDeliveryStatus.MayHaveBeenSent : ValkeyCommandDeliveryStatus.NotSent
        );

    internal TimeSpan? Remaining()
    {
        if (Timeout is not { } timeout)
        {
            return null;
        }
        var remaining = timeout - Stopwatch.GetElapsedTime(_startedAt);
        return remaining > TimeSpan.Zero ? remaining : throw Expired();
    }

    internal async ValueTask EnterAsync(SemaphoreSlim gate, CancellationToken cancellationToken)
    {
        if (Remaining() is not { } remaining)
        {
            await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        else if (!await gate.WaitAsync(remaining, cancellationToken).ConfigureAwait(false))
        {
            throw Expired();
        }
    }
}
