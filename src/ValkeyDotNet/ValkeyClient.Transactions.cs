namespace ValkeyDotNet;

public sealed partial class ValkeyClient
{
    // Keep unrelated writers out until the server has left transaction mode. In particular, a
    // denied MULTI must never cause the body to execute as ordinary standalone commands.
    private async Task<IReadOnlyList<RespValue>> SendTransactionAsync(
        byte[][] payloads,
        bool discard,
        TimeSpan? timeout,
        long startedAt,
        CancellationToken cancellationToken
    )
    {
        if (RemainingAdmissionTime(timeout, startedAt) is { } remaining)
        {
            if (!await _writeGate.WaitAsync(remaining, cancellationToken).ConfigureAwait(false))
            {
                throw new ValkeyCommandTimeoutException(timeout!.Value, ValkeyCommandDeliveryStatus.NotSent);
            }
        }
        else
        {
            await _writeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        var entered = false;
        try
        {
            var start = await SendMultiplexedAsync(
                    [payloads[0]],
                    timeout,
                    startedAt,
                    cancellationToken,
                    ownsWriteGate: true
                )
                .ConfigureAwait(false);
            start[0].ThrowIfError();
            entered = true;
            if (!IsOk(start[0]))
            {
                throw new ValkeyProtocolException("MULTI returned an unexpected acknowledgement.");
            }

            var body = await SendMultiplexedAsync(
                    payloads[1..],
                    timeout,
                    startedAt,
                    cancellationToken,
                    ownsWriteGate: true
                )
                .ConfigureAwait(false);
            var end = body[^1];
            if (end.Type is RespType.SimpleError or RespType.BlobError)
            {
                // A denied EXEC/DISCARD can leave the connection in transaction mode.
                entered = discard || end.ToServerException().ErrorCode != "EXECABORT";
            }
            else if (discard ? IsOk(end) : end.Type is RespType.Array or RespType.Null)
            {
                entered = false;
            }
            else
            {
                throw new ValkeyProtocolException("Unexpected transaction completion reply.");
            }

            return [start[0], .. body];
        }
        catch (ValkeyCommandTimeoutException error)
            when (entered || error.DeliveryStatus == ValkeyCommandDeliveryStatus.MayHaveBeenSent)
        {
            entered = true;
            throw new ValkeyCommandTimeoutException(error.Timeout, ValkeyCommandDeliveryStatus.MayHaveBeenSent);
        }
        catch (OperationCanceledException) when (entered)
        {
            throw new ValkeyCommandCanceledException(cancellationToken);
        }
        catch (ObjectDisposedException error) when (entered)
        {
            // The owner treats disposal before admission as NotSent. MULTI already reached the server.
            throw new ValkeyConnectionException("The connection closed during a transaction.", error);
        }
        finally
        {
            if (entered)
            {
                InvalidateConnection(new ValkeyProtocolException("The transaction did not confirm exit from MULTI."));
            }
            _writeGate.Release();
        }
    }

    private static bool IsOk(RespValue reply) =>
        reply.Type == RespType.SimpleString && reply.AsBytes().Span.SequenceEqual("OK"u8);
}
