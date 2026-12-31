# Exceptions

Command failures expose delivery certainty through `IValkeyCommandFailure` when the client can report
it. Most library-specific exceptions derive from `ValkeyException`; timeout and cancellation types
retain their standard BCL base classes.

```text
Exception
├── OperationCanceledException
│   └── ValkeyCommandCanceledException
├── TimeoutException
│   └── ValkeyCommandTimeoutException
└── ValkeyException
    ├── ValkeyProtocolException
    ├── ValkeyServerException
    ├── ValkeyConnectionException
    ├── ValkeyAskingException
    ├── ValkeyCapacityException
    ├── ValkeyClusterException
    └── ValkeyUnsupportedCommandException
```

## Delivery status

`IValkeyCommandFailure.DeliveryStatus` separates safe non-delivery from an ambiguous result:

| Status | Meaning |
|---|---|
| `NotSent` | The client proved no command bytes were written. |
| `MayHaveBeenSent` | The command may have reached Valkey. Do not blindly retry a mutation. |
| `ReplyReceived` | Valkey returned a complete reply. This describes transport completion, not whether a command or script made changes before returning an error. |

## `ValkeyException`

Base type. Constructors take `(string message)` and `(string message, Exception innerException)`.
Catch it for protocol, server, connection, cluster, and unsupported-command failures. Catch
`ValkeyCommandTimeoutException` and `ValkeyCommandCanceledException` separately when operation
deadlines or caller cancellation are relevant.

## `ValkeyProtocolException`

The bytes on the wire were not valid RESP, or a configured bound was exceeded:

- an unknown type prefix
- a malformed length, integer, or double
- a negative length on a type that has no null form — only RESP2 null bulk strings (`$-1`) and null
  arrays (`*-1`) may be negative; a negative blob error, verbatim string, map, set, or push is invalid
- a frame exceeding `MaxResponseBytes`
- a reply declaring or decoding more values than `MaxResponseElements`
- nesting deeper than `MaxNestingDepth`
- a `HELLO` reply that does not report a supported protocol version

Always invalidates the connection. The stream position is no longer trustworthy, so recovery means
opening a new client.

## `ValkeyServerException`

The server returned a RESP error reply. Carries `ErrorCode`, the leading token of the message up to
the first space — `WRONGTYPE`, `NOAUTH`, `ERR`, `MOVED`, and so on. When the message has no space,
`ErrorCode` is the whole message. Server-derived exception messages contain a bounded preview:
at most 2,048 UTF-8 input bytes and approximately 2,048 rendered characters, followed by a byte count
when truncated. Controls are escaped. Protocol syntax errors report a fixed category and length,
without embedding the malformed token. The full error remains available through `RespValue.AsBytes()`
on positional pipeline replies.

```csharp
try
{
    await valkey.IncrementAsync("a-string-key");
}
catch (ValkeyServerException exception) when (exception.ErrorCode == "WRONGTYPE")
{
    // The key holds a value of the wrong kind.
}
```

Does **not** invalidate the connection: an error reply is a well-formed, fully consumed frame, so the
client stays usable. Its delivery status is `ReplyReceived`.

For example, a bulk MIGRATE can report a destination BUSYKEY error while another key in the same
batch successfully moves. Error receipt does not imply all-key rollback or authorize replay of the
batch. The [two-key partial-success record](resilience-evidence.md#bulk-migrate-partial-success--2026-09-05)
documents independent per-key placement checks in both batch orders.

Thrown by `ExecuteAsync` and the convenience methods. Ordinary pipelines return errors in place.
A rejected `MULTI` throws before the transaction body is sent.

## `ValkeyAskingException`

Both `ASKING` and its pipelined command returned error replies. Carries the command's
`ValkeyServerException` as `InnerException` and reports `MayHaveBeenSent`: the error does not prove
that the command had no effects. Redirect and script-cache recovery do not replay this command.
Both replies have been consumed, so the pooled connection remains usable and other pending callers
still receive their own replies.

## `ValkeyConnectionException`

The transport failed. Wraps the underlying `IOException` or `SocketException` as `InnerException`.
The affected physical connection is terminal. Command-path instances conservatively report
`MayHaveBeenSent`; owner acquisition exhaustion and a connection lost before admission report
`NotSent` unless an earlier retry attempt was ambiguous.

## `ValkeyCapacityException`

The standalone owner's `MaxConcurrentOperations`, or the subscriber's operation/subscription bound,
is full. The operation is rejected with `NotSent`; existing operations and connections are untouched.

## `ValkeyCommandCanceledException`

The caller's token was cancelled after the command entered the FIFO pending queue. It derives from
`OperationCanceledException`, reports `MayHaveBeenSent`, and invalidates the connection so a partial
write or abandoned reply cannot desynchronize other callers. Cancellation before enqueue remains a
plain `OperationCanceledException` and sends nothing.

In the unreleased client, cancellation between attempts or across cluster groups preserves
earlier delivery. A completed attempt does not require socket retirement. Only cancellation
during outstanding command I/O invalidates that connection.

## `ValkeyCommandTimeoutException`

The explicit timeout passed to `ExecuteWithDeadlineAsync` or `ExecutePipelineWithDeadlineAsync`
expired. Its `Timeout` property reports the configured duration. `DeliveryStatus` is `NotSent` when
admission did not complete and `MayHaveBeenSent` after enqueue.

An unresolved standalone transaction closes its physical connection on expiry.
For ordinary commands and pipelines, a deadline preserves socket I/O and does not
immediately invalidate the connection. The background reader retains and drains the timed-out
operation's FIFO entry before assigning later replies. If that retained response does not drain
within `ResponseDrainTimeout`, the connection terminates and remaining callers receive
`ValkeyConnectionException`.

## `ValkeyClusterException`

Cluster seed discovery, topology validation, endpoint parsing, or bounded redirection failed. The
underlying seed, server, or connection failure is retained as `InnerException` when available.

## `ValkeyUnsupportedCommandException`

The command would change connection state the client owns, so it is rejected **before** anything is
written. Carries `Command`, the rejected name including the subcommand where that is what made it
unsupported.

| Command | Why |
|---|---|
| `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `SSUBSCRIBE`, `SUNSUBSCRIBE` | On RESP3 these reply with push frames, which the reply loop delivers to `PushReceived` and keeps waiting past. On RESP2 they put the connection into subscriber mode, where normal commands no longer work. |
| `MONITOR` | Turns the connection into an unsolicited stream of server events. |
| `RESET` | Discards the protocol, database, and authentication state `ConnectAsync` established. |
| `HELLO` | The handshake belongs to `ConnectAsync`. Re-running it would silently change the protocol while `NegotiatedProtocol` kept reporting the old one. |
| `AUTH`, `SELECT` | Identity and database selection are fixed by `ConnectAsync` options for every caller sharing the socket. |
| `READONLY`, `READWRITE` | The shared cluster connection's primary routing mode cannot be changed by an individual caller. |
| `ASKING` | Only the cluster router can pair this one-shot state with its intended command. |
| `WATCH`, `UNWATCH` | Optimistic locking needs exclusive session ownership. |
| `MULTI`, `EXEC`, `DISCARD` | Accepted only as the boundaries of one complete standalone transaction batch. Cluster routing rejects them in all calls. |
| `CLIENT REPLY` | `OFF` and `SKIP` suppress replies, leaving the reader waiting for a frame that never arrives. |

Nothing reached the wire, so the connection is untouched and still usable — including for other
`CLIENT` subcommands such as `CLIENT SETNAME`.

Both `ExecuteAsync` and `ExecutePipelineAsync` check every command before writing, so one unsupported
command in a batch rejects the whole batch without sending any of it.

## Exceptions from the BCL

The library also surfaces standard exceptions directly:

| Exception | Raised when |
|---|---|
| `ArgumentException` | Invalid host, `Username` without `Password`, both `NX` and `XX`, a null command in a pipeline, a command name that is not printable ASCII. |
| `ArgumentNullException` | Null command, null command name, null argument array, null key sequence, null value passed to a `ValkeyArgument` conversion. |
| `ArgumentOutOfRangeException` | Port, database, protocol, connect or operation timeout, response/element/nesting bounds, or a non-positive expiry. |
| `TimeoutException` | `ConnectTimeout` elapsed during connect, TLS handshake, or the initial `HELLO`. |
| `OperationCanceledException` | The supplied `CancellationToken` was cancelled before enqueue. |
| `ObjectDisposedException` | The client was disposed or invalidated by an earlier failure. |
| `InvalidOperationException` | A `RespValue` accessor was called for the wrong `RespType`. |

## Which failures invalidate the connection

| Exception | Connection reusable |
|---|---|
| `ValkeyServerException` | yes |
| `ValkeyUnsupportedCommandException` | yes |
| `ValkeyCommandTimeoutException` | yes for ordinary operations while replies drain, no for unresolved transactions |
| `InvalidOperationException` from an accessor | yes |
| `ArgumentException` family (thrown before any write) | yes |
| `ValkeyProtocolException` | no |
| `ValkeyConnectionException` | no |
| `ValkeyAskingException` | yes |
| `ValkeyCommandCanceledException` after enqueue | no |

See [Handle errors](../how-to/handle-errors.md) for the practical pattern and
[Connection model](../explanation/connection-model.md) for why cancellation is fatal.
