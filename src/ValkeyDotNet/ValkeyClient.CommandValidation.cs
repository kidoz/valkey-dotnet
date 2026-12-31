using System.Collections.Frozen;
using System.Text;
using ValkeyDotNet.Protocol;

namespace ValkeyDotNet;

public sealed partial class ValkeyClient
{
    /// <summary>
    /// Commands that redefine what the connection is rather than returning one ordinary reply.
    /// The client owns the connection's protocol, database, and reply framing, so it rejects these
    /// instead of writing them and desynchronizing itself. See ExplainRejection for the specifics.
    /// </summary>
    private static readonly FrozenSet<string> ConnectionStateCommands = FrozenSet.ToFrozenSet(
        [
            "SUBSCRIBE",
            "UNSUBSCRIBE",
            "PSUBSCRIBE",
            "PUNSUBSCRIBE",
            "SSUBSCRIBE",
            "SUNSUBSCRIBE",
            "MONITOR",
            "RESET",
            "HELLO",
            "AUTH",
            "SELECT",
            "READONLY",
            "READWRITE",
            "ASKING",
            "MULTI",
            "EXEC",
            "DISCARD",
            "WATCH",
            "UNWATCH",
        ],
        StringComparer.Ordinal
    );

    private void EnsureSupported(ValkeyCommand command)
    {
        if (_tracking is not null)
        {
            TrackingSession.EnsureSupported(command);
        }
        EnsureCommandSupported(command);
    }

    internal static void EnsureCommandSupported(ValkeyCommand command)
    {
        if (ConnectionStateCommands.Contains(command.Name))
        {
            throw new ValkeyUnsupportedCommandException(command.Name, ExplainRejection(command.Name));
        }

        if (IsClientReply(command))
        {
            throw new ValkeyUnsupportedCommandException("CLIENT REPLY", ExplainRejection("CLIENT REPLY"));
        }
    }

    private static bool IsClientReply(ValkeyCommand command) =>
        string.Equals(command.Name, "CLIENT", StringComparison.Ordinal)
        && command.ArgumentsSpan.Length > 0
        && Ascii.EqualsIgnoreCase(command.ArgumentsSpan[0].Bytes.Span, "REPLY"u8);

    private static string ExplainRejection(string name) =>
        name switch
        {
            "HELLO" => "the handshake belongs to ConnectAsync, and re-running it would leave "
                + $"{nameof(NegotiatedProtocol)}, the selected database, and the authenticated user misreported",
            "AUTH" or "SELECT" => "authentication and database selection belong to ConnectAsync",
            "READONLY" or "READWRITE" => "routing mode is fixed on shared primary connections",
            "ASKING" => "the cluster router owns ASKING and pairs it with its redirected command",
            "MULTI" or "EXEC" or "DISCARD" => "transactions require one complete standalone MULTI pipeline",
            "WATCH" or "UNWATCH" => "optimistic locking requires exclusive session ownership",
            "RESET" => "it discards the protocol, database, and authentication state established by ConnectAsync",
            "MONITOR" => "it turns the connection into an unsolicited stream of server events",
            "CLIENT REPLY" => "OFF and SKIP suppress replies, leaving the reader waiting for a frame "
                + "that never arrives",
            _ => "the subscribe family replies with push frames and puts the connection into subscriber mode, "
                + "which this client does not implement",
        };
}
