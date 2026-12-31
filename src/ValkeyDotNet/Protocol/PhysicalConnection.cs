using System.Net.Security;
using System.Net.Sockets;

namespace ValkeyDotNet.Protocol;

/// <summary>One socket and reader from TCP setup through the end of one physical session.</summary>
internal sealed class PhysicalConnection : IDisposable
{
    internal RespValue ServerInfo { get; private set; } = RespValue.Null();
    private readonly TcpClient _tcp;
    private int _disposed;

    private PhysicalConnection(TcpClient tcp, Stream stream, ValkeyClientOptions options)
    {
        _tcp = tcp;
        Options = options;
        Stream = stream;
        Reader = new RespReader(stream, options.MaxResponseBytes, options.MaxResponseElements, options.MaxNestingDepth);
    }

    internal Stream Stream { get; }
    internal ValkeyClientOptions Options { get; }
    internal RespReader Reader { get; }
    internal ValkeyProtocol Protocol { get; private set; }

    internal static Task<PhysicalConnection> OpenCommandAsync(
        ValkeyClientOptions options,
        TrackingSession? tracking,
        CancellationToken token
    ) => OpenAsync(options, subscriber: false, asking: false, tracking, token);

    internal static Task<PhysicalConnection> OpenSubscriberAsync(
        ValkeyClientOptions options,
        bool asking,
        CancellationToken token
    ) => OpenAsync(options, subscriber: true, asking, tracking: null, token);

    private static async Task<PhysicalConnection> OpenAsync(
        ValkeyClientOptions options,
        bool subscriber,
        bool asking,
        TrackingSession? tracking,
        CancellationToken token
    )
    {
        options.Validate();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(options.ConnectTimeout);
        var tcp = new TcpClient { NoDelay = true };
        Stream? stream = null;
        var transferred = false;
        try
        {
            await tcp.ConnectAsync(options.Host, options.Port, timeout.Token).ConfigureAwait(false);
            stream = tcp.GetStream();
            if (options.UseTls)
            {
                var ssl = options.CertificateValidationCallback is null
                    ? new SslStream(stream, false)
                    : new SslStream(stream, false, options.CertificateValidationCallback);
                stream = ssl;
                await ssl.AuthenticateAsClientAsync(
                        new SslClientAuthenticationOptions { TargetHost = options.Host },
                        timeout.Token
                    )
                    .ConfigureAwait(false);
            }
            var connection = new PhysicalConnection(tcp, stream, options);
            try
            {
                await connection.InitializeAsync(subscriber, tracking, timeout.Token).ConfigureAwait(false);
            }
            catch
            {
                tracking?.InvalidateAll();
                throw;
            }
            if (asking)
            {
                var reply = await connection
                    .HandshakeCommandAsync(new ValkeyCommand("ASKING"), subscriber, tracking, timeout.Token)
                    .ConfigureAwait(false);
                RequireOk(reply, "ASKING");
            }
            transferred = true;
            return connection;
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            throw new TimeoutException(
                subscriber
                    ? "The subscriber connection timed out."
                    : $"Connecting to {options.Host}:{options.Port} exceeded {options.ConnectTimeout}."
            );
        }
        finally
        {
            if (!transferred)
            {
                tcp.Dispose();
                if (stream is not null)
                {
                    await stream.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }

    private async Task InitializeAsync(bool subscriber, TrackingSession? tracking, CancellationToken token)
    {
        var options = Options;
        var arguments = new List<ValkeyArgument> { (int)options.Protocol };
        if (options.Password is not null)
        {
            arguments.Add("AUTH");
            arguments.Add(options.Username ?? "default");
            arguments.Add(options.Password);
        }
        if (options.ClientName is not null)
        {
            arguments.Add("SETNAME");
            arguments.Add(options.ClientName);
        }
        var hello = await HandshakeCommandAsync(
                new ValkeyCommand("HELLO", arguments.ToArray()),
                subscriber,
                tracking,
                token
            )
            .ConfigureAwait(false);
        if (hello.Type is not (RespType.Map or RespType.Array))
        {
            throw new ValkeyProtocolException("HELLO returned an unexpected response type.");
        }
        Protocol = ReadNegotiatedProtocol(hello);
        if (!subscriber)
        {
            ServerInfo = hello;
        }
        if (options.Database != 0)
        {
            var select = await HandshakeCommandAsync(
                    new ValkeyCommand("SELECT", options.Database),
                    subscriber,
                    tracking,
                    token
                )
                .ConfigureAwait(false);
            RequireOk(select, "SELECT");
        }
        if (tracking is not null)
        {
            if (Protocol != ValkeyProtocol.Resp3)
            {
                throw new ValkeyProtocolException("Managed tracking requires a negotiated RESP3 connection.");
            }
            var enabled = await HandshakeCommandAsync(tracking.EnableCommand, subscriber, tracking, token)
                .ConfigureAwait(false);
            RequireOk(enabled, "CLIENT TRACKING");
        }
    }

    private static void RequireOk(RespValue reply, string command)
    {
        if (reply.Type != RespType.SimpleString || !reply.AsBytes().Span.SequenceEqual("OK"u8))
        {
            throw new ValkeyProtocolException($"{command} returned an unexpected acknowledgement.");
        }
    }

    private async Task<RespValue> HandshakeCommandAsync(
        ValkeyCommand command,
        bool subscriber,
        TrackingSession? tracking,
        CancellationToken token
    )
    {
        await Stream.WriteAsync(RespWriter.Encode(command), token).ConfigureAwait(false);
        await Stream.FlushAsync(token).ConfigureAwait(false);
        var reply = await Reader.ReadAsync(token).ConfigureAwait(false);
        while (!subscriber && reply.Type == RespType.Push)
        {
            tracking?.OnPush(reply);
            reply = await Reader.ReadAsync(token).ConfigureAwait(false);
        }
        if (subscriber || Options.Password is not null || tracking is not null)
        {
            reply.ThrowIfSetupError();
        }
        else
        {
            reply.ThrowIfError();
        }
        return reply;
    }

    /// <summary>
    /// Reads the protocol the server actually selected. HELLO reports it as a map entry on RESP3 and
    /// as a flat key/value array on RESP2, and a server may answer with a lower version than asked.
    /// </summary>
    private static ValkeyProtocol ReadNegotiatedProtocol(RespValue serverInfo)
    {
        var reported = serverInfo.Type == RespType.Map ? FindProtocol(serverInfo.AsMap()) : FindProtocol(serverInfo);
        return reported switch
        {
            2 => ValkeyProtocol.Resp2,
            3 => ValkeyProtocol.Resp3,
            _ => throw new ValkeyProtocolException("HELLO did not report a supported protocol version."),
        };
    }

    private static long? FindProtocol(IReadOnlyList<KeyValuePair<RespValue, RespValue>> pairs)
    {
        foreach (var pair in pairs)
        {
            if (IsProtocolKey(pair.Key))
            {
                return pair.Value.Type == RespType.Integer ? pair.Value.AsInt64() : null;
            }
        }
        return null;
    }

    private static long? FindProtocol(RespValue flatArray)
    {
        var items = flatArray.AsArray();
        for (var i = 0; i + 1 < items.Count; i += 2)
        {
            if (IsProtocolKey(items[i]))
            {
                return items[i + 1].Type == RespType.Integer ? items[i + 1].AsInt64() : null;
            }
        }
        return null;
    }

    private static bool IsProtocolKey(RespValue key) =>
        key.Type is RespType.SimpleString or RespType.BlobString
        && string.Equals(key.AsString(), "proto", StringComparison.Ordinal);

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _tcp.Dispose();
            Stream.Dispose();
        }
    }
}
