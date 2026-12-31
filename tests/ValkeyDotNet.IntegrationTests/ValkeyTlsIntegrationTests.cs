using System.Globalization;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace ValkeyDotNet.IntegrationTests;

/// <summary>Opt-in checks for disposable TLS servers on loopback. No changes to the platform trust store.</summary>
public sealed class ValkeyTlsIntegrationTests
{
    [Fact]
    public async Task TlsCommandsTrackingAndSubscriptionShareSetup()
    {
        var port = RequirePorts("VALKEYDOTNET_TLS_PORT", 1)[0];
        using var certificate = LoadCertificate();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        var options = Connection(port, certificate);
        await using var writer = await ValkeyClient.ConnectAsync(options, token);
        await using var tracking = new ValkeyTrackingClient(new() { Connection = options });
        await using var subscriber = await ValkeySubscriber.ConnectAsync(new() { Connection = options }, token);
        var key = "tls-" + Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture);
        await using var channel = await subscriber.SubscribeAsync(key, token);
        await using var messages = channel.ReadAllAsync(token).GetAsyncEnumerator(token);
        await using var changes = tracking.ReadInvalidationsAsync(token).GetAsyncEnumerator(token);
        Assert.True((await tracking.ExecuteAsync(new("GET", key), token)).IsNull);
        Assert.True(await writer.SetStringAsync(key, "value", TimeSpan.FromSeconds(30), cancellationToken: token));
        Assert.True(await changes.MoveNextAsync());
        Assert.Equal(Encoding.UTF8.GetBytes(key), Assert.Single(changes.Current.Keys).ToArray());
        Assert.Equal(1, (await writer.ExecuteAsync(new("PUBLISH", key, "message"), token)).AsInt64());
        Assert.True(await messages.MoveNextAsync());
        Assert.Equal("message"u8.ToArray(), messages.Current.Payload.ToArray());
        Assert.Equal(1, await writer.DeleteAsync([key], token));
    }

    [Fact]
    public async Task TlsClusterDiscoveryAndRoutedCommandsReachThreePrimaries()
    {
        var ports = RequirePorts("VALKEYDOTNET_TLS_CLUSTER_PORTS", 3);
        using var certificate = LoadCertificate();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        var approved = new HashSet<int>();
        var options = new ValkeyClusterOptions
        {
            SeedNodes = [Connection(ports[0], certificate)],
            EndpointMapper = endpoint => new("127.0.0.1", endpoint.Port),
            EndpointAuthorizer = endpoint =>
            {
                if (!ports.Contains(endpoint.Port))
                {
                    return false;
                }
                lock (approved)
                {
                    approved.Add(endpoint.Port);
                }
                return true;
            },
        };
        await using var cluster = await ValkeyClusterClient.ConnectAsync(options, token);
        await cluster.RefreshTopologyAsync(token);
        Assert.Equal(3, approved.Count);
        var ids = new HashSet<string>(StringComparer.Ordinal);
        // CLIENT ID is local to a server. Use the node identity to prove distinct routes.
        for (var index = 0; index < 64 && ids.Count < 3; index++)
        {
            var key = "tls-" + index.ToString(CultureInfo.InvariantCulture);
            var id = await cluster.ExecuteAsync(key, new("CLUSTER", "MYID"), token);
            ids.Add(id.AsString()!);
        }
        Assert.Equal(3, ids.Count);
    }

    private static int[] RequirePorts(string variable, int count)
    {
        var text = Environment.GetEnvironmentVariable(variable);
        if (string.IsNullOrWhiteSpace(text))
        {
            Assert.Skip($"Set {variable} for isolated loopback TLS tests.");
        }
        var ports = text.Split(',').Select(static item => int.Parse(item, CultureInfo.InvariantCulture)).ToArray();
        Assert.Equal(count, ports.Length);
        Assert.Equal(count, ports.Distinct().Count());
        Assert.All(ports, static port => Assert.InRange(port, 1, 65535));
        return ports;
    }

    private static X509Certificate2? LoadCertificate() =>
        Environment.GetEnvironmentVariable("VALKEYDOTNET_TLS_CERTIFICATE") is { Length: > 0 } path
            ? X509CertificateLoader.LoadCertificateFromFile(path)
            : null;

    private static ValkeyClientOptions Connection(int port, X509Certificate2? certificate) =>
        new()
        {
            Host = "127.0.0.1",
            Port = port,
            UseTls = true,
            CertificateValidationCallback = certificate is null
                ? null
                : (_, presented, _, errors) =>
                    (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) == 0
                    && DateTime.Now >= certificate.NotBefore
                    && DateTime.Now <= certificate.NotAfter
                    && presented is not null
                    && certificate.RawData.AsSpan().SequenceEqual(presented.GetRawCertData()),
        };
}
