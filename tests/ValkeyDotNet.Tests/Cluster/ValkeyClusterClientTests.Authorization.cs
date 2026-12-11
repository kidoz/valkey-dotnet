using ValkeyDotNet.Tests.TestInfrastructure;

namespace ValkeyDotNet.Tests.Cluster;

public sealed partial class ValkeyClusterClientTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AuthenticatedDiscoveryRequiresExplicitTrustBeyondTheSeed(bool fallback)
    {
        var token = TestContext.Current.CancellationToken;
        await using var target = FakeValkeyServer.Start(session => session.ExpectHandshakeAsync());
        await using var seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            if (fallback)
            {
                await SendFallbackTopologyAsync(session, Topology(target.Port));
            }
            else
            {
                await session.ReadCommandAsync();
                await session.SendAsync(ShardsTopology(target.Port));
            }
            await session.ReadCommandAsync();
        });
        var options = new ValkeyClusterOptions
        {
            SeedNodes =
            [
                new()
                {
                    Host = "127.0.0.1",
                    Port = seed.Port,
                    Password = Guid.NewGuid().ToString(),
                },
            ],
        };
        var error = await Assert.ThrowsAsync<ValkeyClusterException>(() =>
            ValkeyClusterClient.ConnectAsync(options, token)
        );
        Assert.Contains("endpoint policy", error.InnerException!.Message, StringComparison.Ordinal);
        await seed.Session.WaitAsync(TimeSpan.FromSeconds(5), token);
        Assert.Empty(target.ReceivedCommands);
    }

    [Theory]
    [InlineData("MOVED")]
    [InlineData("ASK")]
    public async Task UnauthorizedMappedRedirectCannotChangeOwnershipOrOpenASocket(string kind)
    {
        var token = TestContext.Current.CancellationToken;
        await using var denied = FakeValkeyServer.Start(session => session.ExpectHandshakeAsync());
        FakeValkeyServer? seed = null;
        await using var server = seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(ShardsTopology(seed!.Port));
            await session.ReadCommandAsync();
            await session.SendAsync($"-{kind} {ValkeyClusterClient.GetHashSlot("x")} mapped.example:6380\r\n");
            Assert.Equal(["GET", "x"], await session.ReadCommandAsync());
            await session.SendAsync("+original\r\n");
        });
        ValkeyClusterEndpoint? last = null;
        var options = new ValkeyClusterOptions
        {
            SeedNodes = [server.ClientOptions()],
            EndpointMapper = e => e.Host == "mapped.example" ? new("127.0.0.1", denied.Port) : e,
            EndpointAuthorizer = e =>
            {
                last = e;
                return e.Host == "127.0.0.1" && e.Port == server.Port;
            },
        };
        await using var cluster = await ValkeyClusterClient.ConnectAsync(options, token);
        var error = await Assert.ThrowsAsync<ValkeyClusterException>(() => cluster.GetStringAsync("x", token));
        Assert.DoesNotContain("mapped.example", error.ToString(), StringComparison.Ordinal);
        Assert.Equal(new ValkeyClusterEndpoint("127.0.0.1", denied.Port), last);
        Assert.Equal("original", await cluster.GetStringAsync("x", token));
        Assert.Empty(denied.ReceivedCommands);
    }
}
