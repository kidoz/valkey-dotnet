using ValkeyDotNet.Tests.TestInfrastructure;

namespace ValkeyDotNet.Tests.Cluster;

public sealed partial class ValkeyClusterClientTests
{
    [Fact]
    public async Task CompleteTransactionIsRejectedBeforeClusterDispatch()
    {
        var token = TestContext.Current.CancellationToken;
        FakeValkeyServer? seed = null;
        await using var server = seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(ShardsTopology(seed!.Port));
            Assert.Equal(["PING"], await session.ReadCommandAsync());
            await session.SendAsync("+PONG\r\n");
        });
        await using var cluster = await ValkeyClusterClient.ConnectAsync(Options(server.Port), token);
        await Assert.ThrowsAsync<ValkeyUnsupportedCommandException>(() =>
            cluster.ExecutePipelineAsync(
                [new("x", new("MULTI")), new("x", new("INCR", "x")), new("x", new("EXEC"))],
                token
            )
        );
        Assert.Equal("PONG", await cluster.PingAsync(token));
        await server.Session;
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task RedirectAdmissionTimeoutPreservesEarlierDelivery(bool ask, bool script)
    {
        var token = TestContext.Current.CancellationToken;
        var key = FindKey(0, 8191);
        var occupied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var target = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.ReadCommandAsync();
            occupied.SetResult();
            await release.Task.WaitAsync(TimeSpan.FromSeconds(10), token);
            await session.SendAsync("+one\r\n+two\r\n");
        });
        FakeValkeyServer? seed = null;
        await using var server = seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(
                "*2\r\n" + Shard(0, 8191, "127.0.0.1", seed!.Port) + Shard(8192, 16383, "127.0.0.1", target.Port)
            );
            Assert.Equal(script ? "EVALSHA" : "INCR", (await session.ReadCommandAsync())[0]);
            var redirect = ask ? "ASK" : "MOVED";
            await session.SendAsync($"-{redirect} {ValkeyClusterClient.GetHashSlot(key)} :{target.Port}\r\n");
        });
        await using var cluster = await ValkeyClusterClient.ConnectAsync(Options(server.Port, 2), token);
        var high = FindKey(8192, 16383);
        var blocker = cluster.ExecutePipelineAsync([new(high, new("GET", high)), new(high, new("GET", high))], token);
        try
        {
            await occupied.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
            var timeout = TimeSpan.FromMilliseconds(500);
            var error = await Assert.ThrowsAsync<ValkeyCommandTimeoutException>(() =>
                script
                    ? cluster.ExecuteScriptWithDeadlineAsync(new("return 1"), [key], [], timeout, token)
                    : cluster.ExecuteWithDeadlineAsync(key, new("INCR", key), timeout, token)
            );
            Assert.Equal(ValkeyCommandDeliveryStatus.MayHaveBeenSent, error.DeliveryStatus);
            Assert.Equal(timeout, error.Timeout);
            await server.Session.WaitAsync(TimeSpan.FromSeconds(5), token);
        }
        finally
        {
            release.TrySetResult();
        }
        Assert.Equal(2, (await blocker).Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DiscoveryIgnoresSlotlessShardsButRequiresFullCoverage(bool incomplete)
    {
        var token = TestContext.Current.CancellationToken;
        FakeValkeyServer? seed = null;
        await using var server = seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(
                "*2\r\n%2\r\n+slots\r\n*0\r\n+nodes\r\n*0\r\n"
                    + Shard(0, incomplete ? 16382 : 16383, "127.0.0.1", seed!.Port)
            );
            Assert.Equal(["GET", "x"], await session.ReadCommandAsync());
            await session.SendAsync("+value\r\n");
        });
        if (incomplete)
        {
            var error = await Assert.ThrowsAsync<ValkeyClusterException>(() =>
                ValkeyClusterClient.ConnectAsync(Options(server.Port), token)
            );
            Assert.Contains("16383", error.InnerException!.Message, StringComparison.Ordinal);
        }
        else
        {
            await using var cluster = await ValkeyClusterClient.ConnectAsync(Options(server.Port), token);
            Assert.Equal("value", await cluster.GetStringAsync("x", token));
        }
    }

    [Theory]
    [InlineData("_\r\n", "127.0.0.1")]
    [InlineData("+\r\n", "127.0.0.1")]
    [InlineData(null, "node.example")]
    [InlineData("+?\r\n", null)]
    public async Task PreferredEndpointControlsHostSelection(string? endpoint, string? expected)
    {
        var token = TestContext.Current.CancellationToken;
        await using var seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            var fields = endpoint is null ? "%4\r\n" : "%5\r\n+endpoint\r\n" + endpoint;
            await session.SendAsync(
                "*1\r\n%2\r\n+slots\r\n*2\r\n:0\r\n:16383\r\n+nodes\r\n*1\r\n"
                    + fields
                    + "+role\r\n+master\r\n+port\r\n:6380\r\n+hostname\r\n+node.example\r\n+ip\r\n+192.0.2.1\r\n"
            );
        });
        ValkeyClusterEndpoint? mapped = null;
        var options = new ValkeyClusterOptions
        {
            SeedNodes = [seed.ClientOptions()],
            EndpointMapper = value =>
            {
                mapped = value;
                return value;
            },
        };
        if (expected is null)
        {
            await Assert.ThrowsAsync<ValkeyClusterException>(() => ValkeyClusterClient.ConnectAsync(options, token));
            Assert.Null(mapped);
        }
        else
        {
            await using var cluster = await ValkeyClusterClient.ConnectAsync(options, token);
            Assert.Equal(new ValkeyClusterEndpoint(expected, 6380), mapped);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FailedEndpointMappingAlwaysClosesTheSeed(bool throws)
    {
        var token = TestContext.Current.CancellationToken;
        await using var seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(ShardsTopology(6380));
            await session.ReadCommandAsync();
        });
        var options = new ValkeyClusterOptions
        {
            SeedNodes = [seed.ClientOptions()],
            EndpointMapper = e => throws ? throw new ArgumentException("Mapping failed.") : new(e.Host, 0),
        };
        await Assert.ThrowsAnyAsync<ArgumentException>(() => ValkeyClusterClient.ConnectAsync(options, token));
        await seed.Session.WaitAsync(TimeSpan.FromSeconds(5), token);
        Assert.Equal(2, seed.ReceivedCommands.Count);
    }

    [Fact]
    public async Task RefreshCanReplaceAClosedPrimaryAtCapacity()
    {
        var token = TestContext.Current.CancellationToken;
        await using var old = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync("+old\r\n");
        });
        await using var replacement = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync("+new\r\n");
        });
        await using var seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(ShardsTopology(old.Port));
            await session.ReadCommandAsync();
            await session.SendAsync(ShardsTopology(replacement.Port));
            await session.ReadCommandAsync();
        });
        await using var cluster = await ValkeyClusterClient.ConnectAsync(
            new() { SeedNodes = [seed.ClientOptions()], MaxNodeConnections = 2 },
            token
        );
        Assert.Equal("old", await cluster.GetStringAsync("x", token));
        await old.Session.WaitAsync(TimeSpan.FromSeconds(5), token);
        await cluster.RefreshTopologyAsync(token);
        // EOF processing on the old reader may lag the topology refresh.
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(5));
        while (true)
        {
            try
            {
                Assert.Equal("new", await cluster.GetStringAsync("x", limit.Token));
                return;
            }
            catch (ValkeyClusterException e) when (e.Message.Contains("total limit", StringComparison.Ordinal))
            {
                await Task.Delay(10, limit.Token);
            }
        }
    }

    [Fact]
    public async Task RedirectsRequireCapacityForAskingBeforeConnecting()
    {
        await using var server = FakeValkeyServer.Start(s => s.ExpectHandshakeAsync());
        var error = await Assert.ThrowsAsync<ArgumentException>(() =>
            ValkeyClusterClient.ConnectAsync(Options(server.Port, 1), TestContext.Current.CancellationToken)
        );
        Assert.Contains("MaxPendingRequests", error.Message, StringComparison.Ordinal);
        Assert.Empty(server.ReceivedCommands);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PipelineCancellationPreservesEarlierSiblingDelivery(bool includeSibling)
    {
        var token = TestContext.Current.CancellationToken;
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        var connecting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var high = FakeValkeyServer.Start(async session =>
        {
            Assert.Equal("HELLO", (await session.ReadCommandAsync())[0]);
            connecting.SetResult();
            await session.ReadCommandAsync();
        });
        var lowKey = FindKey(0, 8191);
        var highKey = FindKey(8192, 16383);
        FakeValkeyServer? seed = null;
        await using var server = seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(
                "*2\r\n" + Shard(0, 8191, "127.0.0.1", seed!.Port) + Shard(8192, 16383, "127.0.0.1", high.Port)
            );
            if (includeSibling)
            {
                Assert.Equal(["INCR", lowKey], await session.ReadCommandAsync());
                await session.SendAsync(":1\r\n");
            }
            Assert.Equal(["PING"], await session.ReadCommandAsync());
            await session.SendAsync("+PONG\r\n");
        });
        await using var cluster = await ValkeyClusterClient.ConnectAsync(Options(server.Port), token);
        var commands = new List<ValkeyClusterCommand>();
        if (includeSibling)
        {
            commands.Add(new(lowKey, new("INCR", lowKey)));
        }
        commands.Add(new(highKey, new("GET", highKey)));
        var pipeline = cluster.ExecutePipelineAsync(commands, cancel.Token);
        await connecting.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        // PONG proves the reader has consumed the preceding INCR reply.
        Assert.Equal("PONG", await cluster.PingAsync(token));
        await cancel.CancelAsync();
        var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pipeline);
        if (includeSibling)
        {
            Assert.Equal(
                ValkeyCommandDeliveryStatus.MayHaveBeenSent,
                Assert.IsType<ValkeyCommandCanceledException>(error).DeliveryStatus
            );
            Assert.Equal(cancel.Token, error.CancellationToken);
        }
        else
        {
            Assert.IsNotAssignableFrom<IValkeyCommandFailure>(error);
        }
    }

    private static ValkeyClientOptions ShortTimeout(int port) =>
        new()
        {
            Host = "127.0.0.1",
            Port = port,
            ConnectTimeout = TimeSpan.FromMilliseconds(500),
        };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DiscoveryTimeoutAdvancesToNextSeed(bool fallback)
    {
        var token = TestContext.Current.CancellationToken;
        await using var stalled = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            Assert.Equal(["CLUSTER", "SHARDS"], await session.ReadCommandAsync());
            if (fallback)
            {
                await session.SendAsync("-ERR unsupported\r\n");
                Assert.Equal(["CLUSTER", "SLOTS"], await session.ReadCommandAsync());
            }
            await session.ReadCommandAsync();
        });
        FakeValkeyServer? seed = null;
        await using var backup = seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(ShardsTopology(seed!.Port));
            Assert.Equal(["PING"], await session.ReadCommandAsync());
            await session.SendAsync("+PONG\r\n");
        });
        using var guard = CancellationTokenSource.CreateLinkedTokenSource(token);
        guard.CancelAfter(TimeSpan.FromSeconds(5));
        await using var cluster = await ValkeyClusterClient.ConnectAsync(
            new() { SeedNodes = [ShortTimeout(stalled.Port), backup.ClientOptions()] },
            guard.Token
        );
        Assert.Equal("PONG", await cluster.PingAsync(guard.Token));
        await stalled.Session.WaitAsync(guard.Token);
        Assert.Equal(fallback ? 3 : 2, stalled.ReceivedCommands.Count);
    }

    [Fact]
    public async Task RefreshDeadlineLeavesThePublishedMapUsable()
    {
        var token = TestContext.Current.CancellationToken;
        FakeValkeyServer? seed = null;
        await using var server = seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(ShardsTopology(seed!.Port));
            Assert.Equal(["CLUSTER", "SHARDS"], await session.ReadCommandAsync());
            Assert.Equal(["GET", "x"], await session.ReadCommandAsync());
            await session.SendAsync(ShardsTopology(seed.Port) + "+ok\r\n");
        });
        await using var cluster = await ValkeyClusterClient.ConnectAsync(
            new() { SeedNodes = [ShortTimeout(server.Port)] },
            token
        );
        var error = await Assert.ThrowsAsync<ValkeyCommandTimeoutException>(() =>
            cluster.RefreshTopologyAsync(token).WaitAsync(TimeSpan.FromSeconds(5), token)
        );
        Assert.Equal(ValkeyCommandDeliveryStatus.MayHaveBeenSent, error.DeliveryStatus);
        Assert.Equal("ok", await cluster.GetStringAsync("x", token));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ScriptPreparationExpiresBeforeDispatch(bool routed)
    {
        var token = TestContext.Current.CancellationToken;
        FakeValkeyServer? seed = null;
        await using var server = seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            if (routed)
            {
                await session.ReadCommandAsync();
                await session.SendAsync(ShardsTopology(seed!.Port));
            }
            Assert.Equal(["PING"], await session.ReadCommandAsync());
            await session.SendAsync("+PONG\r\n");
        });
        var timeout = TimeSpan.FromMilliseconds(50);
        var script = new ValkeyScript("return ARGV[1]");
        ValkeyCommandTimeoutException error;
        if (routed)
        {
            await using var cluster = await ValkeyClusterClient.ConnectAsync(Options(server.Port), token);
            error = await Assert.ThrowsAsync<ValkeyCommandTimeoutException>(() =>
                cluster.ExecuteScriptWithDeadlineAsync(script, new SlowArguments(), [], timeout, token)
            );
            Assert.Equal("PONG", await cluster.PingAsync(token));
        }
        else
        {
            await using var client = await ValkeyClient.ConnectAsync(server.ClientOptions(), token);
            error = await Assert.ThrowsAsync<ValkeyCommandTimeoutException>(() =>
                client.ExecuteScriptWithDeadlineAsync(script, [], new SlowArguments(), timeout, token)
            );
            Assert.Equal("PONG", await client.PingAsync(token));
        }
        Assert.Equal(timeout, error.Timeout);
        Assert.Equal(ValkeyCommandDeliveryStatus.NotSent, error.DeliveryStatus);
        await server.Session;
    }

    private sealed class SlowArguments : IReadOnlyList<ValkeyArgument>
    {
        public int Count => 1;
        public ValkeyArgument this[int index]
        {
            get
            {
                Thread.Sleep(100);
                return "x";
            }
        }

        public IEnumerator<ValkeyArgument> GetEnumerator()
        {
            yield return this[0];
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CancellationWhileAcquiringRedirectTargetPreservesDelivery(bool pipeline)
    {
        var token = TestContext.Current.CancellationToken;
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        var connecting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var target = FakeValkeyServer.Start(async session =>
        {
            Assert.Equal("HELLO", (await session.ReadCommandAsync())[0]);
            connecting.SetResult();
            await session.ReadCommandAsync();
        });
        FakeValkeyServer? seed = null;
        await using var source = seed = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync(ShardsTopology(seed!.Port));
            Assert.Equal(["INCR", "x"], await session.ReadCommandAsync());
            await session.SendAsync($"-ASK {ValkeyClusterClient.GetHashSlot("x")} :{target.Port}\r\n");
            Assert.Equal(["PING"], await session.ReadCommandAsync());
            await session.SendAsync("+PONG\r\n");
        });
        await using var cluster = await ValkeyClusterClient.ConnectAsync(Options(source.Port), token);
        Task operation = pipeline
            ? cluster.ExecutePipelineAsync([new("x", new("INCR", "x"))], cancel.Token)
            : cluster.ExecuteAsync("x", new("INCR", "x"), cancel.Token);
        await connecting.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        await cancel.CancelAsync();
        var error = await Assert.ThrowsAsync<ValkeyCommandCanceledException>(() =>
            operation.WaitAsync(TimeSpan.FromSeconds(5), token)
        );
        Assert.Equal(ValkeyCommandDeliveryStatus.MayHaveBeenSent, error.DeliveryStatus);
        Assert.Equal(cancel.Token, error.CancellationToken);
        Assert.Equal("PONG", await cluster.PingAsync(token));
    }
}
