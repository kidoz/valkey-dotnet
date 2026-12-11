using ValkeyDotNet.Tests.TestInfrastructure;

namespace ValkeyDotNet.Tests;

public sealed class ValkeyClientTransactionTests
{
    [Theory]
    [InlineData("EXEC", "*1\r\n:1\r\n")]
    [InlineData("DISCARD", "+OK\r\n")]
    [InlineData("EXEC", "-EXECABORT Transaction discarded.\r\n")]
    public async Task TransactionExcludesConcurrentWritersAndReturnsPositionalReplies(string end, string result)
    {
        ArgumentNullException.ThrowIfNull(result);
        var token = TestContext.Current.CancellationToken;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var server = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            Assert.Equal(["MULTI"], await session.ReadCommandAsync());
            started.SetResult();
            await release.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
            await session.SendAsync("+OK\r\n");
            Assert.Equal(["INCR", "x"], await session.ReadCommandAsync());
            Assert.Equal([end], await session.ReadCommandAsync());
            await session.SendAsync("+QUEUED\r\n" + result);
            Assert.Equal(["PING"], await session.ReadCommandAsync());
            await session.SendAsync("+PONG\r\n");
        });
        await using var client = await ValkeyClient.ConnectAsync(server.ClientOptions(), token);
        var batch = client.ExecutePipelineWithDeadlineAsync(
            [new("MULTI"), new("INCR", "x"), new(end)],
            TimeSpan.FromSeconds(5),
            token
        );
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        var ping = client.PingAsync(token);
        release.SetResult();
        var replies = await batch;
        Assert.Equal(3, replies.Count);
        Assert.Equal("OK", replies[0].AsString());
        Assert.Equal("QUEUED", replies[1].AsString());
        if (result[0] == '*')
        {
            Assert.Equal(1, Assert.Single(replies[2].AsArray()).AsInt64());
        }
        else if (result[0] == '-')
        {
            Assert.Equal("EXECABORT", replies[2].ToServerException().ErrorCode);
        }
        else
        {
            Assert.Equal("OK", replies[2].AsString());
        }
        Assert.Equal("PONG", await ping);
        await server.Session;
    }

    [Fact]
    public async Task InvalidOrNestedTransactionsNeverWrite()
    {
        var token = TestContext.Current.CancellationToken;
        await using var server = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            Assert.Equal(["PING"], await session.ReadCommandAsync());
            await session.SendAsync("+PONG\r\n");
        });
        await using var client = await ValkeyClient.ConnectAsync(server.ClientOptions(), token);
        ValkeyCommand[][] invalid =
        [
            [new("MULTI"), new("INCR", "x")],
            [new("MULTI"), new("EXEC", "extra")],
            [new("MULTI", "extra"), new("EXEC")],
            [new("MULTI"), new("MULTI"), new("EXEC")],
            [new("MULTI"), new("DISCARD"), new("INCR", "x"), new("EXEC")],
            [new("MULTI"), new("CLIENT", "REPLY", "OFF"), new("EXEC")],
        ];
        foreach (var batch in invalid)
        {
            await Assert.ThrowsAsync<ValkeyUnsupportedCommandException>(() =>
                client.ExecutePipelineAsync(batch, token)
            );
        }
        Assert.Equal("PONG", await client.PingAsync(token));
    }

    [Fact]
    public async Task RejectedMultiNeverSendsTheBody()
    {
        var token = TestContext.Current.CancellationToken;
        await using var server = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            Assert.Equal(["MULTI"], await session.ReadCommandAsync());
            await session.SendAsync("-NOPERM denied\r\n");
            Assert.Equal(["PING"], await session.ReadCommandAsync());
            await session.SendAsync("+PONG\r\n");
        });
        await using var client = await ValkeyClient.ConnectAsync(server.ClientOptions(), token);
        await Assert.ThrowsAsync<ValkeyServerException>(() =>
            client.ExecutePipelineAsync([new("MULTI"), new("INCR", "x"), new("EXEC")], token)
        );
        Assert.Equal("PONG", await client.PingAsync(token));
    }

    [Fact]
    public async Task DeniedExecRetiresTheConnectionBeforeReuse()
    {
        var token = TestContext.Current.CancellationToken;
        await using var server = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            await session.ReadCommandAsync();
            await session.SendAsync("+OK\r\n");
            await session.ReadCommandAsync();
            await session.SendAsync("-NOPERM denied\r\n");
            await session.ReadCommandAsync();
        });
        await using var client = await ValkeyClient.ConnectAsync(server.ClientOptions(), token);
        var replies = await client.ExecutePipelineAsync([new("MULTI"), new("EXEC")], token);
        Assert.Equal("NOPERM", replies[1].ToServerException().ErrorCode);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.PingAsync(token));
        await server.Session.WaitAsync(TimeSpan.FromSeconds(5), token);
    }

    [Fact]
    public async Task OwnerPreservesDeliveryWhenConnectionClosesAfterMulti()
    {
        var token = TestContext.Current.CancellationToken;
        await using var server = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            Assert.Equal(["MULTI"], await session.ReadCommandAsync());
            await session.SendAsync("+OK\r\n");
        });
        await using var owner = new ValkeyConnectionOwner(new() { Connection = server.ClientOptions() });
        var failure = await Assert.ThrowsAsync<ValkeyConnectionException>(() =>
            owner.ExecutePipelineAsync([new("MULTI"), new("INCR", "x"), new("EXEC")], token)
        );
        Assert.Equal(ValkeyCommandDeliveryStatus.MayHaveBeenSent, failure.DeliveryStatus);
        await server.Session;
    }

    [Fact]
    public async Task UnacknowledgedMultiCannotLeaveAReusableTransaction()
    {
        var token = TestContext.Current.CancellationToken;
        await using var server = FakeValkeyServer.Start(async session =>
        {
            await session.ExpectHandshakeAsync();
            Assert.Equal(["MULTI"], await session.ReadCommandAsync());
            await session.ReadCommandAsync();
        });
        await using var client = await ValkeyClient.ConnectAsync(server.ClientOptions(), token);
        var failure = await Assert.ThrowsAsync<ValkeyCommandTimeoutException>(() =>
            client.ExecutePipelineWithDeadlineAsync(
                [new("MULTI"), new("INCR", "x"), new("EXEC")],
                TimeSpan.FromMilliseconds(500),
                token
            )
        );
        Assert.Equal(ValkeyCommandDeliveryStatus.MayHaveBeenSent, failure.DeliveryStatus);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.PingAsync(token));
        await server.Session.WaitAsync(TimeSpan.FromSeconds(5), token);
        Assert.Equal(2, server.ReceivedCommands.Count);
    }
}
