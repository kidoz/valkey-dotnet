using ValkeyDotNet.Cluster;

namespace ValkeyDotNet.Tests.Cluster;

public sealed class ClusterTopologyTests
{
    [Fact]
    public async Task ConcurrentMovesPreserveOldSnapshotsAndOtherSlots()
    {
        var policy = new EndpointPolicy(new(), new() { Host = "localhost", Port = 7000 });
        var primary = RespValue.Items(RespType.Array, [RespValue.Null(), RespValue.Integer(7000)]);
        var range = RespValue.Items(
            RespType.Array,
            [RespValue.Integer(0), RespValue.Integer(ClusterHashSlot.Count - 1), primary]
        );
        var response = RespValue.Items(RespType.Array, [range]);
        var original = ClusterTopology.ParseSlotsTopology(response, policy.Seed, policy);
        var current = original;
        var moved = ClusterEndpoint.Create("localhost", 7001);
        int[] slots = [0, 1, 127, 128, 129, 8191, 8192, 16383];
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var updates = slots
            .Select(async slot =>
            {
                await start.Task;
                ClusterTopology.UpdateSlot(ref current, slot, moved);
            })
            .ToArray();
        start.SetResult();
        await Task.WhenAll(updates).WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        for (var i = 0; i < ClusterHashSlot.Count; i++)
        {
            Assert.Equal(policy.Seed, original[i]);
            Assert.Equal(slots.Contains(i) ? moved : policy.Seed, current[i]);
        }
        var snapshot = current;
        ClusterTopology.UpdateSlot(ref current, 0, moved);
        Assert.Same(snapshot, current);
    }
}
