using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using ValkeyDotNet.Cluster;

namespace ValkeyDotNet.Benchmarks;

/// <summary>One writer processing successive MOVED ownership changes on a complete slot map.</summary>
[MemoryDiagnoser]
[ShortRunJob]
public class ClusterSlotBenchmarks
{
    private readonly ClusterEndpoint _first = ClusterEndpoint.Create("localhost", 7000);
    private readonly ClusterEndpoint _second = ClusterEndpoint.Create("localhost", 7001);
    private ClusterTopology _slots = null!;
    private ClusterEndpoint?[] _flat = new ClusterEndpoint?[ClusterHashSlot.Count];
    private int _next;

    [GlobalSetup]
    public void Setup()
    {
        Array.Fill(_flat, _first);
        var policy = new EndpointPolicy(new(), new() { Host = "localhost", Port = 7000 });
        var primary = RespValue.Items(RespType.Array, [RespValue.Null(), RespValue.Integer(7000)]);
        var range = RespValue.Items(
            RespType.Array,
            [RespValue.Integer(0), RespValue.Integer(ClusterHashSlot.Count - 1), primary]
        );
        var response = RespValue.Items(RespType.Array, [range]);
        _slots = ClusterTopology.ParseSlotsTopology(response, policy.Seed, policy);
    }

    // Previous production strategy. Both jobs change one slot per invocation, alternating
    // destinations after each complete traversal of the map.
    [Benchmark(Baseline = true)]
    public void CopyEntireMap()
    {
        var index = _next++;
        var slot = index & (ClusterHashSlot.Count - 1);
        var endpoint = (index & ClusterHashSlot.Count) == 0 ? _second : _first;
        while (true)
        {
            var current = Volatile.Read(ref _flat);
            var updated = (ClusterEndpoint?[])current.Clone();
            updated[slot] = endpoint;
            if (ReferenceEquals(Interlocked.CompareExchange(ref _flat, updated, current), current))
            {
                return;
            }
        }
    }

    [Benchmark]
    public void PublishMoved()
    {
        var index = _next++;
        ClusterTopology.UpdateSlot(
            ref _slots,
            index & (ClusterHashSlot.Count - 1),
            (index & ClusterHashSlot.Count) == 0 ? _second : _first
        );
    }
}
