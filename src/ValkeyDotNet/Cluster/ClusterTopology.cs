namespace ValkeyDotNet.Cluster;

/// <summary>Build complete snapshots before publication. Readers can retain the previous map.</summary>
internal sealed class ClusterTopology
{
    // A redirect copies 128 references and 128 entries. All other pages remain shared.
    private const int PageSize = 128;
    private readonly ClusterEndpoint?[][] _pages;

    private ClusterTopology()
    {
        _pages = new ClusterEndpoint?[ClusterHashSlot.Count / PageSize][];
        for (var i = 0; i < _pages.Length; i++)
        {
            _pages[i] = new ClusterEndpoint?[PageSize];
        }
    }

    private ClusterTopology(ClusterTopology previous, int slot, ClusterEndpoint endpoint)
    {
        var page = slot / PageSize;
        _pages = (ClusterEndpoint?[][])previous._pages.Clone();
        _pages[page] = (ClusterEndpoint?[])_pages[page].Clone();
        this[slot] = endpoint;
    }

    internal ClusterEndpoint? this[int slot]
    {
        get => _pages[slot / PageSize][slot % PageSize];
        private set => _pages[slot / PageSize][slot % PageSize] = value;
    }

    internal static ClusterTopology ParseShardsTopology(
        RespValue response,
        ClusterEndpoint source,
        EndpointPolicy endpoints,
        bool useTls,
        bool subscriptionRecovery
    )
    {
        try
        {
            var slots = new ClusterTopology();
            foreach (var shardValue in response.AsArray())
            {
                var shard = ReadMapLike(shardValue, "CLUSTER SHARDS shard");
                var ranges = RequireField(shard, "slots", "CLUSTER SHARDS shard").AsArray();
                if (ranges.Count == 0)
                {
                    // A shard may own no slots during expansion or resharding.
                    continue;
                }
                if (ranges.Count % 2 != 0)
                {
                    throw new ValkeyClusterException("CLUSTER SHARDS returned an invalid slot-range list.");
                }

                var nodes = RequireField(shard, "nodes", "CLUSTER SHARDS shard").AsArray();
                ClusterEndpoint? primary = null;
                var unavailablePrimary = false;
                foreach (var nodeValue in nodes)
                {
                    var node = ReadMapLike(nodeValue, "CLUSTER SHARDS node");
                    var role = ReadOptionalString(FindField(node, "role"));
                    if (
                        !string.Equals(role, "master", StringComparison.OrdinalIgnoreCase)
                        && !string.Equals(role, "primary", StringComparison.OrdinalIgnoreCase)
                    )
                    {
                        continue;
                    }

                    var health = ReadOptionalString(FindField(node, "health"));
                    if (health is not null && !string.Equals(health, "online", StringComparison.OrdinalIgnoreCase))
                    {
                        if (health is not ("fail" or "loading"))
                        {
                            throw new ValkeyClusterException("CLUSTER SHARDS returned an unknown primary health.");
                        }
                        // A failed former primary can remain a master beside the promoted replica.
                        unavailablePrimary = true;
                        continue;
                    }

                    var preferred = FindField(node, "endpoint");
                    var host = preferred is null
                        ? FirstUsableEndpoint(
                            ReadOptionalString(FindField(node, "hostname")),
                            ReadOptionalString(FindField(node, "ip"))
                        )
                        : ReadOptionalString(preferred);
                    if (string.IsNullOrEmpty(host))
                    {
                        host = source.Host;
                    }
                    if (host == "?" || string.IsNullOrWhiteSpace(host))
                    {
                        throw new ValkeyClusterException("CLUSTER SHARDS returned an unknown primary endpoint.");
                    }
                    var portField = useTls
                        ? FindField(node, "tls-port") ?? FindField(node, "port")
                        : FindField(node, "port");
                    if (portField is null)
                    {
                        throw new ValkeyClusterException("CLUSTER SHARDS returned a primary with no port.");
                    }
                    var port = portField.AsInt64();
                    if (port is < 1 or > 65535)
                    {
                        throw new ValkeyClusterException($"CLUSTER SHARDS returned the invalid primary port {port}.");
                    }
                    primary = endpoints.Resolve(host, (int)port);
                    break;
                }

                if (primary is null)
                {
                    if (unavailablePrimary && subscriptionRecovery)
                    {
                        throw new ValkeyConnectionException(
                            "No available primary was advertised during subscriber discovery.",
                            new IOException("Cluster promotion may still be pending.")
                        );
                    }
                    throw new ValkeyClusterException("CLUSTER SHARDS returned a shard with no primary node.");
                }

                for (var index = 0; index < ranges.Count; index += 2)
                {
                    AssignRange(slots, ReadSlot(ranges[index]), ReadSlot(ranges[index + 1]), primary.Value, "SHARDS");
                }
            }

            EnsureCompleteTopology(slots, "SHARDS");
            return slots;
        }
        catch (InvalidOperationException exception)
        {
            throw new ValkeyClusterException("CLUSTER SHARDS returned an invalid response shape.", exception);
        }
    }

    internal static ClusterTopology ParseSlotsTopology(
        RespValue response,
        ClusterEndpoint source,
        EndpointPolicy endpoints
    )
    {
        try
        {
            var slots = new ClusterTopology();
            foreach (var rangeValue in response.AsArray())
            {
                var range = rangeValue.AsArray();
                if (range.Count < 3)
                {
                    throw new ValkeyClusterException("CLUSTER SLOTS returned a range with no primary node.");
                }

                var endpoint = ReadSlotsEndpoint(range[2], source, endpoints);
                AssignRange(slots, ReadSlot(range[0]), ReadSlot(range[1]), endpoint, "SLOTS");
            }

            EnsureCompleteTopology(slots, "SLOTS");
            return slots;
        }
        catch (InvalidOperationException exception)
        {
            throw new ValkeyClusterException("CLUSTER SLOTS returned an invalid response shape.", exception);
        }
    }

    private static int ReadSlot(RespValue value)
    {
        var slot = value.AsInt64();
        return slot is >= 0 and < ClusterHashSlot.Count
            ? (int)slot
            : throw new ValkeyClusterException($"Cluster discovery returned the invalid slot number {slot}.");
    }

    private static ClusterEndpoint ReadSlotsEndpoint(RespValue value, ClusterEndpoint source, EndpointPolicy endpoints)
    {
        var parts = value.AsArray();
        if (parts.Count < 2)
        {
            throw new ValkeyClusterException("CLUSTER SLOTS returned incomplete primary networking information.");
        }

        var host = ReadOptionalString(parts[0]);
        host = string.IsNullOrEmpty(host) ? source.Host : host;
        if (string.IsNullOrWhiteSpace(host) || host == "?")
        {
            throw new ValkeyClusterException("CLUSTER SLOTS returned an unknown primary endpoint.");
        }

        var port = parts[1].AsInt64();
        if (port is < 1 or > 65535)
        {
            throw new ValkeyClusterException($"CLUSTER SLOTS returned the invalid primary port {port}.");
        }

        return endpoints.Resolve(host, (int)port);
    }

    private static IReadOnlyList<KeyValuePair<RespValue, RespValue>> ReadMapLike(RespValue value, string context)
    {
        if (value.Type == RespType.Map)
        {
            return value.AsMap();
        }

        var items = value.AsArray();
        if (items.Count % 2 != 0)
        {
            throw new ValkeyClusterException($"{context} contains an odd number of map elements.");
        }

        var pairs = new KeyValuePair<RespValue, RespValue>[items.Count / 2];
        for (var index = 0; index < items.Count; index += 2)
        {
            pairs[index / 2] = new(items[index], items[index + 1]);
        }

        return pairs;
    }

    private static RespValue RequireField(
        IReadOnlyList<KeyValuePair<RespValue, RespValue>> fields,
        string name,
        string context
    ) => FindField(fields, name) ?? throw new ValkeyClusterException($"{context} has no '{name}' field.");

    private static RespValue? FindField(IReadOnlyList<KeyValuePair<RespValue, RespValue>> fields, string name)
    {
        foreach (var field in fields)
        {
            if (string.Equals(field.Key.AsString(), name, StringComparison.OrdinalIgnoreCase))
            {
                return field.Value;
            }
        }
        return null;
    }

    private static string? ReadOptionalString(RespValue? value)
    {
        if (value is null || value.IsNull)
        {
            return null;
        }

        if (value.AsBytes().Length > ClusterEndpoint.MaxCharacters)
        {
            throw new ValkeyClusterException("Cluster discovery returned an oversized text field.");
        }

        return value.AsString();
    }

    private static string? FirstUsableEndpoint(params string?[] candidates)
    {
        foreach (var candidate in candidates)
        {
            if (!string.IsNullOrWhiteSpace(candidate) && candidate != "?")
            {
                return candidate;
            }
        }
        return null;
    }

    private static void AssignRange(ClusterTopology slots, int start, int end, ClusterEndpoint endpoint, string command)
    {
        if (end < start)
        {
            throw new ValkeyClusterException($"CLUSTER {command} returned an inverted slot range.");
        }

        for (var slot = start; slot <= end; slot++)
        {
            if (slots[slot] is { } existing && existing != endpoint)
            {
                throw new ValkeyClusterException($"CLUSTER {command} assigned slot {slot} to multiple primaries.");
            }

            slots[slot] = endpoint;
        }
    }

    private static void EnsureCompleteTopology(ClusterTopology slots, string command)
    {
        for (var slot = 0; slot < ClusterHashSlot.Count; slot++)
        {
            if (slots[slot] is null)
            {
                throw new ValkeyClusterException(
                    $"CLUSTER {command} did not assign primary ownership for slot {slot}."
                );
            }
        }
    }

    internal static void UpdateSlot(ref ClusterTopology slots, int slot, ClusterEndpoint endpoint)
    {
        while (true)
        {
            var current = Volatile.Read(ref slots);
            if (current[slot] == endpoint)
            {
                return;
            }
            var updated = new ClusterTopology(current, slot, endpoint);
            if (ReferenceEquals(Interlocked.CompareExchange(ref slots, updated, current), current))
            {
                return;
            }
        }
    }
}
