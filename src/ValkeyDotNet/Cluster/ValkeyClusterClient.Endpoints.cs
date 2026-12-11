namespace ValkeyDotNet;

public sealed partial class ValkeyClusterClient
{
    // One policy per successful seed, shared by discovery, refresh, redirects and sharded subscribers.
    private sealed class EndpointPolicy(ValkeyClusterOptions options, ValkeyClientOptions seed)
    {
        internal ClusterEndpoint Seed { get; } = ClusterEndpoint.Create(seed.Host, seed.Port);

        internal ClusterEndpoint Resolve(string host, int port)
        {
            var announced = new ValkeyClusterEndpoint(host, port);
            var mapped = options.EndpointMapper?.Invoke(announced) ?? announced;
            var endpoint = ClusterEndpoint.Create(mapped.Host, mapped.Port);
            var allowed = options.EndpointAuthorizer is { } authorize
                ? authorize(new ValkeyClusterEndpoint(endpoint.Host, endpoint.Port))
                : seed.Password is null || endpoint == Seed;
            if (!allowed)
            {
                throw new ValkeyClusterException("The cluster endpoint policy rejected an announced destination.");
            }
            return endpoint;
        }
    }
}
