namespace ValkeyDotNet.Cluster;

internal readonly record struct ClusterEndpoint(string Host, int Port)
{
    internal const int MaxCharacters = 1024;

    internal static ClusterEndpoint Create(string host, int port)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(host);
        if (host.Length > MaxCharacters)
        {
            throw new ArgumentException("A cluster endpoint host is too long.", nameof(host));
        }
        if (port is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(port));
        }
        host = host.Trim();
        if (host.Length > 1 && host[0] == '[' && host[^1] == ']')
        {
            host = host[1..^1];
        }
        host = host.TrimEnd('.');
        if (string.IsNullOrWhiteSpace(host) || host == "?" || host.Any(char.IsControl))
        {
            throw new ValkeyClusterException("The cluster endpoint host is invalid.");
        }
        return new(host.ToUpperInvariant(), port);
    }

    public override string ToString() =>
        Host.Contains(':', StringComparison.Ordinal) ? $"[{Host}]:{Port}" : $"{Host}:{Port}";
}
