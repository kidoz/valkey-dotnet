using System.Collections.ObjectModel;
using System.Text;

namespace ValkeyDotNet;

/// <summary>A command name and its binary-safe arguments.</summary>
public sealed class ValkeyCommand
{
    private readonly byte[] _name;
    private readonly ValkeyArgument[] _arguments;

    public ValkeyCommand(string name, params ValkeyArgument[] arguments)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(arguments);
        foreach (var character in name)
        {
            // Command names are ASCII on the wire. Encoding anything else would silently substitute
            // '?' and send a command the caller never wrote.
            if (character is < '!' or > '~')
            {
                throw new ArgumentException(
                    "A command name must be printable ASCII with no whitespace or control characters.",
                    nameof(name)
                );
            }
        }

        Name = name.ToUpperInvariant();
        _name = Encoding.ASCII.GetBytes(Name);
        _arguments = arguments.ToArray();
        Arguments = new ReadOnlyCollection<ValkeyArgument>(_arguments);
    }

    public string Name { get; }

    /// <summary>The arguments, in wire order. Genuinely read-only: the backing array is not exposed.</summary>
    public IReadOnlyList<ValkeyArgument> Arguments { get; }

    internal ReadOnlyMemory<byte> NameBytes => _name;
    internal ReadOnlySpan<ValkeyArgument> ArgumentsSpan => _arguments;

    internal static ValkeyCommand CreateSet(
        ValkeyArgument key,
        ReadOnlyMemory<byte> value,
        TimeSpan? expiry,
        bool onlyIfNotExists,
        bool onlyIfExists
    )
    {
        if (onlyIfNotExists && onlyIfExists)
        {
            throw new ArgumentException("NX and XX cannot be used together.");
        }

        var arguments = new List<ValkeyArgument> { key, new(value) };
        if (expiry is { } duration)
        {
            if (duration <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(expiry));
            }

            arguments.Add("PX");
            arguments.Add((long)Math.Ceiling(duration.TotalMilliseconds));
        }
        if (onlyIfNotExists)
        {
            arguments.Add("NX");
        }

        if (onlyIfExists)
        {
            arguments.Add("XX");
        }

        return new ValkeyCommand("SET", arguments.ToArray());
    }
}
