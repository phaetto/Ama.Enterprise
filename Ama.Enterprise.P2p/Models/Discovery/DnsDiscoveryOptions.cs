namespace Ama.Enterprise.P2p.Models.Discovery;

using System;
using System.Collections.Generic;
using System.Linq;

/// <summary>
/// Configuration options for DNS-based peer discovery.
/// </summary>
public sealed record DnsDiscoveryOptions : IEquatable<DnsDiscoveryOptions>
{
    private TimeSpan discoveryInterval = TimeSpan.FromSeconds(30);
    private TimeSpan handshakeTimeout = TimeSpan.FromSeconds(5);
    private string hostname = string.Empty;
    private IList<DnsDiscoveryTarget> targets = new List<DnsDiscoveryTarget>();

    /// <summary>
    /// Initializes a new instance of the <see cref="DnsDiscoveryOptions"/> class.
    /// </summary>
    public DnsDiscoveryOptions()
    {
    }

    private DnsDiscoveryOptions(DnsDiscoveryOptions original)
    {
        ArgumentNullException.ThrowIfNull(original);

        hostname = original.hostname;
        TargetPort = original.TargetPort;
        UseSrvRecords = original.UseSrvRecords;
        discoveryInterval = original.discoveryInterval;
        handshakeTimeout = original.handshakeTimeout;
        targets = new List<DnsDiscoveryTarget>(original.targets);
    }

    /// <summary>
    /// Gets or sets a single DNS hostname or URL to query for peer seeds.
    /// Can be combined with <see cref="Targets"/> when querying multiple hostnames or ports.
    /// </summary>
    public string Hostname
    {
        get => hostname;
        set => hostname = string.IsNullOrWhiteSpace(value)
            ? throw new ArgumentException("Hostname cannot be null or whitespace.", nameof(value))
            : value;
    }

    /// <summary>
    /// Gets or sets the fixed target port that the underlying handshaker relies on for resolved DNS IPs.
    /// Used for <see cref="Hostname"/> and as the fallback port when adding targets without an explicit port.
    /// Ignored if <see cref="UseSrvRecords"/> is true.
    /// </summary>
    public int TargetPort { get; set; } = DnsDiscoveryTarget.DefaultPort;

    /// <summary>
    /// Gets or sets a value indicating whether to query SRV records to discover both hostnames and ports dynamically.
    /// Requires an <see cref="Services.Discovery.IDnsSrvResolver"/> to be registered in the dependency injection container.
    /// </summary>
    public bool UseSrvRecords { get; set; }

    /// <summary>
    /// Gets or sets the collection of DNS hostname/URL and port combinations to query for peer seeds.
    /// </summary>
    public IList<DnsDiscoveryTarget> Targets
    {
        get => targets;
        set => targets = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>
    /// Gets or sets the interval between active DNS resolutions.
    /// </summary>
    public TimeSpan DiscoveryInterval
    {
        get => discoveryInterval;
        set => discoveryInterval = value > TimeSpan.Zero
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), "Discovery interval must be strictly positive.");
    }

    /// <summary>
    /// Gets or sets the timeout for individual node handshake attempts.
    /// </summary>
    public TimeSpan HandshakeTimeout
    {
        get => handshakeTimeout;
        set => handshakeTimeout = value > TimeSpan.Zero
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), "Handshake timeout must be strictly positive.");
    }

    /// <summary>
    /// Adds a pre-constructed <see cref="DnsDiscoveryTarget"/> to <see cref="Targets"/>.
    /// </summary>
    /// <param name="target">The discovery target to add.</param>
    /// <returns>The current <see cref="DnsDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="target"/> has an empty hostname.</exception>
    public DnsDiscoveryOptions AddTarget(DnsDiscoveryTarget target)
    {
        if (string.IsNullOrWhiteSpace(target.Hostname))
        {
            throw new ArgumentException("Target hostname cannot be null or whitespace.", nameof(target));
        }

        targets.Add(target);
        return this;
    }

    /// <summary>
    /// Adds a DNS hostname or URL with an explicit target port to <see cref="Targets"/>.
    /// </summary>
    /// <param name="hostnameOrUrl">The DNS hostname, IP address, or URL to resolve.</param>
    /// <param name="port">The target port to use for handshaking.</param>
    /// <returns>The current <see cref="DnsDiscoveryOptions"/> instance for fluent chaining.</returns>
    public DnsDiscoveryOptions AddTarget(string hostnameOrUrl, int port)
    {
        targets.Add(new DnsDiscoveryTarget(hostnameOrUrl, port, useSrvRecords: false));
        return this;
    }

    /// <summary>
    /// Parses and adds a URL, <c>host:port</c> string, IP address, or hostname to <see cref="Targets"/>.
    /// Uses <see cref="TargetPort"/> as the fallback port when no port is present in the string,
    /// and <see cref="UseSrvRecords"/> when <paramref name="useSrvRecords"/> is not specified.
    /// </summary>
    /// <param name="urlOrHostPort">The URL, <c>host:port</c> string, IP address, or hostname to resolve.</param>
    /// <param name="useSrvRecords">Optional override indicating whether to query SRV records for this target.</param>
    /// <returns>The current <see cref="DnsDiscoveryOptions"/> instance for fluent chaining.</returns>
    public DnsDiscoveryOptions AddTarget(string urlOrHostPort, bool? useSrvRecords = null)
    {
        var resolvedUseSrv = useSrvRecords ?? UseSrvRecords;
        targets.Add(DnsDiscoveryTarget.Parse(urlOrHostPort, TargetPort, resolvedUseSrv));
        return this;
    }

    /// <summary>
    /// Adds multiple <see cref="DnsDiscoveryTarget"/> entries to <see cref="Targets"/>.
    /// </summary>
    /// <param name="discoveryTargets">The targets to add.</param>
    /// <returns>The current <see cref="DnsDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="discoveryTargets"/> is null.</exception>
    public DnsDiscoveryOptions AddTargets(IEnumerable<DnsDiscoveryTarget> discoveryTargets)
    {
        ArgumentNullException.ThrowIfNull(discoveryTargets);

        foreach (var target in discoveryTargets)
        {
            AddTarget(target);
        }

        return this;
    }

    /// <summary>
    /// Parses and adds multiple URL, <c>host:port</c>, IP address, or hostname entries to <see cref="Targets"/>.
    /// </summary>
    /// <param name="urlsOrHostPorts">The target strings to parse and add.</param>
    /// <returns>The current <see cref="DnsDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="urlsOrHostPorts"/> is null.</exception>
    public DnsDiscoveryOptions AddTargets(IEnumerable<string> urlsOrHostPorts)
    {
        ArgumentNullException.ThrowIfNull(urlsOrHostPorts);

        foreach (var entry in urlsOrHostPorts)
        {
            AddTarget(entry);
        }

        return this;
    }

    /// <inheritdoc />
    public bool Equals(DnsDiscoveryOptions? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return string.Equals(hostname, other.hostname, StringComparison.OrdinalIgnoreCase)
            && TargetPort == other.TargetPort
            && UseSrvRecords == other.UseSrvRecords
            && discoveryInterval == other.discoveryInterval
            && handshakeTimeout == other.handshakeTimeout
            && targets.SequenceEqual(other.targets);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(hostname, StringComparer.OrdinalIgnoreCase);
        hash.Add(TargetPort);
        hash.Add(UseSrvRecords);
        hash.Add(discoveryInterval);
        hash.Add(handshakeTimeout);
        foreach (var target in targets)
        {
            hash.Add(target);
        }

        return hash.ToHashCode();
    }
}