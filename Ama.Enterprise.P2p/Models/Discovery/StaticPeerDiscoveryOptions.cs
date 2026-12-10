namespace Ama.Enterprise.P2p.Models.Discovery;

using System;
using System.Collections.Generic;
using System.Linq;
using Ama.Enterprise.P2p.Models.Core;

/// <summary>
/// Configuration options for protocol-agnostic static peer discovery using control-plane <see cref="HandshakeAddress"/> targets.
/// </summary>
public sealed record StaticPeerDiscoveryOptions : IEquatable<StaticPeerDiscoveryOptions>
{
    private TimeSpan discoveryInterval = TimeSpan.FromSeconds(30);
    private TimeSpan discoveryTimeout = TimeSpan.FromSeconds(5);
    private IList<HandshakeAddress> targets = new List<HandshakeAddress>();

    /// <summary>
    /// Initializes a new instance of the <see cref="StaticPeerDiscoveryOptions"/> class.
    /// </summary>
    public StaticPeerDiscoveryOptions()
    {
    }

    private StaticPeerDiscoveryOptions(StaticPeerDiscoveryOptions original)
    {
        ArgumentNullException.ThrowIfNull(original);

        discoveryInterval = original.discoveryInterval;
        discoveryTimeout = original.discoveryTimeout;
        targets = new List<HandshakeAddress>(original.targets);
    }

    /// <summary>
    /// Gets or sets the collection of static control-plane handshake addresses to poll for peers.
    /// </summary>
    public IList<HandshakeAddress> Targets
    {
        get => targets;
        set => targets = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>
    /// Gets or sets the interval between active static discovery polling iterations.
    /// </summary>
    public TimeSpan DiscoveryInterval
    {
        get => discoveryInterval;
        set => discoveryInterval = value > TimeSpan.Zero
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), "Discovery interval must be strictly positive.");
    }

    /// <summary>
    /// Gets or sets the per-target timeout applied to each outbound handshake attempt.
    /// </summary>
    public TimeSpan DiscoveryTimeout
    {
        get => discoveryTimeout;
        set => discoveryTimeout = value > TimeSpan.Zero
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), "Discovery timeout must be strictly positive.");
    }

    /// <summary>
    /// Adds a pre-parsed <see cref="HandshakeAddress"/> target to <see cref="Targets"/>.
    /// </summary>
    /// <param name="target">The control-plane handshake address to add.</param>
    /// <returns>The current <see cref="StaticPeerDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="target"/> is empty.</exception>
    public StaticPeerDiscoveryOptions AddTarget(HandshakeAddress target)
    {
        if (target.IsEmpty)
        {
            throw new ArgumentException("Target handshake address cannot be empty.", nameof(target));
        }

        targets.Add(target);
        return this;
    }

    /// <summary>
    /// Parses and adds a control-plane handshake address string to <see cref="Targets"/>.
    /// </summary>
    /// <param name="target">The address string (for example, <c>https://node-a.example.com</c>, <c>udp://10.0.0.5:9001</c>, or <c>mqtt://peer-1</c>).</param>
    /// <returns>The current <see cref="StaticPeerDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="target"/> is null, empty, or malformed.</exception>
    public StaticPeerDiscoveryOptions AddTarget(string target)
    {
        targets.Add(HandshakeAddress.Parse(target));
        return this;
    }

    /// <summary>
    /// Adds multiple <see cref="HandshakeAddress"/> targets to <see cref="Targets"/>.
    /// </summary>
    /// <param name="discoveryTargets">The targets to add.</param>
    /// <returns>The current <see cref="StaticPeerDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="discoveryTargets"/> is null.</exception>
    public StaticPeerDiscoveryOptions AddTargets(IEnumerable<HandshakeAddress> discoveryTargets)
    {
        ArgumentNullException.ThrowIfNull(discoveryTargets);

        foreach (var target in discoveryTargets)
        {
            AddTarget(target);
        }

        return this;
    }

    /// <summary>
    /// Parses and adds multiple control-plane handshake address strings to <see cref="Targets"/>.
    /// </summary>
    /// <param name="discoveryTargets">The address strings to parse and add.</param>
    /// <returns>The current <see cref="StaticPeerDiscoveryOptions"/> instance for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="discoveryTargets"/> is null.</exception>
    public StaticPeerDiscoveryOptions AddTargets(IEnumerable<string> discoveryTargets)
    {
        ArgumentNullException.ThrowIfNull(discoveryTargets);

        foreach (var target in discoveryTargets)
        {
            AddTarget(target);
        }

        return this;
    }

    /// <inheritdoc />
    public bool Equals(StaticPeerDiscoveryOptions? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        return discoveryInterval == other.discoveryInterval
            && discoveryTimeout == other.discoveryTimeout
            && targets.SequenceEqual(other.targets);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(discoveryInterval);
        hash.Add(discoveryTimeout);
        foreach (var target in targets)
        {
            hash.Add(target);
        }

        return hash.ToHashCode();
    }
}