namespace Ama.Enterprise.P2p;

using System;
using System.Globalization;

/// <summary>
/// Global constants and protocol version helpers for the P2P networking module.
/// </summary>
public static class Constants
{
    /// <summary>
    /// The current version of the gossip protocol to ensure backwards compatibility and prevent cross-version pollution.
    /// Derived from the assembly version at runtime.
    /// </summary>
    public static readonly string ProtocolVersion = typeof(Constants).Assembly.GetName().Version?.ToString() ?? "0.0.0";

    /// <summary>
    /// The major version component of <see cref="ProtocolVersion"/>, parsed and cached once at startup.
    /// </summary>
    public static readonly int ProtocolMajorVersion = ParseMajorVersionOrDefault(ProtocolVersion.AsSpan(), defaultValue: 0);

    /// <summary>
    /// Determines whether an incoming protocol version string is major-version compatible with the local <see cref="ProtocolVersion"/>
    /// without allocating intermediate strings or <see cref="Version"/> objects.
    /// Empty or whitespace-only version spans are treated as unspecified and compatible.
    /// </summary>
    /// <param name="protocolVersion">The incoming protocol version character span to evaluate.</param>
    /// <returns><see langword="true"/> if the major version matches <see cref="ProtocolMajorVersion"/> or is unspecified; otherwise, <see langword="false"/>.</returns>
    public static bool IsMajorVersionCompatible(ReadOnlySpan<char> protocolVersion)
    {
        if (protocolVersion.IsWhiteSpace())
        {
            return true;
        }

        return TryParseMajorVersion(protocolVersion, out var incomingMajor) &&
               incomingMajor == ProtocolMajorVersion;
    }

    /// <summary>
    /// Determines whether two protocol version character spans share the same major version without heap allocations.
    /// If one span is empty or whitespace, compatibility succeeds provided the other span is also unspecified or syntactically valid.
    /// </summary>
    /// <param name="protocolVersion">The incoming protocol version span to evaluate.</param>
    /// <param name="expectedVersion">The reference protocol version span to compare against.</param>
    /// <returns><see langword="true"/> if both versions are major-version compatible; otherwise, <see langword="false"/>.</returns>
    public static bool IsMajorVersionCompatible(ReadOnlySpan<char> protocolVersion, ReadOnlySpan<char> expectedVersion)
    {
        var protocolUnspecified = protocolVersion.IsWhiteSpace();
        var expectedUnspecified = expectedVersion.IsWhiteSpace();

        if (protocolUnspecified && expectedUnspecified)
        {
            return true;
        }

        if (protocolUnspecified)
        {
            return TryParseMajorVersion(expectedVersion, out _);
        }

        if (expectedUnspecified)
        {
            return TryParseMajorVersion(protocolVersion, out _);
        }

        return TryParseMajorVersion(protocolVersion, out var incomingMajor) &&
               TryParseMajorVersion(expectedVersion, out var expectedMajor) &&
               incomingMajor == expectedMajor;
    }

    /// <summary>
    /// Attempts to parse the non-negative major version component from a dotted version span without allocating strings.
    /// </summary>
    /// <param name="version">The version character span (for example, <c>"1.2.3"</c> or <c>"1.0.0-preview.1"</c>).</param>
    /// <param name="majorVersion">When this method returns, contains the parsed major version if parsing succeeded; otherwise, <c>0</c>.</param>
    /// <returns><see langword="true"/> if a valid major version integer was parsed; otherwise, <see langword="false"/>.</returns>
    public static bool TryParseMajorVersion(ReadOnlySpan<char> version, out int majorVersion)
    {
        var trimmed = version.Trim();
        if (trimmed.IsEmpty)
        {
            majorVersion = 0;
            return false;
        }

        var dotIndex = trimmed.IndexOf('.');
        ReadOnlySpan<char> majorSpan;
        if (dotIndex < 0)
        {
            majorSpan = trimmed;
        }
        else
        {
            var remainder = trimmed[(dotIndex + 1)..];
            if (remainder.IsEmpty || !char.IsAsciiDigit(remainder[0]))
            {
                majorVersion = 0;
                return false;
            }

            majorSpan = trimmed[..dotIndex];
        }

        if (majorSpan.IsEmpty)
        {
            majorVersion = 0;
            return false;
        }

        return int.TryParse(majorSpan, NumberStyles.None, CultureInfo.InvariantCulture, out majorVersion);
    }

    private static int ParseMajorVersionOrDefault(ReadOnlySpan<char> version, int defaultValue)
    {
        return TryParseMajorVersion(version, out var major) ? major : defaultValue;
    }
}