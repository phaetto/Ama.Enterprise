namespace Ama.Enterprise.P2p.UnitTests.Models.Core;

using System;
using System.Net;
using Ama.Enterprise.P2p.Models.Core;
using Shouldly;
using Xunit;

public sealed class HandshakeAddressTests
{
    [Theory]
    [InlineData("udp://0.0.0.0:9001", "udp://0.0.0.0:9001", "udp")]
    [InlineData("UDP://Node-A.Internal:9001", "udp://node-a.internal:9001", "udp")]
    [InlineData("udp://[::]:9001", "udp://[::]:9001", "udp")]
    [InlineData("udp://[2001:DB8::1]:9001", "udp://[2001:db8::1]:9001", "udp")]
    [InlineData("  HTTPS://Node-A.AzureWebsites.Net/  ", "https://node-a.azurewebsites.net", "https")]
    [InlineData("https://Node-B.Internal:8443/Custom-Prefix/", "https://node-b.internal:8443/Custom-Prefix", "https")]
    [InlineData("http://[::1]:8081/ama-enterprise/p2p-handshake/MyMesh/", "http://[::1]:8081/ama-enterprise/p2p-handshake/MyMesh", "http")]
    [InlineData("MQTT://Peer_One-123/", "mqtt://Peer_One-123", "mqtt")]
    [InlineData("10.0.0.5:9001", "10.0.0.5:9001", null)]
    [InlineData("Node-A.Internal:8081", "node-a.internal:8081", null)]
    [InlineData("[2001:DB8::1]:8443", "[2001:db8::1]:8443", null)]
    public void Parse_WithValidAddress_ShouldNormalizeValueAndScheme(string input, string expectedValue, string? expectedScheme)
    {
        var address = HandshakeAddress.Parse(input);

        address.IsEmpty.ShouldBeFalse();
        address.Value.ShouldBe(expectedValue);
        address.Scheme.ShouldBe(expectedScheme);
        address.HasScheme.ShouldBe(expectedScheme is not null);
        address.ToString().ShouldBe(expectedValue);

        HandshakeAddress.TryParse(input, out var tryParsed).ShouldBeTrue();
        tryParsed.ShouldBe(address);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("node-a")]
    [InlineData("10.0.0.5")]
    [InlineData("node-a:notaport")]
    [InlineData("://host:8080")]
    [InlineData("123://host:8080")]
    [InlineData("http://")]
    [InlineData("mqtt:///")]
    [InlineData("[::1:8081")]
    [InlineData("udp://[::1:9001")]
    [InlineData("http://[127.0.0.1]:8080")]
    [InlineData("http://host with space:8080")]
    [InlineData("10.0.0.5:8080/path")]
    [InlineData("https://host:8443/prefix#fragment")]
    public void TryParse_WithInvalidAddress_ShouldReturnFalseAndParseShouldThrow(string? input)
    {
        HandshakeAddress.TryParse(input, out var parsed).ShouldBeFalse();
        parsed.IsEmpty.ShouldBeTrue();

        Should.Throw<ArgumentException>(() => HandshakeAddress.Parse(input!));
    }

    [Theory]
    [InlineData("10.0.0.5:0")]
    [InlineData("10.0.0.5:65536")]
    [InlineData("udp://10.0.0.5:0")]
    [InlineData("https://node-a.internal:70000/prefix")]
    [InlineData("[::1]:0")]
    public void Parse_WithOutOfRangePort_ShouldThrowArgumentOutOfRangeException(string input)
    {
        HandshakeAddress.TryParse(input, out _).ShouldBeFalse();
        Should.Throw<ArgumentOutOfRangeException>(() => HandshakeAddress.Parse(input));
    }

    [Theory]
    [InlineData("udp://10.0.0.5:9001", 0, "10.0.0.5", 9001)]
    [InlineData("http://node-a.internal/prefix", 0, "node-a.internal", 80)]
    [InlineData("https://node-a.azurewebsites.net", 0, "node-a.azurewebsites.net", 443)]
    [InlineData("https://node-a.internal:8443/custom", 0, "node-a.internal", 8443)]
    [InlineData("udp://[2001:db8::1]:9001", 0, "2001:db8::1", 9001)]
    [InlineData("[::1]:8081", 0, "::1", 8081)]
    [InlineData("node-a.internal:8081", 0, "node-a.internal", 8081)]
    [InlineData("udp://node-a.internal", 9500, "node-a.internal", 9500)]
    public void TryGetHostAndPort_ShouldExtractExpectedValues(string input, int defaultPort, string expectedHost, int expectedPort)
    {
        var address = HandshakeAddress.Parse(input);

        address.TryGetHostAndPort(out var host, out var port, defaultPort).ShouldBeTrue();
        host.ShouldBe(expectedHost);
        port.ShouldBe(expectedPort);
    }

    [Fact]
    public void TryGetHostAndPort_ForOpaqueSchemeOrEmpty_ShouldReturnFalse()
    {
        var mqttAddress = HandshakeAddress.Parse("mqtt://peer-1");
        mqttAddress.TryGetHostAndPort(out _, out _).ShouldBeFalse();

        default(HandshakeAddress).TryGetHostAndPort(out _, out _).ShouldBeFalse();
    }

    [Fact]
    public void TryGetSchemeTarget_ShouldMatchExpectedSchemeAndPreserveTargetCase()
    {
        var mqttAddress = HandshakeAddress.Parse("MQTT://Node_A_1");

        mqttAddress.TryGetSchemeTarget("mqtt", out var target).ShouldBeTrue();
        target.ShouldBe("Node_A_1");

        mqttAddress.TryGetSchemeTarget("MQTT", out var upperMatchTarget).ShouldBeTrue();
        upperMatchTarget.ShouldBe("Node_A_1");

        mqttAddress.TryGetSchemeTarget("udp", out _).ShouldBeFalse();
        HandshakeAddress.Parse("10.0.0.1:9001").TryGetSchemeTarget("udp", out _).ShouldBeFalse();
    }

    [Theory]
    [InlineData("https://node-a.internal:8443/Custom/Path/", "/Custom/Path")]
    [InlineData("https://node-a.internal:8443/", "")]
    [InlineData("https://node-a.internal", "")]
    [InlineData("10.0.0.1:9001", "")]
    public void TryGetPath_ShouldReturnNormalizedPath(string input, string expectedPath)
    {
        var address = HandshakeAddress.Parse(input);

        address.TryGetPath(out var path).ShouldBeTrue();
        path.ShouldBe(expectedPath);
    }

    [Fact]
    public void TryGetUri_ShouldSucceedForSchemeAddressesAndFailForBareHostPort()
    {
        var httpAddress = HandshakeAddress.Parse("https://node-a.internal:8443/prefix");
        httpAddress.TryGetUri(out var uri).ShouldBeTrue();
        uri.ShouldNotBeNull();
        uri.Scheme.ShouldBe("https");
        uri.Host.ShouldBe("node-a.internal");
        uri.Port.ShouldBe(8443);

        var bareAddress = HandshakeAddress.Parse("10.0.0.5:9001");
        bareAddress.TryGetUri(out var bareUri).ShouldBeFalse();
        bareUri.ShouldBeNull();
    }

    [Theory]
    [InlineData("udp://0.0.0.0:9001", "192.168.1.50", "udp://192.168.1.50:9001")]
    [InlineData("udp://0.0.0.0:9001", "2001:db8::5", "udp://[2001:db8::5]:9001")]
    [InlineData("udp://[::]:9001", "192.168.1.50", "udp://192.168.1.50:9001")]
    [InlineData("udp://[::]:9001", "::ffff:192.168.1.50", "udp://192.168.1.50:9001")]
    [InlineData("http://0.0.0.0:8081/ama-enterprise/p2p-handshake/MyMesh", "10.0.0.7", "http://10.0.0.7:8081/ama-enterprise/p2p-handshake/MyMesh")]
    [InlineData("0.0.0.0:9001", "10.0.0.8", "10.0.0.8:9001")]
    [InlineData("[::]:9001", "2001:db8::9", "[2001:db8::9]:9001")]
    [InlineData("https://node-a.example.com:8443/prefix", "10.0.0.7", "https://node-a.example.com:8443/prefix")]
    [InlineData("mqtt://peer-1", "10.0.0.7", "mqtt://peer-1")]
    public void WithFallbackHost_ShouldSubstituteOnlyWildcardHosts(string input, string fallbackIp, string expected)
    {
        var address = HandshakeAddress.Parse(input);
        var updated = address.WithFallbackHost(IPAddress.Parse(fallbackIp));

        updated.Value.ShouldBe(expected);
    }

    [Fact]
    public void WithFallbackHost_WithWildcardFallbackOrEmpty_ShouldReturnUnchanged()
    {
        var wildcard = HandshakeAddress.Parse("udp://0.0.0.0:9001");
        wildcard.HasWildcardHost().ShouldBeTrue();
        wildcard.WithFallbackHost(IPAddress.Any).ShouldBe(wildcard);
        wildcard.WithFallbackHost(IPAddress.IPv6Any).ShouldBe(wildcard);

        default(HandshakeAddress).WithFallbackHost(IPAddress.Loopback).IsEmpty.ShouldBeTrue();

        Should.Throw<ArgumentNullException>(() => wildcard.WithFallbackHost(null!));
    }

    [Fact]
    public void FactoryMethods_ShouldCreateNormalizedAddresses()
    {
        HandshakeAddress.FromHostPort("Node-A.Internal", 8081).Value.ShouldBe("node-a.internal:8081");
        HandshakeAddress.FromHostPort("2001:DB8::1", 9001, "udp").Value.ShouldBe("udp://[2001:db8::1]:9001");
        HandshakeAddress.FromHostPort("0.0.0.0", 8081, "https", "custom/prefix/").Value.ShouldBe("https://0.0.0.0:8081/custom/prefix");
        HandshakeAddress.FromEndPoint(new IPEndPoint(IPAddress.Parse("10.0.0.5"), 9001), "udp").Value.ShouldBe("udp://10.0.0.5:9001");
        HandshakeAddress.FromSchemeAndTarget("mqtt", "Peer_1").Value.ShouldBe("mqtt://Peer_1");

        Should.Throw<ArgumentException>(() => HandshakeAddress.FromHostPort("node-a.internal", 8081, scheme: null, path: "/prefix"));
    }

    [Fact]
    public void Equality_ShouldBeCaseInsensitiveOnSchemeAndHostAndCaseSensitiveOnPathAndOpaqueTarget()
    {
        var a = HandshakeAddress.Parse("HTTPS://Node-A.Internal:8443/MyMesh/");
        var b = HandshakeAddress.Parse("https://node-a.internal:8443/MyMesh");
        var c = HandshakeAddress.Parse("https://node-a.internal:8443/mymesh");

        a.ShouldBe(b);
        a.GetHashCode().ShouldBe(b.GetHashCode());
        a.ShouldNotBe(c);

        var mqttA = HandshakeAddress.Parse("mqtt://Peer_A");
        var mqttB = HandshakeAddress.Parse("mqtt://peer_a");
        mqttA.ShouldNotBe(mqttB);
    }

    [Theory]
    [InlineData("ws://Node-A.Internal/signaling/", "ws://node-a.internal/signaling", "node-a.internal", 80, "/signaling")]
    [InlineData("WSS://[2001:DB8::2]/signaling?mesh=alpha", "wss://[2001:db8::2]/signaling?mesh=alpha", "2001:db8::2", 443, "/signaling")]
    public void Parse_WithWebSocketSchemes_ShouldNormalizeAndResolveDefaultPorts(
        string input,
        string expectedNormalized,
        string expectedHost,
        int expectedPort,
        string expectedPath)
    {
        var address = HandshakeAddress.Parse(input);

        address.Value.ShouldBe(expectedNormalized);
        address.TryGetHostAndPort(out var host, out var port).ShouldBeTrue();
        host.ShouldBe(expectedHost);
        port.ShouldBe(expectedPort);
        address.TryGetPath(out var path).ShouldBeTrue();
        path.ShouldBe(expectedPath);
    }
}