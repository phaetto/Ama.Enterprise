namespace Ama.Enterprise.P2p.AspNetCore.IntegrationTests.Models;

using System;
using Ama.Enterprise.P2p.AspNetCore.Models;
using Shouldly;
using Xunit;

public sealed class AspNetCoreDiscoveryTargetTests
{
    [Fact]
    public void Parse_HttpsUrlWithoutPort_UsesPort443AndHttps()
    {
        var target = AspNetCoreDiscoveryTarget.Parse("https://a.azure.io");

        target.Host.ShouldBe("a.azure.io");
        target.Port.ShouldBe(443);
        target.UseHttps.ShouldBeTrue();
        target.PathPrefix.ShouldBeNull();
        target.BuildUri("mesh-1").ToString().ShouldBe("https://a.azure.io/ama-enterprise/p2p-discovery/mesh-1");
    }

    [Fact]
    public void Parse_HttpsUrlWithCustomPortAndPath_PreservesAllComponents()
    {
        var target = AspNetCoreDiscoveryTarget.Parse("https://b.azure.io:8443/custom-discovery/");

        target.Host.ShouldBe("b.azure.io");
        target.Port.ShouldBe(8443);
        target.UseHttps.ShouldBeTrue();
        target.PathPrefix.ShouldBe("/custom-discovery");
        target.BuildUri("mesh-1", "/ignored-default").ToString().ShouldBe("https://b.azure.io:8443/custom-discovery/mesh-1");
    }

    [Fact]
    public void Parse_HttpUrlWithoutPort_UsesPort80AndHttp_EvenWhenDefaultsAreHttps()
    {
        var target = AspNetCoreDiscoveryTarget.Parse("http://internal.local", defaultPort: 443, defaultUseHttps: true);

        target.Host.ShouldBe("internal.local");
        target.Port.ShouldBe(80);
        target.UseHttps.ShouldBeFalse();
        target.PathPrefix.ShouldBeNull();
    }

    [Fact]
    public void Parse_BareHostname_UsesFallbackPortAndHttpsFlag()
    {
        var target = AspNetCoreDiscoveryTarget.Parse("a.azure.io", defaultPort: 443, defaultUseHttps: true);

        target.Host.ShouldBe("a.azure.io");
        target.Port.ShouldBe(443);
        target.UseHttps.ShouldBeTrue();
        target.PathPrefix.ShouldBeNull();
    }

    [Fact]
    public void Parse_HostPortWithPath_ParsesHostPortAndPathPrefix()
    {
        var target = AspNetCoreDiscoveryTarget.Parse("node1.local:5050/p2p/disc", defaultUseHttps: false);

        target.Host.ShouldBe("node1.local");
        target.Port.ShouldBe(5050);
        target.UseHttps.ShouldBeFalse();
        target.PathPrefix.ShouldBe("/p2p/disc");
    }

    [Fact]
    public void Parse_Ipv6Addresses_ParsesLiteralAndBracketedHostPorts()
    {
        var bareIpv6 = AspNetCoreDiscoveryTarget.Parse("::1", defaultPort: 8081, defaultUseHttps: false);
        bareIpv6.Host.ShouldBe("::1");
        bareIpv6.Port.ShouldBe(8081);
        bareIpv6.UseHttps.ShouldBeFalse();
        bareIpv6.BuildUri("mesh-1").ToString().ShouldBe("http://[::1]:8081/ama-enterprise/p2p-discovery/mesh-1");

        var bracketed = AspNetCoreDiscoveryTarget.Parse("[::1]:8443/custom", defaultUseHttps: true);
        bracketed.Host.ShouldBe("::1");
        bracketed.Port.ShouldBe(8443);
        bracketed.UseHttps.ShouldBeTrue();
        bracketed.PathPrefix.ShouldBe("/custom");
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("ftp://a.azure.io")]
    [InlineData("a.azure.io:abc")]
    [InlineData("[::1")]
    public void Parse_InvalidInputs_ThrowsArgumentException(string input)
    {
        Should.Throw<ArgumentException>(() => AspNetCoreDiscoveryTarget.Parse(input));
    }

    [Theory]
    [InlineData("a.azure.io:0")]
    [InlineData("a.azure.io:65536")]
    public void Parse_OutOfRangePort_ThrowsArgumentOutOfRangeException(string input)
    {
        Should.Throw<ArgumentOutOfRangeException>(() => AspNetCoreDiscoveryTarget.Parse(input));
    }

    [Fact]
    public void Equality_IsCaseInsensitiveOnHost_AndMatchesHashCode()
    {
        var a = AspNetCoreDiscoveryTarget.Parse("https://A.AZURE.IO:443/");
        var b = new AspNetCoreDiscoveryTarget("a.azure.io", 443, useHttps: true);

        a.ShouldBe(b);
        a.GetHashCode().ShouldBe(b.GetHashCode());
    }

    [Fact]
    public void Options_FluentAddTargetsAndEquality_BehaveCorrectly()
    {
        var options1 = new AspNetCoreDiscoveryOptions()
            .AddTarget("https://a.azure.io")
            .AddTarget("b.azure.io", 443, useHttps: true)
            .AddTargets(["https://c.azure.io/custom", "http://127.0.0.1:5000"]);

        var options2 = options1 with { };

        options1.Targets.Count.ShouldBe(4);
        options1.ShouldBe(options2);
        options1.GetHashCode().ShouldBe(options2.GetHashCode());

        // Copy constructor should deep-copy the target list.
        options2.AddTarget("https://d.azure.io");
        options1.Targets.Count.ShouldBe(4);
        options2.Targets.Count.ShouldBe(5);
        options1.ShouldNotBe(options2);
    }
}