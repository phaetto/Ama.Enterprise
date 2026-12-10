namespace Ama.Enterprise.P2p.Mqtt.Services.Discovery;

using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.CRDT.Services.Serialization;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Mqtt.Models;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MQTTnet;

/// <summary>
/// <see cref="IPeerDiscovery"/> implementation that uses a shared MQTT broker topic for Phase 1 peer discovery
/// and delegates Phase 2 handshaking and authentication to <see cref="IPeerHandshakeCoordinator"/>.
/// </summary>
public sealed class MqttPeerDiscovery : IPeerDiscovery, IDisposable
{
    private readonly string meshId;
    private readonly IOptionsMonitor<MqttDiscoveryOptions> discoveryOptionsMonitor;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly IPeerHandshakeCoordinator handshakeCoordinator;
    private readonly ILogger<MqttPeerDiscovery> logger;
    private readonly ICrdtSerializer serializer;

    private readonly IMqttClient mqttClient;
    private CancellationTokenSource? backgroundTaskCancellationSource;
    private bool isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="MqttPeerDiscovery"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh this discovery service belongs to.</param>
    /// <param name="discoveryOptionsMonitor">The monitor providing MQTT discovery options.</param>
    /// <param name="nodeOptionsMonitor">The monitor providing local node identity options.</param>
    /// <param name="handshakeCoordinator">The coordinator used to execute Phase 2 handshakes.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="serializer">The serializer used for MQTT discovery messages.</param>
    public MqttPeerDiscovery(
        string meshId,
        IOptionsMonitor<MqttDiscoveryOptions> discoveryOptionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        IPeerHandshakeCoordinator handshakeCoordinator,
        ILogger<MqttPeerDiscovery> logger,
        ICrdtSerializer serializer)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.discoveryOptionsMonitor = discoveryOptionsMonitor ?? throw new ArgumentNullException(nameof(discoveryOptionsMonitor));
        this.nodeOptionsMonitor = nodeOptionsMonitor ?? throw new ArgumentNullException(nameof(nodeOptionsMonitor));
        this.handshakeCoordinator = handshakeCoordinator ?? throw new ArgumentNullException(nameof(handshakeCoordinator));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
        this.serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));

        var factory = new MqttClientFactory();
        this.mqttClient = factory.CreateMqttClient();

        this.mqttClient.ApplicationMessageReceivedAsync += HandleIncomingMessageAsync;
        this.mqttClient.DisconnectedAsync += HandleDisconnectedAsync;
    }

    /// <inheritdoc />
    public TimeSpan DiscoveryInterval => discoveryOptionsMonitor.Get(meshId).DiscoveryInterval;

    /// <inheritdoc />
    public async Task StartListeningAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        backgroundTaskCancellationSource = new CancellationTokenSource();

        try
        {
            await ConnectAndSubscribeAsync(cancellationToken).ConfigureAwait(false);

            var nodeOptions = nodeOptionsMonitor.Get(meshId);

            logger.LogInformation(
                "[{MeshId}] Connected to MQTT broker for Phase 1 discovery as {ClientId}.",
                meshId,
                $"ama-ent-{nodeOptions.LocalPeerId:N}-{meshId}-discovery");
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Failed to start MQTT peer discovery passive listener.", meshId);
            throw;
        }
    }

    /// <inheritdoc />
    public async Task StopListeningAsync(CancellationToken cancellationToken)
    {
        if (backgroundTaskCancellationSource is not null)
        {
            await backgroundTaskCancellationSource.CancelAsync().ConfigureAwait(false);
        }

        if (mqttClient.IsConnected)
        {
            await mqttClient.DisconnectAsync(new MqttClientDisconnectOptionsBuilder()
                .WithReason(MqttClientDisconnectOptionsReason.NormalDisconnection)
                .Build(), cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task<IEnumerable<PeerNode>> DiscoverPeersAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        if (!mqttClient.IsConnected)
        {
            return Enumerable.Empty<PeerNode>();
        }

        var options = discoveryOptionsMonitor.Get(meshId);
        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var localClientId = nodeOptions.LocalPeerId.ToString("N");
        var discoveredPeers = new ConcurrentBag<PeerNode>();

        var factory = new MqttClientFactory();
        using var tempClient = factory.CreateMqttClient();

        var builder = new MqttClientOptionsBuilder()
            .WithTcpServer(options.Host, options.Port)
            .WithClientId($"ama-ent-{localClientId}-{meshId}-disc-{Guid.NewGuid():N}");

        if (!string.IsNullOrWhiteSpace(options.Username))
        {
            builder.WithCredentials(options.Username, options.Password);
        }

        if (options.UseTls)
        {
            builder.WithTlsOptions(o => o.UseTls());
        }

        try
        {
            await tempClient.ConnectAsync(builder.Build(), cancellationToken).ConfigureAwait(false);

            var replyTopic = BuildDiscoveryReplyTopic(options.TopicPrefix, meshId, options.DiscoveryTopicSuffix, Guid.NewGuid().ToString("N"));
            var subscribeOptions = factory.CreateSubscribeOptionsBuilder()
                .WithTopicFilter(f => f.WithTopic(replyTopic))
                .Build();

            await tempClient.SubscribeAsync(subscribeOptions, cancellationToken).ConfigureAwait(false);

            var localHandshakeAddress = handshakeCoordinator.LocalHandshakeAddress;
            var discoveryPayload = new MqttDiscoveryMessage
            {
                MeshId = meshId,
                ClientId = localClientId,
                HandshakeAddress = localHandshakeAddress.Value,
                ReplyToTopic = replyTopic
            };

            var requestBytes = serializer.SerializeToBytes(discoveryPayload);
            var broadcastTopic = BuildDiscoveryTopic(options.TopicPrefix, meshId, options.DiscoveryTopicSuffix);

            var message = new MqttApplicationMessageBuilder()
                .WithTopic(broadcastTopic)
                .WithPayload(requestBytes)
                .WithQualityOfServiceLevel(MQTTnet.Protocol.MqttQualityOfServiceLevel.AtMostOnce)
                .Build();

            using var receiveTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            receiveTimeoutCts.CancelAfter(options.DiscoveryTimeout);

            var seenAddresses = new ConcurrentDictionary<HandshakeAddress, byte>();
            var handshakeTasks = new ConcurrentBag<Task>();

            tempClient.ApplicationMessageReceivedAsync += e =>
            {
                try
                {
                    var responseSpan = e.ApplicationMessage.Payload.IsSingleSegment
                        ? e.ApplicationMessage.Payload.FirstSpan
                        : e.ApplicationMessage.Payload.ToArray().AsSpan();
                    var pong = serializer.DeserializeFromBytes<MqttDiscoveryMessage>(responseSpan);

                    if (!string.Equals(pong.MeshId, meshId, StringComparison.Ordinal) ||
                        string.Equals(pong.ClientId, localClientId, StringComparison.Ordinal))
                    {
                        return Task.CompletedTask;
                    }

                    if (!HandshakeAddress.TryParse(pong.HandshakeAddress, out var remoteAddress))
                    {
                        return Task.CompletedTask;
                    }

                    if (!localHandshakeAddress.IsEmpty && remoteAddress.Equals(localHandshakeAddress))
                    {
                        return Task.CompletedTask;
                    }

                    if (seenAddresses.TryAdd(remoteAddress, 0))
                    {
                        handshakeTasks.Add(PerformHandshakeAsync(remoteAddress, options.DiscoveryTimeout, discoveredPeers, cancellationToken));
                    }
                }
                catch (Exception ex)
                {
                    logger.LogTrace(ex, "[{MeshId}] Error processing MQTT discovery response.", meshId);
                }

                return Task.CompletedTask;
            };

            await tempClient.PublishAsync(message, cancellationToken).ConfigureAwait(false);

            try
            {
                await Task.Delay(options.DiscoveryTimeout, receiveTimeoutCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }

            if (!handshakeTasks.IsEmpty)
            {
                try
                {
                    await Task.WhenAll(handshakeTasks).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
            }

            await tempClient.DisconnectAsync(
                new MqttClientDisconnectOptionsBuilder()
                    .WithReason(MqttClientDisconnectOptionsReason.NormalDisconnection)
                    .Build(),
                CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Failed to execute active MQTT discovery.", meshId);
        }

        return discoveredPeers;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (isDisposed)
        {
            return;
        }

        backgroundTaskCancellationSource?.Cancel();
        backgroundTaskCancellationSource?.Dispose();
        mqttClient.ApplicationMessageReceivedAsync -= HandleIncomingMessageAsync;
        mqttClient.DisconnectedAsync -= HandleDisconnectedAsync;
        mqttClient.Dispose();
        isDisposed = true;
    }

    private async Task ConnectAndSubscribeAsync(CancellationToken token)
    {
        var options = discoveryOptionsMonitor.Get(meshId);
        var nodeOptions = nodeOptionsMonitor.Get(meshId);

        var clientId = $"ama-ent-{nodeOptions.LocalPeerId:N}-{meshId}-discovery";

        var builder = new MqttClientOptionsBuilder()
            .WithTcpServer(options.Host, options.Port)
            .WithClientId(clientId);

        if (!string.IsNullOrWhiteSpace(options.Username))
        {
            builder.WithCredentials(options.Username, options.Password);
        }

        if (options.UseTls)
        {
            builder.WithTlsOptions(o => o.UseTls());
        }

        await mqttClient.ConnectAsync(builder.Build(), token).ConfigureAwait(false);

        var broadcastTopic = BuildDiscoveryTopic(options.TopicPrefix, meshId, options.DiscoveryTopicSuffix);

        var subscribeOptions = new MqttClientFactory().CreateSubscribeOptionsBuilder()
            .WithTopicFilter(f => f.WithTopic(broadcastTopic))
            .Build();

        await mqttClient.SubscribeAsync(subscribeOptions, token).ConfigureAwait(false);
    }

    private async Task HandleIncomingMessageAsync(MqttApplicationMessageReceivedEventArgs args)
    {
        var payload = args.ApplicationMessage.Payload;
        if (payload.Length == 0)
        {
            return;
        }

        var nodeOptions = nodeOptionsMonitor.Get(meshId);
        var localClientId = nodeOptions.LocalPeerId.ToString("N");

        try
        {
            var payloadSpan = payload.IsSingleSegment
                ? payload.FirstSpan
                : payload.ToArray().AsSpan();
            var message = serializer.DeserializeFromBytes<MqttDiscoveryMessage>(payloadSpan);

            if (!string.Equals(message.MeshId, meshId, StringComparison.Ordinal) ||
                string.Equals(message.ClientId, localClientId, StringComparison.Ordinal) ||
                string.IsNullOrWhiteSpace(message.ReplyToTopic))
            {
                return;
            }

            var localHandshakeAddress = handshakeCoordinator.LocalHandshakeAddress;
            var pong = new MqttDiscoveryMessage
            {
                MeshId = meshId,
                ClientId = localClientId,
                HandshakeAddress = localHandshakeAddress.Value,
                ReplyToTopic = string.Empty
            };

            var responseBytes = serializer.SerializeToBytes(pong);

            var responseMessage = new MqttApplicationMessageBuilder()
                .WithTopic(message.ReplyToTopic)
                .WithPayload(responseBytes)
                .WithQualityOfServiceLevel(MQTTnet.Protocol.MqttQualityOfServiceLevel.AtMostOnce)
                .Build();

            await mqttClient.PublishAsync(responseMessage, CancellationToken.None).ConfigureAwait(false);

            if (!HandshakeAddress.TryParse(message.HandshakeAddress, out var remoteAddress))
            {
                return;
            }

            if (!localHandshakeAddress.IsEmpty && remoteAddress.Equals(localHandshakeAddress))
            {
                return;
            }

            var token = backgroundTaskCancellationSource?.Token ?? CancellationToken.None;
            _ = Task.Run(async () =>
            {
                try
                {
                    var options = discoveryOptionsMonitor.Get(meshId);
                    using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(token);
                    timeoutCts.CancelAfter(options.DiscoveryTimeout);

                    await handshakeCoordinator
                        .HandshakeAsync(remoteAddress, registerPeer: true, timeoutCts.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
                catch (Exception ex)
                {
                    logger.LogTrace(ex, "[{MeshId}] Failed to process active reverse handshake via MQTT for {TargetAddress}.", meshId, remoteAddress);
                }
            }, token);
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Ignored malformed MQTT discovery message.", meshId);
        }
    }

    private async Task PerformHandshakeAsync(
        HandshakeAddress targetAddress,
        TimeSpan timeout,
        ConcurrentBag<PeerNode> discoveredPeers,
        CancellationToken cancellationToken)
    {
        try
        {
            using var handshakeTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            handshakeTimeoutCts.CancelAfter(timeout);

            var discoveredPeer = await handshakeCoordinator
                .HandshakeAsync(targetAddress, registerPeer: false, handshakeTimeoutCts.Token)
                .ConfigureAwait(false);

            if (discoveredPeer.HasValue)
            {
                discoveredPeers.Add(discoveredPeer.Value);
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] MQTT discovery handshake failed for {TargetAddress}.", meshId, targetAddress);
        }
    }

    private async Task HandleDisconnectedAsync(MqttClientDisconnectedEventArgs args)
    {
        if (backgroundTaskCancellationSource?.IsCancellationRequested == true)
        {
            return;
        }

        logger.LogWarning("[{MeshId}] MQTT discovery connection lost. Reason: {Reason}", meshId, args.Reason);

        try
        {
            var options = discoveryOptionsMonitor.Get(meshId);
            await Task.Delay(options.ReconnectDelay).ConfigureAwait(false);

            if (backgroundTaskCancellationSource?.IsCancellationRequested == false)
            {
                await ConnectAndSubscribeAsync(backgroundTaskCancellationSource.Token).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Failed to automatically reconnect MQTT discovery client.", meshId);
        }
    }

    private static string BuildDiscoveryTopic(string prefix, string meshId, string suffix)
    {
        var p = string.IsNullOrWhiteSpace(prefix) ? "p2p" : prefix.Trim('/');
        var s = string.IsNullOrWhiteSpace(suffix) ? "discovery" : suffix.Trim('/');
        return $"ama-enterprise/{p}/{meshId}/{s}";
    }

    private static string BuildDiscoveryReplyTopic(string prefix, string meshId, string suffix, string replyId)
    {
        return $"{BuildDiscoveryTopic(prefix, meshId, suffix)}/replies/{replyId}";
    }
}