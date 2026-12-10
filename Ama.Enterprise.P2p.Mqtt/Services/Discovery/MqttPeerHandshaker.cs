namespace Ama.Enterprise.P2p.Mqtt.Services.Discovery;

using System;
using System.Buffers;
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
/// <see cref="IPeerHandshaker"/> implementation that exchanges Phase 2 handshake payloads over MQTT topics
/// identified by opaque <c>mqtt://{targetId}</c> control-plane addresses.
/// </summary>
public sealed class MqttPeerHandshaker : IPeerHandshaker, IDisposable
{
    private readonly string meshId;
    private readonly IOptionsMonitor<MqttHandshakeOptions> optionsMonitor;
    private readonly IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor;
    private readonly PeerEndpoint localEndpoint;
    private readonly ICrdtSerializer serializer;
    private readonly ILogger<MqttPeerHandshaker> logger;
    private readonly IPeerAuthenticator authenticator;
    private readonly IPeerRegistry peerRegistry;
    private readonly IFailureDetector failureDetector;

    private IMqttClient? listener;
    private CancellationTokenSource? backgroundTaskCancellationSource;
    private bool isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="MqttPeerHandshaker"/> class.
    /// </summary>
    /// <param name="meshId">The identifier of the mesh this handshaker belongs to.</param>
    /// <param name="optionsMonitor">The options monitor providing <see cref="MqttHandshakeOptions"/>.</param>
    /// <param name="nodeOptionsMonitor">The options monitor providing <see cref="P2pNodeOptions"/>.</param>
    /// <param name="localEndpoint">The local data-plane endpoint advertised during handshakes.</param>
    /// <param name="serializer">The serializer used to encode and decode handshake payloads.</param>
    /// <param name="logger">The logger instance.</param>
    /// <param name="authenticator">The peer authenticator used to generate and validate credentials.</param>
    /// <param name="peerRegistry">The peer registry updated with authenticated inbound peers.</param>
    /// <param name="failureDetector">The failure detector notified when an inbound peer authenticates.</param>
    public MqttPeerHandshaker(
        string meshId,
        IOptionsMonitor<MqttHandshakeOptions> optionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        PeerEndpoint localEndpoint,
        ICrdtSerializer serializer,
        ILogger<MqttPeerHandshaker> logger,
        IPeerAuthenticator authenticator,
        IPeerRegistry peerRegistry,
        IFailureDetector failureDetector)
    {
        if (string.IsNullOrWhiteSpace(meshId))
        {
            throw new ArgumentException("Mesh ID cannot be null or whitespace.", nameof(meshId));
        }

        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(nodeOptionsMonitor);
        ArgumentNullException.ThrowIfNull(localEndpoint);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(authenticator);
        ArgumentNullException.ThrowIfNull(peerRegistry);
        ArgumentNullException.ThrowIfNull(failureDetector);

        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.optionsMonitor = optionsMonitor;
        this.nodeOptionsMonitor = nodeOptionsMonitor;
        this.localEndpoint = localEndpoint;
        this.serializer = serializer;
        this.logger = logger;
        this.authenticator = authenticator;
        this.peerRegistry = peerRegistry;
        this.failureDetector = failureDetector;
    }

    /// <inheritdoc />
    public HandshakeAddress LocalHandshakeAddress => HandshakeAddress.FromSchemeAndTarget("mqtt", GetLocalTargetId());

    /// <inheritdoc />
    public async Task StartListeningAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        backgroundTaskCancellationSource = new CancellationTokenSource();

        try
        {
            var factory = new MqttClientFactory();
            listener = factory.CreateMqttClient();
            listener.ApplicationMessageReceivedAsync += HandleIncomingMessageAsync;
            listener.DisconnectedAsync += HandleDisconnectedAsync;

            await ConnectAndSubscribeAsync(cancellationToken).ConfigureAwait(false);

            var options = optionsMonitor.Get(meshId);
            var topic = BuildHandshakeTopic(options.TopicPrefix, meshId, options.HandshakeTopicSuffix, GetLocalTargetId());

            logger.LogInformation(
                "[{MeshId}] MQTT Peer Handshaker started listening on topic {Topic} (advertised as {Address}).",
                meshId,
                topic,
                LocalHandshakeAddress);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Failed to initialize MQTT Phase 2 passive listener.", meshId);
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

        if (listener is not null && listener.IsConnected)
        {
            await listener.DisconnectAsync(new MqttClientDisconnectOptionsBuilder()
                .WithReason(MqttClientDisconnectOptionsReason.NormalDisconnection)
                .Build(), cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task<PeerHandshakePayload?> HandshakeAsync(
        PeerHandshakePayload localPayload,
        HandshakeAddress targetAddress,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(isDisposed, this);

        if (targetAddress.IsEmpty)
        {
            throw new ArgumentException("Target handshake address cannot be empty.", nameof(targetAddress));
        }

        if (!targetAddress.TryGetSchemeTarget("mqtt", out var targetId) || targetId.IndexOfAny(['#', '+']) >= 0)
        {
            logger.LogTrace(
                "[{MeshId}] Ignoring unsupported or invalid MQTT handshake address {TargetAddress}.",
                meshId,
                targetAddress);
            return null;
        }

        var options = optionsMonitor.Get(meshId);
        var nodeOptions = nodeOptionsMonitor.Get(meshId);

        var factory = new MqttClientFactory();
        using var tempClient = factory.CreateMqttClient();

        var builder = new MqttClientOptionsBuilder()
            .WithTcpServer(options.Host, options.Port)
            .WithClientId($"ama-ent-{nodeOptions.LocalPeerId:N}-{meshId}-hs-{Guid.NewGuid():N}");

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

            var replyTopic = BuildHandshakeReplyTopic(options.TopicPrefix, meshId, options.HandshakeTopicSuffix, Guid.NewGuid().ToString("N"));
            var subscribeOptions = factory.CreateSubscribeOptionsBuilder()
                .WithTopicFilter(f => f.WithTopic(replyTopic))
                .Build();

            await tempClient.SubscribeAsync(subscribeOptions, cancellationToken).ConfigureAwait(false);

            var requestPayloadBytes = serializer.SerializeToBytes(localPayload);
            var handshakeMessage = new MqttHandshakeMessage
            {
                ReplyToTopic = replyTopic,
                Payload = requestPayloadBytes
            };

            var requestBytes = serializer.SerializeToBytes(handshakeMessage);
            var targetTopic = BuildHandshakeTopic(options.TopicPrefix, meshId, options.HandshakeTopicSuffix, targetId);

            var message = new MqttApplicationMessageBuilder()
                .WithTopic(targetTopic)
                .WithPayload(requestBytes)
                .WithQualityOfServiceLevel(MQTTnet.Protocol.MqttQualityOfServiceLevel.AtMostOnce)
                .Build();

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(options.HandshakeTimeout);

            var tcs = new TaskCompletionSource<PeerHandshakePayload?>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var cancellationRegistration = timeoutCts.Token.Register(() => tcs.TrySetCanceled(timeoutCts.Token));

            tempClient.ApplicationMessageReceivedAsync += e =>
            {
                try
                {
                    var responseSpan = e.ApplicationMessage.Payload.IsSingleSegment
                        ? e.ApplicationMessage.Payload.FirstSpan
                        : e.ApplicationMessage.Payload.ToArray().AsSpan();
                    var responseMessage = serializer.DeserializeFromBytes<MqttHandshakeMessage>(responseSpan);
                    var remotePayload = serializer.DeserializeFromBytes<PeerHandshakePayload>(responseMessage.Payload);
                    tcs.TrySetResult(remotePayload);
                }
                catch
                {
                    // Ignore malformed responses
                }

                return Task.CompletedTask;
            };

            await tempClient.PublishAsync(message, cancellationToken).ConfigureAwait(false);

            var result = await tcs.Task.ConfigureAwait(false);

            await tempClient.DisconnectAsync(
                new MqttClientDisconnectOptionsBuilder()
                    .WithReason(MqttClientDisconnectOptionsReason.NormalDisconnection)
                    .Build(),
                CancellationToken.None).ConfigureAwait(false);

            return result;
        }
        catch (OperationCanceledException)
        {
            logger.LogTrace("[{MeshId}] MQTT handshake timed out for {TargetAddress}.", meshId, targetAddress);
            return null;
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] MQTT handshake failed for {TargetAddress}.", meshId, targetAddress);
            return null;
        }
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

        if (listener is not null)
        {
            listener.ApplicationMessageReceivedAsync -= HandleIncomingMessageAsync;
            listener.DisconnectedAsync -= HandleDisconnectedAsync;
            listener.Dispose();
        }

        isDisposed = true;
    }

    private string GetLocalTargetId()
    {
        var options = optionsMonitor.Get(meshId);
        if (!string.IsNullOrWhiteSpace(options.LocalTargetId))
        {
            return options.LocalTargetId.Trim();
        }

        return nodeOptionsMonitor.Get(meshId).LocalPeerId.ToString("N");
    }

    private async Task ConnectAndSubscribeAsync(CancellationToken token)
    {
        var options = optionsMonitor.Get(meshId);
        var nodeOptions = nodeOptionsMonitor.Get(meshId);

        var clientId = $"ama-ent-{nodeOptions.LocalPeerId:N}-{meshId}-handshaker";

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

        await listener!.ConnectAsync(builder.Build(), token).ConfigureAwait(false);

        var topic = BuildHandshakeTopic(options.TopicPrefix, meshId, options.HandshakeTopicSuffix, GetLocalTargetId());

        var subscribeOptions = new MqttClientFactory().CreateSubscribeOptionsBuilder()
            .WithTopicFilter(f => f.WithTopic(topic))
            .Build();

        await listener.SubscribeAsync(subscribeOptions, token).ConfigureAwait(false);
    }

    private async Task HandleIncomingMessageAsync(MqttApplicationMessageReceivedEventArgs args)
    {
        var payload = args.ApplicationMessage.Payload;
        if (payload.Length == 0)
        {
            return;
        }

        var nodeOptions = nodeOptionsMonitor.Get(meshId);

        try
        {
            var payloadSpan = payload.IsSingleSegment
                ? payload.FirstSpan
                : payload.ToArray().AsSpan();
            var requestMessage = serializer.DeserializeFromBytes<MqttHandshakeMessage>(payloadSpan);
            var remotePayload = serializer.DeserializeFromBytes<PeerHandshakePayload>(requestMessage.Payload);

            if (remotePayload.Node.Id.Value == nodeOptions.LocalPeerId ||
                remotePayload.Node.Id.Value == Guid.Empty ||
                remotePayload.Node.Endpoint is null ||
                string.IsNullOrWhiteSpace(requestMessage.ReplyToTopic))
            {
                return;
            }

            bool isAuthenticated;
            try
            {
                var remoteHandshakeData = remotePayload.HandshakeData ?? Array.Empty<byte>();
                isAuthenticated = await authenticator
                    .AuthenticateAsync(remotePayload.Node, remoteHandshakeData, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch (Exception authEx)
            {
                logger.LogWarning(authEx, "[{MeshId}] Inbound MQTT handshake authentication failed for {PeerId}.", meshId, remotePayload.Node.Id.Value);
                return;
            }

            if (!isAuthenticated)
            {
                logger.LogDebug("[{MeshId}] Rejected unauthenticated inbound MQTT handshake from {PeerId}.", meshId, remotePayload.Node.Id.Value);
                return;
            }

            await failureDetector.RecordHeartbeatAsync(remotePayload.Node.Id, CancellationToken.None).ConfigureAwait(false);
            await peerRegistry.AddOrUpdatePeerAsync(meshId, remotePayload.Node, PeerStatus.Active, CancellationToken.None).ConfigureAwait(false);

            var localNode = new PeerNode(new PeerId(nodeOptions.LocalPeerId), localEndpoint);
            var localHandshakeData = await authenticator.GetLocalHandshakeDataAsync(CancellationToken.None).ConfigureAwait(false);
            var responsePayloadStruct = new PeerHandshakePayload
            {
                Node = localNode,
                HandshakeData = localHandshakeData.IsEmpty ? Array.Empty<byte>() : localHandshakeData.ToArray()
            };

            var responsePayloadBytes = serializer.SerializeToBytes(responsePayloadStruct);

            var responseMessage = new MqttHandshakeMessage
            {
                ReplyToTopic = string.Empty,
                Payload = responsePayloadBytes
            };

            var responseBytes = serializer.SerializeToBytes(responseMessage);

            var message = new MqttApplicationMessageBuilder()
                .WithTopic(requestMessage.ReplyToTopic)
                .WithPayload(responseBytes)
                .WithQualityOfServiceLevel(MQTTnet.Protocol.MqttQualityOfServiceLevel.AtMostOnce)
                .Build();

            await listener!.PublishAsync(message, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogTrace(ex, "[{MeshId}] Ignored malformed inbound MQTT handshake request.", meshId);
        }
    }

    private async Task HandleDisconnectedAsync(MqttClientDisconnectedEventArgs args)
    {
        if (backgroundTaskCancellationSource?.IsCancellationRequested == true)
        {
            return;
        }

        logger.LogWarning("[{MeshId}] MQTT handshaker disconnected. Reason: {Reason}", meshId, args.Reason);

        try
        {
            var options = optionsMonitor.Get(meshId);
            await Task.Delay(options.ReconnectDelay).ConfigureAwait(false);

            if (backgroundTaskCancellationSource?.IsCancellationRequested == false)
            {
                await ConnectAndSubscribeAsync(backgroundTaskCancellationSource.Token).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[{MeshId}] Failed to reconnect MQTT handshaker.", meshId);
        }
    }

    private static string BuildHandshakeTopic(string prefix, string meshId, string suffix, string targetId)
    {
        var p = string.IsNullOrWhiteSpace(prefix) ? "p2p" : prefix.Trim('/');
        var s = string.IsNullOrWhiteSpace(suffix) ? "handshake" : suffix.Trim('/');
        return $"ama-enterprise/{p}/{meshId}/{s}/{targetId}";
    }

    private static string BuildHandshakeReplyTopic(string prefix, string meshId, string suffix, string replyId)
    {
        var p = string.IsNullOrWhiteSpace(prefix) ? "p2p" : prefix.Trim('/');
        var s = string.IsNullOrWhiteSpace(suffix) ? "handshake" : suffix.Trim('/');
        return $"ama-enterprise/{p}/{meshId}/{s}/replies/{replyId}";
    }
}