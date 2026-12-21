namespace Ama.Enterprise.P2p.Services.Algorithms;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Ama.Enterprise.P2p;
using Ama.Enterprise.P2p.Models.Algorithms;
using Ama.Enterprise.P2p.Models.Core;
using Ama.Enterprise.P2p.Services.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

/// <summary>
/// Orchestrates the Push-Pull Gossip protocol algorithm across one or more configured meshes.
/// Supports deterministic anti-entropy through targeted push digest and pull request mechanics.
/// </summary>
public sealed class PushPullGossipAlgorithm : GossipAlgorithmBase<PushPullMeshState, GossipMessage>
{
    private readonly IOptionsMonitor<PushPullGossipOptions> pushPullOptionsMonitor;
    private readonly Counter<long> digestsSentCounter;
    private readonly Counter<long> pullRequestsSentCounter;
    private readonly Counter<long> directFulfillmentsCounter;

    /// <summary>
    /// Initializes a new instance of the <see cref="PushPullGossipAlgorithm"/> class scoped to a single mesh identifier.
    /// </summary>
    public PushPullGossipAlgorithm(
        string meshId,
        IServiceProvider serviceProvider,
        IOptionsMonitor<PushPullGossipOptions> pushPullOptionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<PushPullGossipAlgorithm> logger)
        : this(
            serviceProvider,
            [new P2pMeshMetadata(ValidateMeshId(meshId))],
            pushPullOptionsMonitor,
            nodeOptionsMonitor,
            logger)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PushPullGossipAlgorithm"/> class.
    /// </summary>
    public PushPullGossipAlgorithm(
        IServiceProvider serviceProvider,
        IEnumerable<P2pMeshMetadata> meshes,
        IOptionsMonitor<PushPullGossipOptions> pushPullOptionsMonitor,
        IOptionsMonitor<P2pNodeOptions> nodeOptionsMonitor,
        ILogger<PushPullGossipAlgorithm> logger)
        : base(
            serviceProvider,
            meshes,
            nodeOptionsMonitor,
            logger,
            meterName: "Ama.Enterprise.P2p.PushPullGossip",
            metricPrefix: "p2p.pushpull",
            protocolDisplayName: "Push-Pull Gossip Protocol")
    {
        this.pushPullOptionsMonitor = pushPullOptionsMonitor ?? throw new ArgumentNullException(nameof(pushPullOptionsMonitor));

        digestsSentCounter = Meter.CreateCounter<long>(
            "p2p.pushpull.digests_sent",
            "digests",
            "Total periodic digest structures explicitly dispatched");

        pullRequestsSentCounter = Meter.CreateCounter<long>(
            "p2p.pushpull.pull_requests_sent",
            "requests",
            "Total explicit pull requests targeting missing payloads");

        directFulfillmentsCounter = Meter.CreateCounter<long>(
            "p2p.pushpull.direct_fulfillments",
            "messages",
            "Total missing explicit payloads fulfilled point-to-point");

        Meter.CreateObservableGauge(
            "p2p.pushpull.cache_size",
            () => ActiveMeshes.Select(kvp => new Measurement<int>(
                kvp.Value.MessageCache.Count,
                new KeyValuePair<string, object?>("mesh_id", kvp.Key))),
            "messages",
            "Current count of temporarily cached messages available for fulfillment");
    }

    /// <inheritdoc />
    protected override PushPullMeshState CreateMeshState(string meshId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        return new PushPullMeshState(
            ServiceProvider.GetRequiredKeyedService<ITransportRouter>(meshId),
            ServiceProvider.GetRequiredKeyedService<IPeerSelector>(meshId),
            ServiceProvider.GetRequiredKeyedService<IApplicationPayloadDispatcher>(meshId),
            ServiceProvider.GetRequiredService<IPeerRegistry>(),
            ServiceProvider.GetKeyedService<IPeerHealthReporter>(meshId),
            ServiceProvider.GetService<TimeProvider>());
    }

    /// <inheritdoc />
    protected override GossipRuntimeOptions GetRuntimeOptions(string meshId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);

        var options = pushPullOptionsMonitor.Get(meshId);
        return new GossipRuntimeOptions(
            options.GossipInterval,
            options.Fanout,
            options.DefaultTimeToLive,
            options.MessageCacheRetention,
            options.MaxCachedMessages,
            options.MaxOutboundQueueSize);
    }

    /// <inheritdoc />
    protected override GossipMessage CreateCacheValue(GossipMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        return message;
    }

    /// <inheritdoc />
    protected override void OnMeshStarted(string meshId, PushPullMeshState state, CancellationToken loopToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(state);

        state.PushPullLoopTask = Task.Run(() => PushPullLoopAsync(meshId, state, loopToken), loopToken);
    }

    /// <inheritdoc />
    protected override async Task OnMeshStoppingAsync(string meshId, PushPullMeshState state)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(state);

        if (state.PushPullLoopTask is not null)
        {
            try
            {
                await state.PushPullLoopTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }
    }

    /// <inheritdoc />
    protected override void RecordInboundMessageReceived(GossipMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        TagList tags = default;
        tags.Add("mesh_id", message.MeshId);
        tags.Add("message_type", GetMessageTypeTagValue(message.MessageType));
        MessagesReceivedCounter.Add(1, in tags);
    }

    /// <inheritdoc />
    protected override async ValueTask<bool> TryHandleControlMessageAsync(
        string meshId,
        PushPullMeshState state,
        GossipMessage message,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(message);

        if (message.MessageType == GossipMessageType.Digest)
        {
            await HandleDigestAsync(meshId, state, message).ConfigureAwait(false);
            return true;
        }

        if (message.MessageType == GossipMessageType.PullRequest)
        {
            await HandlePullRequestAsync(meshId, state, message).ConfigureAwait(false);
            return true;
        }

        return false;
    }

    private async Task PushPullLoopAsync(string meshId, PushPullMeshState state, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var options = pushPullOptionsMonitor.Get(meshId);
                if (!options.EnablePushPull)
                {
                    await Task.Delay(options.PushPullDisabledDelay, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                await Task.Delay(options.PushPullInterval, cancellationToken).ConfigureAwait(false);

                await PerformPushPullTickAsync(meshId, state, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, "[{MeshId}] An error occurred during the push-pull digest tick.", meshId);
            }
        }
    }

    private async Task PerformPushPullTickAsync(string meshId, PushPullMeshState state, CancellationToken cancellationToken)
    {
        var options = pushPullOptionsMonitor.Get(meshId);
        var selectedPeers = await state.PeerSelector.GetPeersAsync(1, cancellationToken).ConfigureAwait(false);
        if (!TryGetFirstPeer(selectedPeers, out var targetPeer))
        {
            return;
        }

        var recentIds = state.MessageCache.TakeKeys(options.MaxDigestSize);
        if (recentIds.Length == 0)
        {
            return;
        }

        var nodeOptions = NodeOptionsMonitor.Get(meshId);
        var digestMessage = new GossipMessage(
            meshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(nodeOptions.LocalPeerId),
            1,
            GossipMessageType.Digest,
            recentIds,
            ReadOnlyMemory<byte>.Empty);

        digestsSentCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", meshId));
        await TrySendToPeerAsync(meshId, state, targetPeer, digestMessage, cancellationToken).ConfigureAwait(false);
    }

    private async Task HandleDigestAsync(string meshId, PushPullMeshState state, GossipMessage message)
    {
        if (message.DigestIds is null || message.DigestIds.Length == 0)
        {
            return;
        }

        var missingIds = new List<Guid>();
        foreach (var id in message.DigestIds)
        {
            if (!state.MessageCache.ContainsKey(id))
            {
                missingIds.Add(id);
            }
        }

        if (missingIds.Count == 0)
        {
            return;
        }

        var senderPeer = await TryFindPeerWithEndpointAsync(meshId, state, message.SenderId).ConfigureAwait(false);
        if (senderPeer is null)
        {
            Logger.LogWarning("[{MeshId}] Received digest from unknown peer {PeerId}. Cannot send pull request.", meshId, message.SenderId.Value);
            return;
        }

        var nodeOptions = NodeOptionsMonitor.Get(meshId);
        var pullRequest = new GossipMessage(
            meshId,
            Constants.ProtocolVersion,
            Guid.NewGuid(),
            new PeerId(nodeOptions.LocalPeerId),
            1,
            GossipMessageType.PullRequest,
            missingIds.ToArray(),
            ReadOnlyMemory<byte>.Empty);

        Logger.LogDebug("[{MeshId}] Requesting {Count} missing payloads via PullRequest from {PeerId}.", meshId, missingIds.Count, message.SenderId.Value);
        pullRequestsSentCounter.Add(1, new KeyValuePair<string, object?>("mesh_id", meshId));

        await TrySendToPeerAsync(meshId, state, senderPeer.Value, pullRequest, CancellationToken.None).ConfigureAwait(false);
    }

    private async Task HandlePullRequestAsync(string meshId, PushPullMeshState state, GossipMessage message)
    {
        if (message.DigestIds is null || message.DigestIds.Length == 0)
        {
            return;
        }

        var senderPeer = await TryFindPeerWithEndpointAsync(meshId, state, message.SenderId).ConfigureAwait(false);
        if (senderPeer is null)
        {
            Logger.LogWarning("[{MeshId}] Received pull request from unknown peer {PeerId}.", meshId, message.SenderId.Value);
            return;
        }

        var peer = senderPeer.Value;
        var meshTag = new KeyValuePair<string, object?>("mesh_id", meshId);

        foreach (var requestedId in message.DigestIds)
        {
            if (state.MessageCache.TryGetValue(requestedId, out var cachedMessage) && cachedMessage is not null)
            {
                Logger.LogDebug("[{MeshId}] Fulfilling PullRequest by sending payload {MessageId} directly to {PeerId}.", meshId, cachedMessage.MessageId, message.SenderId.Value);

                var directMessage = cachedMessage with { TimeToLive = 1 };
                directFulfillmentsCounter.Add(1, meshTag);

                var sent = await TrySendToPeerAsync(meshId, state, peer, directMessage, CancellationToken.None).ConfigureAwait(false);
                if (!sent)
                {
                    break;
                }
            }
        }
    }

    private static async ValueTask<PeerNode?> TryFindPeerWithEndpointAsync(
        string meshId,
        PushPullMeshState state,
        PeerId senderId)
    {
        if (senderId.Value == Guid.Empty)
        {
            return null;
        }

        var entry = await state.PeerRegistry.TryGetPeerAsync(meshId, senderId, CancellationToken.None).ConfigureAwait(false);
        if (entry is { Node: var candidate } && candidate.Id.Value != Guid.Empty && candidate.Endpoint is not null)
        {
            return candidate;
        }

        return null;
    }

    private static bool TryGetFirstPeer(IEnumerable<PeerNode> peers, out PeerNode firstPeer)
    {
        if (peers is IReadOnlyList<PeerNode> peerList)
        {
            if (peerList.Count > 0)
            {
                firstPeer = peerList[0];
                return true;
            }

            firstPeer = default;
            return false;
        }

        foreach (var candidate in peers)
        {
            firstPeer = candidate;
            return true;
        }

        firstPeer = default;
        return false;
    }

    private static string GetMessageTypeTagValue(GossipMessageType messageType) => messageType switch
    {
        GossipMessageType.Broadcast => nameof(GossipMessageType.Broadcast),
        GossipMessageType.Digest => nameof(GossipMessageType.Digest),
        GossipMessageType.PullRequest => nameof(GossipMessageType.PullRequest),
        GossipMessageType.Heartbeat => nameof(GossipMessageType.Heartbeat),
        GossipMessageType.Goodbye => nameof(GossipMessageType.Goodbye),
        _ => "Unknown"
    };
}