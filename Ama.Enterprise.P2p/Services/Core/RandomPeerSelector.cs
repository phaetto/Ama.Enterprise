namespace Ama.Enterprise.P2p.Services.Core;

using System;
using System.Buffers;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Ama.CRDT.Services.Pooling;
using Ama.Enterprise.P2p.Models.Core;
using Microsoft.Extensions.Logging;

/// <summary>
/// Selects a randomized subset of active peers from a specific mesh using O(k) partial Fisher-Yates sampling without replacement.
/// </summary>
public sealed class RandomPeerSelector : IPeerSelector, IDisposable
{
    private readonly string meshId;
    private readonly KeyValuePair<string, object?> meshTag;
    private readonly IPeerRegistry peerRegistry;
    private readonly ILogger<RandomPeerSelector> logger;

    private readonly Meter meter;
    private readonly Counter<long> requestsCounter;
    private readonly Histogram<long> selectedPeersHistogram;

    /// <summary>
    /// Initializes a new instance of the <see cref="RandomPeerSelector"/> class.
    /// </summary>
    public RandomPeerSelector(
        string meshId,
        IPeerRegistry peerRegistry,
        ILogger<RandomPeerSelector> logger,
        IMeterFactory? meterFactory = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshId);
        this.meshId = CrdtStringPool.Shared.GetOrAdd(meshId);
        this.meshTag = new KeyValuePair<string, object?>("mesh_id", this.meshId);
        this.peerRegistry = peerRegistry ?? throw new ArgumentNullException(nameof(peerRegistry));
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));

        this.meter = meterFactory?.Create("Ama.Enterprise.P2p.RandomPeerSelector") ?? new Meter("Ama.Enterprise.P2p.RandomPeerSelector");
        this.requestsCounter = this.meter.CreateCounter<long>("p2p.selector.random.requests", "requests", "Total random peer selection requests");
        this.selectedPeersHistogram = this.meter.CreateHistogram<long>("p2p.selector.random.selected_peers", "peers", "Number of peers selected and returned");
    }

    /// <inheritdoc />
    public async Task<IEnumerable<PeerNode>> GetPeersAsync(int count, CancellationToken cancellationToken)
    {
        if (count <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(count), "Count must be greater than zero.");
        }

        requestsCounter.Add(1, meshTag);

        var activePeers = await peerRegistry.GetPeersByStatusAsync(meshId, PeerStatus.Active, cancellationToken).ConfigureAwait(false);
        if (activePeers is null)
        {
            selectedPeersHistogram.Record(0, meshTag);
            return Array.Empty<PeerNode>();
        }

        PeerNode[] selectedPeers;
        int totalCount;

        if (activePeers is ICollection<PeerNode> collection)
        {
            totalCount = collection.Count;
            if (totalCount == 0)
            {
                selectedPeersHistogram.Record(0, meshTag);
                return Array.Empty<PeerNode>();
            }

            var selectedCount = Math.Min(count, totalCount);
            if (selectedCount == totalCount)
            {
                selectedPeers = new PeerNode[totalCount];
                collection.CopyTo(selectedPeers, 0);
                ShuffleInPlace(selectedPeers);
            }
            else
            {
                var scratch = ArrayPool<PeerNode>.Shared.Rent(totalCount);
                try
                {
                    collection.CopyTo(scratch, 0);
                    selectedPeers = SelectPartialFisherYates(scratch, totalCount, selectedCount);
                }
                finally
                {
                    ArrayPool<PeerNode>.Shared.Return(scratch, clearArray: true);
                }
            }
        }
        else
        {
            selectedPeers = SelectFromEnumerable(activePeers, count, out totalCount);
            if (selectedPeers.Length == 0)
            {
                selectedPeersHistogram.Record(0, meshTag);
                return selectedPeers;
            }
        }

        logger.LogTrace("[{MeshId}] Selected {Count} peers out of {Total} active peers.", meshId, selectedPeers.Length, totalCount);
        selectedPeersHistogram.Record(selectedPeers.Length, meshTag);
        return selectedPeers;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        meter.Dispose();
    }

    private static PeerNode[] SelectFromEnumerable(IEnumerable<PeerNode> source, int count, out int totalCount)
    {
        var scratch = ArrayPool<PeerNode>.Shared.Rent(Math.Max(count, 16));
        var length = 0;

        try
        {
            foreach (var peer in source)
            {
                if (length == scratch.Length)
                {
                    var expanded = ArrayPool<PeerNode>.Shared.Rent(scratch.Length * 2);
                    Array.Copy(scratch, 0, expanded, 0, length);
                    ArrayPool<PeerNode>.Shared.Return(scratch, clearArray: true);
                    scratch = expanded;
                }

                scratch[length++] = peer;
            }

            totalCount = length;
            if (length == 0)
            {
                return Array.Empty<PeerNode>();
            }

            var selectedCount = Math.Min(count, length);
            return SelectPartialFisherYates(scratch, length, selectedCount);
        }
        finally
        {
            ArrayPool<PeerNode>.Shared.Return(scratch, clearArray: true);
        }
    }

    private static PeerNode[] SelectPartialFisherYates(PeerNode[] scratch, int totalCount, int selectedCount)
    {
        var selected = new PeerNode[selectedCount];
        for (int i = 0; i < selectedCount; i++)
        {
            var swapIndex = Random.Shared.Next(i, totalCount);
            selected[i] = scratch[swapIndex];
            scratch[swapIndex] = scratch[i];
        }

        return selected;
    }

    private static void ShuffleInPlace(PeerNode[] peers)
    {
        for (int i = 0; i < peers.Length - 1; i++)
        {
            var swapIndex = Random.Shared.Next(i, peers.Length);
            var temp = peers[i];
            peers[i] = peers[swapIndex];
            peers[swapIndex] = temp;
        }
    }
}