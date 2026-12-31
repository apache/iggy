// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

namespace Apache.Iggy.Vsr;

/// <summary>
///     What a client with a rack knows about the racks of a cluster: the rack of each node, the in-sync replicas of
///     each partition it reads, and the nodes and partitions that read from their primary for a while. Mirrors
///     <c>core/sdk/src/driver/racks.rs</c>. This cache takes its lock before the route cache, never the reverse:
///     <see cref="BalancedPartitions" /> holds it while its <c>routeOf</c> callback reads the routes.
/// </summary>
internal sealed class RackCache
{
    /// <summary>
    ///     How long the racks and the in-sync replicas stay cached, and how long a cached primary of a partition
    ///     counts as known to a balanced send.
    /// </summary>
    internal const long RACKS_TTL_MS = 30_000;

    /// <summary>
    ///     How long a failed lookup waits before the next one, so a transient failure does not keep the reads on the
    ///     primaries for the whole <see cref="RACKS_TTL_MS" />.
    /// </summary>
    internal const long RACKS_RETRY_MS = 1_000;

    /// <summary>
    ///     How long a fetch or a send waits for the rack lookups it owns before it goes on with the last known racks,
    ///     so a silent metadata primary delays it by at most this.
    /// </summary>
    internal const long RACKS_REFRESH_BUDGET_MS = 500;

    /// <summary>How long a node that failed a read, or a partition that its replica refused, reads from the primary.</summary>
    internal const long REPLICA_READ_PAUSE_MS = 30_000;

    /// <summary>A send learns the primary of its partition, so the preferred set follows the routes soon.</summary>
    private const long BalancedPartitionsTtlMs = 1_000;

    private const int MaxCachedTopics = 4096;

#if NET10_0_OR_GREATER
    private readonly Lock _gate = new();
#else
    private readonly object _gate = new();
#endif
    private Dictionary<byte, string> _nodes = [];
    private long? _nodesDue;
    private readonly Dictionary<TopicKey, TopicRacks> _topics = [];
    private readonly Dictionary<byte, long> _pausedNodes = [];

    /// <summary>Counts the changes of the read destinations of every topic, so each takes a new value.</summary>
    private ulong _destinations;

    /// <summary>The value of the last change of the node racks, which moves the destinations of every topic.</summary>
    private ulong _nodesDestinations;

    /// <summary>
    ///     Whether the racks of the nodes need a lookup, which the caller then owes. The claim lasts
    ///     <see cref="RACKS_TTL_MS" />, so concurrent callers do not all ask.
    /// </summary>
    internal bool ClaimNodes(long now)
    {
        lock (_gate)
        {
            return Claim(ref _nodesDue, now);
        }
    }

    internal void SetNodes(Dictionary<byte, string> nodes)
    {
        lock (_gate)
        {
            if (nodes.Count != _nodes.Count || nodes.Any(node =>
                    !_nodes.TryGetValue(node.Key, out var rack) || rack != node.Value))
            {
                _nodesDestinations = ++_destinations;
            }
            _nodes = nodes;
            foreach (var topic in _topics.Values)
            {
                topic.Balanced = null;
            }
        }
    }

    /// <summary>
    ///     Keeps the racks of the nodes after a failed lookup, and hands the next one out after
    ///     <see cref="RACKS_RETRY_MS" />.
    /// </summary>
    internal void RetryNodes(long now)
    {
        lock (_gate)
        {
            _nodesDue = now + RACKS_RETRY_MS;
        }
    }

    /// <summary>
    ///     Drops the claim of a lookup of the node racks that its caller abandoned, so the next caller takes it.
    /// </summary>
    internal void ReleaseNodes()
    {
        lock (_gate)
        {
            _nodesDue = null;
        }
    }

    /// <summary>Whether any node sits in <paramref name="rack" />.</summary>
    internal bool HasRack(string rack)
    {
        lock (_gate)
        {
            return _nodes.ContainsValue(rack);
        }
    }

    /// <summary>Whether the in-sync replicas of the topic need a lookup, as <see cref="ClaimNodes" />.</summary>
    internal bool ClaimTopic(TopicKey key, long now)
    {
        lock (_gate)
        {
            var topic = Topic(key);
            return Claim(ref topic.InSyncDue, now);
        }
    }

    internal void SetTopic(TopicKey key, Dictionary<uint, IReadOnlyList<byte>> inSync)
    {
        lock (_gate)
        {
            var topic = Topic(key);
            if (inSync.Count != topic.InSync.Count || inSync.Any(partition =>
                    !topic.InSync.TryGetValue(partition.Key, out var members)
                    || !members.SequenceEqual(partition.Value)))
            {
                topic.Destinations = ++_destinations;
            }
            topic.InSync = inSync;
        }
    }

    /// <summary>
    ///     A value that changes whenever the node that reads a partition of the topic may have changed: when a lookup
    ///     stores other node racks or other in-sync replicas of the topic, and when the targets of one fetch no longer
    ///     share the node that reads them. A reader that grouped its partitions by that node groups them again once
    ///     it changed.
    /// </summary>
    internal ulong DestinationsGeneration(TopicKey key)
    {
        lock (_gate)
        {
            return _topics.TryGetValue(key, out var topic)
                ? Math.Max(_nodesDestinations, topic.Destinations)
                : _nodesDestinations;
        }
    }

    /// <summary>Keeps the in-sync replicas of the topic after a failed lookup, as <see cref="RetryNodes" />.</summary>
    internal void RetryTopic(TopicKey key, long now)
    {
        lock (_gate)
        {
            Topic(key).InSyncDue = now + RACKS_RETRY_MS;
        }
    }

    /// <summary>
    ///     Drops the claim of an abandoned lookup of the in-sync replicas, as <see cref="ReleaseNodes" />.
    /// </summary>
    internal void ReleaseTopic(TopicKey key)
    {
        lock (_gate)
        {
            Topic(key).InSyncDue = null;
        }
    }

    /// <summary>
    ///     The node that a read of each partition goes to, in place of its primary in <paramref name="nodes" />: the
    ///     primary when it is in <paramref name="rack" />, else an in-sync replica in the rack that is not paused,
    ///     else the primary. The partitions of one primary spread over the replicas in the rack by partition id.
    /// </summary>
    internal void ReadNodes(string rack, TopicKey key, IReadOnlyList<uint> partitions, byte[] nodes, long now)
    {
        lock (_gate)
        {
            _topics.TryGetValue(key, out var topic);
            for (var index = 0; index < partitions.Count; index++)
            {
                nodes[index] = ReadNode(rack, topic, partitions[index], nodes[index], now);
            }
        }
    }

    /// <summary>
    ///     The node that reads every one of <paramref name="partitions" />, whose primaries are
    ///     <paramref name="primaries" />, or null when they read on their primaries or on more than one node. Targets
    ///     that no longer share one node, such as a group of a reader after one of its partitions lost its replica in
    ///     the rack or a pause started or ended, move the <see cref="DestinationsGeneration" /> of the topic, so the
    ///     reader groups them again.
    /// </summary>
    internal byte? SharedReadNode(string rack, TopicKey key, IReadOnlyList<uint> partitions, byte[] primaries,
        long now)
    {
        lock (_gate)
        {
            _topics.TryGetValue(key, out var topic);
            byte? shared = null;
            var offPrimary = false;
            for (var index = 0; index < partitions.Count; index++)
            {
                var node = ReadNode(rack, topic, partitions[index], primaries[index], now);
                if (shared is { } reader && reader != node)
                {
                    Topic(key).Destinations = ++_destinations;
                    return null;
                }
                shared = node;
                offPrimary |= node != primaries[index];
            }
            return offPrimary ? shared : null;
        }
    }

    internal void PauseNode(byte node, long now)
    {
        lock (_gate)
        {
            foreach (var (paused, until) in _pausedNodes.ToArray())
            {
                if (now >= until)
                {
                    _pausedNodes.Remove(paused);
                }
            }
            _pausedNodes[node] = now + REPLICA_READ_PAUSE_MS;
        }
    }

    internal void PausePartitions(TopicKey key, IEnumerable<uint> partitions, long now)
    {
        lock (_gate)
        {
            var topic = Topic(key);
            foreach (var (partition, until) in topic.Paused.ToArray())
            {
                if (now >= until)
                {
                    topic.Paused.Remove(partition);
                }
            }
            foreach (var partition in partitions)
            {
                topic.Paused[partition] = now + REPLICA_READ_PAUSE_MS;
            }
        }
    }

    /// <summary>
    ///     The partitions of a topic of <paramref name="count" /> that a balanced send prefers, as
    ///     <see cref="PreferredPartitions" /> picks them from the usable cached primaries that
    ///     <paramref name="routeOf" /> names, with the time its primary was last confirmed. A primary confirmed
    ///     longer than <see cref="RACKS_TTL_MS" /> ago counts as unknown, so a send learns it again, also when its
    ///     partition moved into the rack. Recomputed at most every second once every primary is known.
    /// </summary>
    internal uint[] BalancedPartitions(string rack, TopicKey key, uint count, long now,
        Func<uint, (byte Primary, long ConfirmedAt)?> routeOf)
    {
        lock (_gate)
        {
            if (_topics.TryGetValue(key, out var cached) && cached.Balanced is { } balanced
                && balanced.Count == count && now < balanced.Due)
            {
                return balanced.Partitions;
            }
            var (partitions, everyPrimaryKnown) = PreferredPartitions(count,
                partition => routeOf(partition) is { } route && now - route.ConfirmedAt <= RACKS_TTL_MS
                    ? InRack(route.Primary, rack)
                    : null);
            // While the sends still learn primaries, each one changes the choice.
            if (everyPrimaryKnown)
            {
                Topic(key).Balanced = new BalancedSet(count, now + BalancedPartitionsTtlMs, partitions);
            }
            return partitions;
        }
    }

    /// <summary>
    ///     The partitions below <paramref name="count" /> that a balanced send prefers, and whether every primary was
    ///     known: those that <paramref name="inRack" /> places in the rack, and those whose primary is not known yet,
    ///     so that a send learns it. None when no known primary is in the rack, so the sends spread over every
    ///     partition.
    /// </summary>
    internal static (uint[] Partitions, bool EveryPrimaryKnown) PreferredPartitions(uint count,
        Func<uint, bool?> inRack)
    {
        var preferred = new List<uint>();
        var local = false;
        var known = true;
        for (var partition = 0u; partition < count; partition++)
        {
            switch (inRack(partition))
            {
                case true:
                    local = true;
                    preferred.Add(partition);
                    break;
                case null:
                    known = false;
                    preferred.Add(partition);
                    break;
            }
        }
        return (local ? [.. preferred] : [], known);
    }

    private byte ReadNode(string rack, TopicRacks? topic, uint partition, byte primary, long now)
    {
        if (topic is null || InRack(primary, rack)
            || topic.Paused.TryGetValue(partition, out var until) && now < until
            || !topic.InSync.TryGetValue(partition, out var members))
        {
            return primary;
        }
        var count = 0u;
        for (var index = 0; index < members.Count; index++)
        {
            if (IsLocalReplica(members[index], primary, rack, now))
            {
                count++;
            }
        }
        if (count == 0)
        {
            return primary;
        }
        var pick = partition % count;
        for (var index = 0; index < members.Count; index++)
        {
            if (!IsLocalReplica(members[index], primary, rack, now))
            {
                continue;
            }
            if (pick == 0)
            {
                return members[index];
            }
            pick--;
        }
        return primary;
    }

    private bool IsLocalReplica(byte node, byte primary, string rack, long now) =>
        node != primary && InRack(node, rack) && !(_pausedNodes.TryGetValue(node, out var paused) && now < paused);

    private bool InRack(byte node, string rack) => _nodes.TryGetValue(node, out var nodeRack) && nodeRack == rack;

    private TopicRacks Topic(TopicKey key)
    {
        if (_topics.TryGetValue(key, out var topic))
        {
            return topic;
        }
        if (_topics.Count >= MaxCachedTopics)
        {
            _topics.Remove(_topics.Keys.First());
        }
        topic = new TopicRacks();
        _topics[key] = topic;
        return topic;
    }

    /// <summary>Takes the due lookup of <paramref name="due" />, which is then due again after the TTL.</summary>
    private static bool Claim(ref long? due, long now)
    {
        if (due is { } next && now < next)
        {
            return false;
        }
        due = now + RACKS_TTL_MS;
        return true;
    }

    private sealed class TopicRacks
    {
        internal Dictionary<uint, IReadOnlyList<byte>> InSync = [];
        internal long? InSyncDue;
        internal readonly Dictionary<uint, long> Paused = [];
        internal BalancedSet? Balanced;
        internal ulong Destinations;
    }

    private sealed record BalancedSet(uint Count, long Due, uint[] Partitions);
}
