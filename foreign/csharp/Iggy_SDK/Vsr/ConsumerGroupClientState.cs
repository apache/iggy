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

using Apache.Iggy.Contracts;

namespace Apache.Iggy.Vsr;

/// <summary>
///     Per-connection cache of consumer-group assignments, topic partition counts and send contexts, mirroring
///     <c>core/common/src/consumer_group_client_state.rs</c>. The client resolves group polls and
///     balanced / message-key produce locally. The cursors have to survive
///     across calls, which is why this lives on the long-lived transport rather than on a request.
/// </summary>
internal sealed class ConsumerGroupClientState
{
    private readonly Dictionary<GroupKey, GroupAssignment> _assignments = [];
    private readonly Dictionary<TopicKey, int> _balancedCursors = [];
#if NET10_0_OR_GREATER
    private readonly Lock _gate = new();
#else
    private readonly object _gate = new();
#endif
    private readonly Dictionary<GroupKey, GroupIdentifiers> _joinedGroups = [];
    private readonly Dictionary<TopicKey, CachedPartitionCount> _partitionCounts = [];
    private readonly Dictionary<TopicKey, (ulong MetadataOp, uint Count)> _partitionCountFloors = [];
    private readonly Dictionary<TopicKey, Dictionary<uint, PartitionContext>> _sendContexts = [];
    private readonly Dictionary<GroupKey, GroupSync> _syncs = [];

    internal enum SyncApplyOutcome
    {
        Unchanged,
        Changed,
        StaleEpoch,
        Deregistered
    }

    /// <summary>Nothing tells this client when another one resizes a topic, so the count expires on its own.</summary>
    private const long PartitionCountTtlMs = 30_000;

    /// <summary>
    ///     How long a cached assignment is trusted before the next poll asks the coordinator again. A rebalance
    ///     that took a partition away shows up as a fenced poll long before this expires; the periodic re-sync
    ///     catches what fencing cannot, such as a member being handed one more partition, which no poll of its
    ///     own would ever reveal. Matches the Go SDK's <c>assignmentRefreshInterval</c>.
    /// </summary>
    internal static readonly long AssignmentRefreshMs = 5_000;

    /// <summary>
    ///     True when a fresh assignment holding at least one partition is cached for the group. As in the Rust SDK,
    ///     an empty one is synced again on every poll: a join returns before the member owns anything, and it gets
    ///     each partition only once that partition installs it as the owner.
    /// </summary>
    internal bool HasAssignment(GroupKey key)
    {
        return HasAssignment(key, Environment.TickCount64);
    }

    internal bool HasAssignment(GroupKey key, long now)
    {
        lock (_gate)
        {
            return _assignments.TryGetValue(key, out var assignment)
                   && assignment.Partitions.Count > 0
                   && now < assignment.RefreshAt;
        }
    }

    /// <summary>
    ///     Replaces a group's cached assignment, and returns whether its generation or partitions differ from the
    ///     cached one, or none was cached. A generation change is a rebalance, so the round-robin cursor restarts
    ///     rather than carrying an index that meant something else.
    /// </summary>
    internal bool SetAssignment(GroupKey key, ulong generation, IReadOnlyList<uint> partitions)
    {
        lock (_gate)
        {
            return SetAssignmentLocked(key, generation, partitions);
        }
    }

    internal sealed class GroupSync
    {
        internal ulong Generation;
        internal ulong Commit;
    }

    internal GroupSync GroupSyncEpoch(GroupKey key)
    {
        lock (_gate)
        {
            if (!_syncs.TryGetValue(key, out var sync))
            {
                _syncs[key] = sync = new GroupSync();
            }

            return sync;
        }
    }

    internal void InvalidateAssignments(Identifier stream, Identifier? topic = null)
    {
        lock (_gate)
        {
            foreach (var key in _syncs.Keys.Where(key => key.BelongsTo(stream, topic)).ToArray())
            {
                InvalidateAssignment(key);
            }
        }
    }

    internal SyncApplyOutcome TryApplySyncAssignment(GroupKey key, Identifier streamId, Identifier topicId,
        Identifier groupId, GroupSync sync, ulong commit, SyncConsumerGroupAssignment? assignment)
    {
        lock (_gate)
        {
            if (!_syncs.TryGetValue(key, out var current) || !ReferenceEquals(sync, current)
                || commit < sync.Commit || assignment is { } candidate && candidate.Generation < sync.Generation)
            {
                return SyncApplyOutcome.StaleEpoch;
            }

            if (assignment is not { } member)
            {
                DeregisterGroup(key);
                return SyncApplyOutcome.Deregistered;
            }

            sync.Commit = commit;
            sync.Generation = member.Generation;
            _joinedGroups[key] = new GroupIdentifiers(streamId, topicId, groupId);
            return SetAssignmentLocked(key, member.Generation, member.Partitions)
                ? SyncApplyOutcome.Changed
                : SyncApplyOutcome.Unchanged;
        }
    }

    private bool SetAssignmentLocked(GroupKey key, ulong generation, IReadOnlyList<uint> partitions)
    {
        var changed = !_assignments.TryGetValue(key, out var assignment)
                      || assignment.Generation != generation || !assignment.Partitions.SequenceEqual(partitions);
        if (assignment is null)
        {
            assignment = new GroupAssignment();
            _assignments[key] = assignment;
        }

        if (assignment.Generation != generation)
        {
            assignment.Cursor = 0;
        }

        assignment.Generation = generation;
        assignment.Partitions = partitions;
        assignment.RefreshAt = Environment.TickCount64 + AssignmentRefreshMs;
        return changed;
    }

    internal void InvalidateAssignment(GroupKey key)
    {
        lock (_gate)
        {
            _assignments.Remove(key);
            _syncs.Remove(key);
        }
    }

    /// <summary>
    ///     Makes the next poll or assignment read sync first, but keeps the cached assignment for
    ///     <see cref="SetAssignment" /> to compare with. Without it, every resync reports a change.
    /// </summary>
    internal void ExpireAssignment(GroupKey key)
    {
        lock (_gate)
        {
            if (_assignments.TryGetValue(key, out var assignment))
            {
                assignment.RefreshAt = long.MinValue;
            }
        }
    }

    /// <summary>
    ///     The next assigned partition for a group poll, advancing the cursor. <c>null</c> when nothing is cached
    ///     or the member holds no partitions.
    /// </summary>
    internal uint? NextGroupPartition(GroupKey key)
    {
        lock (_gate)
        {
            if (!_assignments.TryGetValue(key, out var assignment) || assignment.Partitions.Count == 0)
            {
                return null;
            }

            var index = assignment.Cursor % assignment.Partitions.Count;
            assignment.Cursor = assignment.Cursor == int.MaxValue ? 0 : assignment.Cursor + 1;

            return assignment.Partitions[index];
        }
    }

    /// <summary>
    ///     The assigned partitions of a group, in assignment order, or an empty list when nothing is cached.
    /// </summary>
    internal IReadOnlyList<uint> AssignedPartitions(GroupKey key)
    {
        lock (_gate)
        {
            return _assignments.TryGetValue(key, out var assignment) ? assignment.Partitions : [];
        }
    }

    /// <summary>The next balanced produce partition for a topic, advancing the cursor.</summary>
    internal uint NextBalancedPartition(TopicKey key, uint partitionCount)
    {
        return NextBalancedPartition(key, partitionCount, []);
    }

    /// <summary>
    ///     The next balanced produce partition for a topic among <paramref name="preferred" />, advancing the cursor
    ///     that every balanced pick of the topic shares. Without a preferred partition, the next one of all.
    /// </summary>
    internal uint NextBalancedPartition(TopicKey key, uint partitionCount, IReadOnlyList<uint> preferred)
    {
        if (partitionCount == 0)
        {
            return 0;
        }

        lock (_gate)
        {
            _balancedCursors.TryGetValue(key, out var cursor);
            var partition = preferred.Count == 0
                ? (uint)(cursor % partitionCount)
                : preferred[cursor % preferred.Count];
            _balancedCursors[key] = cursor == int.MaxValue ? 0 : cursor + 1;

            return partition;
        }
    }

    internal uint? PartitionCount(TopicKey key)
    {
        return PartitionCountWithOp(key)?.Count;
    }

    internal (uint Count, ulong MetadataOp)? PartitionCountWithOp(TopicKey key)
    {
        lock (_gate)
        {
            if (!_partitionCounts.TryGetValue(key, out var cached))
            {
                return null;
            }

            if (Environment.TickCount64 >= cached.ExpiresAt)
            {
                _partitionCounts.Remove(key);

                return null;
            }

            return (cached.Count, cached.MetadataOp);
        }
    }

    internal uint SetPartitionCount(TopicKey key, uint partitionCount, ulong? metadataOp = null)
    {
        return SetPartitionCountWithOp(key, partitionCount, metadataOp).Count;
    }

    internal (uint Count, ulong MetadataOp) SetPartitionCountWithOp(TopicKey key, uint partitionCount,
        ulong? metadataOp = null)
    {
        lock (_gate)
        {
            var expiresAt = Environment.TickCount64 + PartitionCountTtlMs;
            if (metadataOp is { } op)
            {
                if (_partitionCountFloors.TryGetValue(key, out var floor) && op < floor.MetadataOp)
                {
                    var effectiveCount = _partitionCounts.TryGetValue(key, out var current)
                        ? current.Count
                        : floor.Count;
                    var effectiveOp = _partitionCounts.TryGetValue(key, out current)
                        ? Math.Max(current.MetadataOp, floor.MetadataOp)
                        : floor.MetadataOp;
                    _partitionCounts[key] = new CachedPartitionCount(effectiveCount, effectiveOp, expiresAt);
                    return (effectiveCount, effectiveOp);
                }

                _partitionCountFloors[key] = (op, partitionCount);
                _partitionCounts[key] = new CachedPartitionCount(partitionCount, op, expiresAt);
                return (partitionCount, op);
            }

            _partitionCounts[key] = new CachedPartitionCount(partitionCount, 0, expiresAt);
            return (partitionCount, 0);
        }
    }

    internal void ClearMetadataAges()
    {
        lock (_gate)
        {
            _partitionCounts.Clear();
            _partitionCountFloors.Clear();
        }
    }

    /// <summary>The context sends to the partition carry, or null when none is cached.</summary>
    internal PartitionContext? SendContext(TopicKey key, uint partitionId)
    {
        lock (_gate)
        {
            return _sendContexts.TryGetValue(key, out var contexts)
                   && contexts.TryGetValue(partitionId, out var context)
                ? context
                : null;
        }
    }

    internal void SetSendContext(TopicKey key, uint partitionId, PartitionContext context)
    {
        lock (_gate)
        {
            if (!_sendContexts.TryGetValue(key, out var contexts))
            {
                contexts = [];
                _sendContexts[key] = contexts;
            }

            contexts[partitionId] = context;
        }
    }

    /// <summary>
    ///     Forgets a topic after a history or partition-not-found refusal, when its contexts and count may be stale.
    /// </summary>
    internal void InvalidateTopic(TopicKey key)
    {
        lock (_gate)
        {
            _partitionCounts.Remove(key);
            _sendContexts.Remove(key);
        }
    }

    /// <summary>
    ///     Forgets every topic after this client deleted a stream or a topic, or created or deleted partitions. The
    ///     same topic can be cached under its name and under its numeric id, so the whole cache goes. Changes made
    ///     by anyone else are covered by <see cref="PartitionCountTtlMs" /> and by the status 87 a stale send
    ///     context gets.
    /// </summary>
    internal void InvalidateTopicDiscovery(bool clearFloors = false)
    {
        lock (_gate)
        {
            _partitionCounts.Clear();
            _sendContexts.Clear();
            if (clearFloors)
            {
                _partitionCountFloors.Clear();
            }
        }
    }

    /// <summary>Records a joined group's identifiers so a later refresh can rebuild its sync request.</summary>
    internal void RegisterGroup(GroupKey key, Identifier streamId, Identifier topicId, Identifier groupId)
    {
        lock (_gate)
        {
            _joinedGroups[key] = new GroupIdentifiers(streamId, topicId, groupId);
        }
    }

    internal void DeregisterGroup(GroupKey key)
    {
        lock (_gate)
        {
            _joinedGroups.Remove(key);
            _assignments.Remove(key);
            _syncs.Remove(key);
        }
    }

    /// <summary>
    ///     True when the last assignment sync saw this client as a member. A member mid-rebalance, or one holding
    ///     zero partitions, is still registered, so this asks a different question than
    ///     <see cref="HasAssignment(GroupKey)" />.
    /// </summary>
    internal bool IsRegistered(GroupKey key)
    {
        lock (_gate)
        {
            return _joinedGroups.ContainsKey(key);
        }
    }

    internal IReadOnlyList<GroupIdentifiers> RegisteredGroups()
    {
        lock (_gate)
        {
            return _joinedGroups.Count == 0 ? [] : [.. _joinedGroups.Values];
        }
    }

    /// <summary>
    ///     Drops what a consensus session owns. The assignments are fenced by a generation the coordinator tracks
    ///     per session, so carrying them across a reset would fence every poll, and membership has to be re-synced
    ///     before it can be trusted again. The balanced cursors and the cached partition counts stay: they belong
    ///     to a topic, not to a session, and clearing them restarts the produce round-robin at partition 0 and
    ///     costs a metadata round trip per topic on every reconnect.
    /// </summary>
    internal void ClearSessionScoped()
    {
        lock (_gate)
        {
            _assignments.Clear();
            _joinedGroups.Clear();
            _syncs.Clear();
        }
    }

    internal readonly record struct GroupIdentifiers(Identifier StreamId, Identifier TopicId, Identifier GroupId);

    private readonly record struct CachedPartitionCount(uint Count, ulong MetadataOp, long ExpiresAt);

    private sealed class GroupAssignment
    {
        internal IReadOnlyList<uint> Partitions { get; set; } = [];
        internal ulong Generation { get; set; }
        internal int Cursor { get; set; }
        internal long RefreshAt { get; set; }
    }
}

/// <summary>
///     Cache key for a topic. The identifier kind is part of the key because a stream named "1" and the stream
///     with id 1 are different streams that share a rendering. Identifiers are compared by their wire bytes:
///     <see cref="Identifier" /> compares its value array by reference, and every call site builds a fresh one.
/// </summary>
internal readonly struct TopicKey(Identifier streamId, Identifier topicId) : IEquatable<TopicKey>
{
    private Identifier StreamId { get; } = streamId;
    private Identifier TopicId { get; } = topicId;

    internal bool BelongsTo(Identifier stream, Identifier? topic) =>
        IdentifierKey.Equal(StreamId, stream) && (topic is null || IdentifierKey.Equal(TopicId, topic.Value));

    public bool Equals(TopicKey other)
    {
        return IdentifierKey.Equal(StreamId, other.StreamId) && IdentifierKey.Equal(TopicId, other.TopicId);
    }

    public override bool Equals(object? obj)
    {
        return obj is TopicKey other && Equals(other);
    }

    public override int GetHashCode()
    {
        return HashCode.Combine(IdentifierKey.Hash(StreamId), IdentifierKey.Hash(TopicId));
    }

    public override string ToString()
    {
        return $"{StreamId}|{TopicId}";
    }
}

/// <summary>Cache key for a consumer group on a topic.</summary>
internal readonly struct GroupKey(Identifier streamId, Identifier topicId, Identifier groupId) : IEquatable<GroupKey>
{
    private TopicKey Topic { get; } = new(streamId, topicId);
    private Identifier GroupId { get; } = groupId;

    internal bool BelongsTo(Identifier stream, Identifier? topic) => Topic.BelongsTo(stream, topic);

    public bool Equals(GroupKey other)
    {
        return Topic.Equals(other.Topic) && IdentifierKey.Equal(GroupId, other.GroupId);
    }

    public override bool Equals(object? obj)
    {
        return obj is GroupKey other && Equals(other);
    }

    public override int GetHashCode()
    {
        return HashCode.Combine(Topic.GetHashCode(), IdentifierKey.Hash(GroupId));
    }

    public override string ToString()
    {
        return $"{Topic}|{GroupId}";
    }
}

internal static class IdentifierKey
{
    internal static bool Equal(Identifier first, Identifier second)
    {
        return first.Kind == second.Kind && first.Value.AsSpan().SequenceEqual(second.Value);
    }

    internal static int Hash(Identifier identifier)
    {
        var hash = new HashCode();
        hash.Add((byte)identifier.Kind);
        hash.AddBytes(identifier.Value);

        return hash.ToHashCode();
    }
}
