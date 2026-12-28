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

using System.Buffers;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Utils;

namespace Apache.Iggy.Vsr;

/// <summary>
///     A partition has two lanes. Sends take its mutation lane, and polls that move a consumer take its progress lane,
///     so a poll that waits on the server never delays a send. Offset stores and deletes take both, and a fetch that
///     moves a consumer takes the progress lanes of all its partitions.
/// </summary>
internal readonly record struct MutationLane(ulong Incarnation, uint PartitionId, bool Progress = false)
{
    internal static MutationLane Metadata => default;
}

/// <summary>
///     One client-wide mutation budget and FIFO lane table. Retention keeps the original reservation;
///     queue references keep bytes charged until the writer releases them, even after abandon or reset.
///     The outcomes that the last replays proved stay readable, also after a reset, because request ids never
///     repeat within a client. A waiter keeps its place while <paramref name="signInRecovery" /> returns the
///     running recovery that signs in again, and enters under the session that continues its own.
/// </summary>
/// <remarks>
///     Only the first waiter of a free lane takes budget, and the waiters take it in the order they queued for it,
///     so a release wakes only a waiter it can admit. Restarts take bytes ahead of the enters, because a restart
///     keeps its slot and an enter can wait for exactly that slot. An admission reserves its budget and request id
///     under the gate and builds its frame outside it. A failed build, a cancellation or a session change in
///     between gives the reservation back, so no request id is kept without a frame.
/// </remarks>
internal sealed class MutationLanes(ConsensusSession session, IggyClientConfigurator configuration,
    Func<Task?>? signInRecovery = null)
{
    private sealed class Waiter(MutationLane[] lanes, int size, bool retainable, bool restart, bool commits = false)
    {
        internal readonly MutationLane[] Lanes = lanes;
        internal readonly LinkedListNode<Waiter>?[] LaneNodes = new LinkedListNode<Waiter>?[lanes.Length];
        internal readonly int Size = size;
        internal readonly bool Retainable = retainable;
        internal readonly bool Restart = restart;
        internal readonly bool Commits = commits;
        internal LinkedListNode<Waiter>? BudgetNode;
        private TaskCompletionSource? _signal;

        // Armed under the gate after a failed admission check, so a wake that comes later reaches the wait.
        internal Task Arm()
        {
            _signal = NewSignal();
            return _signal.Task;
        }

        internal void Wake() => _signal?.TrySetResult();
    }

    private readonly int _maxOperations = ValidateLimits(configuration).MaxPendingOperations;
    private readonly long _maxBytes = configuration.MaxPendingOperationBytes;
    private readonly object _gate = new();
    private readonly Dictionary<MutationLane, LinkedList<Waiter>> _laneWaiters = [];
    private readonly LinkedList<Waiter> _restartWaiters = new();
    private readonly LinkedList<Waiter> _budgetWaiters = new();
    private readonly Dictionary<MutationLane, ClientOperation> _lanes = [];
    private readonly Dictionary<ulong, ClientOperation> _operations = [];
    private readonly Dictionary<ulong, FetchProgress> _fetchProgress = [];
    private readonly Dictionary<MutationLane, FetchProgress> _blockedProgress = [];
    private readonly Queue<(ulong OperationId, IggyInvalidStatusCodeException? Rejection)> _proved = new();
    private int _admitted;
    private long _bytes;
    private int _fetchAdmitted;
    private long _fetchBytes;

    /// <summary>Rejects pending limits that admit no mutation, so the client factory can fail before construction.</summary>
    internal static IggyClientConfigurator ValidateLimits(IggyClientConfigurator configuration)
    {
        if (configuration.MaxPendingOperations <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(IggyClientConfigurator.MaxPendingOperations),
                configuration.MaxPendingOperations, "MaxPendingOperations must be greater than 0.");
        }

        if (configuration.MaxPendingOperationBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(IggyClientConfigurator.MaxPendingOperationBytes),
                configuration.MaxPendingOperationBytes, "MaxPendingOperationBytes must be greater than 0.");
        }

        return configuration;
    }

    /// <summary>The waiters whose lane is free and that wait for an operation slot or for bytes.</summary>
    internal int BudgetWaiterCount
    {
        get
        {
            lock (_gate)
            {
                return _budgetWaiters.Count;
            }
        }
    }

    /// <summary>The operations that hold a request identity, sent or not.</summary>
    internal int OperationCount
    {
        get
        {
            lock (_gate)
            {
                return _operations.Count;
            }
        }
    }

    internal ValueTask<ClientOperation> EnterAsync(MutationLane lane, int code, ReadOnlyMemory<byte> body,
        PartitionContext context, bool retainable, ulong generation, CancellationToken token,
        PooledFrameBuffer? preFramed = null)
    {
        if (ProgressLaneOf(lane, code) is { } progress)
        {
            return new ValueTask<ClientOperation>(EnterContendedAsync([progress, lane], code, body, context,
                retainable, generation, token, preFramed));
        }

        if (preFramed is not null || body.IsEmpty || MemoryMarshal.TryGetArray(body, out _))
        {
            try
            {
                var commits = code is CommandCodes.POLL_MESSAGES_CODE or CommandCodes.POLL_MESSAGES_DEFERRED_CODE
                    or CommandCodes.FETCH_MESSAGES_CODE && TcpContracts.ReadAutoCommits(code, body.Span);
                var size = FrameSize(body, retainable || commits);
                if (TryEnterUncontended(lane, code, body, context, retainable, commits, size, generation, token,
                        preFramed, out var fast))
                {
                    return ValueTask.FromResult(fast);
                }
            }
            catch (Exception error)
            {
                return ValueTask.FromException<ClientOperation>(error);
            }
        }

        return new ValueTask<ClientOperation>(EnterContendedAsync([lane], code, body, context, retainable,
            generation, token, preFramed));
    }

    /// <summary>
    ///     Enters every lane of <paramref name="lanes" /> in the given order. A waiter joins the queue of a lane only
    ///     once it heads the free lanes before it, so callers that list shared lanes in one order never deadlock.
    /// </summary>
    internal ValueTask<ClientOperation> EnterAsync(MutationLane[] lanes, int code, ReadOnlyMemory<byte> body,
        PartitionContext context, bool retainable, ulong generation, CancellationToken token,
        PooledFrameBuffer? preFramed = null)
    {
        return new ValueTask<ClientOperation>(EnterContendedAsync(lanes, code, body, context, retainable, generation,
            token, preFramed));
    }

    private bool TryEnterUncontended(MutationLane lane, int code, ReadOnlyMemory<byte> body, PartitionContext context,
        bool retainable, bool commits, int size, ulong generation, CancellationToken token,
        PooledFrameBuffer? preFramed, out ClientOperation operation)
    {
        operation = null!;
        SessionFrame identity;
        ulong admission;
        lock (_gate)
        {
            token.ThrowIfCancellationRequested();
            if (code != CommandCodes.GET_CONSUMER_OFFSET_CODE && _blockedProgress.TryGetValue(lane, out var blocked))
            {
                throw new VsrPartitionLaneBlockedException(blocked.OperationId, lane.PartitionId);
            }
            if (_lanes.TryGetValue(lane, out var active))
            {
                if (active.Retained)
                {
                    throw code == CommandCodes.FETCH_MESSAGES_CODE
                        ? new VsrLaneBlockedException(active.Identity.RequestId, lane.PartitionId)
                        : new VsrLaneBlockedException(active.Identity.RequestId);
                }
                return false;
            }
            if (_laneWaiters.ContainsKey(lane))
            {
                return false;
            }
            if (AdmissionGeneration(generation, out _) is not { } admittedGen)
            {
                return false;
            }
            if (commits)
            {
                if (_fetchAdmitted >= _maxOperations || size > _maxBytes - _fetchBytes)
                {
                    throw VsrError.Exception(VsrError.TRANSIENT_NOT_ACCEPTED,
                        "Committing fetch recovery capacity is full.");
                }
            }
            if (retainable)
            {
                if (_restartWaiters.Count > 0 || _budgetWaiters.Count > 0
                    || size > _maxBytes - _bytes || _admitted >= _maxOperations)
                {
                    return false;
                }
            }
            identity = session.Resolve(VsrOperations.ForCode(code));
            admission = admittedGen;
            if (commits)
            {
                _fetchAdmitted++;
                _fetchBytes += size;
            }
            if (retainable)
            {
                _bytes += size;
                _admitted++;
            }
            try
            {
                var frame = BuildFrame(code, body, context, identity, size, retainable, preFramed);
                var lanes = new[] { lane };
                operation = new ClientOperation(lanes, code, identity, context, admission, frame, retainable,
                    commits ? new FetchProgress(identity.RequestId, lanes, size) : null);
                _lanes.Add(lane, operation);
                _operations.Add(identity.RequestId, operation);
                if (operation.FetchProgress is { } fetch)
                {
                    _fetchProgress.Add(fetch.OperationId, fetch);
                }
                return true;
            }
            catch
            {
                if (commits)
                {
                    _fetchAdmitted--;
                    _fetchBytes -= size;
                }
                if (retainable)
                {
                    _bytes -= size;
                    _admitted--;
                    WakeBudget();
                }
                throw;
            }
        }
    }

    private async Task<ClientOperation> EnterContendedAsync(MutationLane[] lanes, int code, ReadOnlyMemory<byte> body,
        PartitionContext context, bool retainable, ulong generation, CancellationToken token,
        PooledFrameBuffer? preFramed = null)
    {
        var commits = code is CommandCodes.POLL_MESSAGES_CODE or CommandCodes.POLL_MESSAGES_DEFERRED_CODE
            or CommandCodes.FETCH_MESSAGES_CODE && TcpContracts.ReadAutoCommits(code, body.Span);
        var waiter = new Waiter(lanes, FrameSize(body, retainable || commits), retainable, restart: false, commits);
        try
        {
            while (true)
            {
                Task changed;
                Task? recovery;
                SessionFrame? identity = null;
                lock (_gate)
                {
                    waiter.LaneNodes[0] ??= JoinLane(lanes[0], waiter);
                    token.ThrowIfCancellationRequested();
                    if (AdmissionGeneration(generation, out recovery) is { } admission)
                    {
                        generation = admission;
                        if (IsTurn(waiter, code))
                        {
                            identity = TryReserve(waiter, code);
                        }
                    }
                    changed = identity is null ? waiter.Arm() : Task.CompletedTask;
                }
                if (identity is { } reserved)
                {
                    var operation = Build(waiter, code, body, context, generation, reserved, preFramed);
                    lock (_gate)
                    {
                        if (Keep(waiter, operation, token))
                        {
                            foreach (var held in lanes)
                            {
                                _lanes.Add(held, operation);
                            }
                            _operations.Add(reserved.RequestId, operation);
                            if (operation.FetchProgress is { } fetch)
                            {
                                _fetchProgress.Add(fetch.OperationId, fetch);
                            }
                            Leave(waiter);
                            return operation;
                        }
                    }
                    operation.ReleaseRegistryFrame();
                    preFramed = null;
                    continue;
                }
                await WaitForChangeAsync(changed, recovery, token);
            }
        }
        catch
        {
            lock (_gate)
            {
                Leave(waiter);
            }
            throw;
        }
    }

    internal void ThrowIfRetained(MutationLane lane)
    {
        lock (_gate)
        {
            if (_lanes.TryGetValue(lane, out var operation) && operation.Retained)
            {
                throw new VsrLaneBlockedException(operation.Identity.RequestId);
            }
        }
    }

    // The caller detaches its lifetime registration and frame alias, and supplies a body independent of the old frame.
    // Queued writers keep the old bytes charged until their aliases are released. The new identity comes from the
    // session that continues the one the previous operation was created under.
    internal async Task<ClientOperation> RestartAsync(ClientOperation previous, ReadOnlyMemory<byte> body,
        CancellationToken token)
    {
        var waiter = new Waiter(previous.Lanes, FrameSize(body, previous.Retainable), previous.Retainable,
            restart: true, previous.FetchProgress is not null);
        lock (_gate)
        {
            if (!Owns(previous))
            {
                throw session.Ended(previous.Generation)
                    ?? new VsrOperationNotRetainedException(previous.Identity.RequestId);
            }
            if (previous.Uncertain || previous.Retained)
            {
                throw new InvalidOperationException("An uncertain operation must keep its original request identity.");
            }
        }
        previous.CancelLifetime();
        previous.ReleaseRegistryFrame();
        try
        {
            while (true)
            {
                Task changed;
                Task? recovery;
                ulong? admission;
                SessionFrame? identity = null;
                lock (_gate)
                {
                    token.ThrowIfCancellationRequested();
                    admission = AdmissionGeneration(previous.Generation, out recovery);
                    if (!Owns(previous))
                    {
                        throw new VsrOperationNotRetainedException(previous.Identity.RequestId);
                    }
                    if (admission is not null)
                    {
                        identity = TryReserve(waiter, previous.Code);
                    }
                    changed = identity is null ? waiter.Arm() : Task.CompletedTask;
                }
                if (identity is { } reserved && admission is { } generation)
                {
                    var operation = Build(waiter, previous.Code, body, previous.Context, generation, reserved);
                    lock (_gate)
                    {
                        if (Keep(waiter, operation, token))
                        {
                            if (!Owns(previous))
                            {
                                Unreserve(waiter);
                                operation.ReleaseRegistryFrame();
                                throw new VsrOperationNotRetainedException(previous.Identity.RequestId);
                            }
                            _operations.Remove(previous.Identity.RequestId);
                            _operations.Add(reserved.RequestId, operation);
                            if (operation.FetchProgress is { } fetch)
                            {
                                _fetchProgress.Remove(previous.Identity.RequestId);
                                _fetchProgress.Add(fetch.OperationId, fetch);
                            }
                            foreach (var held in previous.Lanes)
                            {
                                _lanes[held] = operation;
                            }
                            return operation;
                        }
                    }
                    operation.ReleaseRegistryFrame();
                    continue;
                }
                await WaitForChangeAsync(changed, recovery, token);
            }
        }
        catch
        {
            lock (_gate)
            {
                Leave(waiter);
            }
            throw;
        }
    }

    internal ClientOperation Retained(ulong operationId)
    {
        lock (_gate)
        {
            return _operations.TryGetValue(operationId, out var operation) && operation.Retained
                ? operation : throw new VsrOperationNotRetainedException(operationId);
        }
    }

    internal ClientOperation? AcquireRetained(ulong operationId)
    {
        lock (_gate)
        {
            ThrowIfFetchRetained(operationId);
            if (!_operations.TryGetValue(operationId, out var operation) || !operation.Retained)
            {
                return null;
            }
            operation.Frame.Acquire();
            return operation;
        }
    }

    /// <summary>
    ///     Returns when a replay proved that the operation committed and throws the committed rejection it proved.
    ///     Without a kept outcome it throws <see cref="VsrOperationNotRetainedException" />.
    /// </summary>
    internal void RepeatProvedOutcome(ulong operationId)
    {
        lock (_gate)
        {
            foreach (var (proved, rejection) in _proved)
            {
                if (proved == operationId)
                {
                    if (rejection is not null)
                    {
                        ExceptionDispatchInfo.Throw(rejection);
                    }
                    return;
                }
            }
        }
        throw new VsrOperationNotRetainedException(operationId);
    }

    internal void Acquire(ClientOperation operation)
    {
        lock (_gate)
        {
            if (!Owns(operation))
            {
                throw new VsrOperationNotRetainedException(operation.Identity.RequestId);
            }
            operation.Frame.Acquire();
        }
    }

    internal bool Owns(ClientOperation operation)
    {
        lock (_gate)
        {
            return _operations.TryGetValue(operation.Identity.RequestId, out var active) && ReferenceEquals(active, operation);
        }
    }

    internal void Retain(ClientOperation operation)
    {
        lock (_gate)
        {
            // A replay keeps the state it has, which an abandon can have dropped. An operation of a replaced session
            // can never replay, so it must not block the lane of the new one.
            if (operation.Retainable && !operation.Replaying && Owns(operation)
                && operation.Generation == session.Generation)
            {
                operation.Retained = true;
                WakeLanes(operation);
            }
        }
    }

    internal void RetainFetch(ClientOperation operation, IReadOnlySet<uint>? partitions = null)
    {
        lock (_gate)
        {
            if (operation.FetchProgress is not { } fetch || !_fetchProgress.ContainsKey(fetch.OperationId))
            {
                return;
            }
            fetch.Retained = true;
            foreach (var lane in fetch.Lanes)
            {
                if (partitions is null || partitions.Contains(lane.PartitionId))
                {
                    _blockedProgress[lane] = fetch;
                    if (_laneWaiters.TryGetValue(lane, out var waiters))
                    {
                        foreach (var waiter in waiters)
                        {
                            waiter.Wake();
                        }
                    }
                }
            }
        }
    }

    /// <summary>
    ///     Starts the replay of a retained operation. Returns false when it is no longer retained: another replay
    ///     proved it, or an abandon or a reset dropped it.
    /// </summary>
    internal bool BeginReplay(ClientOperation operation)
    {
        lock (_gate)
        {
            if (!operation.Retained || !Owns(operation))
            {
                return false;
            }
            operation.Replaying = true;
            return true;
        }
    }

    /// <summary>Ends a replay. An abandon during the replay left the lane to it until now.</summary>
    internal void EndReplay(ClientOperation operation)
    {
        bool abandoned;
        lock (_gate)
        {
            operation.Replaying = false;
            abandoned = !operation.Retained;
        }
        if (abandoned)
        {
            Complete(operation);
        }
    }

    /// <summary>
    ///     Drops the retained operation, whose outcome stays unknown, and frees its operation slot. A running replay
    ///     keeps the lane and the frame until it ends, so no later mutation of the lane is sent while the replay runs.
    /// </summary>
    internal void Abandon(ulong operationId)
    {
        ClientOperation operation;
        lock (_gate)
        {
            if (_fetchProgress.TryGetValue(operationId, out var fetch) && fetch.Retained)
            {
                ReleaseFetch(fetch);
                return;
            }
            operation = Retained(operationId);
            operation.Retained = false;
            if (operation.Replaying)
            {
                ReleaseSlot(operation);
                return;
            }
        }
        Complete(operation);
    }

    /// <summary>
    ///     Completes a replay that proved the outcome. The outcome is kept before the release, so a resolve that no
    ///     longer finds the operation finds the outcome. It is kept also when an abandon came during the replay, or
    ///     a reset already released the operation.
    /// </summary>
    internal void Prove(ClientOperation operation, IggyInvalidStatusCodeException? rejection)
    {
        lock (_gate)
        {
            if (_proved.Count == _maxOperations)
            {
                _proved.Dequeue();
            }
            _proved.Enqueue((operation.Identity.RequestId, rejection));
        }
        Complete(operation);
    }

    internal void Complete(ClientOperation operation)
    {
        lock (_gate)
        {
            if (!Owns(operation))
            {
                return;
            }
            _operations.Remove(operation.Identity.RequestId);
            foreach (var held in operation.Lanes)
            {
                _lanes.Remove(held);
            }
            ReleaseSlot(operation);
            if (operation.FetchProgress is { Retained: false } fetch)
            {
                ReleaseFetch(fetch);
            }
            WakeLanes(operation);
        }
        operation.CancelLifetime();
        operation.ReleaseRegistryFrame();
    }

    internal void Reset() => CompleteWhere(operation => operation.FetchProgress is null);

    /// <summary>
    ///     Drops retained operations and operations currently replaying under a replaced session, including any
    ///     abandoned mid-replay. Live operations and waiters keep their lanes and slots so their calls continue
    ///     under the recovered session or end uncertain.
    /// </summary>
    internal void DropRetained() => CompleteWhere(operation => operation.Retained || operation.Replaying);

    private void CompleteWhere(Func<ClientOperation, bool> selected)
    {
        ClientOperation[] operations;
        lock (_gate)
        {
            operations = _operations.Values.Where(selected).ToArray();
            WakeAll();
        }
        foreach (var operation in operations)
        {
            Complete(operation);
        }
    }

    /// <summary>
    ///     The generation that an operation made under <paramref name="generation" /> is admitted under, as
    ///     <see cref="ConsensusSession.Successor" /> gives it. Null while <paramref name="recovery" /> signs in again.
    /// </summary>
    /// <exception cref="IggyInvalidStatusCodeException">
    ///     The caller signed in or out since, or the server refused a sign-in, as <see cref="ConsensusSession.Ended" />
    ///     gives it.
    /// </exception>
    /// <exception cref="NotConnectedException">
    ///     No session that continues the operation's own is bound or coming, or the client stopped.
    /// </exception>
    private ulong? AdmissionGeneration(ulong generation, out Task? recovery)
    {
        recovery = null;
        if (session.Successor(generation) is { } admission)
        {
            return admission;
        }
        recovery = signInRecovery?.Invoke();
        return recovery is null ? throw session.Ended(generation) ?? new NotConnectedException() : null;
    }

    private static Task WaitForChangeAsync(Task changed, Task? recovery, CancellationToken token) =>
        (recovery is null ? changed : Task.WhenAny(changed, recovery)).WaitAsync(token);

    private int FrameSize(ReadOnlyMemory<byte> body, bool retainable)
    {
        var size = VsrHeader.HEADER_SIZE + (long)body.Length;
        if (size > int.MaxValue || retainable && size > _maxBytes)
        {
            throw VsrError.Exception(VsrError.INVALID_SIZE_BYTES, "Request frame exceeds the configured operation byte limit.");
        }
        return (int)size;
    }

    // Offset stores and deletes move a consumer, so they keep their order with the polls that move it.
    private static MutationLane? ProgressLaneOf(MutationLane lane, int code) =>
        code is CommandCodes.STORE_CONSUMER_OFFSET_CODE or CommandCodes.DELETE_CONSUMER_OFFSET_CODE
            ? lane with { Progress = true } : null;

    private LinkedListNode<Waiter> JoinLane(MutationLane lane, Waiter waiter)
    {
        if (!_laneWaiters.TryGetValue(lane, out var queue))
        {
            queue = new LinkedList<Waiter>();
            _laneWaiters.Add(lane, queue);
        }
        return queue.AddLast(waiter);
    }

    /// <summary>
    ///     Whether the waiter heads the queue of each free lane it needs. It joins the queue of a lane only once it
    ///     heads the free lanes before it. So an offset store or delete, which needs the progress lane first, never
    ///     holds back the sends of the partition while it waits behind a poll, and the polls that queue after it wait
    ///     for it.
    /// </summary>
    private bool IsTurn(Waiter waiter, int code)
    {
        for (var index = 0; index < waiter.Lanes.Length; index++)
        {
            waiter.LaneNodes[index] ??= JoinLane(waiter.Lanes[index], waiter);
            if (!Heads(waiter.Lanes[index], waiter.LaneNodes[index]!, code))
            {
                return false;
            }
        }
        return true;
    }

    // A retained lane fails its waiters at once.
    private bool Heads(MutationLane lane, LinkedListNode<Waiter> node, int code)
    {
        if (code != CommandCodes.GET_CONSUMER_OFFSET_CODE && _blockedProgress.TryGetValue(lane, out var fetch))
        {
            throw new VsrPartitionLaneBlockedException(fetch.OperationId, lane.PartitionId);
        }
        if (_lanes.TryGetValue(lane, out var active) && active.Retained)
        {
            throw code == CommandCodes.FETCH_MESSAGES_CODE
                ? new VsrLaneBlockedException(active.Identity.RequestId, lane.PartitionId)
                : new VsrLaneBlockedException(active.Identity.RequestId);
        }
        return active is null && node.Previous is null;
    }

    /// <summary>
    ///     Reserves the budget of a waiter whose lane is ready and takes its request id, or queues the waiter for the
    ///     budget. A waiter reserves only at the head of its queue, and an enter only while no restart waits.
    /// </summary>
    /// <remarks>
    ///     The strict order is on purpose. A small frame that passed a larger head could starve it, because small
    ///     frames can keep taking the bytes that each release frees. Restarts queue ahead of the enters, because an
    ///     enter at the head can wait for the slot that a waiting restart keeps, and the restart could never pass it.
    /// </remarks>
    private SessionFrame? TryReserve(Waiter waiter, int code)
    {
        if (waiter.Commits && !waiter.Restart)
        {
            if (_fetchAdmitted >= _maxOperations || waiter.Size > _maxBytes - _fetchBytes)
            {
                throw VsrError.Exception(VsrError.TRANSIENT_NOT_ACCEPTED, "Committing fetch recovery capacity is full.");
            }
            _fetchAdmitted++;
            _fetchBytes += waiter.Size;
        }
        if (waiter.Retainable)
        {
            var queue = waiter.Restart ? _restartWaiters : _budgetWaiters;
            var turn = queue.First is null || queue.First == waiter.BudgetNode;
            if (!turn || !waiter.Restart && _restartWaiters.Count > 0 || !Fits(waiter))
            {
                waiter.BudgetNode ??= queue.AddLast(waiter);
                return null;
            }
            if (waiter.BudgetNode is { } node)
            {
                queue.Remove(node);
                waiter.BudgetNode = null;
            }
            _bytes += waiter.Size;
            if (!waiter.Restart)
            {
                _admitted++;
            }
            WakeBudget();
        }
        try
        {
            return session.Resolve(VsrOperations.ForCode(code));
        }
        catch
        {
            Unreserve(waiter);
            throw;
        }
    }

    // Outside the gate, so a large body never holds back the admissions of the other lanes.
    private ClientOperation Build(Waiter waiter, int code, ReadOnlyMemory<byte> body, PartitionContext context,
        ulong generation, SessionFrame identity, PooledFrameBuffer? preFramed = null)
    {
        try
        {
            var size = waiter.Size;
            var frame = BuildFrame(code, body, context, identity, size, waiter.Retainable, preFramed);
            return new ClientOperation(waiter.Lanes, code, identity, context, generation, frame, waiter.Retainable,
                waiter.Commits ? new FetchProgress(identity.RequestId, waiter.Lanes, size) : null);
        }
        catch
        {
            lock (_gate)
            {
                Unreserve(waiter);
            }
            throw;
        }
    }

    private SharedRequestFrame BuildFrame(int code, ReadOnlyMemory<byte> body, PartitionContext context,
        SessionFrame identity, int size, bool retainable, PooledFrameBuffer? preFramed)
    {
        var clearOnReturn = HasSensitiveRequest(code);
        Action? released = retainable ? () => ReleaseBudget(size) : null;
        if (preFramed is not null && preFramed.TryTransfer(out var ownedBuffer))
        {
            try
            {
                VsrHeader.EncodeRequestHeader(ownedBuffer, session, code, body.Span, context, identity);
                return new SharedRequestFrame(ownedBuffer, size, pooled: true, clearOnReturn, released);
            }
            catch
            {
                ArrayPool<byte>.Shared.Return(ownedBuffer, clearOnReturn);
                throw;
            }
        }

        var rented = ArrayPool<byte>.Shared.Rent(size);
        try
        {
            VsrHeader.EncodeRequestHeader(rented, session, code, body.Span, context, identity);
            body.CopyTo(rented.AsMemory(VsrHeader.HEADER_SIZE));
            return new SharedRequestFrame(rented, size, pooled: true, clearOnReturn, released);
        }
        catch
        {
            ArrayPool<byte>.Shared.Return(rented, clearOnReturn);
            throw;
        }
    }

    internal static bool HasSensitiveRequest(int code) => code is
        CommandCodes.LOGIN_USER_CODE
        or CommandCodes.LOGIN_REGISTER_CODE
        or CommandCodes.LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE
        or CommandCodes.LOGIN_REGISTER_WITH_PAT_CODE
        or CommandCodes.CREATE_USER_CODE
        or CommandCodes.CHANGE_PASSWORD_CODE
        or CommandCodes.CREATE_PERSONAL_ACCESS_TOKEN_CODE
        or CommandCodes.BIND_SESSION_CODE;

    /// <summary>
    ///     Whether a built operation keeps its reservation. A cancellation or a session change during the build gives
    ///     it back, and after a session change the waiter checks its admission again.
    /// </summary>
    private bool Keep(Waiter waiter, ClientOperation operation, CancellationToken token)
    {
        if (!token.IsCancellationRequested && operation.Generation == session.Generation)
        {
            return true;
        }
        Unreserve(waiter);
        token.ThrowIfCancellationRequested();
        return false;
    }

    private void Unreserve(Waiter waiter)
    {
        if (waiter.Commits && !waiter.Restart)
        {
            _fetchAdmitted--;
            _fetchBytes -= waiter.Size;
        }
        if (!waiter.Retainable)
        {
            return;
        }
        _bytes -= waiter.Size;
        if (!waiter.Restart)
        {
            _admitted--;
        }
        WakeBudget();
    }

    private void Leave(Waiter waiter)
    {
        if (waiter.BudgetNode is { } budget)
        {
            var first = budget.Previous is null;
            (waiter.Restart ? _restartWaiters : _budgetWaiters).Remove(budget);
            waiter.BudgetNode = null;
            if (first)
            {
                WakeBudget();
            }
        }
        for (var index = 0; index < waiter.Lanes.Length; index++)
        {
            if (waiter.LaneNodes[index] is { } node)
            {
                LeaveLane(waiter.Lanes[index], node);
                waiter.LaneNodes[index] = null;
            }
        }
    }

    private void LeaveLane(MutationLane lane, LinkedListNode<Waiter> node)
    {
        var queue = _laneWaiters[lane];
        var first = node.Previous is null;
        queue.Remove(node);
        if (queue.Count == 0)
        {
            _laneWaiters.Remove(lane);
        }
        else if (first)
        {
            WakeLane(lane);
        }
    }

    private void WakeLanes(ClientOperation operation)
    {
        foreach (var held in operation.Lanes)
        {
            WakeLane(held);
        }
    }

    // The first waiter of a lane enters once the lane is free, and fails at once when the lane is retained.
    private void WakeLane(MutationLane lane)
    {
        if (_laneWaiters.TryGetValue(lane, out var queue)
            && (!_lanes.TryGetValue(lane, out var active) || active.Retained))
        {
            queue.First?.Value.Wake();
        }
    }

    private void WakeBudget()
    {
        if ((_restartWaiters.First ?? _budgetWaiters.First)?.Value is { } next && Fits(next))
        {
            next.Wake();
        }
    }

    // A reset ends or replaces the session of every waiter, so each one checks its admission again.
    private void WakeAll()
    {
        foreach (var queue in _laneWaiters.Values)
        {
            foreach (var waiter in queue)
            {
                waiter.Wake();
            }
        }
        foreach (var waiter in _restartWaiters)
        {
            waiter.Wake();
        }
    }

    private bool Fits(Waiter waiter) =>
        waiter.Size <= _maxBytes - _bytes && (waiter.Restart || _admitted < _maxOperations);

    // An abandon frees the slot of a running replay, so the completion of that replay must not free it again.
    private void ReleaseSlot(ClientOperation operation)
    {
        if (operation.Retainable && !operation.SlotReleased)
        {
            operation.SlotReleased = true;
            _admitted--;
            WakeBudget();
        }
    }

    private void ReleaseBudget(long size)
    {
        lock (_gate)
        {
            _bytes -= size;
            WakeBudget();
        }
    }

    private void ThrowIfFetchRetained(ulong operationId)
    {
        if (_fetchProgress.TryGetValue(operationId, out var fetch) && fetch.Retained)
        {
            throw new VsrFetchProgressUncertainException(operationId);
        }
    }

    private void ReleaseFetch(FetchProgress fetch)
    {
        if (!_fetchProgress.Remove(fetch.OperationId))
        {
            return;
        }
        _fetchAdmitted--;
        _fetchBytes -= fetch.Size;
        foreach (var lane in fetch.Lanes)
        {
            if (_blockedProgress.TryGetValue(lane, out var blocked) && ReferenceEquals(blocked, fetch))
            {
                _blockedProgress.Remove(lane);
            }
        }
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

internal sealed class FetchProgress(ulong operationId, MutationLane[] lanes, int size)
{
    internal readonly ulong OperationId = operationId;
    internal readonly MutationLane[] Lanes = lanes;
    internal readonly int Size = size;
    internal bool Retained;
}

internal sealed class ClientOperation(MutationLane[] lanes, int code, SessionFrame identity,
    PartitionContext context, ulong generation, SharedRequestFrame frame, bool retainable, FetchProgress? fetchProgress = null)
{
    private int _registryReference = 1;
    private int _cancelled;
    private CancellationTokenSource? _cancelTarget;
    private CancellationTokenSource? _lifetime;
    private SemaphoreSlim? _resolution;

    /// <summary>
    ///     The lanes the operation holds, in the order it entered them. An offset store or delete holds the progress
    ///     lane of its partition before its own lane.
    /// </summary>
    internal readonly MutationLane[] Lanes = lanes;

    internal MutationLane Lane => Lanes[^1];

    internal readonly int Code = code;
    internal readonly SessionFrame Identity = identity;
    internal readonly PartitionContext Context = context;
    internal readonly ulong Generation = generation;
    internal readonly SharedRequestFrame Frame = frame;
    internal readonly bool Retainable = retainable;
    internal readonly FetchProgress? FetchProgress = fetchProgress;
    internal bool Retained;
    internal bool Replaying;
    internal bool SlotReleased;
    internal bool Uncertain;
    internal ReadOnlyMemory<byte> Body => Frame.BodyMemory;
    internal bool IsLifetimeCancellationRequested => Volatile.Read(ref _cancelled) != 0;

    internal SemaphoreSlim Resolution =>
        Volatile.Read(ref _resolution) ?? CreateResolution();

    internal CancellationToken LifetimeToken
    {
        get
        {
            if (Volatile.Read(ref _cancelled) != 0)
            {
                return new CancellationToken(true);
            }
            var cts = Volatile.Read(ref _lifetime);
            if (cts is null)
            {
                var created = new CancellationTokenSource();
                cts = Interlocked.CompareExchange(ref _lifetime, created, null);
                if (cts is null)
                {
                    cts = created;
                    if (Volatile.Read(ref _cancelled) != 0)
                    {
                        cts.Cancel();
                    }
                }
                else
                {
                    created.Dispose();
                }
            }
            return cts.Token;
        }
    }

    internal void SetCancelTarget(CancellationTokenSource? target)
    {
        lock (this)
        {
            _cancelTarget = target;
            if (target is not null && Volatile.Read(ref _cancelled) != 0)
            {
                _cancelTarget = null;
                target.Cancel();
            }
        }
    }

    internal void CancelLifetime()
    {
        Volatile.Write(ref _cancelled, 1);
        lock (this)
        {
            var target = _cancelTarget;
            _cancelTarget = null;
            target?.Cancel();
        }
        Volatile.Read(ref _lifetime)?.Cancel();
    }

    private SemaphoreSlim CreateResolution()
    {
        var created = new SemaphoreSlim(1, 1);
        var existing = Interlocked.CompareExchange(ref _resolution, created, null);
        if (existing is not null)
        {
            created.Dispose();
            return existing;
        }
        return created;
    }

    internal void ReleaseRegistryFrame()
    {
        if (Interlocked.Exchange(ref _registryReference, 0) == 1)
        {
            Frame.Release();
        }
    }
}

/// <summary>
///     Pooled wire-frame buffer with <see cref="VsrHeader.HEADER_SIZE" /> bytes reserved at the front so producers
///     can encode the body directly and hand ownership to <see cref="SharedRequestFrame" /> with zero extra copies.
/// </summary>
internal sealed class PooledFrameBuffer : IDisposable
{
    private byte[]? _buffer;
    internal int BodyLength { get; set; }

    private PooledFrameBuffer(byte[] buffer)
    {
        _buffer = buffer;
    }

    internal static PooledFrameBuffer Rent(int maxBodyLength)
    {
        return new PooledFrameBuffer(ArrayPool<byte>.Shared.Rent(checked(VsrHeader.HEADER_SIZE + maxBodyLength)));
    }

    internal byte[] RawBuffer => _buffer ?? throw new ObjectDisposedException(nameof(PooledFrameBuffer));

    internal Memory<byte> BodyMemory => RawBuffer.AsMemory(VsrHeader.HEADER_SIZE, BodyLength);

    internal bool TryTransfer(out byte[] buffer)
    {
        var owned = Interlocked.Exchange(ref _buffer, null);
        if (owned is null)
        {
            buffer = [];
            return false;
        }
        buffer = owned;
        return true;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _buffer, null) is { } owned)
        {
            ArrayPool<byte>.Shared.Return(owned);
        }
    }
}

internal sealed class SharedRequestFrame(byte[] bytes, int length, bool pooled, bool clearOnReturn, Action? released)
{
    private int _references = 1;

    internal SharedRequestFrame(byte[] bytes, Action? released)
        : this(bytes, bytes.Length, pooled: false, clearOnReturn: true, released)
    {
    }

    internal byte[] Bytes => bytes;
    internal int Length => length;
    internal ReadOnlyMemory<byte> FrameMemory => bytes.AsMemory(0, length);
    internal ReadOnlyMemory<byte> BodyMemory => bytes.AsMemory(VsrHeader.HEADER_SIZE, length - VsrHeader.HEADER_SIZE);
    internal Span<byte> BodySpan => bytes.AsSpan(VsrHeader.HEADER_SIZE, length - VsrHeader.HEADER_SIZE);

    internal void Acquire()
    {
        while (true)
        {
            var references = Volatile.Read(ref _references);
            ObjectDisposedException.ThrowIf(references == 0, this);
            if (Interlocked.CompareExchange(ref _references, references + 1, references) == references)
            {
                return;
            }
        }
    }

    internal void Release()
    {
        if (Interlocked.Decrement(ref _references) == 0)
        {
            if (clearOnReturn)
            {
                Array.Clear(bytes, 0, length);
            }
            if (pooled)
            {
                ArrayPool<byte>.Shared.Return(bytes);
            }
            released?.Invoke();
        }
    }
}
