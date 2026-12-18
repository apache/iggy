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

namespace Apache.Iggy.Contracts;

/// <summary>The membership a node is meant to have.</summary>
public enum ClusterMemberIntent : byte
{
    /// <summary>A voting member of the metadata group.</summary>
    Voter = 1,
    /// <summary>A member that receives the metadata log but does not vote.</summary>
    Learner = 2
}

/// <summary>The membership the metadata group committed for a node.</summary>
public enum ClusterCommittedRole : byte
{
    /// <summary>Not a committed member.</summary>
    None = 0,
    /// <summary>Committed as a voter.</summary>
    Voter = 1,
    /// <summary>Committed as a learner.</summary>
    Learner = 2
}

/// <summary>Whether the observer heard from a node in its current view.</summary>
public enum ClusterReachability : byte
{
    /// <summary>No fresh evidence of the node in the observed metadata view.</summary>
    Unknown = 0,
    /// <summary>Fresh evidence of the node in the observed metadata view.</summary>
    Reachable = 1,
    /// <summary>The observer cannot reach the node.</summary>
    Unreachable = 2
}

/// <summary>The metadata role of the node that made an observation.</summary>
public enum ClusterObserverRole : byte
{
    /// <summary>The observer reports no metadata role.</summary>
    Unknown = 0,
    /// <summary>The metadata primary, the only observer with fresh peer evidence.</summary>
    Primary = 1,
    /// <summary>A metadata backup. It reports every node but itself as unknown.</summary>
    Backup = 2,
    /// <summary>A learner. It reports every node but itself as unknown.</summary>
    Learner = 3
}

/// <summary>What a cluster operation does.</summary>
public enum ClusterOperationKind : byte
{
    /// <summary>A kind this SDK does not define, such as a migration export or import read over HTTP.</summary>
    Unknown = 0,
    /// <summary>Admission of a new node, started by a ManageCluster AdmitNode action.</summary>
    Admission = 1,
    /// <summary>Move one partition to a new voter set.</summary>
    PartitionMove = 8,
    /// <summary>Move copies off a node.</summary>
    Evacuation = 9,
    /// <summary>Redistribute copies among the selected nodes.</summary>
    Redistribution = 10,
    /// <summary>Move a node's copies to a spare.</summary>
    Replacement = 11,
    /// <summary>Prepare a node to stop for maintenance.</summary>
    Maintenance = 12,
    /// <summary>A change of the metadata group's own voters.</summary>
    MetadataMembership = 16,
    /// <summary>Activation of a release behavior level.</summary>
    ReleaseActivation = 18
}

/// <summary>Where a cluster operation stands.</summary>
public enum ClusterOperationState : byte
{
    /// <summary>An admission awaits a disk binding or a release awaits activation.</summary>
    Pending = 1,
    /// <summary>The joining node bound its disk, which ends the admission.</summary>
    Bound = 2,
    /// <summary>The cluster cancelled an admission, placement operation or release activation.</summary>
    Cancelled = 3,
    /// <summary>The grant expired before the joining node bound its disk.</summary>
    Expired = 4,
    /// <summary>A move or a placement operation still changes the cluster.</summary>
    InProgress = 8,
    /// <summary>The operation completed.</summary>
    Completed = 9,
    /// <summary>The partition was deleted before its move completed.</summary>
    Abandoned = 10
}

/// <summary>The first thing an operation waits for.</summary>
public enum ClusterOperationBlocker : byte
{
    /// <summary>Nothing blocks the operation.</summary>
    None = 0,
    /// <summary>The joining node has not presented its grant yet.</summary>
    AwaitingJoiner = 1,
    /// <summary>The grant expired, only a cancellation ends the operation.</summary>
    Expired = 2,
    /// <summary>No legal destination exists for the named group under its factor and rack rules.</summary>
    NoEligibleDestination = 8,
    /// <summary>The step would leave the named group below its failure margin.</summary>
    FailureBudget = 9,
    /// <summary>Another operation holds the group, or the stop scan needs time or a fresh report and names no node.</summary>
    GroupBusy = 10,
    /// <summary>The metadata voters have not reached the set the operation needs.</summary>
    AwaitingMetadataMembership = 11,
    /// <summary>Moves the operation started are still running.</summary>
    AwaitingMoves = 12,
    /// <summary>The named node has no recorded disk.</summary>
    StorageUnknown = 13,
    /// <summary>The move history holds no finished move to drop.</summary>
    HistoryFull = 14,
    /// <summary>The named node still leads partitions.</summary>
    PrimaryDuties = 15,
    /// <summary>The named voter is unavailable or its partition copy has not been confirmed in sync.</summary>
    UnavailableVoter = 16,
    /// <summary>Stopping the node breaks the single rack tolerance of the named group.</summary>
    RackLoss = 17,
    /// <summary>The node holds the only copy of the named group.</summary>
    UniqueRepairSource = 18,
    /// <summary>The named node still claims the store root or keeps objects in it.</summary>
    StoreDuty = 19,
    /// <summary>The configuration epoch cannot be incremented.</summary>
    ConfigurationEpochExhausted = 20
}

/// <summary>Where a placement operation stands.</summary>
public enum ClusterPlacementPhase : byte
{
    /// <summary>Waiting for the metadata voters to reach a target set.</summary>
    AwaitingMetadataMembership = 1,
    /// <summary>The coordinator is moving partition copies.</summary>
    Moving = 2,
    /// <summary>The operation completed.</summary>
    Completed = 3,
    /// <summary>The placement operation was cancelled.</summary>
    Cancelled = 4,
    /// <summary>A maintenance window, open until cancelled.</summary>
    Maintaining = 5
}

/// <summary>Where one group of a placement operation stands.</summary>
public enum ClusterGroupMovePhase : byte
{
    /// <summary>Waiting for the operation to start its move.</summary>
    Planned = 1,
    /// <summary>The incoming nodes are being prepared.</summary>
    Staging = 2,
    /// <summary>The last source op committed.</summary>
    CutCommitted = 3,
    /// <summary>The first target op committed.</summary>
    Confirmed = 4,
    /// <summary>The operation completed.</summary>
    Completed = 5,
    /// <summary>The group move ended before completion.</summary>
    Abandoned = 6
}

/// <summary>What a stop verdict for a node rests on.</summary>
public enum ClusterNodeStopKind : byte
{
    /// <summary>A durable result that the node left every group and its disk may go.</summary>
    Removed = 1,
    /// <summary>A live assessment, valid for the observation it names.</summary>
    Assessed = 2
}

/// <summary>Actions the operator can take while an operation is waiting.</summary>
public enum ClusterOperationChoice : byte
{
    /// <summary>Cancel the pending operation.</summary>
    Cancel = 1,
    /// <summary>Wait for progress.</summary>
    Wait = 2,
    /// <summary>Add an eligible destination.</summary>
    AddNode = 4,
    /// <summary>Restore an unavailable node.</summary>
    RestoreNode = 8
}

/// <summary>Condition preventing activation of a release level.</summary>
public enum ClusterActivationBlockerReason : byte
{
    /// <summary>A required participant is not ready.</summary>
    Readiness = 1,
    /// <summary>A participant has yet to persist the activation barrier.</summary>
    DurableCrossing = 2
}
