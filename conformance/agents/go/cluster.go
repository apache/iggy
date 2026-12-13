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

package main

import (
	"context"
	"encoding/json"
	"fmt"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

type clusterPageArgs struct {
	Order      string  `json:"order"`
	Descending bool    `json:"descending"`
	Limit      *uint32 `json:"limit"`
	Cursor     *string `json:"cursor"`
}

func (args clusterPageArgs) query() (iggcon.PageQuery, error) {
	query := iggcon.NewPageQuery()
	switch args.Order {
	case "", "id":
	case "created":
		query.Order = iggcon.PageOrderCreated
	default:
		return query, fmt.Errorf("unknown page order %q", args.Order)
	}
	query.Descending = args.Descending
	if args.Limit != nil {
		query.Limit = *args.Limit
	}
	if args.Cursor != nil {
		cursor, err := iggcon.ParsePageCursor(*args.Cursor)
		if err != nil {
			return query, err
		}
		query.Cursor = &cursor
	}
	return query, nil
}

type clusterMutationArgs struct {
	RequestID        string  `json:"request_id"`
	ExpectedRevision wireU64 `json:"expected_revision"`
}

func clusterCall(ctx context.Context, cli iggcon.Client, method string, raw json.RawMessage) reply {
	managed, ok := cli.(iggcon.ClusterClient)
	if !ok && method != "get_cluster_identity" {
		return sdkError(fmt.Errorf("client does not support cluster management"))
	}
	switch method {
	case "get_cluster_identity":
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		identity, err := cli.GetClusterIdentity(ctx)
		if err != nil {
			return sdkError(err)
		}
		var uid *string
		if identity.ClusterUID != nil {
			value := identity.ClusterUID.String()
			uid = &value
		}
		return result(map[string]any{"name": identity.Name, "geo_origin": identity.GeoOrigin, "cluster_uid": uid})
	case "get_cluster_members_page":
		var args clusterPageArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		query, err := args.query()
		if err != nil {
			return sdkError(err)
		}
		members, err := managed.GetClusterMembersPage(ctx, query)
		if err != nil {
			return sdkError(err)
		}
		return result(clusterMembersView(members))
	case "get_cluster_operation":
		var args struct {
			clusterPageArgs
			Selector json.RawMessage `json:"selector"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		query, err := args.query()
		if err != nil {
			return sdkError(err)
		}
		selector := iggcon.ClusterOperationSelector{}
		if string(args.Selector) != `"active"` {
			var selection struct {
				Operation *wireU64 `json:"operation"`
				Request   *string  `json:"request"`
			}
			if err := decode(args.Selector, &selection); err != nil {
				return argumentError(err)
			}
			if (selection.Request == nil) == (selection.Operation == nil) {
				return argumentError(fmt.Errorf("expected exactly one cluster operation selector"))
			}
			if selection.Request != nil {
				id, err := iggcon.ParseClusterRequestID(*selection.Request)
				if err != nil {
					return sdkError(err)
				}
				selector.RequestID = &id
			}
			selector.OperationID = (*uint64)(selection.Operation)
		}
		operation, err := managed.GetClusterOperation(ctx, selector, query)
		if err != nil {
			return sdkError(err)
		}
		return result(clusterOperationView(operation))
	case "admit_cluster_node":
		var args struct {
			clusterMutationArgs
			RequestedSlot *uint8                     `json:"requested_slot"`
			Endpoint      iggcon.ClusterNodeEndpoint `json:"endpoint"`
			Rack          *string                    `json:"rack"`
			GrantVerifier string                     `json:"grant_verifier"`
			ExpiresAtUS   wireU64                    `json:"expires_at_us"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		verifier, err := iggcon.ParseJoinGrantVerifier(args.GrantVerifier)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.AdmitClusterNode(ctx, iggcon.AdmitClusterNode{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			RequestedSlot: args.RequestedSlot, Endpoint: args.Endpoint, Rack: args.Rack, GrantVerifier: verifier, ExpiresAt: uint64(args.ExpiresAtUS),
		}))
	case "cancel_cluster_operation":
		var args struct {
			clusterMutationArgs
			OperationID wireU64 `json:"operation_id"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.CancelClusterOperation(ctx, iggcon.CancelClusterOperation{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			OperationID: uint64(args.OperationID),
		}))
	case "move_cluster_partition":
		var args struct {
			clusterMutationArgs
			StreamID    uint32  `json:"stream_id"`
			TopicID     uint32  `json:"topic_id"`
			PartitionID uint32  `json:"partition_id"`
			TargetNodes []uint8 `json:"target_nodes"`
			PrimaryNode uint8   `json:"primary_node"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.MoveClusterPartition(ctx, iggcon.MoveClusterPartition{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			StreamID: args.StreamID, TopicID: args.TopicID, PartitionID: args.PartitionID, TargetNodes: args.TargetNodes, PrimaryNode: args.PrimaryNode,
		}))
	case "evacuate_cluster_node":
		var args struct {
			clusterMutationArgs
			NodeID uint8 `json:"node_id"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.EvacuateClusterNode(ctx, iggcon.EvacuateClusterNode{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			NodeID: args.NodeID,
		}))
	case "redistribute_cluster_nodes":
		var args struct {
			clusterMutationArgs
			NodeIDs []uint8 `json:"node_ids"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.RedistributeClusterNodes(ctx, iggcon.RedistributeClusterNodes{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			NodeIDs: args.NodeIDs,
		}))
	case "replace_cluster_node":
		var args struct {
			clusterMutationArgs
			NodeID      uint8 `json:"node_id"`
			SpareNodeID uint8 `json:"spare_node_id"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.ReplaceClusterNode(ctx, iggcon.ReplaceClusterNode{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			NodeID: args.NodeID, SpareNodeID: args.SpareNodeID,
		}))
	case "maintain_cluster_node":
		var args struct {
			clusterMutationArgs
			NodeID uint8 `json:"node_id"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.MaintainClusterNode(ctx, iggcon.MaintainClusterNode{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			NodeID: args.NodeID,
		}))
	case "promote_metadata_voters":
		var args struct {
			clusterMutationArgs
			Nodes       []uint8 `json:"nodes"`
			PrimaryNode uint8   `json:"primary_node"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.PromoteMetadataVoters(ctx, iggcon.PromoteMetadataVoters{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			Nodes: args.Nodes, PrimaryNode: args.PrimaryNode,
		}))
	case "remove_metadata_voter":
		var args struct {
			clusterMutationArgs
			Node        uint8 `json:"node"`
			PrimaryNode uint8 `json:"primary_node"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.RemoveMetadataVoter(ctx, iggcon.RemoveMetadataVoter{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			Node: args.Node, PrimaryNode: args.PrimaryNode,
		}))
	case "activate_release":
		var args struct {
			clusterMutationArgs
			SourceLevel uint32 `json:"source_level"`
			TargetLevel uint32 `json:"target_level"`
		}
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		id, err := iggcon.ParseClusterRequestID(args.RequestID)
		if err != nil {
			return sdkError(err)
		}
		return clusterMutationView(managed.ActivateRelease(ctx, iggcon.ActivateRelease{
			RequestID: id, ExpectedRevision: uint64(args.ExpectedRevision),
			SourceLevel: args.SourceLevel, TargetLevel: args.TargetLevel,
		}))
	default:
		return unsupported("the method %s", method)
	}
}

func clusterMutationView(value *iggcon.ClusterMutation, err error) reply {
	if err != nil {
		return sdkError(err)
	}
	return result(map[string]any{"operation_id": wireU64(value.OperationID), "revision": wireU64(value.Revision), "node_id": value.NodeID, "existing": value.Existing})
}

func clusterPageView[T any](page *iggcon.Page[T], item func(*T) any) any {
	items := make([]any, len(page.Items))
	for index := range page.Items {
		items[index] = item(&page.Items[index])
	}
	result := map[string]any{"items": items}
	if page.Next != nil {
		result["next"] = page.Next.String()
	}
	return result
}

func clusterNodeList(nodes []uint8) []int {
	result := make([]int, len(nodes))
	for index, node := range nodes {
		result[index] = int(node)
	}
	return result
}

func clusterNodeEndpointView(endpoint *iggcon.ClusterNodeEndpoint) any {
	return map[string]any{
		"name": endpoint.Name, "ip": endpoint.IP, "tcp": endpoint.TCP, "quic": endpoint.QUIC,
		"http": endpoint.HTTP, "websocket": endpoint.WebSocket, "replica": endpoint.Replica,
	}
}

func clusterNodeStopView(stop *iggcon.ClusterNodeStop) any {
	if stop == nil {
		return nil
	}
	view := map[string]any{"kind": stop.Kind, "node_id": stop.NodeID}
	if stop.Kind == iggcon.ClusterNodeStopKindRemoved {
		view["incarnation"] = stop.Incarnation.String()
		view["decided_op"] = wireU64(stop.DecidedOp)
	} else {
		view["revision"] = wireU64(stop.Revision)
		view["safe"] = stop.Safe
		view["primaries"] = stop.Primaries
	}
	return view
}

func clusterStoreBlockerView(blocker *iggcon.ClusterStoreBlocker) any {
	var reason any = blocker.Reason.Kind
	if blocker.Reason.Kind == iggcon.PartitionStoreBlockerKindUnreadableSegment {
		reason = map[string]any{"unreadable_segment": map[string]any{"start_offset": wireU64(blocker.Reason.StartOffset)}}
	}
	return map[string]any{"node": blocker.Node, "reason": reason}
}

func clusterObservationView(value *iggcon.ClusterObservation) any {
	if value == nil {
		return nil
	}
	return map[string]any{
		"observer":            value.Observer,
		"observer_role":       value.ObserverRole,
		"metadata_view":       value.MetadataView,
		"configuration_epoch": wireU64(value.ConfigurationEpoch),
		"served_at":           wireU64(value.ServedAt),
	}
}

func memberObservationView(value *iggcon.MemberObservation) any {
	if value == nil {
		return nil
	}
	return map[string]any{
		"reachability": value.Reachability,
		"ready":        value.Ready,
		"answer_age":   (*wireU64)(value.AnswerAge),
	}
}

func clusterMemberView(value *iggcon.ClusterMember) any {
	if value == nil {
		return nil
	}
	return map[string]any{
		"node_id":             value.NodeID,
		"endpoint":            clusterNodeEndpointView(&value.Endpoint),
		"rack":                value.Rack,
		"intent":              value.Intent,
		"committed_role":      value.CommittedRole,
		"storage_incarnation": value.StorageIncarnation.String(),
		"observation":         memberObservationView(&value.Observation),
	}
}

func clusterMembersView(value *iggcon.ClusterMembers) any {
	if value == nil {
		return nil
	}
	return map[string]any{
		"cluster_id":       value.ClusterID.String(),
		"revision":         wireU64(value.Revision),
		"observation":      clusterObservationView(&value.Observation),
		"active_operation": (*wireU64)(value.ActiveOperation),
		"members":          clusterPageView(&value.Members, clusterMemberView),
	}
}

func clusterOperationView(value *iggcon.ClusterOperation) any {
	if value == nil {
		return nil
	}
	result := map[string]any{
		"operation_id":      wireU64(value.OperationID),
		"request_id":        value.RequestID.String(),
		"kind":              value.Kind,
		"state":             value.State,
		"revision":          wireU64(value.Revision),
		"node_id":           value.NodeID,
		"created_at":        wireU64(value.CreatedAt),
		"expires_at":        wireU64(value.ExpiresAt),
		"updated_op":        wireU64(value.UpdatedOp),
		"bound_incarnation": value.BoundIncarnation.String(),
		"blocker":           value.Blocker,
		"observation":       clusterObservationView(&value.Observation),
		"placement":         clusterPlacementStatusView(value.Placement),
		"metadata":          clusterMetadataTransitionView(value.Metadata),
		"groups":            clusterPageView(&value.Groups, clusterGroupProgressView),
	}
	if value.Activation != nil {
		result["activation"] = clusterActivationStatusView(value.Activation)
	}
	return result
}

func clusterPlacementStatusView(value *iggcon.ClusterPlacementStatus) any {
	if value == nil {
		return nil
	}
	return map[string]any{
		"phase":              value.Phase,
		"operation_revision": wireU64(value.OperationRevision),
		"subject_nodes":      clusterNodeList(value.SubjectNodes),
		"awaiting_voters":    clusterNodeList(value.AwaitingVoters),
		"groups_remaining":   wireU64(value.GroupsRemaining),
		"moves_in_flight":    value.MovesInFlight,
		"moves_started":      wireU64(value.MovesStarted),
		"moves_completed":    wireU64(value.MovesCompleted),
		"moves_abandoned":    wireU64(value.MovesAbandoned),
		"last_progress_op":   wireU64(value.LastProgressOp),
		"blocked_group":      (*wireU64)(value.BlockedGroup),
		"blocked_node":       value.BlockedNode,
		"choices":            value.Choices,
		"cancellable":        value.Cancellable,
		"stop":               clusterNodeStopView(value.Stop),
	}
}

func clusterMetadataTransitionView(value *iggcon.ClusterMetadataTransition) any {
	if value == nil {
		return nil
	}
	return map[string]any{
		"phase":         value.Phase,
		"target_epoch":  wireU64(value.TargetEpoch),
		"source_voters": clusterNodeList(value.SourceVoters),
		"target_voters": clusterNodeList(value.TargetVoters),
		"primary_node":  value.PrimaryNode,
		"staged_nodes":  clusterNodeList(value.StagedNodes),
		"cut_op":        wireU64(value.CutOp),
		"confirm_op":    wireU64(value.ConfirmOp),
	}
}

func clusterGroupProgressView(value *iggcon.ClusterGroupProgress) any {
	if value == nil {
		return nil
	}
	result := map[string]any{
		"namespace":        wireU64(value.Namespace),
		"created_revision": wireU64(value.CreatedRevision),
		"view":             value.View,
		"commit":           wireU64(value.Commit),
		"age":              wireU64(value.Age),
		"stale":            value.Stale,
		"movement":         clusterGroupMovementView(value.Movement),
	}
	if value.Activation != nil {
		result["activation"] = clusterGroupActivationView(value.Activation)
	}
	return result
}

func clusterGroupMovementView(value *iggcon.ClusterGroupMovement) any {
	if value == nil {
		return nil
	}
	result := map[string]any{
		"phase":             value.Phase,
		"operation_id":      wireU64(value.OperationID),
		"target_epoch":      wireU64(value.TargetEpoch),
		"target_nodes":      clusterNodeList(value.TargetNodes),
		"primary_node":      value.PrimaryNode,
		"cut_op":            wireU64(value.CutOp),
		"confirm_op":        wireU64(value.ConfirmOp),
		"witnesses_needed":  value.WitnessesNeeded,
		"witnesses_present": clusterNodeList(value.WitnessesPresent),
		"missing_nodes":     clusterNodeList(value.MissingNodes),
		"released_nodes":    clusterNodeList(value.ReleasedNodes),
	}
	if value.StoreBlocker != nil {
		result["store_blocker"] = clusterStoreBlockerView(value.StoreBlocker)
	}
	return result
}

func clusterGroupActivationView(value *iggcon.ClusterGroupActivation) any {
	if value == nil {
		return nil
	}
	return map[string]any{
		"barrier_op": wireU64(value.BarrierOp),
		"crossed":    value.Crossed,
	}
}

func clusterActivationStatusView(value *iggcon.ClusterActivationStatus) any {
	if value == nil {
		return nil
	}
	result := map[string]any{
		"source_level":      value.SourceLevel,
		"target_level":      value.TargetLevel,
		"groups_total":      wireU64(value.GroupsTotal),
		"groups_crossed":    wireU64(value.GroupsCrossed),
		"used_entries":      wireU64(value.UsedEntries),
		"reserved_entries":  wireU64(value.ReservedEntries),
		"remaining_entries": wireU64(value.RemainingEntries),
		"used_bytes":        wireU64(value.UsedBytes),
		"reserved_bytes":    wireU64(value.ReservedBytes),
		"remaining_bytes":   wireU64(value.RemainingBytes),
	}
	if value.Blocker != nil {
		result["blocker"] = clusterActivationBlockerView(value.Blocker)
	}
	return result
}

func clusterActivationBlockerView(value *iggcon.ClusterActivationBlocker) any {
	if value == nil {
		return nil
	}
	return map[string]any{
		"reason":              value.Reason,
		"namespace":           wireU64(value.Namespace),
		"incarnation":         wireU64(value.Incarnation),
		"configuration_epoch": wireU64(value.ConfigurationEpoch),
		"node_id":             value.NodeID,
		"storage_incarnation": value.StorageIncarnation.String(),
	}
}
