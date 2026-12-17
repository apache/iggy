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

// The canonical result forms of core/conformance/src/canonical.rs. The
// orchestrator decodes each result into its form and refuses any field that
// the form does not have.

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"unicode/utf8"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

// wireU64 is a u64 as the agent protocol writes it: decimal text, because
// JavaScript and PHP round a JSON number above 2^53. It also decodes from a
// number, as an argument.
type wireU64 uint64

func (value wireU64) MarshalJSON() ([]byte, error) {
	return []byte(strconv.Quote(strconv.FormatUint(uint64(value), 10))), nil
}

func (value *wireU64) UnmarshalJSON(raw []byte) error {
	text := string(raw)
	if len(raw) > 0 && raw[0] == '"' {
		if err := json.Unmarshal(raw, &text); err != nil {
			return err
		}
	}
	parsed, err := parseU64(text)
	if err != nil {
		return err
	}
	*value = wireU64(parsed)
	return nil
}

// parseU64 reads the decimal text of a u64, without a sign, padding or
// leading zeros.
func parseU64(text string) (uint64, error) {
	canonical := text != "" && (text == "0" || text[0] != '0')
	for _, digit := range text {
		canonical = canonical && digit >= '0' && digit <= '9'
	}
	if !canonical {
		return 0, fmt.Errorf("%q is not decimal text of a u64", text)
	}
	parsed, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%q does not fit in a u64", text)
	}
	return parsed, nil
}

type optionEntry struct {
	Value    string `json:"value"`
	Kind     string `json:"kind"`
	Explicit bool   `json:"explicit"`
}

type identityResult struct {
	UserID uint32 `json:"user_id"`
}

type streamResult struct {
	ID            uint32                 `json:"id"`
	Name          string                 `json:"name"`
	CreatedAt     wireU64                `json:"created_at"`
	SizeBytes     wireU64                `json:"size_bytes"`
	MessagesCount wireU64                `json:"messages_count"`
	TopicsCount   uint32                 `json:"topics_count"`
	Options       map[string]optionEntry `json:"options"`
}

type streamDetailsResult struct {
	ID            uint32                 `json:"id"`
	Name          string                 `json:"name"`
	CreatedAt     wireU64                `json:"created_at"`
	SizeBytes     wireU64                `json:"size_bytes"`
	MessagesCount wireU64                `json:"messages_count"`
	TopicsCount   uint32                 `json:"topics_count"`
	Topics        []topicResult          `json:"topics"`
	Options       map[string]optionEntry `json:"options"`
}

type topicResult struct {
	ID              uint32                 `json:"id"`
	Name            string                 `json:"name"`
	CreatedAt       wireU64                `json:"created_at"`
	SizeBytes       wireU64                `json:"size_bytes"`
	MessagesCount   wireU64                `json:"messages_count"`
	PartitionsCount uint32                 `json:"partitions_count"`
	Options         map[string]optionEntry `json:"options"`
}

type topicDetailsResult struct {
	ID              uint32                 `json:"id"`
	Name            string                 `json:"name"`
	CreatedAt       wireU64                `json:"created_at"`
	SizeBytes       wireU64                `json:"size_bytes"`
	MessagesCount   wireU64                `json:"messages_count"`
	PartitionsCount uint32                 `json:"partitions_count"`
	Partitions      []partitionResult      `json:"partitions"`
	Options         map[string]optionEntry `json:"options"`
}

type partitionResult struct {
	ID            uint32  `json:"id"`
	CreatedAt     wireU64 `json:"created_at"`
	SegmentsCount uint32  `json:"segments_count"`
	CurrentOffset wireU64 `json:"current_offset"`
	SizeBytes     wireU64 `json:"size_bytes"`
	MessagesCount wireU64 `json:"messages_count"`
}

type polledMessagesResult struct {
	PartitionID   uint32          `json:"partition_id"`
	CurrentOffset wireU64         `json:"current_offset"`
	Count         uint32          `json:"count"`
	Messages      []messageResult `json:"messages"`
}

// headerText is a header key or value in its reversible text form.
type headerText struct {
	Kind  string `json:"kind"`
	Value string `json:"value"`
}

// headerEntry is one user header. A key has a kind of its own, so a raw key
// and a string key with the same bytes are two headers.
type headerEntry struct {
	Key   headerText `json:"key"`
	Value headerText `json:"value"`
}

type messageResult struct {
	Offset          wireU64       `json:"offset"`
	ID              string        `json:"id"`
	Timestamp       wireU64       `json:"timestamp"`
	OriginTimestamp wireU64       `json:"origin_timestamp"`
	Checksum        wireU64       `json:"checksum"`
	Payload         *string       `json:"payload,omitempty"`
	PayloadHex      string        `json:"payload_hex"`
	Headers         []headerEntry `json:"headers"`
}

type consumerGroupResult struct {
	ID              uint32         `json:"id"`
	Name            string         `json:"name"`
	PartitionsCount uint32         `json:"partitions_count"`
	MembersCount    uint32         `json:"members_count"`
	Members         []memberResult `json:"members"`
}

type memberResult struct {
	ID              uint32   `json:"id"`
	PartitionsCount uint32   `json:"partitions_count"`
	Partitions      []uint32 `json:"partitions"`
}

type consumerGroupSummaryResult struct {
	ID              uint32 `json:"id"`
	Name            string `json:"name"`
	PartitionsCount uint32 `json:"partitions_count"`
	MembersCount    uint32 `json:"members_count"`
}

type consumerOffsetResult struct {
	PartitionID   uint32  `json:"partition_id"`
	CurrentOffset wireU64 `json:"current_offset"`
	StoredOffset  wireU64 `json:"stored_offset"`
}

type rawResult struct {
	PayloadHex string `json:"payload_hex"`
}

type optionSpecResult struct {
	Key        string `json:"key"`
	Kind       string `json:"kind"`
	Updatable  bool   `json:"updatable"`
	Resettable bool   `json:"resettable"`
	Secret     bool   `json:"secret"`
	ReadOnly   bool   `json:"read_only"`
	Critical   bool   `json:"critical"`
}

type userResult struct {
	ID        uint32                 `json:"id"`
	Username  string                 `json:"username"`
	Status    string                 `json:"status"`
	CreatedAt wireU64                `json:"created_at"`
	Options   map[string]optionEntry `json:"options"`
}

type userDetailsResult struct {
	ID          uint32                 `json:"id"`
	Username    string                 `json:"username"`
	Status      string                 `json:"status"`
	CreatedAt   wireU64                `json:"created_at"`
	Permissions *permissionsResult     `json:"permissions"`
	Options     map[string]optionEntry `json:"options"`
}

type permissionsResult struct {
	Global map[string]bool `json:"global"`
}

// personalAccessTokenResult has a null expiry_at for a token that never
// expires. The field is never absent.
type personalAccessTokenResult struct {
	Name     string   `json:"name"`
	ExpiryAt *wireU64 `json:"expiry_at"`
}

type rawPersonalAccessTokenResult struct {
	Token string `json:"token"`
}

type receivedMessageResult struct {
	PartitionID uint32        `json:"partition_id"`
	Message     messageResult `json:"message"`
}

type connectionInfoResult struct {
	ServerAddress string `json:"server_address"`
}

type clusterMetadataResult struct {
	Name  string              `json:"name"`
	Nodes []clusterNodeResult `json:"nodes"`
}

type clusterNodeResult struct {
	ReplicaID uint8           `json:"replica_id"`
	Name      string          `json:"name"`
	IP        string          `json:"ip"`
	Endpoints endpointsResult `json:"endpoints"`
	Role      string          `json:"role"`
	Status    string          `json:"status"`
}

type endpointsResult struct {
	TCP       uint16 `json:"tcp"`
	QUIC      uint16 `json:"quic"`
	HTTP      uint16 `json:"http"`
	WebSocket uint16 `json:"websocket"`
}

type clientInfoResult struct {
	ClientID uint32 `json:"client_id"`
	// The SDK has no absent user. It keeps the wire value, u32::MAX for a
	// client that has not signed in.
	UserID              uint32 `json:"user_id"`
	Address             string `json:"address"`
	Transport           string `json:"transport"`
	ConsumerGroupsCount uint32 `json:"consumer_groups_count"`
}

type clientInfoDetailsResult struct {
	ClientID            uint32                      `json:"client_id"`
	UserID              uint32                      `json:"user_id"`
	Address             string                      `json:"address"`
	Transport           string                      `json:"transport"`
	ConsumerGroupsCount uint32                      `json:"consumer_groups_count"`
	ConsumerGroups      []clientConsumerGroupResult `json:"consumer_groups"`
}

type clientConsumerGroupResult struct {
	StreamID uint32 `json:"stream_id"`
	TopicID  uint32 `json:"topic_id"`
	GroupID  uint32 `json:"group_id"`
}

type statsResult struct {
	ProcessID           uint32  `json:"process_id"`
	CPUUsage            float64 `json:"cpu_usage"`
	TotalCPUUsage       float64 `json:"total_cpu_usage"`
	MemoryUsage         wireU64 `json:"memory_usage"`
	TotalMemory         wireU64 `json:"total_memory"`
	AvailableMemory     wireU64 `json:"available_memory"`
	RunTime             wireU64 `json:"run_time"`
	StartTime           wireU64 `json:"start_time"`
	ReadBytes           wireU64 `json:"read_bytes"`
	WrittenBytes        wireU64 `json:"written_bytes"`
	MessagesSizeBytes   wireU64 `json:"messages_size_bytes"`
	StreamsCount        uint32  `json:"streams_count"`
	TopicsCount         uint32  `json:"topics_count"`
	PartitionsCount     uint32  `json:"partitions_count"`
	SegmentsCount       uint32  `json:"segments_count"`
	MessagesCount       wireU64 `json:"messages_count"`
	ClientsCount        uint32  `json:"clients_count"`
	ConsumerGroupsCount uint32  `json:"consumer_groups_count"`
	Hostname            string  `json:"hostname"`
	OSName              string  `json:"os_name"`
	OSVersion           string  `json:"os_version"`
	KernelVersion       string  `json:"kernel_version"`
	IggyServerVersion   string  `json:"iggy_server_version"`
	// The SDK has no absent semver. It keeps the wire value, 0 for a version
	// that is not a semantic version.
	IggyServerSemver uint32               `json:"iggy_server_semver"`
	CacheMetrics     []cacheMetricsResult `json:"cache_metrics"`
	ThreadsCount     uint32               `json:"threads_count"`
	FreeDiskSpace    wireU64              `json:"free_disk_space"`
	TotalDiskSpace   wireU64              `json:"total_disk_space"`
	OpenFilesCount   wireU64              `json:"open_files_count"`
	OpenFilesLimit   wireU64              `json:"open_files_limit"`
}

type cacheMetricsResult struct {
	StreamID    uint32  `json:"stream_id"`
	TopicID     uint32  `json:"topic_id"`
	PartitionID uint32  `json:"partition_id"`
	Hits        wireU64 `json:"hits"`
	Misses      wireU64 `json:"misses"`
	HitRatio    float64 `json:"hit_ratio"`
}

type snapshotResult struct {
	PayloadHex string `json:"payload_hex"`
}

// pageResult has a null next on the last page. The field is never absent.
type pageResult[T any] struct {
	Items []T     `json:"items"`
	Next  *string `json:"next"`
}

func canonicalUserInfo(user iggcon.UserInfo) (userResult, error) {
	options, err := canonicalOptions(user.Options, user.DerivedOptions)
	return userResult{
		ID:        user.Id,
		Username:  user.Username,
		Status:    statusName(user.Status),
		CreatedAt: wireU64(user.CreatedAt),
		Options:   options,
	}, err
}

func canonicalUser(user *iggcon.UserInfoDetails) (userDetailsResult, error) {
	base, err := canonicalUserInfo(user.UserInfo)
	if err != nil {
		return userDetailsResult{}, err
	}
	converted := userDetailsResult{
		ID:        base.ID,
		Username:  base.Username,
		Status:    base.Status,
		CreatedAt: base.CreatedAt,
		Options:   base.Options,
	}
	if user.Permissions != nil {
		converted.Permissions = &permissionsResult{Global: globalView(user.Permissions.Global)}
	}
	return converted, nil
}

func canonicalToken(token iggcon.PersonalAccessTokenInfo) personalAccessTokenResult {
	converted := personalAccessTokenResult{Name: token.Name}
	if token.Expiry != nil {
		expiryAt := wireU64(token.Expiry.UnixMicro())
		converted.ExpiryAt = &expiryAt
	}
	return converted
}

func canonicalOptionSpec(spec iggcon.OptionSpec) optionSpecResult {
	return optionSpecResult{
		Key:        spec.Key,
		Kind:       kindNames[spec.DefaultValue.Kind],
		Updatable:  spec.Updatable,
		Resettable: spec.Resettable,
		Secret:     spec.Secret,
		ReadOnly:   spec.ReadOnly,
		Critical:   spec.Critical,
	}
}

func canonicalStream(stream iggcon.Stream) (streamResult, error) {
	options, err := canonicalOptions(stream.Options, stream.DerivedOptions)
	return streamResult{
		ID:            stream.Id,
		Name:          stream.Name,
		CreatedAt:     wireU64(stream.CreatedAt),
		SizeBytes:     wireU64(stream.SizeBytes),
		MessagesCount: wireU64(stream.MessagesCount),
		TopicsCount:   stream.TopicsCount,
		Options:       options,
	}, err
}

func canonicalStreamDetails(stream *iggcon.StreamDetails) (streamDetailsResult, error) {
	base, err := canonicalStream(stream.Stream)
	if err != nil {
		return streamDetailsResult{}, err
	}
	topics := make([]topicResult, 0, len(stream.Topics))
	for _, topic := range stream.Topics {
		converted, err := canonicalTopic(topic)
		if err != nil {
			return streamDetailsResult{}, err
		}
		topics = append(topics, converted)
	}
	return streamDetailsResult{
		ID:            base.ID,
		Name:          base.Name,
		CreatedAt:     base.CreatedAt,
		SizeBytes:     base.SizeBytes,
		MessagesCount: base.MessagesCount,
		TopicsCount:   base.TopicsCount,
		Topics:        topics,
		Options:       base.Options,
	}, nil
}

func canonicalTopic(topic iggcon.Topic) (topicResult, error) {
	options, err := canonicalOptions(topic.Options, topic.DerivedOptions)
	return topicResult{
		ID:              topic.Id,
		Name:            topic.Name,
		CreatedAt:       wireU64(topic.CreatedAt),
		SizeBytes:       wireU64(topic.Size),
		MessagesCount:   wireU64(topic.MessagesCount),
		PartitionsCount: topic.PartitionsCount,
		Options:         options,
	}, err
}

func canonicalTopicDetails(topic *iggcon.TopicDetails) (topicDetailsResult, error) {
	base, err := canonicalTopic(topic.Topic)
	if err != nil {
		return topicDetailsResult{}, err
	}
	partitions := make([]partitionResult, 0, len(topic.Partitions))
	for _, partition := range topic.Partitions {
		partitions = append(partitions, canonicalPartition(partition))
	}
	return topicDetailsResult{
		ID:              base.ID,
		Name:            base.Name,
		CreatedAt:       base.CreatedAt,
		SizeBytes:       base.SizeBytes,
		MessagesCount:   base.MessagesCount,
		PartitionsCount: base.PartitionsCount,
		Partitions:      partitions,
		Options:         base.Options,
	}, nil
}

func canonicalPartition(partition iggcon.PartitionContract) partitionResult {
	return partitionResult{
		ID:            partition.Id,
		CreatedAt:     wireU64(partition.CreatedAt),
		SegmentsCount: partition.SegmentsCount,
		CurrentOffset: wireU64(partition.CurrentOffset),
		SizeBytes:     wireU64(partition.SizeBytes),
		MessagesCount: wireU64(partition.MessagesCount),
	}
}

func canonicalPolled(polled *iggcon.PolledMessage) (polledMessagesResult, error) {
	messages := make([]messageResult, 0, len(polled.Messages))
	for _, message := range polled.Messages {
		converted, err := canonicalMessage(message)
		if err != nil {
			return polledMessagesResult{}, err
		}
		messages = append(messages, converted)
	}
	return polledMessagesResult{
		PartitionID:   polled.PartitionId,
		CurrentOffset: wireU64(polled.CurrentOffset),
		Count:         polled.MessageCount,
		Messages:      messages,
	}, nil
}

func canonicalMessage(message iggcon.IggyMessage) (messageResult, error) {
	converted := messageResult{
		Offset:          wireU64(message.Header.Offset),
		ID:              messageIDText(message.Header.Id),
		Timestamp:       wireU64(message.Header.Timestamp),
		OriginTimestamp: wireU64(message.Header.OriginTimestamp),
		Checksum:        wireU64(message.Header.Checksum),
		PayloadHex:      hex.EncodeToString(message.Payload),
		Headers:         []headerEntry{},
	}
	if utf8.Valid(message.Payload) {
		text := string(message.Payload)
		converted.Payload = &text
	}
	if len(message.UserHeaders) > 0 {
		entries, err := iggcon.DeserializeHeaders(message.UserHeaders)
		if err != nil {
			return messageResult{}, err
		}
		for _, entry := range entries {
			keyKind, key, err := valueText(iggcon.HeaderValue(entry.Key))
			if err != nil {
				return messageResult{}, err
			}
			valueKind, value, err := valueText(entry.Value)
			if err != nil {
				return messageResult{}, err
			}
			converted.Headers = append(converted.Headers, headerEntry{
				Key:   headerText{Kind: keyKind, Value: key},
				Value: headerText{Kind: valueKind, Value: value},
			})
		}
	}
	return converted, nil
}

func canonicalGroup(group *iggcon.ConsumerGroupDetails) consumerGroupResult {
	members := make([]memberResult, 0, len(group.Members))
	for _, member := range group.Members {
		partitions := member.Partitions
		if partitions == nil {
			partitions = []uint32{}
		}
		members = append(members, memberResult{
			ID:              member.ID,
			PartitionsCount: member.PartitionsCount,
			Partitions:      partitions,
		})
	}
	return consumerGroupResult{
		ID:              group.Id,
		Name:            group.Name,
		PartitionsCount: group.PartitionsCount,
		MembersCount:    group.MembersCount,
		Members:         members,
	}
}

func canonicalGroupSummary(group iggcon.ConsumerGroup) consumerGroupSummaryResult {
	return consumerGroupSummaryResult{
		ID:              group.Id,
		Name:            group.Name,
		PartitionsCount: group.PartitionsCount,
		MembersCount:    group.MembersCount,
	}
}

func canonicalOffset(offset *iggcon.ConsumerOffsetInfo) consumerOffsetResult {
	return consumerOffsetResult{
		PartitionID:   offset.PartitionId,
		CurrentOffset: wireU64(offset.CurrentOffset),
		StoredOffset:  wireU64(offset.StoredOffset),
	}
}

func canonicalClusterMetadata(metadata *iggcon.ClusterMetadata) clusterMetadataResult {
	nodes := make([]clusterNodeResult, 0, len(metadata.Nodes))
	for _, node := range metadata.Nodes {
		nodes = append(nodes, clusterNodeResult{
			ReplicaID: node.ReplicaID,
			Name:      node.Name,
			IP:        node.IP,
			Endpoints: endpointsResult{
				TCP:       node.Endpoints.Tcp,
				QUIC:      node.Endpoints.Quic,
				HTTP:      node.Endpoints.Http,
				WebSocket: node.Endpoints.WebSocket,
			},
			Role:   node.Role.String(),
			Status: node.Status.String(),
		})
	}
	return clusterMetadataResult{Name: metadata.Name, Nodes: nodes}
}

func canonicalClient(client iggcon.ClientInfo) clientInfoResult {
	return clientInfoResult{
		ClientID:            client.ID,
		UserID:              client.UserID,
		Address:             client.Address,
		Transport:           canonicalTransport(client.Transport),
		ConsumerGroupsCount: client.ConsumerGroupsCount,
	}
}

func canonicalClientDetails(client *iggcon.ClientInfoDetails) clientInfoDetailsResult {
	base := canonicalClient(client.ClientInfo)
	groups := make([]clientConsumerGroupResult, 0, len(client.ConsumerGroups))
	for _, group := range client.ConsumerGroups {
		groups = append(groups, clientConsumerGroupResult{
			StreamID: group.StreamId,
			TopicID:  group.TopicId,
			GroupID:  group.GroupId,
		})
	}
	return clientInfoDetailsResult{
		ClientID:            base.ClientID,
		UserID:              base.UserID,
		Address:             base.Address,
		Transport:           base.Transport,
		ConsumerGroupsCount: base.ConsumerGroupsCount,
		ConsumerGroups:      groups,
	}
}

// canonicalTransport turns the transport name of the SDK, such as tcp, into
// the name of the corpus, such as TCP. Other names pass through.
func canonicalTransport(transport string) string {
	switch transport {
	case string(iggcon.Tcp):
		return "TCP"
	case string(iggcon.Quic):
		return "QUIC"
	case string(iggcon.Http):
		return "HTTP"
	case string(iggcon.WebSocket):
		return "WebSocket"
	case iggcon.TransportIpc:
		return "IPC"
	default:
		return transport
	}
}

func canonicalStats(stats *iggcon.Stats) statsResult {
	metrics := make([]cacheMetricsResult, 0, len(stats.CacheMetrics))
	for _, metric := range stats.CacheMetrics {
		metrics = append(metrics, cacheMetricsResult{
			StreamID:    metric.StreamId,
			TopicID:     metric.TopicId,
			PartitionID: metric.PartitionId,
			Hits:        wireU64(metric.Hits),
			Misses:      wireU64(metric.Misses),
			HitRatio:    float64(metric.HitRatio),
		})
	}
	return statsResult{
		ProcessID:           stats.ProcessId,
		CPUUsage:            float64(stats.CpuUsage),
		TotalCPUUsage:       float64(stats.TotalCpuUsage),
		MemoryUsage:         wireU64(stats.MemoryUsage),
		TotalMemory:         wireU64(stats.TotalMemory),
		AvailableMemory:     wireU64(stats.AvailableMemory),
		RunTime:             wireU64(stats.RunTime),
		StartTime:           wireU64(stats.StartTime),
		ReadBytes:           wireU64(stats.ReadBytes),
		WrittenBytes:        wireU64(stats.WrittenBytes),
		MessagesSizeBytes:   wireU64(stats.MessagesSizeBytes),
		StreamsCount:        stats.StreamsCount,
		TopicsCount:         stats.TopicsCount,
		PartitionsCount:     stats.PartitionsCount,
		SegmentsCount:       stats.SegmentsCount,
		MessagesCount:       wireU64(stats.MessagesCount),
		ClientsCount:        stats.ClientsCount,
		ConsumerGroupsCount: stats.ConsumerGroupsCount,
		Hostname:            stats.Hostname,
		OSName:              stats.OsName,
		OSVersion:           stats.OsVersion,
		KernelVersion:       stats.KernelVersion,
		IggyServerVersion:   stats.IggyServerVersion,
		IggyServerSemver:    stats.IggyServerSemver,
		CacheMetrics:        metrics,
		ThreadsCount:        stats.ThreadsCount,
		FreeDiskSpace:       wireU64(stats.FreeDiskSpace),
		TotalDiskSpace:      wireU64(stats.TotalDiskSpace),
		OpenFilesCount:      wireU64(stats.OpenFilesCount),
		OpenFilesLimit:      wireU64(stats.OpenFilesLimit),
	}
}

// canonicalPage converts the items of a page in their order, and writes its
// cursor in the text form of the SDK.
func canonicalPage[S, T any](page *iggcon.Page[S], convert func(S) (T, error)) (pageResult[T], error) {
	items := make([]T, 0, len(page.Items))
	for _, item := range page.Items {
		value, err := convert(item)
		if err != nil {
			return pageResult[T]{}, err
		}
		items = append(items, value)
	}
	paged := pageResult[T]{Items: items}
	if page.Next != nil {
		next := page.Next.String()
		paged.Next = &next
	}
	return paged, nil
}

// infallible adapts a converter that cannot fail to canonicalPage.
func infallible[S, T any](convert func(S) T) func(S) (T, error) {
	return func(item S) (T, error) { return convert(item), nil }
}

// canonicalOptions joins the keys that the client set and the keys that the
// server derived into one map with the explicit flag of each.
func canonicalOptions(explicit, derived map[string]iggcon.HeaderValue) (map[string]optionEntry, error) {
	options := map[string]optionEntry{}
	add := func(values map[string]iggcon.HeaderValue, isExplicit bool) error {
		for key, value := range values {
			kind, text, err := valueText(value)
			if err != nil {
				return fmt.Errorf("option %s: %w", key, err)
			}
			options[key] = optionEntry{Value: text, Kind: kind, Explicit: isExplicit}
		}
		return nil
	}
	if err := add(derived, false); err != nil {
		return nil, err
	}
	if err := add(explicit, true); err != nil {
		return nil, err
	}
	return options, nil
}

var kindNames = map[iggcon.HeaderKind]string{
	iggcon.Raw: "raw", iggcon.String: "string", iggcon.Bool: "bool",
	iggcon.Int8: "int8", iggcon.Int16: "int16", iggcon.Int32: "int32", iggcon.Int64: "int64",
	iggcon.Int128: "int128", iggcon.Uint8: "uint8", iggcon.Uint16: "uint16", iggcon.Uint32: "uint32",
	iggcon.Uint64: "uint64", iggcon.Uint128: "uint128", iggcon.Float: "float32", iggcon.Double: "float64",
}

// valueText is the reversible text of a value: UTF-8 for strings, true or
// false, base-10 integers, padded standard base64 for raw bytes, and 0x with
// the IEEE-754 bits in fixed-width lowercase hex for floats.
func valueText(value iggcon.HeaderValue) (string, string, error) {
	kind, known := kindNames[value.Kind]
	if !known {
		return "", "", fmt.Errorf("unknown header kind %d", value.Kind)
	}
	bytes := value.Value
	if size := value.Kind.ExpectedSize(); size > 0 && len(bytes) != size {
		return "", "", fmt.Errorf("a %s value of %d bytes", kind, len(bytes))
	}
	switch value.Kind {
	case iggcon.Raw:
		return kind, base64.StdEncoding.EncodeToString(bytes), nil
	case iggcon.String:
		return kind, string(bytes), nil
	case iggcon.Bool:
		return kind, strconv.FormatBool(bytes[0] == 1), nil
	case iggcon.Int8:
		return kind, strconv.FormatInt(int64(int8(bytes[0])), 10), nil
	case iggcon.Int16:
		return kind, strconv.FormatInt(int64(int16(binary.LittleEndian.Uint16(bytes))), 10), nil
	case iggcon.Int32:
		return kind, strconv.FormatInt(int64(int32(binary.LittleEndian.Uint32(bytes))), 10), nil
	case iggcon.Int64:
		return kind, strconv.FormatInt(int64(binary.LittleEndian.Uint64(bytes)), 10), nil
	case iggcon.Uint8:
		return kind, strconv.FormatUint(uint64(bytes[0]), 10), nil
	case iggcon.Uint16:
		return kind, strconv.FormatUint(uint64(binary.LittleEndian.Uint16(bytes)), 10), nil
	case iggcon.Uint32:
		return kind, strconv.FormatUint(uint64(binary.LittleEndian.Uint32(bytes)), 10), nil
	case iggcon.Uint64:
		return kind, strconv.FormatUint(binary.LittleEndian.Uint64(bytes), 10), nil
	case iggcon.Int128, iggcon.Uint128:
		return kind, littleEndian128(bytes, value.Kind == iggcon.Int128).String(), nil
	case iggcon.Float:
		return kind, fmt.Sprintf("0x%08x", binary.LittleEndian.Uint32(bytes)), nil
	default:
		return kind, fmt.Sprintf("0x%016x", binary.LittleEndian.Uint64(bytes)), nil
	}
}

// valueFromText reverses valueText.
func valueFromText(kindName, text string) (iggcon.HeaderValue, error) {
	var kind iggcon.HeaderKind
	for candidate, name := range kindNames {
		if name == kindName {
			kind = candidate
		}
	}
	value := iggcon.HeaderValue{Kind: kind}
	switch kind {
	case iggcon.Raw:
		decoded, err := base64.StdEncoding.DecodeString(text)
		value.Value = decoded
		return value, err
	case iggcon.String:
		value.Value = []byte(text)
		return value, nil
	case iggcon.Bool:
		parsed, err := strconv.ParseBool(text)
		value.Value = []byte{0}
		if parsed {
			value.Value[0] = 1
		}
		return value, err
	case iggcon.Int8, iggcon.Int16, iggcon.Int32, iggcon.Int64:
		parsed, err := strconv.ParseInt(text, 10, kind.ExpectedSize()*8)
		value.Value = littleEndianBytes(uint64(parsed), kind.ExpectedSize())
		return value, err
	case iggcon.Uint8, iggcon.Uint16, iggcon.Uint32, iggcon.Uint64:
		parsed, err := strconv.ParseUint(text, 10, kind.ExpectedSize()*8)
		value.Value = littleEndianBytes(parsed, kind.ExpectedSize())
		return value, err
	case iggcon.Int128, iggcon.Uint128:
		number, ok := new(big.Int).SetString(text, 10)
		if !ok || !fits128(number, kind == iggcon.Int128) {
			return value, fmt.Errorf("%q is not a %s", text, kindName)
		}
		value.Value = bytes128(number)
		return value, nil
	case iggcon.Float, iggcon.Double:
		if len(text) < 3 || text[:2] != "0x" {
			return value, fmt.Errorf("%q is not 0x and IEEE-754 bits", text)
		}
		bits, err := strconv.ParseUint(text[2:], 16, kind.ExpectedSize()*8)
		value.Value = littleEndianBytes(bits, kind.ExpectedSize())
		return value, err
	default:
		return value, fmt.Errorf("unknown header kind %q", kindName)
	}
}

func headerEntries(headers []headerEntry) ([]iggcon.HeaderEntry, error) {
	entries := make([]iggcon.HeaderEntry, 0, len(headers))
	for _, header := range headers {
		key, err := valueFromText(header.Key.Kind, header.Key.Value)
		if err != nil {
			return nil, err
		}
		value, err := valueFromText(header.Value.Kind, header.Value.Value)
		if err != nil {
			return nil, err
		}
		entries = append(entries, iggcon.HeaderEntry{
			Key:   iggcon.HeaderKey(key),
			Value: value,
		})
	}
	return entries, nil
}

// messageIDText is the u128 id as decimal text. The id bytes are little endian,
// as on the wire.
func messageIDText(id iggcon.MessageID) string {
	return littleEndian128(id[:], false).String()
}

func messageIDFromText(text string) (iggcon.MessageID, error) {
	var id iggcon.MessageID
	number, ok := new(big.Int).SetString(text, 10)
	if !ok || !fits128(number, false) {
		return id, fmt.Errorf("%q is not a u128", text)
	}
	copy(id[:], bytes128(number))
	return id, nil
}

func littleEndian128(bytes []byte, signed bool) *big.Int {
	bigEndian := make([]byte, len(bytes))
	for index, value := range bytes {
		bigEndian[len(bytes)-1-index] = value
	}
	number := new(big.Int).SetBytes(bigEndian)
	if signed && len(bytes) > 0 && bytes[len(bytes)-1]&0x80 != 0 {
		number.Sub(number, new(big.Int).Lsh(big.NewInt(1), uint(len(bytes)*8)))
	}
	return number
}

func fits128(number *big.Int, signed bool) bool {
	if !signed {
		return number.Sign() >= 0 && number.BitLen() <= 128
	}
	// A negative number n has the two's complement bits of -n-1.
	if number.Sign() < 0 {
		number = new(big.Int).Not(number)
	}
	return number.BitLen() <= 127
}

// bytes128 writes a number that fits128 accepted.
func bytes128(number *big.Int) []byte {
	value := new(big.Int).Set(number)
	if value.Sign() < 0 {
		value.Add(value, new(big.Int).Lsh(big.NewInt(1), 128))
	}
	bigEndian := value.FillBytes(make([]byte, 16))
	littleEndian := make([]byte, 16)
	for index, byteValue := range bigEndian {
		littleEndian[15-index] = byteValue
	}
	return littleEndian
}

func littleEndianBytes(value uint64, size int) []byte {
	all := make([]byte, 8)
	binary.LittleEndian.PutUint64(all, value)
	return all[:size]
}
