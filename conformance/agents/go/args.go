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
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

// decode reads arguments and refuses a field that the agent does not know,
// so that a new argument shows up as a failure instead of being ignored.
func decode(raw json.RawMessage, target any) error {
	if len(raw) == 0 {
		raw = json.RawMessage("{}")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}

// id is a number for an id or text for a name.
type id struct {
	identifier iggcon.Identifier
}

func (i *id) UnmarshalJSON(raw []byte) error {
	var err error
	var name string
	if json.Unmarshal(raw, &name) == nil {
		i.identifier, err = iggcon.NewIdentifier(name)
		return err
	}
	var number uint32
	if err = json.Unmarshal(raw, &number); err != nil {
		return fmt.Errorf("an identifier is a number or text: %s", raw)
	}
	i.identifier, err = iggcon.NewIdentifier(number)
	return err
}

// keyed reads a one-key object such as {"offset": 3}, or a bare keyword such
// as "first", which has no value.
func keyed(raw []byte) (string, json.RawMessage, error) {
	var keyword string
	if json.Unmarshal(raw, &keyword) == nil {
		return keyword, nil, nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || len(object) != 1 {
		return "", nil, fmt.Errorf("expected a keyword or a one-key object: %s", raw)
	}
	for key, value := range object {
		return key, value, nil
	}
	return "", nil, nil
}

type strategy struct {
	value iggcon.PollingStrategy
}

func (s *strategy) UnmarshalJSON(raw []byte) error {
	key, value, err := keyed(raw)
	if err != nil {
		return err
	}
	switch key {
	case "first":
		s.value = iggcon.FirstPollingStrategy()
	case "last":
		s.value = iggcon.LastPollingStrategy()
	case "next":
		s.value = iggcon.NextPollingStrategy()
	case "offset", "timestamp":
		var number wireU64
		if err = json.Unmarshal(value, &number); err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		if key == "offset" {
			s.value = iggcon.OffsetPollingStrategy(uint64(number))
		} else {
			s.value = iggcon.TimestampPollingStrategy(uint64(number))
		}
	default:
		return fmt.Errorf("unknown strategy %q", key)
	}
	return nil
}

type partitioning struct {
	value iggcon.Partitioning
	// messagesKey is the text of a messages key. The call hands it to the
	// SDK, so that a key that the SDK refuses is an SDK error.
	messagesKey *string
}

func (p *partitioning) UnmarshalJSON(raw []byte) error {
	key, value, err := keyed(raw)
	if err != nil {
		return err
	}
	switch key {
	case "balanced":
		p.value = iggcon.None()
	case "partition_id":
		var partition uint32
		if err = json.Unmarshal(value, &partition); err != nil {
			return err
		}
		p.value = iggcon.PartitionId(partition)
	case "messages_key":
		var text string
		if err = json.Unmarshal(value, &text); err != nil {
			return err
		}
		p.messagesKey = &text
	default:
		return fmt.Errorf("unknown partitioning %q", key)
	}
	return nil
}

// sdkValue is the partitioning of the SDK, which refuses a messages key that
// is empty or longer than 255 bytes.
func (p partitioning) sdkValue() (iggcon.Partitioning, error) {
	if p.messagesKey != nil {
		return iggcon.EntityIdString(*p.messagesKey)
	}
	return p.value, nil
}

type consumer struct {
	value iggcon.Consumer
}

func (c *consumer) UnmarshalJSON(raw []byte) error {
	key, value, err := keyed(raw)
	if err != nil {
		return err
	}
	var target id
	if err = json.Unmarshal(value, &target); err != nil {
		return err
	}
	switch key {
	case "consumer":
		c.value = iggcon.NewSingleConsumer(target.identifier)
	case "group":
		c.value = iggcon.NewGroupConsumer(target.identifier)
	default:
		return fmt.Errorf("unknown consumer kind %q", key)
	}
	return nil
}

func consumerOrDefault(c *consumer) iggcon.Consumer {
	if c == nil {
		return iggcon.DefaultConsumer()
	}
	return c.value
}

// checkpointArg is {message: N}, the message at index N of the last poll of
// the same client. The SDK makes a checkpoint only from a read.
type checkpointArg struct {
	Message uint32 `json:"message"`
}

// expiry is never, server_default or microseconds.
type expiry struct {
	value iggcon.Duration
}

func (e *expiry) UnmarshalJSON(raw []byte) error {
	var keyword string
	if json.Unmarshal(raw, &keyword) == nil {
		switch keyword {
		case "never":
			e.value = iggcon.IggyExpiryNeverExpire
			return nil
		case "server_default":
			e.value = iggcon.IggyExpiryServerDefault
			return nil
		}
	}
	var micros wireU64
	if err := json.Unmarshal(raw, &micros); err != nil {
		return fmt.Errorf("an expiry is never, server_default or microseconds: %w", err)
	}
	e.value = iggcon.Duration(micros)
	return nil
}

// topicSize is unlimited, server_default or bytes.
type topicSize struct {
	value uint64
}

func (t *topicSize) UnmarshalJSON(raw []byte) error {
	var keyword string
	if json.Unmarshal(raw, &keyword) == nil {
		switch keyword {
		case "unlimited":
			t.value = math.MaxUint64
			return nil
		case "server_default":
			t.value = 0
			return nil
		}
	}
	var bytes wireU64
	if err := json.Unmarshal(raw, &bytes); err != nil {
		return fmt.Errorf("a topic size is unlimited, server_default or bytes: %w", err)
	}
	t.value = uint64(bytes)
	return nil
}

func commitPolicy(commit string) (iggcon.CommitPolicy, error) {
	switch commit {
	case "", "manual":
		return iggcon.ManualCommit(), nil
	case "on_read":
		return iggcon.OnReadCommit(), nil
	case "after_processing":
		// Each message once the caller takes the next one, and the last one
		// on close, with no timer.
		return iggcon.AutoCommitPolicy(iggcon.AutoCommit{
			Every: iggcon.CommitEvery{Kind: iggcon.CommitEveryMessage},
			After: iggcon.CommitAfterProcessing,
		}), nil
	default:
		return iggcon.CommitPolicy{}, fmt.Errorf("unknown commit policy %q", commit)
	}
}

// pageArgs are the page arguments of a list: order, direction, limit and the
// cursor text of the page before.
type pageArgs struct {
	Order      string  `json:"order"`
	Descending bool    `json:"descending"`
	Limit      *uint32 `json:"limit"`
	Cursor     *string `json:"cursor"`
}

func (args pageArgs) query() (iggcon.PageQuery, error) {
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

// namedPageArgs add the name filter of a list of named entries.
type namedPageArgs struct {
	pageArgs
	Name *string `json:"name"`
}

func (args namedPageArgs) namedQuery() (iggcon.NamedPageQuery, error) {
	query, err := args.query()
	return iggcon.NamedPageQuery{PageQuery: query, Name: args.Name}, err
}

// metadataStart is earliest, latest, {after: cursor} or {current: token or null}.
type metadataStart struct {
	value iggcon.MetadataChangeStart
}

func (m *metadataStart) UnmarshalJSON(raw []byte) error {
	key, value, err := keyed(raw)
	if err != nil {
		return err
	}
	switch key {
	case "earliest":
		m.value = iggcon.EarliestMetadataChangeStart()
	case "latest":
		m.value = iggcon.LatestMetadataChangeStart()
	case "after":
		var text string
		if err = json.Unmarshal(value, &text); err != nil {
			return err
		}
		cursor, err := iggcon.ParseMetadataChangeCursor(text)
		if err != nil {
			return err
		}
		m.value = iggcon.AfterMetadataChangeStart(cursor)
	case "current":
		var text *string
		if err = json.Unmarshal(value, &text); err != nil {
			return err
		}
		var token *iggcon.MetadataCurrentPageToken
		if text != nil {
			if token, err = iggcon.ParseMetadataCurrentPageToken(*text); err != nil {
				return err
			}
		}
		m.value = iggcon.CurrentMetadataChangeStart(token)
	default:
		return fmt.Errorf("unknown metadata start %q", key)
	}
	return nil
}

func userStatus(status *string) (iggcon.UserStatus, error) {
	if status == nil || *status == "active" {
		return iggcon.Active, nil
	}
	if *status == "inactive" {
		return iggcon.Inactive, nil
	}
	return iggcon.Active, fmt.Errorf("unknown user status %q", *status)
}

// sdkPermissions is nil for absent permissions, which leaves a user with none.
func sdkPermissions(permissions *permissionsArg) *iggcon.Permissions {
	if permissions == nil {
		return nil
	}
	global := permissions.Global
	return &iggcon.Permissions{Global: iggcon.GlobalPermissions{
		ManageServers: global.ManageServers, ReadServers: global.ReadServers,
		ManageUsers: global.ManageUsers, ReadUsers: global.ReadUsers,
		ManageStreams: global.ManageStreams, ReadStreams: global.ReadStreams,
		ManageTopics: global.ManageTopics, ReadTopics: global.ReadTopics,
		PollMessages: global.PollMessages, SendMessages: global.SendMessages,
	}}
}

func snapshotCompression(name string) (iggcon.SnapshotCompression, error) {
	switch name {
	case "stored":
		return iggcon.SnapshotCompressionStored, nil
	case "deflated":
		return iggcon.SnapshotCompressionDeflated, nil
	case "bzip2":
		return iggcon.SnapshotCompressionBzip2, nil
	case "zstd":
		return iggcon.SnapshotCompressionZstd, nil
	case "lzma":
		return iggcon.SnapshotCompressionLzma, nil
	case "xz":
		return iggcon.SnapshotCompressionXz, nil
	default:
		return 0, fmt.Errorf("unknown snapshot compression %q", name)
	}
}

func snapshotType(name string) (iggcon.SystemSnapshotType, error) {
	switch name {
	case "filesystem_overview":
		return iggcon.SystemSnapshotTypeFilesystemOverview, nil
	case "process_list":
		return iggcon.SystemSnapshotTypeProcessList, nil
	case "resource_usage":
		return iggcon.SystemSnapshotTypeResourceUsage, nil
	case "test":
		return iggcon.SystemSnapshotTypeTest, nil
	case "server_logs":
		return iggcon.SystemSnapshotTypeServerLogs, nil
	case "server_config":
		return iggcon.SystemSnapshotTypeServerConfig, nil
	case "all":
		return iggcon.SystemSnapshotTypeAll, nil
	default:
		return 0, fmt.Errorf("unknown snapshot type %q", name)
	}
}

// milliseconds is the duration of a count of milliseconds, which fails when a
// time.Duration cannot hold it.
func milliseconds(value *wireU64) (time.Duration, error) {
	if value == nil {
		return 0, nil
	}
	if uint64(*value) > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return 0, fmt.Errorf("%d milliseconds do not fit in a time.Duration", uint64(*value))
	}
	return time.Duration(*value) * time.Millisecond, nil
}

type messageArg struct {
	ID         *string       `json:"id"`
	Payload    *string       `json:"payload"`
	PayloadHex *string       `json:"payload_hex"`
	Headers    []headerEntry `json:"headers"`
}

func (m messageArg) message() (iggcon.IggyMessage, error) {
	var payload []byte
	switch {
	case m.Payload != nil && m.PayloadHex == nil:
		payload = []byte(*m.Payload)
	case m.Payload == nil && m.PayloadHex != nil:
		decoded, err := hex.DecodeString(*m.PayloadHex)
		if err != nil {
			return iggcon.IggyMessage{}, err
		}
		payload = decoded
	default:
		return iggcon.IggyMessage{}, fmt.Errorf("a message needs exactly one of payload and payload_hex")
	}
	var options []iggcon.IggyMessageOpt
	if m.ID != nil {
		messageID, err := messageIDFromText(*m.ID)
		if err != nil {
			return iggcon.IggyMessage{}, err
		}
		options = append(options, iggcon.WithID(messageID))
	}
	if len(m.Headers) > 0 {
		entries, err := headerEntries(m.Headers)
		if err != nil {
			return iggcon.IggyMessage{}, err
		}
		options = append(options, iggcon.WithUserHeaders(entries))
	}
	return iggcon.NewIggyMessage(payload, options...)
}
