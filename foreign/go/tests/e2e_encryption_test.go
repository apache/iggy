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

package tests_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/apache/iggy/foreign/go/client"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestE2E_EncryptorStoresCiphertextAndPollsPlaintext(t *testing.T) {
	encryptor, err := iggcon.NewAes256GcmEncryptor(bytes.Repeat([]byte{7}, 32))
	require.NoError(t, err)
	encrypting := connectWith(t, []client.Option{client.WithEncryptor(encryptor)})
	plain := connect(t)
	ctx := context.Background()
	streamId, topicId := scratchTopic(t, plain, 1)

	key, err := iggcon.NewHeaderKeyString("type")
	require.NoError(t, err)
	headers := []iggcon.HeaderEntry{{Key: key, Value: iggcon.HeaderValue{Kind: iggcon.String, Value: []byte("order")}}}
	withHeaders, err := iggcon.NewIggyMessage([]byte("secret payload"), iggcon.WithUserHeaders(headers))
	require.NoError(t, err)
	withoutHeaders, err := iggcon.NewIggyMessage([]byte("another secret"))
	require.NoError(t, err)
	_, err = encrypting.SendMessages(ctx, streamId, topicId, iggcon.PartitionId(0),
		[]iggcon.IggyMessage{withHeaders, withoutHeaders})
	require.NoError(t, err)

	stored, err := plain.PollMessages(ctx, streamId, topicId, 0, iggcon.DefaultConsumer(),
		iggcon.OffsetPollingStrategy(0), countOptions(2, false))
	require.NoError(t, err)
	require.Len(t, stored.Messages, 2)
	assert.NotContains(t, string(stored.Messages[0].Payload), "secret payload", "the server stores ciphertext")
	assert.NotEqual(t, withHeaders.UserHeaders, stored.Messages[0].UserHeaders)
	payload, err := encryptor.Decrypt(stored.Messages[0].Payload)
	require.NoError(t, err)
	assert.Equal(t, "secret payload", string(payload))
	assert.Empty(t, stored.Messages[1].UserHeaders)

	polled, err := encrypting.PollMessages(ctx, streamId, topicId, 0, iggcon.DefaultConsumer(),
		iggcon.OffsetPollingStrategy(0), countOptions(2, false))
	require.NoError(t, err)
	require.Len(t, polled.Messages, 2)
	assert.Equal(t, "secret payload", string(polled.Messages[0].Payload))
	assert.Equal(t, "another secret", string(polled.Messages[1].Payload))
	assert.Empty(t, polled.Messages[1].UserHeaders)
	entries, err := iggcon.DeserializeHeaders(polled.Messages[0].UserHeaders)
	require.NoError(t, err)
	assert.Equal(t, headers, entries)
}

func TestE2E_EncryptorRoundTripsWithS2(t *testing.T) {
	encryptor, err := iggcon.NewAes256GcmEncryptor(bytes.Repeat([]byte{7}, 32))
	require.NoError(t, err)
	ctx := context.Background()
	streamId, topicId := scratchTopic(t, connect(t), 1)
	encrypting := connectWith(t, []client.Option{client.WithEncryptor(encryptor)})
	encrypting.(*client.IggyClient).Client.(*tcp.IggyTcpClient).MessageCompression = iggcon.MESSAGE_COMPRESSION_S2
	payloads := []string{"", "abc", strings.Repeat("a longer payload ", 1000)}
	messages := make([]iggcon.IggyMessage, len(payloads))
	for i, payload := range payloads {
		messages[i] = iggcon.IggyMessage{Payload: []byte(payload)}
	}

	_, err = encrypting.SendMessages(ctx, streamId, topicId, iggcon.PartitionId(0), messages)
	require.NoError(t, err)

	polled, err := encrypting.PollMessages(ctx, streamId, topicId, 0, iggcon.DefaultConsumer(),
		iggcon.OffsetPollingStrategy(0), countOptions(uint32(len(payloads)), false))
	require.NoError(t, err)
	require.Len(t, polled.Messages, len(payloads))
	for i, payload := range payloads {
		assert.Equal(t, payload, string(polled.Messages[i].Payload))
	}
}
