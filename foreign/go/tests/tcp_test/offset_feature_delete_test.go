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

package tcp_test

import (
	"context"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/onsi/ginkgo/v2"
)

var _ = ginkgo.Describe("DELETE CONSUMER OFFSET:", func() {
	prefix := "DeleteConsumerOffset"
	ginkgo.When("User is logged in", func() {
		ginkgo.Context("and deletes an existing consumer offset after storing it", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			topicId, _ := successfullyCreateTopic(streamId, client)
			groupId, _ := successfullyCreateConsumer(streamId, topicId, client)

			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			topicIdentifier, _ := iggcon.NewIdentifier(topicId)
			groupIdentifier, _ := iggcon.NewIdentifier(groupId)

			partitionId := uint32(0)
			testOffset := uint64(1)
			consumer := iggcon.NewSingleConsumer(groupIdentifier)

			// send test messages
			messages := createDefaultMessages()
			_, err := client.SendMessages(
				context.Background(),
				streamIdentifier,
				topicIdentifier,
				iggcon.PartitionId(partitionId),
				messages,
			)
			itShouldNotReturnError(err)

			// store consumer offset
			err = client.StoreConsumerOffset(
				context.Background(),
				consumer,
				streamIdentifier,
				topicIdentifier,
				testOffset,
				&partitionId,
			)
			itShouldNotReturnError(err)

			// verify offset was stored
			storedOffset, err := client.GetConsumerOffset(
				context.Background(), consumer, streamIdentifier, topicIdentifier, &partitionId,
			)
			itShouldNotReturnError(err)
			itShouldReturnStoredConsumerOffset(storedOffset, partitionId, testOffset)

			// delete the offset
			err = client.DeleteConsumerOffset(
				context.Background(), consumer, streamIdentifier, topicIdentifier, &partitionId,
			)
			itShouldNotReturnError(err)

			// verify offset was deleted
			storedOffset, err = client.GetConsumerOffset(
				context.Background(), consumer, streamIdentifier, topicIdentifier, &partitionId,
			)
			itShouldNotReturnError(err)
			itShouldReturnNilOffsetForNewConsumerGroup(storedOffset)
		})

		ginkgo.Context("and attempts to delete a non-existing consumer offset", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			topicId, _ := successfullyCreateTopic(streamId, client)
			groupId, _ := successfullyCreateConsumer(streamId, topicId, client)

			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			topicIdentifier, _ := iggcon.NewIdentifier(topicId)
			groupIdentifier, _ := iggcon.NewIdentifier(groupId)

			partitionId := uint32(1)
			consumer := iggcon.NewSingleConsumer(groupIdentifier)

			err := client.DeleteConsumerOffset(
				context.Background(),
				consumer,
				streamIdentifier,
				topicIdentifier,
				&partitionId,
			)
			itShouldReturnSpecificError(err, ierror.ErrConsumerOffsetNotFound)
		})

		ginkgo.Context("and attempts to delete an offset from a non-existing consumer group", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			topicId, _ := successfullyCreateTopic(streamId, client)

			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			topicIdentifier, _ := iggcon.NewIdentifier(topicId)
			consumer := iggcon.NewGroupConsumer(randomU32Identifier())
			partitionId := uint32(1)

			err := client.DeleteConsumerOffset(
				context.Background(),
				consumer,
				streamIdentifier,
				topicIdentifier,
				&partitionId,
			)

			// The stream and topic resolve, so the server names the group.
			itShouldReturnSpecificError(err, ierror.ErrConsumerGroupIdNotFound)
		})

		ginkgo.Context("and attempts to delete an offset from a non-existing named consumer group", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			topicId, _ := successfullyCreateTopic(streamId, client)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			topicIdentifier, _ := iggcon.NewIdentifier(topicId)
			groupIdentifier, _ := iggcon.NewIdentifier("missing-offset-group")
			partitionId := uint32(1)
			err := client.DeleteConsumerOffset(
				context.Background(), iggcon.NewGroupConsumer(groupIdentifier),
				streamIdentifier, topicIdentifier, &partitionId,
			)
			itShouldReturnSpecificError(err, ierror.ErrConsumerGroupNameNotFound)
		})
		ginkgo.Context("and attempts to delete an offset from a non-existing stream", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			consumer := iggcon.NewGroupConsumer(randomU32Identifier())
			partitionId := uint32(1)

			err := client.DeleteConsumerOffset(
				context.Background(),
				consumer,
				nonExistingStreamIdentifier(client),
				randomU32Identifier(),
				&partitionId)
			itShouldReturnSpecificError(err, ierror.ErrStreamIdNotFound)
		})
	})

	ginkgo.When("User is not logged in", func() {
		ginkgo.Context("and attempts to delete a consumer offset", func() {
			client := createClient()
			defer closeClient(client)
			consumer := iggcon.NewGroupConsumer(randomU32Identifier())
			partitionId := uint32(1)

			err := client.DeleteConsumerOffset(
				context.Background(), consumer, randomU32Identifier(), randomU32Identifier(), &partitionId,
			)
			itShouldReturnUnauthenticatedError(err)
		})
	})
})
