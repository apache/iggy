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

var _ = ginkgo.Describe("UPDATE STREAM:", func() {
	prefix := "UpdateStream"
	ginkgo.When("User is logged in", func() {
		ginkgo.Context("and tries to update existing stream with a valid name", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			newName := createRandomString(128)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			err := client.UpdateStream(context.Background(), streamIdentifier, iggcon.StreamUpdate{Name: &newName})
			itShouldNotReturnError(err)
			itShouldSuccessfullyUpdateStream(streamId, newName, client)
		})

		ginkgo.Context("and tries to update stream with duplicate stream name", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			stream1Id, stream1Name := successfullyCreateStream(prefix, client)
			stream2Id, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(stream1Id, client)
			defer deleteStreamAfterTests(stream2Id, client)

			stream2Identifier, _ := iggcon.NewIdentifier(stream2Id)
			err := client.UpdateStream(context.Background(), stream2Identifier, iggcon.StreamUpdate{Name: &stream1Name})

			itShouldReturnSpecificError(err, ierror.ErrStreamNameAlreadyExists)
		})

		ginkgo.Context("and tries to update non-existing stream", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			name := createRandomString(128)
			err := client.UpdateStream(context.Background(), nonExistingStreamIdentifier(client), iggcon.StreamUpdate{Name: &name})

			itShouldReturnSpecificError(err, ierror.ErrStreamIdNotFound)
		})

		ginkgo.Context("and tries to update existing stream with a name that's over 255 characters", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			name := createRandomString(256)
			err := client.UpdateStream(context.Background(), streamIdentifier, iggcon.StreamUpdate{Name: &name})

			itShouldReturnSpecificError(err, ierror.ErrInvalidStreamName)
		})
	})

	ginkgo.When("User is not logged in", func() {
		ginkgo.Context("and tries to update stream", func() {
			client := createClient()
			defer closeClient(client)
			name := createRandomString(128)
			err := client.UpdateStream(context.Background(), randomU32Identifier(), iggcon.StreamUpdate{Name: &name})

			itShouldReturnUnauthenticatedError(err)
		})
	})
})
