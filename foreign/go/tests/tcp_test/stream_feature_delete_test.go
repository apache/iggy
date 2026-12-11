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

var _ = ginkgo.Describe("DELETE STREAM:", func() {
	prefix := "DeleteStream"
	ginkgo.When("User is logged in", func() {
		ginkgo.Context("and tries to delete existing stream", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			err := client.DeleteStream(context.Background(), streamIdentifier)

			itShouldNotReturnError(err)
			itShouldSuccessfullyDeleteStream(streamId, client)
		})

		ginkgo.Context("and tries to delete non-existing stream", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)

			// A free numeric id can go to a stream of a suite that runs at the same time, and the
			// delete would then remove that stream. No stream holds this unique name.
			missing, _ := iggcon.NewIdentifier(createRandomStringWithPrefix("missing-stream-", 32))
			err := client.DeleteStream(context.Background(), missing)

			itShouldReturnSpecificError(err, ierror.ErrStreamIdNotFound)
		})
	})

	ginkgo.When("User is not logged in", func() {
		ginkgo.Context("and tries to delete stream", func() {
			client := createClient()
			defer closeClient(client)
			err := client.DeleteStream(context.Background(), randomU32Identifier())

			itShouldReturnUnauthenticatedError(err)
		})
	})
})
