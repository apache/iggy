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
	"github.com/onsi/ginkgo/v2"
)

var _ = ginkgo.Describe("UPDATE USER PERMISSIONS:", func() {
	ginkgo.When("User is logged in", func() {
		ginkgo.Context("tries to update permissions of existing user", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			userId := successfullyCreateUser(createRandomString(16), client)
			identifier, _ := iggcon.NewIdentifier(userId)
			defer deleteUserAfterTests(identifier, client)

			err := client.UpdatePermissions(
				context.Background(),
				identifier,
				&iggcon.Permissions{
					Global: iggcon.GlobalPermissions{
						ManageServers: false,
						ReadServers:   false,
						ManageUsers:   false,
						ReadUsers:     false,
						ManageStreams: false,
						ReadStreams:   false,
						ManageTopics:  false,
						ReadTopics:    false,
						PollMessages:  false,
						SendMessages:  false,
					},
				})

			itShouldNotReturnError(err)
			itShouldSuccessfullyUpdateUserPermissions(userId, client)
		})
	})

	ginkgo.When("User is not logged in", func() {
		ginkgo.Context("and tries to change user permissions", func() {
			client := createClient()
			defer closeClient(client)
			username := createRandomString(16)
			err := client.UpdateUser(
				context.Background(),
				randomU32Identifier(),
				iggcon.UserUpdate{Username: &username},
			)
			itShouldReturnUnauthenticatedError(err)
		})
	})
})
