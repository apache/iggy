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
	"github.com/onsi/gomega"
)

// OPERATIONS

func successfullyCreateAccessToken(name string, client iggcon.Client) string {
	result, err := client.CreatePersonalAccessToken(context.Background(), name, 0)
	itShouldNotReturnError(err)

	return result.Token
}

// deleteAccessTokenAfterTests deletes a token of the root user, so repeated
// runs do not fill the token limit of the server.
func deleteAccessTokenAfterTests(name string, client iggcon.Client) {
	_ = client.DeletePersonalAccessToken(context.Background(), name)
}

// ASSERTIONS

func itShouldSuccessfullyCreateAccessToken(name string, client iggcon.Client) {
	tokens, err := client.GetPersonalAccessTokens(context.Background())

	itShouldNotReturnError(err)
	itShouldContainSpecificAccessToken(name, tokens)
}

func itShouldSuccessfullyDeleteAccessToken(name string, client iggcon.Client) {
	tokens, err := client.GetPersonalAccessTokens(context.Background())

	itShouldNotReturnError(err)
	found := false
	for _, s := range tokens {
		if s.Name == name {
			found = true
			break
		}
	}

	ginkgo.It("should not fetch token with name "+name, func() {
		gomega.Expect(found).To(gomega.BeFalse(), "Token with name %s exists", name)
	})
}

func itShouldBePossibleToLogInWithAccessToken(token string) {
	ms := createClient()
	defer closeClient(ms)
	userId, err := ms.LoginWithPersonalAccessToken(context.Background(), token)

	itShouldNotReturnError(err)
	ginkgo.It("should return userId", func() {
		gomega.Expect(userId).NotTo(gomega.BeNil())
	})
}

func itShouldContainSpecificAccessToken(name string, tokens []iggcon.PersonalAccessTokenInfo) {
	ginkgo.It("should fetch at least one user", func() {
		gomega.Expect(len(tokens)).NotTo(gomega.Equal(0))
	})

	var token iggcon.PersonalAccessTokenInfo
	found := false

	for _, s := range tokens {
		if s.Name == name {
			token = s
			found = true
			break
		}
	}

	ginkgo.It("should fetch token with name "+name, func() {
		gomega.Expect(found).To(gomega.BeTrue(), "Token with name %s not found", name)
		gomega.Expect(token.Name).To(gomega.Equal(name))
	})
}
