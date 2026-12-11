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
	"os"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

// TestTcp runs the specs of this folder against the plaintext server at
// IGGY_TCP_ADDRESS, signed in with IGGY_ROOT_USERNAME and IGGY_ROOT_PASSWORD.
func TestTcp(t *testing.T) {
	if os.Getenv(addressVariable) == "" {
		t.Skip("set IGGY_TCP_ADDRESS, IGGY_ROOT_USERNAME and IGGY_ROOT_PASSWORD to run the TCP suite against a server")
	}
	if os.Getenv(tlsVariable) == "true" {
		t.Skip("the TCP suite dials plaintext, so it does not run against a server with IGGY_TCP_TLS_ENABLED=true")
	}
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "My Feature Suite")
}
