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
	"fmt"
	"os"
)

// addressVariable names the TCP address of the server under test. TestTcp
// skips the suite when it is unset, as the other suites of foreign/go/tests do.
const addressVariable = "IGGY_TCP_ADDRESS"

// tlsVariable is "true" when the server under test speaks TLS on its TCP
// port, as in the other suites of foreign/go/tests. TestTcp then skips the
// suite, because its client dials plaintext.
const tlsVariable = "IGGY_TCP_TLS_ENABLED"

// required reads a variable that a run against a server must set. A default
// here would run the specs against whatever listens on the fallback address,
// so a missing value aborts the suite instead.
func required(name string) string {
	value, ok := os.LookupEnv(name)
	if !ok || value == "" {
		panic(fmt.Sprintf("%s must be set to run the TCP suite against a server", name))
	}
	return value
}

// serverAddress returns the address of the server under test.
func serverAddress() string {
	return required(addressVariable)
}

// rootCredentials returns the root username and password.
func rootCredentials() (string, string) {
	return required("IGGY_ROOT_USERNAME"), required("IGGY_ROOT_PASSWORD")
}
