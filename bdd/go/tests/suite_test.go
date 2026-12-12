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

package tests

import (
	"os"
	"testing"

	"github.com/cucumber/godog"
)

func TestFeatures(t *testing.T) {
	if feature := os.Getenv("BDD_FEATURE"); feature != "" && feature != "all" && feature != "deferred_polling" {
		t.Fatalf("unknown BDD_FEATURE=%q", feature)
	}

	suite := godog.TestSuite{
		ScenarioInitializer: initDeferredPollingScenario,
		Options: &godog.Options{
			Format:   "pretty",
			Paths:    []string{"../../scenarios/deferred_polling.feature"},
			Strict:   true,
			TestingT: t,
		},
	}
	if suite.Run() != 0 {
		t.Fatal("failing feature tests")
	}
}
