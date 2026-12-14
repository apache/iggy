# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

CARGO_TARGET_DIR ?= target

modules/iggy_php.so: Cargo.toml $(wildcard src/*.rs)
	PHP="$(PHP_EXECUTABLE)" PHP_CONFIG="$(PHP_CONFIG)" cargo build --release --target-dir "$(CARGO_TARGET_DIR)"
	mkdir -p modules
	cp "$(CARGO_TARGET_DIR)/release/libiggy_php.$(SHLIB_SUFFIX_NAME)" "$@"
