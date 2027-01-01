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

use std::sync::OnceLock;

use ext_php_rs::exception::PhpResult;

use crate::error::{IntoPhpException, to_php_exception};

#[expect(
    clippy::expect_used,
    reason = "PHP binding calls require a working process-wide Tokio runtime"
)]
pub fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

    RUNTIME.get_or_init(|| {
        // The runtime is intentionally lazy and must not be initialized from PHP MINIT.
        // Do not call pcntl_fork() after first use; Tokio worker threads are not inherited.
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to initialize Tokio runtime")
    })
}

/// Runs `future` on the extension runtime and converts any Rust error into a PHP exception only
/// after `block_on` has exited the runtime context.
///
/// Building a PHP exception object can invoke PHP code and trigger a bailout (`longjmp`). Running
/// that conversion after `block_on` guarantees Tokio's thread-local runtime enter guard is always
/// dropped before PHP can longjmp out of the call.
pub fn block_on_result<T, E>(future: impl Future<Output = Result<T, E>>) -> PhpResult<T>
where
    E: IntoPhpException,
{
    runtime().block_on(future).map_err(to_php_exception)
}
