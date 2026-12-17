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

/// The context files and the [`common::ContextManager`] that reads and changes them.
pub mod common;

/// `iggy context create`.
pub mod create_context;
/// `iggy context delete`.
pub mod delete_context;
/// `iggy context list`.
pub mod get_contexts;
/// `iggy context show`: the settings of one context, secrets masked.
pub mod show_context;
/// `iggy context use`: choose the active context.
pub mod use_context;
