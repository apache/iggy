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

/// `iggy user password`.
pub mod change_password;
/// `iggy user create`.
pub mod create_user;
/// `iggy user delete`.
pub mod delete_user;
/// `iggy user grant` and `iggy user revoke`.
pub mod edit_permissions;
/// `iggy user get`.
pub mod get_user;
/// `iggy user list`.
pub mod get_users;
/// `iggy user permissions`.
pub mod update_permissions;
/// `iggy user name` and `iggy user status`.
pub mod update_user;
