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

use strum::{Display, EnumString, IntoStaticStr};

/// HTTP request method, kept dependency-free so `iggy_common` carries no
/// concrete HTTP client type. Defaults to `Get`.
#[derive(Clone, Copy, Debug, Default, Display, PartialEq, Eq, EnumString, IntoStaticStr)]
pub enum HttpMethod {
    /// `GET`: read a resource.
    #[default]
    #[strum(serialize = "GET")]
    Get,
    /// `POST`: create a resource or run an action.
    #[strum(serialize = "POST")]
    Post,
    /// `PUT`: replace a resource.
    #[strum(serialize = "PUT")]
    Put,
    /// `PATCH`: change a part of a resource.
    #[strum(serialize = "PATCH")]
    Patch,
    /// `DELETE`: delete a resource.
    #[strum(serialize = "DELETE")]
    Delete,
    /// `HEAD`: read only the headers that a `GET` returns.
    #[strum(serialize = "HEAD")]
    Head,
    /// `OPTIONS`: ask which methods a resource allows.
    #[strum(serialize = "OPTIONS")]
    Options,
}
