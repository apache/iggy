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

use std::ops::{Deref, DerefMut};

mod tokio_lock;

/// The read-write lock that the SDK uses. Clones share one lock.
pub type IggyRwLock<T> = tokio_lock::IggyTokioRwLock<T>;

/// An async read-write lock over `T`.
#[expect(
    async_fn_in_trait,
    reason = "callers use the concrete IggyRwLock, whose futures are Send"
)]
pub trait IggyRwLockFn<T> {
    /// The guard of a shared read lock.
    type ReadGuard<'a>: Deref<Target = T>
    where
        T: 'a,
        Self: 'a;
    /// The guard of an exclusive write lock.
    type WriteGuard<'a>: DerefMut<Target = T>
    where
        T: 'a,
        Self: 'a;

    /// A lock that holds `data`.
    fn new(data: T) -> Self
    where
        Self: Sized;

    /// Waits for shared read access.
    async fn read<'a>(&'a self) -> Self::ReadGuard<'a>
    where
        T: 'a;

    /// Waits for exclusive write access.
    async fn write<'a>(&'a self) -> Self::WriteGuard<'a>
    where
        T: 'a;
}
