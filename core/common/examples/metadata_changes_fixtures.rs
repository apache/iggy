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

//! Writes the metadata change log golden vectors to
//! `fixtures/metadata_changes.json` and to the copy of each SDK. The
//! `metadata_changes_fixtures` test fails until it reruns after a change of the
//! wire format.

#[path = "metadata_changes_fixtures/schema.rs"]
mod schema;

use schema::{CANONICAL_PATH, FixtureResult, LANGUAGE_COPIES, render};
use std::fs;
use std::iter;
use std::path::Path;

fn main() -> FixtureResult<()> {
    let json = render()?;
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    for relative in iter::once(CANONICAL_PATH).chain(LANGUAGE_COPIES) {
        let path = manifest.join(relative);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, &json)?;
    }
    Ok(())
}
