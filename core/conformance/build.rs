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

//! Gives the Rust agent the version of the `iggy` crate for its hello, since
//! `CARGO_PKG_VERSION` is the version of this crate.

use std::error::Error;
use std::path::Path;

fn main() -> Result<(), Box<dyn Error>> {
    let manifest = Path::new(&std::env::var("CARGO_MANIFEST_DIR")?).join("../sdk/Cargo.toml");
    println!("cargo:rerun-if-changed={}", manifest.display());
    let manifest: toml::Table = std::fs::read_to_string(&manifest)?.parse()?;
    let version = manifest
        .get("package")
        .and_then(|package| package.get("version"))
        .and_then(toml::Value::as_str)
        .ok_or("core/sdk/Cargo.toml names no package version")?;
    println!("cargo:rustc-env=IGGY_SDK_VERSION={version}");
    Ok(())
}
