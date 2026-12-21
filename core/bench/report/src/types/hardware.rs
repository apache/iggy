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

use serde::{Deserialize, Serialize};
use sysinfo::System;

/// The machine that ran `iggy-bench`, as `sysinfo` reports it.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, Default)]
pub struct BenchmarkHardware {
    /// `--identifier`, the machine label of the run, for example `aws_i4i_4xlarge`.
    pub identifier: Option<String>,
    /// Brand string of the first CPU, or `unknown`.
    pub cpu_name: String,
    /// Logical CPUs, 0 when `sysinfo` cannot read them.
    pub cpu_cores: usize,
    /// Total memory in MiB, 0 when `sysinfo` cannot read it.
    pub total_memory_mb: u64,
    /// OS name, or `unknown`.
    pub os_name: String,
    /// Kernel version, or `unknown`.
    pub os_version: String,
}

impl BenchmarkHardware {
    /// Reads the hardware of this machine and labels it with `identifier`.
    #[must_use]
    pub fn get_system_info_with_identifier(identifier: Option<String>) -> Self {
        let sys = System::new().ok().map(|mut sys| {
            sys.refresh_all();
            sys
        });
        let cpus = sys.as_ref().map_or(&[][..], System::cpus);

        Self {
            identifier,
            cpu_name: cpus
                .first()
                .map_or_else(|| String::from("unknown"), |cpu| cpu.brand().to_string()),
            cpu_cores: cpus.len(),
            total_memory_mb: sys.as_ref().map_or(0, System::total_memory) / 1024 / 1024,
            os_name: System::name().unwrap_or_else(|_| String::from("unknown")),
            os_version: System::kernel_version().unwrap_or_else(|_| String::from("unknown")),
        }
    }
}
