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

use std::collections::BTreeSet;

use dioxus::prelude::*;

/// One button per line, as `(name, color property)`, which hides or shows it.
#[component]
pub fn Legend(items: Vec<(String, String)>, hidden: Signal<BTreeSet<String>>) -> Element {
    rsx! {
        ul { class: "chart-legend",
            for (name, color) in items {
                li { key: "{name}",
                    button {
                        r#type: "button",
                        aria_pressed: !hidden.read().contains(&name),
                        title: if hidden.read().contains(&name) { "Show {name}" } else { "Hide {name}" },
                        onclick: {
                            let name = name.clone();
                            move |_| toggle(&mut hidden.write(), &name)
                        },
                        span { class: "chart-key", style: "background-color: var({color})" }
                        "{name}"
                    }
                }
            }
        }
    }
}

fn toggle(hidden: &mut BTreeSet<String>, name: &str) {
    if !hidden.remove(name) {
        let _: bool = hidden.insert(name.to_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_line_when_toggled_twice_should_show_again() {
        let mut hidden = BTreeSet::new();
        toggle(&mut hidden, "iggy-0");
        assert!(hidden.contains("iggy-0"));
        toggle(&mut hidden, "iggy-0");
        assert!(!hidden.contains("iggy-0"));
    }
}
