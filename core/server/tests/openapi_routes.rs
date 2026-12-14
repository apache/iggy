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

//! API document drift guard: `openapi.json` must describe exactly the routes the
//! HTTP listener registers.
//!
//! The route table in `src/http.rs` is parsed with `syn` and every
//! `.route(path, method_router)` call is read from its token stream, including
//! chained method routers such as `get(get_users).post(create_user)`. A path
//! given as a `const` (for example `PING_PATH`) is resolved from its
//! definition in the same file. The resulting (path, method) pairs must equal
//! the operations in `openapi.json`, and each operation's `operationId` must
//! name the handler registered for it. A generic handler such as
//! `manage_cluster_with::<MoveClusterPartition>` is named by its function and
//! its type argument, `manage_cluster_with_move_cluster_partition`, so each
//! specialization has its own `operationId`.
//!
//! Three surfaces are left out of the comparison:
//! - The metrics scrape route. It is mounted at the configurable
//!   `http.metrics.endpoint`, so its path is not in the source. The route is
//!   recognised by its `get_metrics` handler, and the document's operation by
//!   the same `operationId`.
//! - Internal cluster routes, which only other nodes call with a relay proof.
//!   They are recognised by their handlers in `INTERNAL_HANDLERS`.
//! - The web UI routes under `/ui`. `merge_web_ui` merges them from
//!   `src/http/web.rs`, which this test does not parse, and the document does
//!   not describe them.
//!
//! Any other way of adding routes, such as `.nest(...)` or a `.merge(...)` of a
//! router built elsewhere, fails the test, so it cannot bypass the comparison.

#![expect(
    clippy::panic,
    clippy::expect_used,
    clippy::wildcard_enum_match_arm,
    unused_results,
    reason = "test code stops at the first broken assumption, matches only the token trees that \
              it parses and discards the results that it does not assert on"
)]

use proc_macro2::{Delimiter, TokenStream, TokenTree};
use quote::ToTokens;
use std::collections::BTreeMap;
use std::path::Path;

/// Handler of the metrics route, excluded from the comparison (see above).
const METRICS_HANDLER: &str = "get_metrics";

/// Handlers of internal cluster routes, excluded from the comparison (see above).
const INTERNAL_HANDLERS: [&str; 1] = ["answer_metadata_floor"];

/// axum method-router constructors and their chained counterparts, which are
/// also the operation keys of a path item in the API document.
const METHODS: [&str; 8] = [
    "get", "post", "put", "delete", "patch", "head", "options", "trace",
];

type Operation = (String, String);

#[test]
fn openapi_document_matches_route_table() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let routes = registered_routes(&manifest.join("src/http.rs"));
    let documented = documented_operations(&manifest.join("openapi.json"));

    let line = |(path, method): &Operation, name: &str| {
        format!("  {} {path} ({name})", method.to_uppercase())
    };
    let missing: Vec<String> = routes
        .iter()
        .filter(|(key, _)| !documented.contains_key(*key))
        .map(|(key, handler)| line(key, handler))
        .collect();
    let extra: Vec<String> = documented
        .iter()
        .filter(|(key, _)| !routes.contains_key(*key))
        .map(|(key, operation_id)| line(key, operation_id))
        .collect();
    let mismatched: Vec<String> = routes
        .iter()
        .filter_map(|((path, method), handler)| {
            let operation_id = documented.get(&(path.clone(), method.clone()))?;
            (operation_id != handler).then(|| {
                format!(
                    "  {} {path}: operationId is {operation_id:?}, handler is {handler:?}",
                    method.to_uppercase()
                )
            })
        })
        .collect();

    let mut report = String::new();
    if !missing.is_empty() {
        report.push_str("Routes registered in src/http.rs but missing from openapi.json:\n");
        report.push_str(&missing.join("\n"));
        report.push('\n');
    }
    if !extra.is_empty() {
        report.push_str("Operations in openapi.json with no route in src/http.rs:\n");
        report.push_str(&extra.join("\n"));
        report.push('\n');
    }
    if !mismatched.is_empty() {
        report.push_str("Operations whose operationId does not name the route's handler:\n");
        report.push_str(&mismatched.join("\n"));
        report.push('\n');
    }
    assert!(
        report.is_empty(),
        "core/server/openapi.json is out of step with the HTTP route table.\n{report}"
    );
}

/// Every (path, method) registered with `.route(...)` in `file`, mapped to its
/// handler name. `#[cfg(test)]` items are skipped.
fn registered_routes(file: &Path) -> BTreeMap<Operation, String> {
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", file.display()));
    let ast = syn::parse_file(&source)
        .unwrap_or_else(|error| panic!("cannot parse {}: {error}", file.display()));

    let mut consts = BTreeMap::new();
    let mut tokens = TokenStream::new();
    for item in &ast.items {
        if is_cfg_test(item) {
            continue;
        }
        if let syn::Item::Const(item_const) = item
            && let syn::Expr::Lit(syn::ExprLit {
                lit: syn::Lit::Str(value),
                ..
            }) = item_const.expr.as_ref()
        {
            consts.insert(item_const.ident.to_string(), value.value());
        }
        item.to_tokens(&mut tokens);
    }

    let mut routes = BTreeMap::new();
    collect_routes(tokens, &consts, &mut routes);
    assert!(
        !routes.is_empty(),
        "found no `.route(...)` calls in {}; has the route table moved?",
        file.display()
    );
    routes
}

/// True only for exactly `#[cfg(test)]`. `cfg(not(test))` is code that ships,
/// and a feature name containing "test" is not the test cfg.
fn is_cfg_test(item: &syn::Item) -> bool {
    let attrs = match item {
        syn::Item::Mod(item) => &item.attrs,
        syn::Item::Fn(item) => &item.attrs,
        syn::Item::Use(item) => &item.attrs,
        _ => return false,
    };
    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg") && attr.parse_args::<syn::Ident>().is_ok_and(|id| id == "test")
    })
}

/// Router calls that add routes this test cannot read. Each one fails the test,
/// so a route cannot reach the listener without reaching the comparison.
const UNREAD_ROUTER_CALLS: [&str; 5] = [
    "nest",
    "nest_service",
    "route_service",
    "fallback",
    "fallback_service",
];

/// Scan `tokens` for `. route ( ... )` and record each registration.
fn collect_routes(
    tokens: TokenStream,
    consts: &BTreeMap<String, String>,
    routes: &mut BTreeMap<Operation, String>,
) {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    for (index, tree) in trees.iter().enumerate() {
        if let TokenTree::Group(group) = tree {
            let method = (group.delimiter() == Delimiter::Parenthesis
                && index >= 2
                && matches!(&trees[index - 2], TokenTree::Punct(punct) if punct.as_char() == '.'))
            .then(|| match &trees[index - 1] {
                TokenTree::Ident(ident) => Some(ident.to_string()),
                _ => None,
            })
            .flatten();
            match method.as_deref() {
                Some("route") => record_route(group.stream(), consts, routes),
                Some("merge") => check_merge(group.stream()),
                Some(call) if UNREAD_ROUTER_CALLS.contains(&call) => panic!(
                    "`.{call}(...)` in src/http.rs adds routes this test does not read; register them with `.route(...)` or teach the test the new form"
                ),
                _ => {}
            }
            // Route calls nest inside function bodies and argument lists.
            collect_routes(group.stream(), consts, routes);
        }
    }
}

/// A `.merge(...)` may take a router built in src/http.rs, named by a local
/// binding, or the web UI router, which the document leaves out. Any other
/// argument can carry routes from a file this test does not parse.
fn check_merge(args: TokenStream) {
    let trees: Vec<TokenTree> = args.into_iter().collect();
    let merged = tokens_to_string(&trees);
    let local_binding = matches!(trees.as_slice(), [TokenTree::Ident(_)]);
    assert!(
        local_binding || merged == "web :: router ()",
        "`.merge({merged})` in src/http.rs can add routes this test does not read"
    );
}

/// Record one `.route(path, method_router)` argument list.
fn record_route(
    args: TokenStream,
    consts: &BTreeMap<String, String>,
    routes: &mut BTreeMap<Operation, String>,
) {
    let args = split_top_level_commas(args);
    let [path_tokens, method_tokens] = args.as_slice() else {
        panic!(
            "expected `.route(path, method_router)`, found `.route({})`",
            args.iter()
                .map(|arg| tokens_to_string(arg))
                .collect::<Vec<_>>()
                .join(", ")
        );
    };

    let methods = method_router(method_tokens);
    if methods
        .iter()
        .all(|(_, handler)| INTERNAL_HANDLERS.contains(&handler.as_str()))
    {
        return;
    }
    let path = match path_tokens.as_slice() {
        [TokenTree::Literal(literal)] => syn::parse_str::<syn::LitStr>(&literal.to_string())
            .map_or_else(
                |error| panic!("route path `{literal}` is not a string literal: {error}"),
                |value| value.value(),
            ),
        [TokenTree::Ident(ident)] => match consts.get(&ident.to_string()) {
            Some(value) => value.clone(),
            // The metrics route takes its path from config at runtime; it is
            // the only route allowed a non-constant path.
            None if methods
                .iter()
                .all(|(_, handler)| handler == METRICS_HANDLER) =>
            {
                return;
            }
            None => panic!(
                "route path `{ident}` is neither a string literal nor a `const` in src/http.rs"
            ),
        },
        other => panic!(
            "unsupported route path expression `{}`",
            tokens_to_string(other)
        ),
    };

    for (method, handler) in methods {
        let previous = routes.insert((path.clone(), method.clone()), handler);
        assert!(
            previous.is_none(),
            "{} {path} is registered twice in src/http.rs",
            method.to_uppercase()
        );
    }
}

/// Parse `get(a)` or a chain such as `get(a).post(b).delete(c)` into
/// (method, handler) pairs. Anything else fails loudly so a new routing form
/// cannot slip past the guard.
fn method_router(tokens: &[TokenTree]) -> Vec<(String, String)> {
    let mut methods = Vec::new();
    let mut index = 0;
    loop {
        let (Some(TokenTree::Ident(method)), Some(TokenTree::Group(group))) =
            (tokens.get(index), tokens.get(index + 1))
        else {
            panic!("unsupported method router `{}`", tokens_to_string(tokens));
        };
        let method = method.to_string();
        assert!(
            METHODS.contains(&method.as_str()) && group.delimiter() == Delimiter::Parenthesis,
            "unsupported method router call `{method}` in `{}`",
            tokens_to_string(tokens)
        );
        let handler = handler_operation_id(group.stream());
        methods.push((method, handler));

        index += 2;
        match tokens.get(index) {
            None => return methods,
            Some(TokenTree::Punct(punct)) if punct.as_char() == '.' => index += 1,
            Some(_) => panic!("unsupported method router `{}`", tokens_to_string(tokens)),
        }
    }
}

/// The `operationId` of a handler path: the function's name, the last segment
/// before any turbofish. A generic handler adds `_` and the snake case name of
/// its one type argument, so `manage_cluster_with::<MoveClusterPartition>`
/// gives `manage_cluster_with_move_cluster_partition`, and a change to either
/// the function or the type argument fails the comparison.
fn handler_operation_id(tokens: TokenStream) -> String {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    let is_punct = |tree: &TokenTree, wanted: char| matches!(tree, TokenTree::Punct(punct) if punct.as_char() == wanted);
    let (path, arguments) = trees
        .iter()
        .position(|tree| is_punct(tree, '<'))
        .map_or((&trees[..], None), |open| {
            (&trees[..open], Some(&trees[open + 1..]))
        });
    let function =
        last_ident(path).unwrap_or_else(|| panic!("no handler in `{}`", tokens_to_string(&trees)));
    let Some(arguments) = arguments else {
        return function;
    };
    let Some((close, argument)) = arguments.split_last() else {
        panic!("unclosed type arguments in `{}`", tokens_to_string(&trees));
    };
    assert!(
        is_punct(close, '>')
            && !argument
                .iter()
                .any(|tree| is_punct(tree, ',') || is_punct(tree, '<')),
        "handler `{}` must take exactly one type argument that is not itself generic",
        tokens_to_string(&trees)
    );
    let type_name = last_ident(argument)
        .unwrap_or_else(|| panic!("no type argument in `{}`", tokens_to_string(&trees)));
    format!("{function}_{}", snake_case(&type_name))
}

fn last_ident(tokens: &[TokenTree]) -> Option<String> {
    tokens.iter().rev().find_map(|tree| {
        let TokenTree::Ident(ident) = tree else {
            return None;
        };
        Some(ident.to_string())
    })
}

fn snake_case(name: &str) -> String {
    let mut snake = String::with_capacity(name.len() + 4);
    for (index, letter) in name.chars().enumerate() {
        if letter.is_ascii_uppercase() {
            if index > 0 {
                snake.push('_');
            }
            snake.push(letter.to_ascii_lowercase());
        } else {
            snake.push(letter);
        }
    }
    snake
}

#[test]
fn handler_operation_id_names_the_function_and_its_type_argument() {
    let id = |source: &str| handler_operation_id(source.parse().expect("valid tokens"));
    assert_eq!(id("get_streams"), "get_streams");
    assert_eq!(id("handlers::get_metrics"), "get_metrics");
    assert_eq!(
        id("manage_cluster_with::<MoveClusterPartition>"),
        "manage_cluster_with_move_cluster_partition"
    );
    assert_eq!(
        id("manage_cluster_with::<iggy_common::MoveClusterPartition>"),
        "manage_cluster_with_move_cluster_partition"
    );
    assert_ne!(
        id("manage_cluster::<MoveClusterPartition>"),
        id("manage_cluster_with::<MoveClusterPartition>")
    );
}

fn split_top_level_commas(tokens: TokenStream) -> Vec<Vec<TokenTree>> {
    let mut args = vec![Vec::new()];
    for tree in tokens {
        match &tree {
            TokenTree::Punct(punct) if punct.as_char() == ',' => args.push(Vec::new()),
            _ => args.last_mut().expect("never empty").push(tree),
        }
    }
    // A trailing comma leaves an empty last argument.
    if args.last().is_some_and(Vec::is_empty) {
        args.pop();
    }
    args
}

fn tokens_to_string(tokens: &[TokenTree]) -> String {
    tokens.iter().cloned().collect::<TokenStream>().to_string()
}

/// Every (path, method) operation in the API document, mapped to its
/// `operationId`. The metrics operation is skipped (see the module docs).
fn documented_operations(file: &Path) -> BTreeMap<Operation, String> {
    let source = std::fs::read_to_string(file)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", file.display()));
    let document: serde_json::Value = serde_json::from_str(&source)
        .unwrap_or_else(|error| panic!("cannot parse {}: {error}", file.display()));
    let paths = document
        .get("paths")
        .and_then(serde_json::Value::as_object)
        .unwrap_or_else(|| panic!("{} has no `paths` object", file.display()));

    let mut operations = BTreeMap::new();
    let mut metrics = Vec::new();
    for (path, item) in paths {
        let item = item
            .as_object()
            .unwrap_or_else(|| panic!("path item {path} is not an object"));
        for (method, operation) in item {
            if !METHODS.contains(&method.as_str()) {
                continue;
            }
            let operation_id = operation
                .get("operationId")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_else(|| panic!("{} {path} has no operationId", method.to_uppercase()));
            if operation_id == METRICS_HANDLER {
                metrics.push(method.clone());
                continue;
            }
            operations.insert((path.clone(), method.clone()), operation_id.to_owned());
        }
    }
    assert_eq!(
        metrics,
        ["get"],
        "{} must describe the metrics route once, as a GET",
        file.display()
    );
    operations
}

#[test]
fn router_calls_that_hide_routes_fail_the_scan() {
    let scan = |source: &str| {
        collect_routes(
            source.parse().expect("valid tokens"),
            &BTreeMap::new(),
            &mut BTreeMap::new(),
        );
    };
    let fails = |source: &str| std::panic::catch_unwind(|| scan(source)).is_err();
    assert!(!fails("Router::new().merge(local).merge(web::router())"));
    assert!(fails("Router::new().nest(\"/v2\", other)"));
    assert!(fails("Router::new().route_service(\"/x\", service)"));
    assert!(fails("Router::new().fallback(handler)"));
    assert!(fails("Router::new().merge(other::router())"));
}
