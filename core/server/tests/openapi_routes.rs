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
//! Every `.route(...)` call must sit in the `router` function or in a router
//! function it merges, directly or through another merged router. A route
//! registered anywhere else, such as in a function that is no longer merged or
//! in a helper that `router` calls without merging, fails the test.
//!
//! Any other way of adding routes, such as `.nest(...)` or a `.merge(...)` of a
//! router built elsewhere, fails the test, so it cannot bypass the comparison.
//! Every `.merge(...)` must call a function in the same file, and that
//! function's body must be one router expression built from `Router::new()`
//! with the methods in `ROUTER_CHAIN_METHODS`, with no `let` and no `return`. A merged router can therefore only hold
//! routes that this test reads.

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
use std::collections::{BTreeMap, BTreeSet};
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
    let routes = route_table(&ast.items);
    assert!(
        !routes.is_empty(),
        "found no `.route(...)` calls in {}; has the route table moved?",
        file.display()
    );
    routes
}

/// The routes of `items` that the listener serves. Fails when a `.route(...)`
/// call sits outside the router [`SERVED_ROUTER`] builds.
fn route_table(items: &[syn::Item]) -> BTreeMap<Operation, String> {
    let mut consts = BTreeMap::new();
    let mut tokens = TokenStream::new();
    for item in items {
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

    let mut registered = BTreeMap::new();
    let mut merges = Vec::new();
    collect_routes(tokens, &consts, &mut registered, &mut merges);
    check_merges(&merges, items);
    let served = served_routes(items, &consts);
    let unserved: Vec<String> = registered
        .iter()
        .filter(|(key, _)| !served.contains_key(*key))
        .map(|((path, method), handler)| format!("  {} {path} ({handler})", method.to_uppercase()))
        .collect();
    assert!(
        unserved.is_empty(),
        "Routes registered in src/http.rs outside `{SERVED_ROUTER}` and the router functions it merges:\n{}",
        unserved.join("\n")
    );
    served
}

/// The function that builds the router the HTTP listener serves.
const SERVED_ROUTER: &str = "router";

/// The routes of the router [`SERVED_ROUTER`] builds: those registered in its
/// own body and in every router function it merges, directly or through
/// another merged router.
fn served_routes(
    items: &[syn::Item],
    consts: &BTreeMap<String, String>,
) -> BTreeMap<Operation, String> {
    let mut functions = BTreeMap::new();
    collect_functions(items, &mut functions);
    let served = functions
        .get(SERVED_ROUTER)
        .unwrap_or_else(|| panic!("src/http.rs has no `{SERVED_ROUTER}` function"));

    let mut routes = BTreeMap::new();
    let mut pending = Vec::new();
    collect_routes(served.to_token_stream(), consts, &mut routes, &mut pending);
    let mut reached = BTreeSet::new();
    while let Some(argument) = pending.pop() {
        if argument.to_string() == WEB_UI_ROUTER {
            continue;
        }
        let mut found = BTreeSet::new();
        merged_function(&argument)
            .and_then(|name| {
                check_router_function(&name, &functions, &mut BTreeSet::new(), &mut found)
            })
            .unwrap_or_else(|reason| panic!("`.merge({argument})`: {reason}"));
        for name in found {
            if reached.insert(name.clone()) {
                collect_routes(
                    functions[&name].to_token_stream(),
                    consts,
                    &mut routes,
                    &mut pending,
                );
            }
        }
    }
    routes
}

/// The `.merge(...)` argument of the web UI router, which this test does not
/// read (see the module docs).
const WEB_UI_ROUTER: &str = "web :: router (metrics_endpoint , oidc)";

/// The name of the function a `.merge(...)` argument calls.
fn merged_function(argument: &TokenStream) -> Result<String, String> {
    syn::parse2::<syn::Expr>(argument.clone())
        .ok()
        .and_then(|expr| match expr {
            syn::Expr::Call(call) => Some(call),
            _ => None,
        })
        .and_then(|call| match *call.func {
            syn::Expr::Path(function) => function.path.get_ident().map(ToString::to_string),
            _ => None,
        })
        .ok_or_else(|| "it does not call a function of this file".to_owned())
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
    is_cfg_test_attrs(attrs)
}

fn is_cfg_test_attrs(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg") && attr.parse_args::<syn::Ident>().is_ok_and(|id| id == "test")
    })
}

/// Check that every `.merge(...)` argument is the web UI router or a call of a
/// function in `items` whose router passes [`check_router_function`].
fn check_merges(merges: &[TokenStream], items: &[syn::Item]) {
    let mut functions = BTreeMap::new();
    collect_functions(items, &mut functions);
    for argument in merges {
        let text = argument.to_string();
        if text == WEB_UI_ROUTER {
            continue;
        }
        let source = merged_function(argument).and_then(|name| {
            check_router_function(
                &name,
                &functions,
                &mut BTreeSet::new(),
                &mut BTreeSet::new(),
            )
        });
        if let Err(reason) = source {
            panic!(
                "`.merge({text})` in src/http.rs can add routes this test does not read: {reason}"
            );
        }
    }
}

/// The free functions of `items` and their inline modules, by name, leaving
/// out `#[cfg(test)]`. A merge names its function by its bare name, so two
/// functions with one name fail the test.
fn collect_functions<'a>(items: &'a [syn::Item], functions: &mut BTreeMap<String, &'a syn::Block>) {
    for item in items {
        match item {
            syn::Item::Fn(item) if !is_cfg_test_attrs(&item.attrs) => {
                let name = item.sig.ident.to_string();
                assert!(
                    functions.insert(name.clone(), &item.block).is_none(),
                    "two functions in src/http.rs are named `{name}`, and this test finds \
                     merged routers by function name; rename one"
                );
            }
            syn::Item::Mod(item) if !is_cfg_test_attrs(&item.attrs) => {
                if let Some((_, nested)) = &item.content {
                    collect_functions(nested, functions);
                }
            }
            _ => {}
        }
    }
}

/// The body of `name` must be one router expression, with no `let`, no other
/// statement and no `return`, so the router it returns is the one
/// [`check_router_expr`] reads. Every function the router is built from is
/// added to `found`.
fn check_router_function(
    name: &str,
    functions: &BTreeMap<String, &syn::Block>,
    visiting: &mut BTreeSet<String>,
    found: &mut BTreeSet<String>,
) -> Result<(), String> {
    let block = functions
        .get(name)
        .ok_or_else(|| format!("`{name}` is not a function of this file"))?;
    if !visiting.insert(name.to_owned()) {
        return Err(format!("`{name}` calls itself"));
    }
    found.insert(name.to_owned());
    let result = single_tail(block)
        .ok_or_else(|| format!("the body of `{name}` is not one router expression"))
        .and_then(|tail| check_router_expr(tail, functions, visiting, found));
    visiting.remove(name);
    result
}

/// The tail expression of a block that holds nothing else.
const fn single_tail(block: &syn::Block) -> Option<&syn::Expr> {
    match block.stmts.as_slice() {
        [syn::Stmt::Expr(expr, None)] => Some(expr),
        _ => None,
    }
}

/// Router methods a merged router's chain may call. Any other method, such as
/// one from an extension trait in another file, could add routes this test
/// does not read. `merge` is allowed because every `.merge(...)` argument is
/// checked on its own.
const ROUTER_CHAIN_METHODS: [&str; 5] = ["route", "route_layer", "layer", "with_state", "merge"];

/// A router expression is a chain of [`ROUTER_CHAIN_METHODS`] on
/// `Router::new()` or on a call of a function that passes
/// [`check_router_function`], or a `match` or `if` whose every branch is one.
/// Names are never resolved, so a binding, a parameter or any other expression
/// fails.
fn check_router_expr(
    expr: &syn::Expr,
    functions: &BTreeMap<String, &syn::Block>,
    visiting: &mut BTreeSet<String>,
    found: &mut BTreeSet<String>,
) -> Result<(), String> {
    match expr {
        syn::Expr::MethodCall(call) => {
            let method = call.method.to_string();
            if !ROUTER_CHAIN_METHODS.contains(&method.as_str()) {
                return Err(format!(
                    "`.{method}(...)` is not a router method this test reads"
                ));
            }
            check_router_expr(&call.receiver, functions, visiting, found)
        }
        syn::Expr::Paren(inner) => check_router_expr(&inner.expr, functions, visiting, found),
        syn::Expr::Call(call) => {
            let syn::Expr::Path(function) = call.func.as_ref() else {
                return Err(format!(
                    "`{}` is not a router this test reads",
                    call.func.to_token_stream()
                ));
            };
            let segments: Vec<String> = function
                .path
                .segments
                .iter()
                .map(|segment| segment.ident.to_string())
                .collect();
            match segments.as_slice() {
                [router, new] if router == "Router" && new == "new" => Ok(()),
                [name] => check_router_function(name, functions, visiting, found),
                _ => Err(format!(
                    "`{}` is not a router this test reads",
                    call.func.to_token_stream()
                )),
            }
        }
        syn::Expr::Match(choice) => choice
            .arms
            .iter()
            .try_for_each(|arm| check_router_expr(&arm.body, functions, visiting, found)),
        syn::Expr::If(branch) => {
            let Some((_, otherwise)) = &branch.else_branch else {
                return Err("an `if` with no `else`".to_owned());
            };
            let then = single_tail(&branch.then_branch)
                .ok_or_else(|| "an `if` branch that is not one router expression".to_owned())?;
            check_router_expr(then, functions, visiting, found)?;
            check_router_expr(otherwise, functions, visiting, found)
        }
        syn::Expr::Block(inner) if inner.label.is_none() => single_tail(&inner.block)
            .ok_or_else(|| "a block that is not one router expression".to_owned())
            .and_then(|tail| check_router_expr(tail, functions, visiting, found)),
        _ => Err(format!(
            "`{}` is not a router this test reads",
            expr.to_token_stream()
        )),
    }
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

/// Scan `tokens` for `. route ( ... )` and record each registration, and
/// collect the argument of every `.merge(...)` for [`check_merges`].
fn collect_routes(
    tokens: TokenStream,
    consts: &BTreeMap<String, String>,
    routes: &mut BTreeMap<Operation, String>,
    merges: &mut Vec<TokenStream>,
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
                Some("merge") => merges.push(group.stream()),
                Some(call) if UNREAD_ROUTER_CALLS.contains(&call) => panic!(
                    "`.{call}(...)` in src/http.rs adds routes this test does not read; register them with `.route(...)` or teach the test the new form"
                ),
                _ => {}
            }
            // Route calls nest inside function bodies and argument lists.
            collect_routes(group.stream(), consts, routes, merges);
        }
    }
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
            &mut Vec::new(),
        );
    };
    let fails = |source: &str| std::panic::catch_unwind(|| scan(source)).is_err();
    assert!(!fails("Router::new().route(\"/a\", get(a))"));
    assert!(fails("Router::new().nest(\"/v2\", other)"));
    assert!(fails("Router::new().route_service(\"/x\", service)"));
    assert!(fails("Router::new().fallback(handler)"));
}

#[test]
fn merged_routers_must_come_from_router_functions_of_the_file() {
    let fails = |source: &str| {
        let file = syn::parse_file(source).expect("valid source");
        std::panic::catch_unwind(|| {
            let mut merges = Vec::new();
            collect_routes(
                file.to_token_stream(),
                &BTreeMap::new(),
                &mut BTreeMap::new(),
                &mut merges,
            );
            check_merges(&merges, &file.items);
        })
        .is_err()
    };
    assert!(!fails(
        "fn local() -> Router { Router::new().route(\"/a\", get(a)) }
         fn metrics(endpoint: Option<&str>) -> Router {
             match endpoint {
                 Some(endpoint) => Router::new().route(endpoint, get(get_metrics)),
                 None => Router::new(),
             }
         }
         fn both(flag: bool) -> Router { if flag { local() } else { Router::new() } }
         fn build(endpoint: Option<&str>) -> Router {
             let router = Router::new().merge(local()).merge(metrics(endpoint)).merge(both(true));
             router.merge(web::router(metrics_endpoint, oidc))
         }"
    ));
    for source in [
        // A binding, whatever it was bound to.
        "fn build() -> Router { let local = Router::new(); Router::new().merge(local) }",
        "fn build(local: Router) -> Router { Router::new().merge(local) }",
        // A router built in another file.
        "fn build() -> Router { Router::new().merge(other::router()) }",
        "fn routes() -> Router { other::router() }
         fn build() -> Router { Router::new().merge(routes()) }",
        // A function body with a `let`, a statement or a `return`.
        "fn routes() -> Router { let local = Router::new(); local }
         fn build() -> Router { Router::new().merge(routes()) }",
        "fn routes(flag: bool) -> Router {
             if flag { return other::router(); }
             Router::new()
         }
         fn build() -> Router { Router::new().merge(routes(true)) }",
        "fn routes(flag: bool) -> Router {
             match flag { true => return other::router(), false => Router::new() }
         }
         fn build() -> Router { Router::new().merge(routes(true)) }",
        // A branch that names a binding.
        "fn routes(extra: Option<Router>) -> Router {
             match extra { Some(local) => local, None => Router::new() }
         }
         fn build() -> Router { Router::new().merge(routes(None)) }",
        "fn routes(flag: bool) -> Router { if flag { Router::new() } }
         fn build() -> Router { Router::new().merge(routes(true)) }",
        // A merge outside a free function is still checked.
        "trait Api { fn api(self) -> Router { let r = other::router(); Router::new().merge(r) } }",
        "macro_rules! api { () => { Router::new().merge(r) } }",
        // A chain method this test does not know, such as one from an extension trait.
        "fn routes() -> Router { Router::new().route(\"/a\", get(a)).with_extra() }
         fn build() -> Router { Router::new().merge(routes()) }",
        // Two functions with one name.
        "fn routes() -> Router { Router::new() }
         mod inner { fn routes() -> Router { other::router() } }
         fn build() -> Router { Router::new().merge(routes()) }",
        // A function that calls itself.
        "fn routes() -> Router { routes().route(\"/a\", get(a)) }
         fn build() -> Router { Router::new().merge(routes()) }",
    ] {
        assert!(fails(source), "accepted: {source}");
    }
}

#[test]
fn only_routes_the_served_router_merges_are_compared() {
    let served = |source: &str| {
        let file = syn::parse_file(source).expect("valid source");
        served_routes(&file.items, &BTreeMap::new())
            .into_keys()
            .map(|(path, _)| path)
            .collect::<Vec<_>>()
    };
    let connected = "
        fn local() -> Router { Router::new().route(\"/ping\", get(ping)) }
        fn nested() -> Router { Router::new().merge(local()) }
        fn either(flag: bool) -> Router { if flag { nested() } else { Router::new() } }
        fn other() -> Router { Router::new().route(\"/a\", get(a)) }
        fn router() -> Router {
            let router = Router::new().merge(other()).merge(either(true));
            router.route(\"/b\", get(b))
        }";
    assert_eq!(served(connected), ["/a", "/b", "/ping"]);
    let disconnected = "
        fn local() -> Router { Router::new().route(\"/ping\", get(ping)) }
        fn other() -> Router { Router::new().route(\"/a\", get(a)) }
        fn router() -> Router { let router = Router::new().merge(other()); router }";
    assert_eq!(served(disconnected), ["/a"]);

    let fails = |source: &str| {
        let file = syn::parse_file(source).expect("valid source");
        std::panic::catch_unwind(|| route_table(&file.items)).is_err()
    };
    assert!(!fails(connected));
    assert!(fails(disconnected));
    assert!(fails(
        "fn with_extra(router: Router) -> Router { router.route(\"/x\", get(x)) }
         fn router() -> Router { with_extra(Router::new()) }"
    ));
}
