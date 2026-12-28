# C++ conformance agent

This is the agent of the C++ SDK (`foreign/cpp`) for the cross-SDK conformance suite. It reads JSON requests on
stdin, calls the SDK and writes one JSON answer per request on stdout. [The suite README](../../README.md) describes
the protocol.

## How it uses the SDK

The agent calls the generated cxx bridge, `iggy::ffi`, which `foreign/cpp/src/lib.rs` declares.
`IggyBlockingClient` in `iggy.hpp` has no `SendMessages`, `Ping` or raw requests. It also cannot share its
connection with the bridge. So each client of a test is one `iggy::ffi::Client`.

The bridge gives the code of an SDK error through `ErrorInfo`. The agent answers an error without an Iggy code, such
as an argument that the bridge refuses itself, with code 0 and its message. No `IggyError` has code 0.

Six reads return an empty vector for a record that does not exist, because cxx has no `Option`: `get_stream`,
`get_topic`, `get_consumer_group`, `get_user`, `get_client` and `get_consumer_offset`. The agent answers `null` for
an empty vector, as the Rust SDK returns `None` there.

## Build

The build needs CMake 3.24 or newer, a C++17 compiler and the Rust toolchain of `rust-toolchain.toml`. CMake runs
cargo on a copy of the SDK manifest in the build tree, so the build writes nothing to `foreign/cpp`. CMake also
downloads nlohmann_json 3.12.0, the release that the Bazel tests of the SDK use.

```bash
cmake -S conformance/agents/cpp -B conformance/agents/cpp/build -DCMAKE_BUILD_TYPE=Release
cmake --build conformance/agents/cpp/build -j
```

## Run

The run script builds the agent and runs the corpus against it:

```bash
./scripts/run-conformance-tests.sh cpp
```

The agent announces the TCP transport and every capability except `connection_info`. The SDK has no call for it.
