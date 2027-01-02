# Apache Iggy Web UI

A [Dioxus](https://dioxuslabs.com/) single-page app for browsing an Iggy
server over its HTTP API. It compiles to `wasm32-unknown-unknown` and is
built with the Dioxus CLI, `dx`.

## Prerequisites

`dx` must match the `dioxus` version in `Cargo.lock`. `scripts/ci/install-dx.sh`
pins it as `DX_VERSION` and checks it against `Cargo.lock`. On Linux (glibc)
and macOS it downloads that build into `~/.cargo/bin`, or the directory passed
as its argument. Elsewhere it prints the `cargo install` command to run.
On Linux it also installs the wasm-bindgen, wasm-opt and esbuild that
`dx bundle` would otherwise download, so CI can build with `NO_DOWNLOADS=1`.

```bash
./scripts/ci/install-dx.sh
rustup target add wasm32-unknown-unknown
```

## Release bundle

```bash
./scripts/build-web-ui.sh
```

The bundle lands in `core/web_ui/dist`, with every asset path under `/ui`.
Each file under `assets/` gets a brotli and a gzip copy, and the server and
the image send one when the browser accepts it.
`iggy-server` embeds it from there at compile time, so build the bundle first
or the server has no UI to serve.
The script clears dx's staging directory first, because dx copies every
previously hashed asset into the bundle.

## Development

Start a server, point the UI at it, and serve the UI with hot reload:

```bash
cargo run --bin iggy-server -- --with-default-root-credentials
cd core/web_ui
IGGY_WEB_UI_API_URL=http://localhost:3000 dx serve
```

Open <http://localhost:8080/ui/> and sign in as `iggy` / `iggy`.

The UI reads `config.json` from the bundle root before its first API call,
and `api_url` prefixes every request. The committed file leaves it empty, so
requests go to the origin that served the UI, or to `IGGY_WEB_UI_API_URL`
when the build set it. A missing file means the serving origin too. Any
other failure stops start-up and shows the error with a Retry button. A
test keeps the committed file empty. `metrics_enabled` and `metrics_path`
tell the Metrics page what `[http.metrics]` says, and a file without them
means the server's defaults. `oidc` names the provider and the login address of a
single sign-on, and a file without it means that the sign-in page offers none. `iggy-server`
answers `/ui/config.json` from its
own settings instead of the file. The server's default CORS settings
allow any origin, so the dev server on another port can reach it.

## Standalone image

```bash
docker build -f core/web_ui/Dockerfile -t apache/iggy-web-ui .
docker run -p 3050:3050 -e PUBLIC_IGGY_API_URL=http://localhost:3000 apache/iggy-web-ui
```

nginx serves the bundle under `/ui` on `PORT` (3050) with a `/healthz`
check, and redirects other paths under `/ui`. The start-up script writes the
nginx server block and a `config.json` holding `PUBLIC_IGGY_API_URL`,
`PUBLIC_IGGY_METRICS_PATH` and `PUBLIC_IGGY_METRICS_ENABLED` under `/tmp`. With a read-only root filesystem, mount a writable `/tmp`, which the
base image also needs for its pid file. The base image then cannot size the
nginx workers to the CPU limit, logs that, and starts one per host CPU.

## Tests

```bash
cargo test -p iggy-web-ui
```

The tests run on the host. Besides the formatting helpers, they serialize
`iggy_common` types and decode them into the UI's mirrors in `src/models.rs`,
so a renamed server field fails here instead of in the browser.
