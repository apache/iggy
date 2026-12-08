# Iggy PHP Examples

This directory contains sample applications that show how to use the Apache
Iggy PHP SDK extension.

## Running Examples

Start the server from the repository root:

```bash
cargo run --bin iggy-server -- --fresh --with-default-root-credentials
```

From `examples/php`, build the PHP extension and point PHP at it:

```bash
(cd ../../foreign/php && cargo build)
export PHP_IGGY_EXTENSION="$(pwd)/../../foreign/php/target/debug/libiggy_php.so"
```

On macOS, use `../../foreign/php/target/debug/libiggy_php.dylib` instead.

### Getting Started

```bash
php -d extension="${PHP_IGGY_EXTENSION:-../../foreign/php/target/debug/libiggy_php.so}" getting-started/producer.php
php -d extension="${PHP_IGGY_EXTENSION:-../../foreign/php/target/debug/libiggy_php.so}" getting-started/consumer.php
```

### Basic Usage

```bash
php -d extension="${PHP_IGGY_EXTENSION:-../../foreign/php/target/debug/libiggy_php.so}" basic/producer.php
php -d extension="${PHP_IGGY_EXTENSION:-../../foreign/php/target/debug/libiggy_php.so}" basic/consumer.php
```

### Message Envelopes

The message envelope pattern wraps each payload in a JSON object with a
`message_type` and a `payload` string, so one topic can carry several kinds of
messages. The producer sends `OrderCreated`, `OrderConfirmed` and
`OrderRejected` messages, and the consumer dispatches on `message_type`. A
message with an unknown type is logged and skipped.

```bash
php -d extension="${PHP_IGGY_EXTENSION:-../../foreign/php/target/debug/libiggy_php.so}" message-envelope/producer.php
php -d extension="${PHP_IGGY_EXTENSION:-../../foreign/php/target/debug/libiggy_php.so}" message-envelope/consumer.php
```

The examples use `IGGY_CONNECTION_STRING` when it is set; use a binary transport
with credentials for automatic login. Otherwise they connect over TCP using
`IGGY_HOST` and `IGGY_PORT`, then log in with `IGGY_USERNAME` and `IGGY_PASSWORD`
without URL encoding. Defaults are `127.0.0.1:8090` and `iggy`/`iggy`.

### Sink Data Producer

The sink data producer generates JSON records and publishes them to an Apache Iggy stream and topic.
It creates the stream and topic if they do not exist, then publishes 100 batches of 100 to 499
records each. The stream and topic are retained after execution.

Each record contains: `user_id`, `user_type`, `email`, `source`, `state`, `created_at`,
and `message`.

Environment variables:

- `IGGY_STREAM` - stream name (default: `qw`)
- `IGGY_TOPIC` - topic name (default: `records`)

This example takes its connection settings from the PHP variables described
above (`IGGY_CONNECTION_STRING`, or `IGGY_HOST`, `IGGY_PORT`, `IGGY_USERNAME`
and `IGGY_PASSWORD`) and does not read `IGGY_ADDRESS`.

Execute the producer from `examples/php`:

```bash
# Default stream and topic
php -d extension="${PHP_IGGY_EXTENSION:-../../foreign/php/target/debug/libiggy_php.so}" sink-data-producer/producer.php

# With custom stream and topic
IGGY_STREAM=test-stream IGGY_TOPIC=test-topic php -d extension="${PHP_IGGY_EXTENSION:-../../foreign/php/target/debug/libiggy_php.so}" sink-data-producer/producer.php
```

### TLS

From the repository root, start a disposable TLS server with the development
certificate pair and the same credential prerequisites:

```bash
IGGY_TCP_TLS_ENABLED=true \
IGGY_TCP_TLS_CERT_FILE=core/certs/iggy_cert.pem \
IGGY_TCP_TLS_KEY_FILE=core/certs/iggy_key.pem \
cargo run --bin iggy-server -- --fresh --with-default-root-credentials
```

These certificates and default credentials are for local development only, not production.

From `examples/php`, run the getting-started producer with the PHP connection
string and the development CA certificate:

```bash
IGGY_CONNECTION_STRING="iggy+tcp://iggy:iggy@127.0.0.1:8090?tls=true&tls_domain=localhost&tls_ca_file=../../core/certs/iggy_ca_cert.pem" \
php -d extension="${PHP_IGGY_EXTENSION:-../../foreign/php/target/debug/libiggy_php.so}" getting-started/producer.php
```
