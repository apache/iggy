<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-darkbg.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg">
    <img alt="Apache Iggy" src="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg" width="320">
  </picture>
</div>

# iggy_ipc

[![Crate](https://img.shields.io/crates/v/iggy_ipc?logo=rust&style=flat-square)](https://crates.io/crates/iggy_ipc)

Shared memory link between a local [Apache Iggy](https://iggy.apache.org) client and the server on its host, built on [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2). This crate holds the parts that server and SDK share: service names, handshake types, the connect and wake services, chunk framing, credits, the reservation of the chunk pool and the two halves of a link.
This crate is an internal building block. Most users should depend on the [`iggy`](https://crates.io/crates/iggy) SDK crate instead.

The modules that call iceoryx2 exist on Linux only. Both sides of a link must run the same iceoryx2 release, patch included, so the dependency is an exact version.

## Links

- [Project website](https://iggy.apache.org)
- [GitHub repository](https://github.com/apache/iggy)
- [Iggy SDK on crates.io](https://crates.io/crates/iggy)

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](https://github.com/apache/iggy/blob/master/LICENSE).
