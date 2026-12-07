# norupo-proto

Generated [tonic](https://crates.io/crates/tonic)/[prost](https://crates.io/crates/prost)
bindings for the [Norupo](https://github.com/Mahmoud-walid/Norupo-tunnel) tunnel
wire protocol.

The contract itself is [`proto/norupo/v1/tunnel.proto`](proto/norupo/v1/tunnel.proto),
shipped inside this crate. `protoc` is vendored, so building needs no system
protobuf compiler on any platform.

Use this crate to build a third-party agent or tooling that speaks the Norupo
protocol. Breaking wire changes bump `norupo_proto::PROTOCOL_VERSION`.

Licensed under Apache-2.0.
