# Crates

Every library and tool in the workspace, grouped by who uses it. The
deployable binaries are in [`../services`](../services).

| Group | Crates | What they are |
|---|---|---|
| [`protocol/`](protocol) | `felix-wire`, `felix-transport`, `felix-mqtt-wire` | How peers talk: the frame codec, the QUIC layer under it, and the MQTT packet codec. |
| [`server/`](server) | `felix-broker`, `felix-storage`, `felix-router`, `felix-replication`, `felix-authz`, `felix-keys`, `felix-common` | The libraries the broker and control plane are built from. |
| [`sdk/`](sdk) | `felix-client`, `felix-python`, `felix-typescript`, `felix-capi` | What an application links to use Felix. |
| [`testing/`](testing) | `felix-cluster`, `felix-conformance`, `felix-loadgen`, `felix-sim` | Harnesses, the client conformance kit, the load generator, and the deterministic simulator. |
| [`tools/`](tools) | `felixctl` | Command-line tools for people working with a cluster. |

Each directory is named after the package it holds, so `-p felix-wire` lives in
`crates/protocol/felix-wire`. A new crate goes in the group whose users it
shares; if none fits, that is worth a conversation before adding another group.

Dependencies point one way: `sdk` and `server` depend on `protocol`, `testing`
depends on whatever it exercises, `tools` depends on `sdk` and `testing`, and
nothing in `protocol` depends on anything else here. The libraries published to
crates.io are `felix-wire`, `felix-transport` and `felix-client` (`felix-mqtt-wire` is internal); `felixctl` and
the `felix-loadgen` it links are publishable tools.
