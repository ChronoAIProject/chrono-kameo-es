# Library file registry

| Owner | Files | Inputs, consumers and operation |
| --- | --- | --- |
| Event sourcing | `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `src/lib.rs`, `src/journal.rs`, `src/entity.rs`, `src/write_behind.rs`, `src/providers.rs`, `src/mongo.rs`, `src/redis.rs` | Applications submit commands for a named stream. A durable append precedes state updates. The journal restores, snapshots and optionally trims covered events. |
| Read models | `src/projection.rs` | Workers map a recovered aggregate to a query document. MongoDB and Elasticsearch compare the stream revision before replacing it. |
| Adoption | `README.md`, `examples/order.rs`, `spec/catalog.json` | Developers select CRUD or event sourcing, run a Kameo command, and build a query index. |
| Validation | `src/tests.rs`, `src/modes_tests.rs`, `.github/workflows/library.yml` | The Rust contract suite uses real MongoDB, AOF Redis and Elasticsearch services. Run the commands in the README. CI startup and storage costs have not been measured. |
