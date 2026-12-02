# Library file registry

| Owner | Files | Inputs, consumers and operation |
| --- | --- | --- |
| Event sourcing | `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `src/lib.rs`, `src/journal.rs`, `src/entity.rs`, `src/write_behind.rs`, `src/providers.rs`, `src/mongo.rs`, `src/redis.rs` | Applications submit commands for a named stream. A durable append precedes state updates. The journal restores, snapshots and optionally trims covered events. |
| Write-behind queues | `src/queue/mod.rs`, `src/queue/redis.rs`, `src/queue/kafka.rs`, `src/queue/tests.rs` | Entity admission and restart use the chosen FIFO. Journal confirmation precedes consumption acknowledgement. Contract tests exercise the memory, Redis Streams and Kafka implementations. |
| Read models | `src/projection.rs` | Workers map a recovered aggregate to a query document. MongoDB and Elasticsearch compare the stream revision before replacing it. |
| Adoption | `README.md`, `examples/order.rs`, `spec/catalog.json` | Developers select CRUD or event sourcing, run a Kameo command, and build a query index. |
| Validation | `src/tests.rs`, `src/modes_tests.rs`, `.github/workflows/library.yml` | The Rust contract suite uses real MongoDB, AOF Redis, Kafka and Elasticsearch services. Run the commands in the README. CI startup and storage costs have not been measured. |
