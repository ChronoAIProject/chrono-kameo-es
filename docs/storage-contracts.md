# Library file registry

| Owner | Files | Inputs, consumers and operation |
| --- | --- | --- |
| Event sourcing | `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `src/lib.rs`, `src/journal.rs`, `src/entity.rs`, `src/write_behind.rs`, `src/providers.rs`, `src/mongo.rs`, `src/redis.rs` | Applications submit commands for a named stream. Durable commands stage the fold and publish state after the append is confirmed. The journal restores, snapshots and optionally trims covered events. |
| Write-behind queues | `src/queue/mod.rs`, `src/queue/redis.rs`, `src/queue/kafka.rs`, `src/queue/tests.rs` | Entity admission and restart use the chosen FIFO. Journal confirmation precedes consumption acknowledgement. Contract tests exercise the memory, Redis Streams and Kafka implementations. |
| Read models | `src/projection.rs` | Workers map a recovered aggregate to a query document. MongoDB and Elasticsearch compare the stream revision before replacing it. |
| Adoption | `README.md`, `examples/order.rs`, `spec/catalog.json` | Developers select CRUD or event sourcing, run a Kameo command, and rebuild the order query index from MongoDB stream bindings and the corresponding event stores. |
| Validation | `src/tests.rs`, `src/modes_tests.rs`, `.github/workflows/library.yml` | The Rust contract suite uses real MongoDB, AOF Redis, Kafka and Elasticsearch services. Run the commands in the README. CI startup and storage costs have not been measured. |

## 持久化提交的成本

每次成功且无竞争的 `Journal::commit` 增加一次当前聚合的 JSON 序列化和反序列化，以及暂存一份状态和序列化缓冲区的内存。事件仍只序列化一次，存储仍只接收一次预期版本追加。额外处理和内存取决于当前状态大小。折叠失败时额外读取一次事件头，用于判断该命令是否应当在新版本上重新求值。

## 恢复无法回放的历史事件

1. 暂停该流的命令和清理，记录打开 Journal 时使用的数据库、存储和流 ID。备份当前快照、事件头和仍保留的事件。
2. 用原来的聚合类型对该流运行 `Journal::restore`。将错误向下转换为 `ReplayError`，记录 `revision` 及 `source()` 返回的解码或状态转换错误。读取 `journal.0.events.read(revision - 1, revision)`，核对返回记录的版本，将原始 `payload` 和流 ID 一并保留。由 `Entity::execute` 返回的同一错误位于 `CommandError::Unavailable` 中。
3. 在备份的独立副本上重放。按业务规则修正历史事件的解码或折叠逻辑，再验证 `restore` 到达记录的事件头、聚合状态符合预期，并重新构建和核对投影。只有确认该条记录应当没有业务效果时，才在该历史事件的处理逻辑中明确体现这一规则。需要写入修订历史时，使用已验证的新流并保留原流。验证通过后再恢复该流的命令和清理。
