# Library file registry

| Owner | Files | Inputs, consumers and operation |
| --- | --- | --- |
| Event sourcing | `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `src/lib.rs`, `src/journal.rs`, `src/entity.rs`, `src/write_behind.rs`, `src/providers.rs`, `src/mongo.rs`, `src/redis.rs` | Applications submit commands for a named stream. Durable commands stage the fold and publish state after the append is confirmed. The journal restores, snapshots and optionally trims covered events. |
| Write-behind queues | `src/queue/mod.rs`, `src/queue/redis.rs`, `src/queue/kafka.rs`, `src/queue/tests.rs` | Entity admission and restart use the chosen FIFO. Journal confirmation precedes consumption acknowledgement. Contract tests exercise the memory, Redis Streams and Kafka implementations. |
| Read models | `src/projection.rs` | Workers map a recovered aggregate to a query document. MongoDB and Elasticsearch compare the stream revision before replacing it. |
| Adoption | `README.md`, `examples/order.rs`, `examples/order/instances.rs`, `examples/order_cluster.rs`, `examples/order_cluster/demo.rs`, `examples/order_cluster/network.rs`, `examples/support/order.rs`, `spec/catalog.json` | Developers select CRUD or event sourcing, run a Kameo command, and rebuild the order query index from MongoDB stream bindings and the corresponding event stores. |
| Validation | `src/tests.rs`, `src/modes_tests.rs`, `examples/order_cluster/regressions.rs`, `examples/order_cluster/regressions/mongo_link.rs`, `.github/workflows/library.yml` | The Rust contract suite uses real MongoDB, AOF Redis, Kafka and Elasticsearch services. Run the commands in the README. CI startup and storage costs have not been measured. |

## 三进程订单命令

`order` 启动三个独立进程，在全部就绪后派发工作。默认演示为每个实例创建独立的内存订单。带 ID 的命令把原始 ID 交给选中的一个实例，因此一次 `ship` 只打开一条订单流，一次 `project` 只投影指定订单。整库的 `reconcile` 只派发一次。执行具名命令时，其余实例等待本次派发结束。应用对调用者报告命令错误，启动器负责回收本次启动的进程。

每次启动器运行创建三个子进程。在持久化优先模式下，分别启动的实例对同一订单写入时依赖事件库的预期版本检查。使用写回模式时，每条流必须有一个写者。对同一流的第二次启动须等第一次的 `flush` 成功并退出；异常退出后使用原队列按其恢复合同处理。独立启动器和其他主机之间的写回所有权由调用方管理。

## 三节点订单示例

每个进程运行一个显式连接种子的 libp2p Swarm 和一个订单宿主 Actor。调用入口先按订单 ID 查找已注册的 Actor，并按当前名单过滤 Peer ID。查找未命中时，各入口对订单 ID 和稳定节点名计算相同的 rendezvous 哈希。目标宿主的邮箱串行处理激活，复用已有的订单 Actor。宿主回传 Actor 引用，调用入口直接发命令。

订单聚合持有 `Entity::open`，在首次命令时恢复共享 MongoDB 中的同一条事件流。采用相同名单的入口会选择相同宿主。名单变化期间，两个进程可能拥有同一订单的内存实例。它们按日志预期版本提交，冲突的一方按更新后的状态重算。重复发货由订单自己的状态规则拒绝。

默认演练启动 east、west、north，分配新订单 ID，并在原宿主退出后同步更新幸存节点的名单。使用手动节点入口时，操作者负责这次变更。只对当前名单内的实例发消息。远程调用失败时保留错误供调用者核对，尤其是等待回复超时后，日志仍可能已有该命令产生的事件。

四服务合约作业会运行三个独立的示例节点，覆盖错误种子、无效名单、名称查找、并发激活、名单分歧、旧节点强制退出和 MongoDB 连接中断。MongoDB 中断通过测试本地的 TCP 转发器注入，数据库由 `TEST_MONGODB_URI` 提供。测试核对返回状态和事件版本。

## 持久化提交的成本

每次成功且无竞争的 `Journal::commit` 增加一次当前聚合的 JSON 序列化和反序列化，以及暂存一份状态和序列化缓冲区的内存。事件仍只序列化一次，存储仍只接收一次预期版本追加。额外处理和内存取决于当前状态大小。折叠失败时额外读取一次事件头，用于判断该命令是否应当在新版本上重新求值。

## 恢复无法回放的历史事件

1. 暂停该流的命令和清理，记录打开 Journal 时使用的数据库、存储和流 ID。备份当前快照、事件头和仍保留的事件。
2. 用原来的聚合类型对该流运行 `Journal::restore`。将错误向下转换为 `ReplayError`，记录 `revision` 及 `source()` 返回的解码或状态转换错误。读取 `journal.0.events.read(revision - 1, revision)`，核对返回记录的版本，将原始 `payload` 和流 ID 一并保留。由 `Entity::execute` 返回的同一错误位于 `CommandError::Unavailable` 中。
3. 在备份的独立副本上重放。按业务规则修正历史事件的解码或折叠逻辑，再验证 `restore` 到达记录的事件头、聚合状态符合预期，并重新构建和核对投影。只有确认该条记录应当没有业务效果时，才在该历史事件的处理逻辑中明确体现这一规则。需要写入修订历史时，使用已验证的新流并保留原流。验证通过后再恢复该流的命令和清理。
