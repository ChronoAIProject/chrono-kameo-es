# Library file registry

## 数据库约束与一致性

所有环境禁止引入数据库事务。禁止通过原始命令、依赖、封装或配置绕过。允许单文档原子更新、版本比较、幂等重试及可重建投影。源写入成功不保证其他文档或其他系统同时可见。多个字段必须共同生效时，优先放在同一源文档内。

| 环境需要的结果 | 应用如何选择 | 失败时如何处理 |
| --- | --- | --- |
| 开发或演示允许读到上次发布的数据 | 使用环境提供的集合与已确认写入，投影查询传最低版本 0 | 缺失时回源或提示尚未发布 |
| 本次修改必须可见 | 保存提交版本 v，按 v 读取源或查询投影 | Missing 或 Behind 时回源、补投或报告未就绪 |
| 需要副本多数确认 | 在支持的环境配置主节点读取、majority 读写确认，仍核对所需版本 | 未收到确认时保留未知，核实源状态，不自动降级 |

开发者通过 MongoDB 客户端和集合参数配置 CRUD 的读写保证，通过读接口选择可见版本。现有事件日志和队列的持久性承诺仍有效。环境选择不能打开事务，也不产生跨文档一致快照。

仓库的全目标 Clippy 检查使用 [禁用清单](../clippy.toml) 拒绝已登记的驱动事务方法。原始命令和依赖内部行为仍需逐项审查。引入新驱动前，检查默认事务行为并补充可识别的禁用方法。

| Owner | Files | Inputs, consumers and operation |
| --- | --- | --- |
| Event sourcing | `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `src/lib.rs`, `src/journal.rs`, `src/entity.rs`, `src/write_behind.rs`, `src/providers.rs`, `src/mongo.rs`, `src/redis.rs` | Applications submit commands for a named stream. Durable commands stage the fold and publish state after the append is confirmed. The journal restores, snapshots and optionally trims covered events. |
| Write-behind queues | `src/queue/mod.rs`, `src/queue/redis.rs`, `src/queue/kafka.rs`, `src/queue/tests.rs` | Entity admission and restart use the chosen FIFO. Journal confirmation precedes consumption acknowledgement. Contract tests exercise the memory, Redis Streams and Kafka implementations. |
| Read models | `src/projection.rs` | Workers map a recovered aggregate to a query document. MongoDB and Elasticsearch compare the stream revision before replacing it. |
| Live audience | `examples/order_cluster/broadcast.rs`, `examples/order_cluster/presence.rs`, `examples/order_cluster/realtime.rs`, `examples/order_cluster/live_demo.rs`, `docs/realtime-audience.md` | Tournament operators publish transient announcements, renew audience leases and measure verified fan-out across three nodes. |
| Cluster benchmarks | `examples/order_cluster/bench_worker.rs`, `examples/order_cluster/benchmark.rs`, `docs/cluster-benchmarks.md` | The operator selects a load. Three local peers submit scores and query one hot season. The launcher verifies all responses, reports timings and checks the final board. |
| Adoption | `README.md`, `examples/order.rs`, `examples/order/instances.rs`, `examples/order_cluster.rs`, `examples/order_cluster/demo.rs`, `examples/order_cluster/leaderboard.rs`, `examples/order_cluster/tournament.rs`, `examples/order_cluster/network.rs`, `examples/support/order.rs`, `spec/catalog.json` | Developers select CRUD or event sourcing, run a Kameo command, and rebuild the order query index from MongoDB stream bindings and the corresponding event stores. |
| Validation | `src/tests.rs`, `src/modes_tests.rs`, `examples/order_cluster/regressions.rs`, `examples/order_cluster/regressions/mongo_link.rs`, `.github/workflows/library.yml` | The Rust contract suite uses real MongoDB, AOF Redis, Kafka and Elasticsearch services. Run the commands in the README. CI startup and storage costs have not been measured. |

## 事件库绑定和历史保留

首次对空订单执行 `project ID` 仍报错，不写订单摘要，也不占用事件库。之后可以按白名单在首次发货时选择事件库。若早先的写者已绑定同一 ID，即使还没有事件，改用另一事件库也会报错。不要直接删除零版本绑定，写者可能已准备提交。

```text
[投影] --> load_for_projection 读取快照集合
              | 未绑定 --> 日志头为 0 才能按空流处理，否则报错
              | 绑定冲突或数据损坏 --> 返回错误
              + 绑定匹配 --> 从快照版本检查日志，没有快照则从 0 开始
                             | 低于要求 --> 留下通知等待重投
                             + 满足要求且有事件 --> 按版本写入投影

[写者或检查点] --> load_for_write 按流 ID 原子绑定或校验
                         | 冲突 --> 失败
                         + 成功 --> 共用快照恢复和日志回放
```

读取快照不修改绑定。回放 Redis 日志仍须满足 AOF 持久确认要求。并发清理产生缺口时，只能用覆盖缺口的更新快照恢复。

如果投影先读到未绑定，随后读到非空日志，先按原配置重试，以涵盖并发首次写入。若确认绑定缺失，例如曾直接向事件库追加记录，请暂停该流写入，核实原事件库和日志头，用原库调用 `Journal::restore` 并核对恢复版本，再重投。来源未确认时保留原记录和通知。不同事件库可能各自拥有版本 1，投影不能仅凭版本选定来源。

例如订单示例默认保留日志。若显式启用裁剪，版本 2 的持久快照加版本 3 的事件可以恢复当前状态，并重建从状态得到的订单摘要。单凭这份快照无法还原已清理的版本 1 事件。需要逐条审计或按历史重算时，请保留完整日志和备份。

## 三进程订单命令

`order` 启动三个独立进程，在全部就绪后派发工作。默认演示为每个实例创建独立的内存订单。带 ID 的命令把原始 ID 交给选中的一个实例，因此一次 `ship` 只打开一条订单流，一次 `project` 只投影指定订单。整库的 `reconcile` 只派发一次。执行具名命令时，其余实例等待本次派发结束。应用对调用者报告命令错误，启动器负责回收本次启动的进程。

每次启动器运行创建三个子进程。在持久化优先模式下，分别启动的实例对同一订单写入时依赖事件库的预期版本检查。使用写回模式时，每条流必须有一个写者。对同一流的第二次启动须等第一次的 `flush` 成功并退出；异常退出后使用原队列按其恢复合同处理。独立启动器和其他主机之间的写回所有权由调用方管理。

## 三节点订单示例

每个进程运行一个显式连接种子的 libp2p Swarm 和一个订单宿主 Actor。调用入口先按订单 ID 查找已注册的 Actor，并按当前名单过滤 Peer ID。查找未命中时，各入口对订单 ID 和稳定节点名计算相同的 rendezvous 哈希。目标宿主的邮箱串行处理激活，复用已有的订单 Actor。宿主回传 Actor 引用，调用入口直接发命令。

订单聚合持有 `Entity::open`，在首次命令时恢复共享 MongoDB 中的同一条事件流。采用相同名单的入口会选择相同宿主。名单变化期间，两个进程可能拥有同一订单的内存实例。它们按日志预期版本提交，冲突的一方按更新后的状态重算。重复发货由订单自己的状态规则拒绝。

默认演练启动 east、west、north，分配新订单 ID，并在原宿主退出后同步更新幸存节点的名单。使用手动节点入口时，操作者负责这次变更。只对当前名单内的实例发消息。远程调用失败时保留错误供调用者核对，尤其是等待回复超时后，日志仍可能已有该命令产生的事件。

四服务合约作业会运行三个独立的示例节点，覆盖错误种子、无效名单、名称查找、并发激活、名单分歧、旧节点强制退出和 MongoDB 连接中断。MongoDB 中断通过测试本地的 TCP 转发器注入，数据库由 `TEST_MONGODB_URI` 提供。测试核对返回状态和事件版本。

## 赛季积分榜

**写入与重试。** 一场结果的身份是赛季 ID 和结果 ID。调用节点按完整流名 `leaderboard/<season>/<result>` 选择宿主，通过 Kameo 远程消息交给它处理。三个应用进程共享 MongoDB。示例使用默认 `simple` 排序规则的事件、快照与 `leaderboardContributions` 集合，以区分大小写。每条结果各有独立的持久流，预期版本追加决定首次接受的玩家和积分。重发相同载荷可以安全补写读模型。换玩家或换分值重用结果 ID 会返回业务冲突。赛季、结果与玩家 ID 使用区分大小写的 ASCII 字母、数字、点、连字符和下划线，积分为正的 32 位整数。

**查询。** 每条已投影的比赛结果对应一份贡献文档，键是完整流名。节点在共享集合中限定一个赛季，按玩家汇总积分，再按总分降序、玩家 ID 的二进制顺序升序排序，返回前 1 到 100 名。读者可以多次查询同一个固定赛季获得稳定的同分顺序。MongoDB 利用默认的 `_id` 索引限定赛季范围，然后在服务端分组排序。每次查询的工作量随该赛季已投影的场次数和玩家数增长。应用节点的内存不保存权威总榜。

**中断与恢复。** 计分命令依次确认事件和投影，回复丢失时可携原结果 ID 重试。两步之间发生故障时，已确认事件仍可回放，榜单暂时少算该场。`rebuild SEASON` 从该赛季已登记的事件流恢复贡献，可以反复执行，也不会清除其他赛季。重建期间读者可看到部分补回的结果；恢复后再查询即可核对总分。成员变更由演练或操作者负责。MongoDB 存储的可用性是三个节点共同的前提。

## 赛事公开榜

`set-board SEASON EXPECTED_REVISION PLACES` 直接写 `tournamentBoards`。以版本 0 创建，后续改动需要匹配当前版本。遇到版本冲突或写入回执不明时，先用 `settings SEASON` 核对实际值。一个终端用 `follow SEASON` 选择本次观看的赛季，进程退出后重新选择。不同节点的终端互不影响。

`board` 从主库读取已确认的赛季设置，再查询同赛季的积分投影。响应携带本次使用的设置版本。两次读取之间发生新的设置变更或正式计分时，这个响应展示各自读取时可见的数据。实时赛果按结果 ID 重试，投影可通过 `rebuild SEASON` 补回。MongoDB 承担共享存储，三节点演练覆盖应用宿主故障。

每个运行中的节点给自己生成唯一 Peer ID，并独占 `board-views/<peer>` 写回流。统计口径是这个进程通过 `board` 处理的公开榜浏览次数，跨越它关注的各个赛季。`top` 是单独的计分查询。队列最多等待 32 个事件，另有一条可能正在写入。入队失败时，已取出的排名仍可返回，响应显示 `view=unavailable`。入队后进程被强制终止，尚未写到事件库的浏览可能丢失。执行 `flush-views` 可等待本进程此前的写入；正常退出也会执行 flush。幸存节点可用原 Peer ID 读取已确认的次数。这种可重计、可少计的浏览统计适用于运营观察。付费、库存或正式比赛结果需要各自的幂等业务标识和持久确认。

## 持久化提交的成本

每次成功且无竞争的 `Journal::commit` 增加一次当前聚合的 JSON 序列化和反序列化，以及暂存一份状态和序列化缓冲区的内存。事件仍只序列化一次，存储仍只接收一次预期版本追加。额外处理和内存取决于当前状态大小。折叠失败时额外读取一次事件头，用于判断该命令是否应当在新版本上重新求值。

## 恢复无法回放的历史事件

1. 暂停该流的命令和清理，记录打开 Journal 时使用的数据库、存储和流 ID。备份当前快照、事件头和仍保留的事件。
2. 用原来的聚合类型对该流运行 `Journal::restore`。将错误向下转换为 `ReplayError`，记录 `revision` 及 `source()` 返回的解码或状态转换错误。读取 `journal.0.events.read(revision - 1, revision)`，核对返回记录的版本，将原始 `payload` 和流 ID 一并保留。由 `Entity::execute` 返回的同一错误位于 `CommandError::Unavailable` 中。
3. 在备份的独立副本上重放。按业务规则修正历史事件的解码或折叠逻辑，再验证 `restore` 到达记录的事件头、聚合状态符合预期，并重新构建和核对投影。只有确认该条记录应当没有业务效果时，才在该历史事件的处理逻辑中明确体现这一规则。需要写入修订历史时，使用已验证的新流并保留原流。验证通过后再恢复该流的命令和清理。
