# chrono-kameo-es

这是一个可用 Cargo 引用的 Rust 库，附带显式编写的 Kameo 订单示例。业务给出命令、事件和状态转换。库负责按预期版本持久化事件、处理竞争写入、恢复状态、保存快照，以及把状态投影到可查询的文档。

## 写入、索引与扩容选型表

先选**哪一步完成后可以向调用方返回成功**，再选事件存放位置和读侧索引。每行是一套可直接采用的组合。

| 业务场景 | 写入路径 | 成功时刻 | 崩溃恢复与一致性 | 查询路径 | 扩容单位 |
| --- | --- | --- | --- | --- | --- |
| 评论、账户设置、普通表单 | 直接条件更新 MongoDB | 数据库确认写入 | 按文档原子更新，按配置的写关注恢复 | MongoDB 复合索引 | 无状态 API 副本 |
| 临时房间、单局辅助状态 | `Entity::memory()` | 内存状态更新完成 | 重启清空；同一实体由单个进程处理 | actor 内存 | 按房间或会话分配所有者 |
| 可重建的活动计数、进度提示 | `Entity::write_behind` + MongoDB | 内存已更新，事件已进入有界队列 | 崩溃可丢未确认后缀，`flush()` 等待本实例已接收的写入 | 当前所有者读内存，其他服务读已持久化版本 | 按实体分配单写者 |
| 高频且容许少量丢失的状态 | `Entity::write_behind` + Redis Streams | 内存和队列接收完成 | 后台顺序追加并等待 AOF 刷盘；队列满会拒绝本次命令 | 内存或从已落盘事件生成的投影 | 按流分片，同时监测队列容量 |
| 订单状态、一次性断言 | `Entity::open` + MongoDB | 预期版本追加已持久化，内存已更新 | 跨副本版本竞争时重新求值，可从快照与尾部恢复 | 权威状态或 MongoDB 索引 | 独立订单、租户或服务流 |
| 有顺序要求且选用 Redis 日志 | `Entity::open` + Redis Streams | 预期版本追加并取得配置的刷盘确认，内存已更新 | 快照存 MongoDB；故障切换要提升含已确认写入的副本 | 权威状态或独立读模型 | 多流并行，同一流保持有序 |
| 可延迟的筛选、排序、分页 | 任一持久化事件组合 + `MongoProjection` | 写侧按所选模式确认，投影稍后可见 | 按版本更新查询文档，任务可重试和重建 | MongoDB 复合索引 | 独立读服务与投影消费者 |
| 分词、相关性排序、多维聚合 | 任一持久化事件组合 + `ElasticsearchProjection` | 写侧按所选模式确认，索引刷新后可搜索 | 外部版本阻止迟到任务覆盖新文档 | Elasticsearch 索引 | 搜索节点、索引分片和投影消费者 |

三种 actor 模式共用 `execute` 和同一份业务决策代码。纯内存避免存储往返。异步写回把存储延迟移出应答路径，队列容量上限之外还有一条正在写入的事件。持久化优先增加确认等待，换来确定的顺序、恢复和多写者协调。事件溯源还有编码、存储、快照和重放成本。实际吞吐和尾延迟要用业务负载测量。

切换已有实体时，先停接新命令，再让旧写者成功 `flush()` 后交接所有权。同一持久化流可在同步和异步确认之间切换。纯内存状态随实例结束而消失。异步写入结果未知或版本冲突时，该实例停止接收命令，重新打开后以可恢复状态为准。

## 执行一条命令

在业务项目中运行以下命令安装 Git 发行版。Cargo.lock 固定实际采用的提交。

```sh
cargo add chrono-kameo-es --git https://github.com/ChronoAIProject/chrono-kameo-es --tag v0.2.0
```

```rust,ignore
let journal = Journal::mongo(&db, "order/42")?;
let mut order = Entity::<Order>::open(journal.clone(), false);
let revision = order.execute(|state| {
    if state.shipped { Err("already shipped") } else { Ok(Event::Shipped) }
}).await?;
```

业务在 `Aggregate::apply` 里用 Rust 的 `match` 更新状态。Kameo actor 持有 `Entity<Order>`，在消息处理器里直接调用 `execute`。竞争写入会重新求值，发送邮件等外部副作用要在命令决策之外处理。事件确认持久化后才能更新本地状态。若提交结果未知，调用者收到错误，库会在下次执行前重新恢复。示例中重新运行同一订单的发货命令会得到业务拒绝。[可运行的订单示例](examples/order.rs)

```sh
export MONGODB_URI=mongodb://127.0.0.1:27017/orders_demo
ORDER_WRITE_MODE=memory cargo run --locked --example order -- ship scratch
ORDER_WRITE_MODE=write_behind cargo run --locked --example order -- ship buffered-42
ORDER_WRITE_MODE=durable cargo run --locked --example order -- ship 42
cargo run --locked --example order -- project 42
```

## 选择存储

`EventStore` 提供按预期版本追加、分页读取、查询末尾版本和清理。`StateStore` 保存带版本的快照。`Journal::mongo` 使用已有数据库作为两种存储，支持单节点 MongoDB 及副本集。默认等待多数派写入日志确认。

需要 Redis Streams 时，用 `Journal(providers(&db, stream, &settings)?)` 打开同一接口。在 settings 中指定 `EVENT_STORE_PROVIDER=redis` 和 `REDIS_URL`。`STATE_STORE_PROVIDER=mongo` 是默认值。使用开启 AOF、配置 noeviction 的 Redis 7.2+。确认追加使用同一连接的 XADD 和 WAITAOF。`REDIS_AOF_REPLICAS` 可增加必须刷盘的副本数，默认 0。部署自动故障切换时需要提升包含已确认写入的副本。同一逻辑流的所有进程应连接同一组存储。快照集合记录事件存储实现，配置冲突会返回错误。

`Entity::open(journal, true)` 开启空闲清理。空闲 5 秒后后台写快照，每轮最多清理 256 条已覆盖事件。默认示例保留日志。开启清理后，可从快照和后续事件恢复当前状态。若审计或未来投影需要逐条历史，应保留日志并备份。丢弃最后一个实体后，后台工作会随发送端关闭而结束。

## 构建查询投影

命令成功后可将流 ID 交给独立的投影任务。任务对该流调用一次 `project`，把最新可恢复状态映射为查询文档。投影以稳定的文档 ID 和事件版本更新，同一任务可重试，较慢的任务无法覆盖较新版本。业务应包含重启后重新投递或枚举流的入口。若进程在命令提交后、投递任务前退出，后台对账可以再次调用同一个函数。库不保证消息从业务队列到索引的投递；消费进度由接入的队列负责。

```rust,ignore
let target = MongoProjection(db.collection("orderSummary"));
journal.project::<Order>(&target, "42", |order| json!({"shipped": order.shipped})).await?;
```

MongoDB 示例建立 `{shipped: 1, _id: 1}` 索引，可按状态筛选并用 ID 游标翻页。使用 Elasticsearch 时启用 Cargo feature `elasticsearch`。传入配置了凭据的 reqwest 客户端和具体索引 URL，以相同的 `project` 调用写入。客户端可以对索引执行全文查询。两种目标共享 `ProjectionStore` 接口。[MongoDB 和 Elasticsearch 实现](src/projection.rs)

```rust,ignore
let target = ElasticsearchProjection::new(http, "https://search.example/orders-v1".parse()?)?;
journal.project::<Order>(&target, "42", |order| json!({"shipped": order.shipped})).await?;
```

投影可见性是最终一致的。需要读后立即验证的业务从命令结果或权威存储读取。权限检查也应使用权威状态。想投影已经被清理的历史字段时，需事先将字段纳入可恢复的状态，或保留完整事件。变更投影结构时建立新集合或索引，重建后切换读侧。

## 部署与验收

API 副本共享权威存储，负载均衡后可水平扩展。对每条流的读侧写入可分配到不同 worker，部署平台可以按 CPU 或队列积压扩缩容。单个热点流的写入吞吐仍受顺序约束，数据库、连接池和分片需要另外规划。库本身不会创建集群资源。

以仓库固定的 Rust 工具链运行 `cargo fmt --check` 和 `cargo clippy --all-targets --all-features --locked -- -D warnings`。设置 `TEST_MONGODB_URI`、`TEST_REDIS_URL` 和 `TEST_ELASTICSEARCH_URL` 后，运行 `cargo test --all-features --locked -- --include-ignored`。真实服务的契约验收与模板安装检查分别执行。[CI 服务配置](.github/workflows/library.yml) · [仓库工具说明](.chrono-harness/USAGE.md)
