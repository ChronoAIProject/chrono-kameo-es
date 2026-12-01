# chrono-kameo-es

这是一个可用 Cargo 引用的 Rust 库，附带显式编写的 Kameo 订单示例。业务给出命令、事件和状态转换。库负责按预期版本持久化事件、处理竞争写入、恢复状态、保存快照，以及把状态投影到可查询的文档。

| 业务需要 | 起点 | 流量增长时 |
| --- | --- | --- |
| 讨论列表、评论、权限记录，只关心当前值 | Axum + MongoDB 的条件更新。按筛选和排序建立复合索引 | 在负载均衡后增加无状态 API 副本，用执行计划检查索引和扫描量 |
| 订单状态转换、一次性断言，需要按实体顺序处理命令和重放 | 为每个业务一致性边界选择稳定的流 ID，显式编写 Kameo 命令处理器 | 不同订单或租户的流能并行处理。同一条流的写入仍需串行，多副本通过版本检查协调 |
| 根据状态和时间筛选、排序、分页，读侧可以稍晚更新 | 从事件状态生成 MongoDB 投影，建立与查询相符的复合索引 | 读请求直接访问投影，可以独立增加 API 和投影消费者 |
| 分词搜索、相关性排序、聚合或多维检索 | 选择 Elasticsearch 投影，为字段声明合适的 mapping | 单独扩展搜索和索引消费者。用投影延迟、积压量和集群资源选择扩容阈值 |

## 执行一条命令

在业务项目中运行以下命令安装 Git 发行版。Cargo.lock 固定实际采用的提交。

```sh
cargo add chrono-kameo-es --git https://github.com/ChronoAIProject/chrono-kameo-es --tag v0.1.0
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
cargo run --locked --example order -- ship 42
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
