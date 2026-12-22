# chrono-kameo-es

这是一个可用 Cargo 引用的 Rust 库，附带显式编写的 Kameo 订单示例。业务给出命令、事件和状态转换。库负责按预期版本持久化事件、处理竞争写入、恢复状态、保存快照，以及把状态投影到可查询的文档。

## 第一次运行

**所有环境禁止引入数据库事务。** 开发者按环境选择读写确认、权威读取或投影的最低可见版本。见[数据库约束与一致性](docs/storage-contracts.md#数据库约束与一致性)。

普通 MongoDB CRUD 服务可以用 [MongoCrud 接入指南](docs/crud.md) 把资料发布到独立的只读集合。写者按版本修改，读者区分缺失、落后、公开值和删除。漏投后从源集合重建，无需事件流。

在本仓根目录使用 Rust 1.97 运行以下命令。启动器会创建三个订单应用进程。三个进程全部就绪后，各自在内存中处理一笔订单。这个入口无需数据库。

```sh
cargo run --locked --example order
```

通过输出中的三个 PID 识别实例，每个实例都会报告接受版本 1。进程退出后，各自的内存订单随之释放。要保留一笔具名订单，请设置带数据库名的 `MONGODB_URI`，再运行 `cargo run --locked --example order -- ship 42`。一组内的 `ship` 和 `project` 都按订单 ID 选一个实例处理；`reconcile` 由一个实例扫描整个数据库。每次运行都等待这次创建的三个进程结束。[写入路径和恢复条件](#写入索引与扩容选型表)

## 从商户公开资料生成八天的统计图表数据

给 `MONGODB_URI` 指定使用简单二进制排序的专用演示数据库，运行以下命令。每次运行保留一对带随机后缀的 `merchants_` 和 `public_` 集合，各四条文档。请用演示数据，销售和退款数字会公开。

```sh
MONGODB_URI=mongodb://127.0.0.1:27017/stats_demo cargo run --locked --example statistics
```

[演练](examples/statistics.rs)用 MongoCrud 发布四张虚构商户卡。Alice 从东区迁到西区，补录第 3 天的退款。演练刻意漏发这次修改，先查到旧版本，再从源资料重建。只读端按名单逐张读取达到最低版本的公开卡。名单内缺卡、落后、已删除、天数不足或读取出错时不会返回完整报表。

| JSON 字段 | 读图方法和预期结果 |
| --- | --- |
| `report.sales_cents` | 从 `first_day_utc`（2026-01-01）起连续八个 UTC 自然日，首日 12,600 分，第八日 800 分，其余为 0。 |
| `report.refunds_cents` | 第三日退款 4,000 分，保留首日原销售额。 |
| `report.regions` | 当前东区 1 家、西区 3 家。迁移不会产生第二张卡。 |
| `report.active_merchants` | 按 `window_ends_utc` 对齐。1 至 7 日计 Alice、Bob、Dan，2 至 8 日计 Alice、Cara。销售或退款为正即活跃，同一窗口每家只算一次。 |

这份报表只覆盖固定名单。源资料保留八个明确的日值，零表示没有活动。名单来自已确认的写入，写入停止后才核对。并发修改下各卡可能来自不同时刻，不能据此认定获得全库快照。源卡丢掉的历史也无法靠补投恢复。每次读取按商户数线性增加数据库往返，内存保存名单、地区汇总和当前卡。

用 `TEST_MONGODB_URI` 指向允许创建临时库的专用 MongoDB，运行 `cargo test --locked --example statistics -- --include-ignored --nocapture`。[服务测试](examples/statistics/tests.rs)用 64 张源卡重建空集合，核对 64 张公开卡，预热一次后串行读取整表 20 次，逐次核对内容。macOS arm64、Rust 1.97 debug、本机 MongoDB 8.0.23 单机的一次测量中，按最近秩计算的读取 P50 为 9.194 ms、P95 为 10.600 ms，重建为 82.501 ms。计时包含驱动往返，排除建源、结果核对和清理。该小样本只用于本地对照。

### 按日追加销售额

需要持续记账时，用同一个 `statistics` 示例的[按日模式](examples/statistics/daily.rs)。下面每次调用都重新打开同一个专用演示库。日期为 UTC 的 `YYYY-MM-DD`，后两个参数是当日流水号和金额（分），均为非负 32 位整数。

```sh
export MONGODB_URI=mongodb://127.0.0.1:27017/daily_stats_demo
cargo run --locked --example statistics -- record 2024-02-28 1 45
cargo run --locked --example statistics -- record 2024-02-28 2 5
cargo run --locked --example statistics -- record 2024-02-28 2 5
cargo run --locked --example statistics -- record 2024-03-01 1 7
cargo run --locked --example statistics -- range 2024-02-28 2024-03-01
cargo run --locked --example statistics -- rebuild
```

首次写入创建当天的版本 1，第二笔将合计改成 50。第三次输出 `added=false` 和版本 2，同号改金额会失败。新一天可以复用流水号。查询包含两端，依次得到 50、0、7。2 月 29 日没有源记录，查询时补零，无需写入空日。重建报告处理了两个有记录的日期。

每个专用库对应一本账。写者通过 MongoCrud 按日期比较版本，在 `daily_receipts` 同一文档提交合计和去重明细，再用 MongoProjection 向 `daily_totals` 发布合计。成功回执给出已提交的源版本。竞争冲突、写入结果未知或两步之间中断时，原样重送可补投，已提交的流水不会重复计入。若多日漏投或重建空投影，停写后运行 `rebuild` 扫描全部源日。保留源集合，丢失源数据无法靠合计恢复流水。

查询服务需要源和投影的读取权限。按请求日期逐日核对最低版本，缺投或落后会报错，结果只公开日期与合计。并发下各日可能来自不同时刻。普通追加只访问指定日，成本随当天流水数增加，单日源文档须小于 MongoDB 的 16 MiB 限制。适合小规模日报。用上节测试命令查看 `measure_daily_scope` 的实际命令数和耗时。

## 一场赛事跑通五种存储场景

使用 Rust 1.97 和一个新的 MongoDB 演示数据库运行以下命令。启动器拉起 east、west、north 三个应用进程，它们共同处理同一届赛事。看每行开头的节点名可以分辨哪台机器接收了命令。下表的五项是 `tournament` 演练验证的业务决定。[完整存储选型表](#写入索引与扩容选型表)

```sh
export MONGODB_URI=mongodb://127.0.0.1:27017/tournament_demo
cargo run --locked --example order_cluster -- tournament
```

| 赛事中的决定 | 实际使用的方案 | 可以在终端核对的结果 |
| --- | --- | --- |
| 运营设置公开榜展示几名，只关心当前值 | MongoDB 单文档按版本条件更新 | east 发布前两名；west 使用旧版本修改会收到 `settings version conflict`。用 `settings SEASON` 取回最新版本和名额。 |
| 当前观众正在看哪个赛季，断线后可重新选择 | 节点进程内的观看会话 | east 执行 `follow` 后，west 仍需自行选择赛季才能使用 `board`。 |
| 正式赛果要能恢复，同一场比赛重试只能记一次 | Kameo 将结果路由到宿主，MongoDB 事件流按预期版本提交 | 三个入口同时提交一场比赛，返回一次 `recorded`、两次 `duplicate`；换分值复用该结果 ID 会报冲突。 |
| 观众要跨场次查看排名 | 按结果 ID 写入可重建的贡献文档，MongoDB 汇总、排序并按当前设置取前 N | 资格赛的公开榜是 alice 12、bob 10。决赛把公开名额调为 1，计分宿主退出后，两个幸存节点最终都显示 cara 13。 |
| 浏览次数用于运营统计，允许故障时少量损失 | 每个进程用专属事件流和有界内存队列异步写回 | `board` 的 `view=queued` 表示入队。执行 `flush-views` 后，另一节点用 `views PEER_ID` 读到确认值。结束时原宿主为 1，两个幸存者各为 2。 |

公开榜只需 MongoDB。这个演练的五条结果用来验证一致性。评估生产环境时，先看高峰期同一赛季、同一名额的重复查询占比、MongoDB 聚合耗时和接口 P95。如果热门榜单持续超过延迟目标，且观众能接受短时旧排名，再考虑 Redis 查询缓存。缓存键需要区分赛季和名额；过期时间由允许的陈旧时长决定。缓存未命中或 Redis 暂不可用时回源投影。正式计分、判重和结算仍以持久事件为准。Redis Streams 用作持久队列是另一个选择，它解决的是待写事件的恢复。[写入确认与故障边界](docs/storage-contracts.md#赛事公开榜)

### 用内存、Redis 和 MongoDB 组合三节点观赛 Actor

观众先在一个终端选择赛季，将它存为账号书签，再到另一个节点接着看。裁判录入正式赛果后，第一个观众从 MongoDB 打开赛果卡，第二个观众从 Redis 看到同一张卡。观众还能跨设备追踪最多五场比赛；晚到或断线的人可以查询场务最近两分钟确认的现场状态。场务可以同时广播开场提示、查看在线会话数。

```sh
MONGODB_URI=mongodb://127.0.0.1:27017/realtime_demo REDIS_URL=redis://127.0.0.1:6379/ \
  cargo run --release --locked --example order_cluster -- realtime 500
```

运行器会校验本地选择、跨设备恢复、赛果判重、冷读和热读，然后测量 500 条广播到达两个接收节点的耗时。书签按账号覆盖，保留 24 小时。赛果卡每次命中续期 60 秒，冷却后下次打开会重新回源。[场景选型、手动命令和故障行为](docs/realtime-audience.md)

### 本机三节点压测

在本机启动 MongoDB，指定一个专用演示数据库。下面的命令分别执行 1,200 笔新计分、300 次同一结果重投和 300 次同一赛季 Top 10 查询。每节点最多同时发出 4 个请求。

```sh
MONGODB_URI=mongodb://127.0.0.1:27017/score_bench \
  cargo run --release --locked --example order_cluster -- bench 1200 300 4
```

最后一行 JSON 给出每阶段的吞吐量、P50/P95/P99 延迟（纳秒）和最终积分。默认生成独立赛季。固定赛季对照两版时，每轮使用新的专用数据库。[参数、测量方法与实测结果](docs/cluster-benchmarks.md)

## 三节点订单集群

准备一个专用 MongoDB 演示数据库，运行以下命令。三个 Kameo 节点使用同一个数据库，分别监听本机回环地址上的动态端口。

```sh
export MONGODB_URI=mongodb://127.0.0.1:27017/cluster_orders_demo
cargo run --locked --example order_cluster
```

演练为每次运行生成新的订单 ID。三个节点用同一份成员名单并发发货，只有一个请求被接受，另外两个收到 `already shipped`。启动器接着停止该订单的宿主，并将剩余两名成员的名单同步。两个幸存节点再次发货时都能看到已发货状态，MongoDB 事件流保持 `revision=1`。运行器核对各次回复并回收子进程。

如果需要手动演练，可以在三个终端分别运行下列命令。先启动 east，将它输出的完整监听地址（含 `/p2p/…`）替换到后两条命令中的 `EAST_LISTEN`，然后将 west 的地址替换到第三条命令中的 `WEST_LISTEN`。三个终端使用上面同一条 `MONGODB_URI`。

```sh
cargo run --locked --example order_cluster -- east /ip4/127.0.0.1/tcp/0
cargo run --locked --example order_cluster -- west /ip4/127.0.0.1/tcp/0 EAST_LISTEN
cargo run --locked --example order_cluster -- north /ip4/127.0.0.1/tcp/0 EAST_LISTEN WEST_LISTEN
```

在每个终端输入相同的 `members east=EAST_PEER west=WEST_PEER north=NORTH_PEER`，三个占位符分别替换成对应节点打印的 Peer ID。在任一终端用 `owner 42` 查看宿主，用 `ship 42` 发货，再从另一个终端用 `revision 42` 读取事件版本。输入 `quit` 退出对应节点。停止宿主后，在**两个**幸存节点上都用 `members` 设置剩余名单，再执行 `ship 42` 检查恢复。集群的成员变更由演练程序或操作者负责。[成员、写入与故障边界](docs/storage-contracts.md#三节点订单示例)

## 三节点赛季积分榜

要看多条事件如何汇总成一份榜单，可以在同一套集群中运行积分演练。使用新的专用 MongoDB 数据库，让事件、快照和榜单集合采用默认的二进制排序规则（`simple`）。

```sh
export MONGODB_URI=mongodb://127.0.0.1:27017/leaderboard_demo
cargo run --locked --example order_cluster -- leaderboard
```

每次运行启动三个 Kameo 节点并生成新的赛季 ID。三个节点同时提交同一笔 7 分的比赛结果，随后补录其他场次。`alice` 的两场比赛合计 12 分，`bob` 和 `cara` 各 10 分。同分时按玩家 ID 升序排列，前三名依次为 `alice`、`bob`、`cara`，前两名只包含 `alice` 和 `bob`。演练强制停止首场结果的宿主，更新两名幸存者的名单，再给 `cara` 记 3 分。此时两端读到的前三名为 `cara 13`、`alice 12`、`bob 10`。

如需手工计分，按上一节启动三个节点并设置 `members`。在任一节点输入以下命令，换一个节点也能查同一份榜单。

```text
score spring game-1 alice 7
score spring game-2 alice 5
score spring game-3 bob 10
top spring 2
```

查询输出 `top=[["alice",12],["bob",10]]`。重复第一条命令得到 `score=duplicate`。用 `game-1` 提交不同玩家或分值会得到 `error=conflicting result`。若计分事件已写入，但进程在更新榜单前退出，可重发原命令或在幸存节点执行 `rebuild spring` 补回该赛季的贡献，再查 `top spring 2`。[计分、投影与恢复合同](docs/storage-contracts.md#赛季积分榜)

## 写入、索引与扩容选型表

### 按业务数据所在位置选组合

**内存、Redis 和 MongoDB 有 7 种非空组合。** 以一条具体操作为单位，先看谁持有数据，再看哪一步完成后能向调用方返回成功。“内存”指应用进程跨请求保留的业务状态或待写事件。下表各选一条已实现的路径，过期时间取自观赛示例。

| 组合 | 场景与数据归属 | 调用何时成功 | 故障与恢复 | 怎么查 | 按什么扩容 |
| --- | --- | --- | --- | --- | --- |
| 内存 | `follow` 把当前赛季留在终端的 Viewer actor | 本地选择已更新 | 进程退出后重新选择 | 同一终端的 actor 读取当前赛季 | 每个活动终端一份状态 |
| Redis | `set-live` 把场务最近确认的现场状态写入赛季键 | Redis 确认写值并设置 120 秒有效期 | Redis 失联返回错误，到期后查询得到 `unknown` | 任一节点用 `live` 按赛季取值 | 每个近期更新的赛季一个键 |
| MongoDB | `set-board` 按预期版本更新公开榜名额，适合只保存当前值的设置或表单 | MongoDB 确认文档写入 | 旧版本发生冲突，回执未知时读回设置版本 | `settings` 按赛季文档 ID 查询 | API 可增副本，不同赛季更新不同文档 |
| 内存 + Redis | `bookmark` 将终端所选赛季存为账号书签 | Redis 确认保存，另一节点即可恢复 | 书签在最后一次保存后 24 小时到期，缺失时保留当前本地选择 | `resume` 按账号取书签并更新该终端 actor | 内存按终端，Redis 按近期保存过的账号 |
| 内存 + MongoDB | 具名订单的 actor 持有当前状态，`Entity::open` 将发货事件写入 MongoDB | 按预期版本持久追加且本地状态已更新 | 新宿主从快照和后续事件恢复，竞争写入按新版本重算 | 按订单 ID 恢复权威状态 | 按订单流分配宿主，同一流保持有序 |
| Redis + MongoDB | 已知赛季和场次的赛果卡读取。MongoDB 保存已发布赛果，读取方把卡片填入 Redis | 命中返回缓存内容，冷读取得 MongoDB 结果即可返回 | 命中续期 60 秒，过期或 Redis 失联时回源，缓存填充失败仍可返回赛果 | 按赛季和结果 ID 查 Redis，再按需查 MongoDB 贡献文档 | Redis 按近期访问的不同赛果，MongoDB 按已投影赛果 |
| 内存 + Redis + MongoDB | 完整的 `card` 命令先从 Viewer actor 取当前赛季，再用赛季和场次读取赛果卡 | 已选择赛季且卡片查询完成，回复标出 `source=redis` 或 `source=mongo` | 换终端须重新选择赛季或恢复书签。Redis 失联时仍可从 MongoDB 读已发布卡片 | 终端提供赛季，Redis 缓存与 MongoDB 投影按同一场次查找 | 分别按活动终端、热点卡片、持久赛果扩容 |

同用 Redis，数据的寿命也随用途变化。`notice` 用 Pub/Sub 给在线订阅者发提示，发布回执给出匹配的订阅连接数，离线期间的消息会错过。`heartbeat` 用每赛季一个有序集合给会话续租，`online` 按 Redis 服务端时间统计尚未到期的会话。`pin-result` 则把本地选中的比赛放进账号的 Redis 清单，最多五场，最近一次添加后保留 24 小时。[观赛命令与故障行为](docs/realtime-audience.md)

### AI 场景白名单

**只允许与业务场景匹配的完整一行。** 没有匹配项就拒绝，指出不适用的组件。禁止跨行拼装、擅自扩表或用其他接口绕过。上面的数据位置示例和下面的能力介绍都不能增加允许项。

| 场景 | 固定方案 | 结果与故障边界 |
| --- | --- | --- |
| 普通资料、表单、公开榜设置 | MongoDB 单文档按版本更新 | 旧版本冲突，结果未知时读回 |
| 单独发布公开资料 | MongoCrud 源文档 + MongoProjection | 提交和可见分开确认，漏投从源重建 |
| 终端选择赛季、无参订单演示 | 进程内 Actor | 退出清空 |
| 书签、追赛清单 | 终端 Actor + Redis | Redis 确认后跨设备可用 |
| 场务状态、在线租期 | Redis 短期状态 | 到期失效 |
| 即时广播 | Redis Pub/Sub | 仅在线订阅者可收到 |
| 三节点发货 | Kameo + MongoDB 持久事件和快照 | 按版本提交，换宿主可恢复 |
| 正式计分 | Kameo + MongoDB 持久事件和贡献文档 | 赛果判重，缺失贡献可补投 |
| 榜单查询 | MongoDB 贡献聚合，公开榜再读当前设置 | 只展示已投影积分 |
| 榜单浏览统计 | 每节点有界内存队列 + MongoDB 日志 | 入队可返回，未刷写部分可能丢失 |
| 赛果卡 | Redis 缓存 + MongoDB 已发布赛果 | 冷读或缓存失联时回源。终端 `card` 从 Viewer 取赛季 |
| 订单 `submit` | Kameo + MongoDB 持久日志 + Redis Streams 通知 | 提交版本与通知分开确认 |
| 订单 `consume` | Redis 命令流 + Kameo + MongoDB 持久日志 + Redis 通知流 | 确认提交并发布通知后才确认命令 |
| 订单 `enqueue` | Redis Streams 命令流 | 只确认入队 |
| 订单 `project-next` | Redis 通知 + MongoDB 日志和投影 | 投影达到通知版本后确认 |
| 订单 `get` | MongoDB 只读投影 | 区分缺失、落后、可见 |
| 订单 `reconcile` | 按每条流的 MongoDB 快照绑定恢复原日志，补写 MongoDB 投影 | 保留原绑定，不接受覆盖 |

**订单选择器。** 上表中的订单命令须省略下列四个变量。仅 `ship` 和 `project` 可按下表选择。“省略”表示必须不设置。只有对应列适用时，省略才采用默认值。发货默认 `durable`，持久日志默认 `mongo`，快照固定 `mongo`，写回队列默认 `memory`。

| 命令 | ORDER_WRITE_MODE | EVENT_STORE_PROVIDER | STATE_STORE_PROVIDER | WRITE_QUEUE_PROVIDER |
| --- | --- | --- | --- | --- |
| ship | memory | 省略 | 省略 | 省略 |
| ship | durable | mongo | mongo | 省略 |
| ship | durable | redis | mongo | 省略 |
| ship | write_behind | mongo | mongo | memory |
| ship | write_behind | mongo | mongo | redis |
| ship | write_behind | mongo | mongo | kafka |
| ship | write_behind | redis | mongo | memory |
| ship | write_behind | redis | mongo | redis |
| ship | write_behind | redis | mongo | kafka |
| project | 省略 | mongo | mongo | 省略 |
| project | 省略 | redis | mongo | 省略 |

`kafka` 须启用同名 feature。`order` 用 [StorageScenario::resolve](src/providers.rs) 在连接前拒绝空串、未知和多余选择。连接地址不选择方案，可以共享。只给当次命令传选择器，避免后续查询继承写入配置。例如 `memory` 加 Redis 队列直接拒绝。Redis 作为命令流、写回队列或事件库时也不能互换角色。

### 按成功回执选事件写入路径

`Entity` 有 9 种内置写入配置。纯内存占一种，持久化优先按事件库分两种，异步写回按三种队列与两种事件库分六种。所有内置持久配置都用 MongoDB 保存快照和事件库绑定。表头的 `mongo`、`redis` 是 `EVENT_STORE_PROVIDER` 的值，后三行的队列名是 `WRITE_QUEUE_PROVIDER` 的值。[存储选择](src/providers.rs) · [队列选择](src/queue/mod.rs)

| 模式或队列 | MongoDB 事件库（`mongo`） | Redis Streams 事件库（`redis`） | `execute` 成功时已完成的工作 |
| --- | --- | --- | --- |
| `Entity::memory()` | 无事件库 | 无事件库 | 仅本地状态更新。重启清空 |
| 持久化优先 `Entity::open` | MongoDB 按预期版本追加事件 | Redis 按预期版本追加事件并取得配置的 AOF 刷盘确认 | 事件已持久追加，本地状态已更新 |
| 内存写回队列 `memory` | 内存队列 → MongoDB 日志 | 内存队列 → Redis 日志 | 已入本地队列并更新本地状态。进程退出可能丢失待写后缀 |
| Redis 写回队列 `redis` | Redis 队列 → MongoDB 日志 | Redis 队列 → 独立的 Redis 事件流 | 队列已取得配置的 AOF 刷盘确认，本地状态已更新 |
| Kafka 写回队列 `kafka` | Kafka 分区 → MongoDB 日志 | Kafka 分区 → Redis 日志 | 生产者已收到 `acks=all`，本地状态已更新。需启用 `kafka` feature |

每条写回流只有一个写者，不同流可以并行。`Entity::write_behind` 默认用有界内存队列，`write_behind_with_queue` 接受所选队列。`flush()` 等待此前事件写入事件库并确认消费。公开榜的 `view=queued` 只确认浏览统计入队，订单示例的 `ship` 会额外等待 `flush()` 再打印接受版本。跨副本确认断言只消费一次的 ReplayGuard 使用持久化优先。Redis 队列和 Redis 事件库分别配置连接与刷盘副本数，故障切换时须提升含已确认写入的副本。

```text
Entity.execute
  |
  +--> WriteQueue [memory (default) | Redis Streams | Kafka]
         | admission OK --> command returns success
         v
       FIFO worker --> EventStore [MongoDB | Redis Streams]
         |                |
         | durable append | idle snapshot --> StateStore [MongoDB]
         v
       acknowledge delivery (pop | XDEL | commit offset)
```

| 写回队列 | 命令何时返回成功 | 进程退出后怎样恢复 |
| --- | --- | --- |
| 有界内存（默认） | 内存状态已更新，事件已入队 | 从 EventStore 恢复已写入的前缀，内存中待写的事件会丢失。适合可重建的计数。 |
| Redis Streams | 入队的 XADD 已获本机及配置副本的 AOF 刷盘确认 | 新写者从同一专属 stream 读取首条待办，并确认此前可见删除已达到 AOF 要求，空队列也要确认。事件库确认追加后才 XDEL。故障切换须提升含已确认写入的副本。 |
| Kafka（可选 feature） | 幂等生产者收到 `acks=all` 确认 | 每条流独占一个有序分区，新写者复用消费组。事件库确认追加后才提交 offset。按耐久性要求配置复制因子和最少同步副本，关闭日志压缩，保留期及容量须覆盖最长停机与积压。 |

Kafka 的消费组位点保留期也应覆盖最长停机时间。位点过期且分区从 offset 0 保留时，恢复会从头读取。已由快照覆盖且日志已清理的旧记录只推进本地游标，遇到可核实的记录后才提交 broker 位点。若旧日志头也已清理，或分区已失去开头且位点缺失，先从备份核实该消费组最后成功提交的下一位点，再恢复消费组并重开。

三种 actor 模式共用 `execute`。异步写回在队列满时拒绝新命令，等待容量之外最多还有一条事件正在写入。重启时先恢复快照与日志，再依次核对并处理待确认事件，完成后才接新命令。更换写回队列或从写回切到持久优先前，停接新命令，等旧写者 `flush()` 成功并退出，再交接同一条流。若入队、追加或消费确认结果未知，先用原队列恢复。自定义 `WriteQueue` 若会读到故障切换时可能回滚的消费结果，须实现 `receive_for_recovery`，在首次读取时确认所有跳过的回执已经按配置持久消费。`acknowledge` 成功也须确认之前的回执。Redis 每次打开写者额外写入一个 60 秒过期的标记，并在同一管道中通过 `WAITAOF` 确认首次读取所见的删除。客户端 ACL 需允许对 `chrono:confirm:chrono:write-queue:v1:*` 执行 `SET`。

### 按查询方式选索引

需要立即判断订单能否发货时，使用命令结果或从事件流恢复的权威状态。读侧可以独立扩容。通用投影由应用投递任务，写命令成功后到索引可查之间可能有延迟。[投影与补投](#构建查询投影)

| 查询需求 | 数据怎样变得可查 | 延迟或中断后怎样恢复 | 扩容单位 |
| --- | --- | --- | --- |
| 按状态筛选、排序、分页 | `MongoProjection` 按事件版本更新文档，用 MongoDB 复合索引查询 | 重投或重建，旧版本无法覆盖新文档 | 读服务和投影消费者可按流分担工作 |
| 赛季积分 Top N | `score` 确认 MongoDB 事件和贡献文档后返回。查询按赛季限定文档，再按玩家汇总、排序 | 两次写入之间中断可重发同一赛果或执行 `rebuild`，补回前榜单可能少算该场 | 写入按场次分流，聚合成本随单赛季场次和玩家数增长 |
| 全文检索、相关性排序、多维聚合 | `ElasticsearchProjection` 写入版本化文档，索引刷新后可搜索。需启用 `elasticsearch` feature | 可重建索引，外部版本阻止迟到任务覆盖新文档 | 投影消费者、搜索节点和索引分片 |

## 执行一条命令

在业务项目中运行以下命令安装 Git 发行版。Cargo.lock 固定实际采用的提交。

```sh
cargo add chrono-kameo-es --git https://github.com/ChronoAIProject/chrono-kameo-es --tag v0.7.0
```

```rust,ignore
let journal = Journal::mongo(&db, "order/42")?;
let mut order = Entity::<Order>::open(journal.clone(), false);
let revision = order.execute(|state| {
    if state.shipped { Err("already shipped") } else { Ok(Event::Shipped) }
}).await?;
```

业务在 `Aggregate::apply` 里用 Rust 的 `match` 更新状态。Kameo actor 持有 `Entity<Order>`，在消息处理器里直接调用 `execute`。竞争写入会重新求值。命令决策和 `apply` 都应避免发送邮件等外部副作用。持久化模式先在独立状态上执行 `apply`，成功后才尝试追加，收到持久化确认后才更新本地状态和版本。若追加结果未知，调用者收到错误，实体会在下次执行前重新恢复。直接使用 `Journal::commit` 的调用者应先执行 `restore` 再判断是否重试。示例中重新运行同一订单的发货命令会得到业务拒绝。[可运行的订单示例](examples/order.rs)

```sh
export MONGODB_URI=mongodb://127.0.0.1:27017/orders_demo
ORDER_WRITE_MODE=memory cargo run --locked --example order -- ship scratch
ORDER_WRITE_MODE=write_behind cargo run --locked --example order -- ship buffered-42
ORDER_WRITE_MODE=durable cargo run --locked --example order -- ship 42
cargo run --locked --example order -- project 42
```

订单示例在 `ORDER_WRITE_MODE=write_behind` 时读取 `WRITE_QUEUE_PROVIDER`，默认值为 `memory`。以下命令分别将 Redis 或 Kafka 队列接到默认的 MongoDB 事件库。Redis 使用开启 AOF 和 noeviction 的 7.2+ 实例，可通过 `WRITE_QUEUE_REDIS_AOF_REPLICAS` 增加需刷盘的副本数。Kafka 的 topic 和专属分区须预先创建。

```sh
ORDER_WRITE_MODE=write_behind WRITE_QUEUE_PROVIDER=redis WRITE_QUEUE_REDIS_URL=redis://127.0.0.1:6379 \
  cargo run --locked --example order -- ship redis-42
ORDER_WRITE_MODE=write_behind WRITE_QUEUE_PROVIDER=kafka WRITE_QUEUE_KAFKA_BROKERS=127.0.0.1:9092 \
  WRITE_QUEUE_KAFKA_TOPIC=orders WRITE_QUEUE_KAFKA_PARTITION=0 WRITE_QUEUE_KAFKA_GROUP=order-writes \
  cargo run --locked --features kafka --example order -- ship kafka-42
```

库调用方可以沿用 `Entity::write_behind(journal, capacity, prune)`，或调用 `queue::provider(stream, capacity, &settings)` 后将结果传给 `Entity::write_behind_with_queue`。需要 TLS 等客户端参数时，可以直接将配置好的 `rdkafka::ClientConfig` 交给 `KafkaQueue::connect`。Redis 队列和 Redis EventStore 各用自己的连接配置。

## 选择存储

`EventStore` 提供按预期版本追加、分页读取、查询末尾版本和清理。`StateStore` 保存带版本的快照。`Journal::mongo` 使用已有数据库作为两种存储，支持单节点 MongoDB 及副本集。默认等待多数派写入日志确认。

**从 v0.7.0 迁移 Rust 调用。** 原来的 `scenario.resolve(&settings)` 改为 `scenario.resolve(mode.as_deref(), &settings)`。应用从自己的配置中取出 `mode: Option<String>`，缺省传 `None`，空字符串会被拒绝。订单 CLI 仍读 `ORDER_WRITE_MODE`。事件库、快照和队列选择仍从 `settings` 读取。

**首次绑定。** `Journal::restore` 为后续写入准备状态，即使流为空也会绑定事件库。检查点维护也要求绑定。直接调用 `commit` 前先用同一个日志的 `restore` 取得状态。投影通过 `project` 或 `project_at_least` 读取已有绑定，空流不会因此被绑定。已有的零版本绑定仍然有效。对已有事件却没有绑定的流，先核实原事件库，再用该库的 `restore` 恢复，之后才能投影。[绑定与裁剪示例](docs/storage-contracts.md#事件库绑定和历史保留)

自定义 `StateStore` 的 `load` 应只读快照。固定后端可使用默认方法。需要认领事件库的实现把该动作放在 `load_for_write` 中，并在 `load_for_projection` 中区分未绑定和已绑定但没有快照。包装这类存储时需同时转发这两个方法。

MongoDB EventStore 的单条载荷上限由 `mongo_event_max_payload_bytes(stream)` 给出。按序列化后的 UTF-8 字节计数，例如 JSON 字符串的引号和转义也计入。函数从 MongoDB 的 16 MiB BSON 文档上限扣除流 ID 和事件页所需的字段开销。超限时，`EventStore::append` 在写日志前返回可从 `StoreResult` 的错误中向下转型得到的 `MongoEventTooLarge`。调用方可用同一预期版本提交较小事件。写回模式也会在入队和修改状态前检查这个上限。同一写者可继续提交较小的事件。旧队列中已存在的超限回执会保留，须在停止写者后备份队列、核对日志头和积压，再按业务规则迁移该流。快照仍受 MongoDB 的文档上限约束。

MongoDB 事件页最多容纳 256 条事件。加入下一条事件会超过 BSON 上限时提前换页，回放按版本继续。新版本可直接恢复 v0.3.0 的归档页、活跃页和快照，已有记录按原载荷读取。接续写入同一条流前，请将写入方和回放方都更新到支持新页布局的版本。

需要 Redis Streams 时，用 `Journal(providers(&db, stream, &settings)?)` 打开同一接口。在 settings 中指定 `EVENT_STORE_PROVIDER=redis` 和 `REDIS_URL`。`STATE_STORE_PROVIDER=mongo` 是默认值。使用开启 AOF、配置 noeviction 的 Redis 7.2+。确认追加使用同一连接的 XADD 和 WAITAOF。`REDIS_AOF_REPLICAS` 可增加必须刷盘的副本数，默认 0。部署自动故障切换时需要提升包含已确认写入的副本。同一逻辑流的所有进程应连接同一组存储。快照集合记录事件存储实现，配置冲突会返回错误。

Redis 的 `EventStore::head` 和 `read` 报告可见数据，追加确认超时后也可能读到该条记录。恢复、命令决策和快照以已有持久快照及通过当前 AOF 确认要求的后续事件为准。确认条件不足时，恢复和检查点返回错误。持有原事件的调用方可以用 `EventStore::confirmed` 核对同版载荷，写回队列重开时会自动核对。清理只处理快照已覆盖且通过存储确认的事件。旧快照可作为恢复起点，即使覆盖的日志已经清理。

`Entity::open(journal, true)` 开启空闲清理。空闲 5 秒后后台写快照，每轮最多清理 256 条已覆盖事件。持久优先实体可清理到当前句柄最后一次成功提交的版本，以持久快照覆盖的版本为上限。尚无成功提交的句柄和独立维护任务 `Journal::checkpoint::<A>(true)` 都清理到快照版本的前一条，保留同一条流的 FIFO 写者在丢失确认后可能重投的载荷。写回实体开启清理时，启动后先保留恢复时的最后一条事件。当前句柄成功确认消费后，后台任务可清理到该回执对应的版本。首次读取和后续的逐条消费确认保证写回进程在旧回执持久消费前无法追加下一条事件。

持续写入的流可以同时配置空闲时间、新增事件数和每轮最多删除的条数。以下示例为一条订单流设置 2 秒空闲时间，每新增 128 条事件触发快照，每轮最多清理 64 条。Redis 追加时对流内实际保留的条目执行 1024 条的上限。

```rust,ignore
use chrono_kameo_es::{providers, CheckpointPolicy, Entity, Journal};
use std::{collections::HashMap, num::NonZeroUsize, time::Duration};

let settings = HashMap::from([
    ("EVENT_STORE_PROVIDER".into(), "redis".into()),
    ("REDIS_URL".into(), redis_url),
    ("REDIS_EVENT_MAX_ENTRIES".into(), "1024".into()),
]);
let journal = Journal(providers(&db, "order/42", &settings)?);
let policy = CheckpointPolicy::new(
    true,
    Duration::from_secs(2),
    NonZeroUsize::new(128),
    NonZeroUsize::new(64).unwrap(),
)?;
let order = Entity::<Order>::open_with_policy(journal, policy);
```

同一流的所有写者须采用相同的 `REDIS_EVENT_MAX_ENTRIES`，更改时协调切换。有效范围为 2 到 4,294,967,295。省略时不限制条数。最小值 2 给冷启动恢复保留一个可能待确认的末尾事件，并允许清理后再追加。条数按每条 Redis Stream 独立计算，内存字节数还取决于事件大小和流的数量。

降低上限时，已有数据会保留，长度回落到新上限以下后才可追加。适配器在同一个 Lua 调用内检查预期版本和长度，容量已满时返回 `RedisStreamFull`。持久优先实体开启清理后会尝试回收一批已覆盖事件，调用方收到该容量错误后可重试命令。写回模式可用 `write_behind_with_policy` 或 `write_behind_with_queue_and_policy` 传入同一策略，`flush()` 确认入队事件已持久追加并完成消费确认。清理只处理 MongoDB 快照和消费确认允许删除的范围。需要保留逐条历史的流应另行安排归档或容量。

若旧版写者曾在 Redis 副本不可用时多次重启，升级时先停止旧写者和该流的清理，保留快照和日志。恢复原队列的 AOF 确认条件，或提升包含已确认写入的副本，再用新版打开同一队列并成功 `flush()` 后恢复清理。新版仍使用原 stream 和回执。若旧版清理已删除待重投载荷，重开会报错并保留回执，须从备份恢复对应载荷。

直接调用 `EventStore::prune` 的应用须自行提供持久快照和写回消费确认共同覆盖的版本。默认示例保留日志。若审计或未来投影需要逐条历史，应保留日志并备份。丢弃最后一个实体后，后台工作会随发送端关闭而结束。

遇到旧版本留下的不可回放事件时，从打开流时使用的流 ID 和 `ReplayError::revision` 定位记录。[诊断与恢复](docs/storage-contracts.md#恢复无法回放的历史事件)

## 订单 CQRS

从 v0.6.0 起可直接安装包含 CQRS 的功能版。旧标签 v0.5.1 不含消息模块。已使用原始事件存储的项目可以保留数据，先用副本验证快照与尾部恢复。[服务接入、停机和升级](docs/cqrs-service.md) · [消费组保留与容量](docs/stream-retention.md)

在仓库根目录运行以下示例。使用独立的 MongoDB 数据库和 Redis 7.2+ 实例，开启 AOF，设置 `maxmemory-policy noeviction`。同一 Redis 实例中，每个应用环境使用不同的 MongoDB 数据库名来隔离消息键。以下顺序假定两条流为空。

```sh
export MONGODB_URI=mongodb://127.0.0.1:27017/cqrs_demo
export REDIS_URL=redis://127.0.0.1:6379/
cargo run --locked --example order -- submit first
cargo run --locked --example order -- enqueue second
cargo run --locked --example order -- consume
cargo run --locked --example order -- project-next
cargo run --locked --example order -- project-next
cargo run --locked --example order -- get second 1
```

```text
submit ID ------------------------------> Kameo Ship -> MongoDB event
enqueue ID -> Redis ship -> consume -----^                  |
                    ^                                       v
                    +---- confirm command after Redis project notice
                                                      |
get ID [MIN_REVISION] <- MongoDB orderSummary <- project-next
                                 ^                     |
                                 +---- reconcile       +-> confirm notice after write
```

| 调用 | 成功时能确认什么 | 中断后如何处理 |
| --- | --- | --- |
| `enqueue ID` | 打印 Redis 消息 ID，命令已入队 | 回复丢失时可重投同一订单 |
| `submit ID` 或 `consume` | 发货事件已提交，通知已写入 Redis，返回订单版本。消费命令时最后才确认消息 | 提交与通知之间没有跨库事务。重领命令或重发同一订单会核对已发货状态并补发通知。漏掉的投影也可以运行 `reconcile` 补回 |
| `project-next` | 恢复状态至少达到通知版本，写入版本化文档后确认通知 | 写失败或事件库落后时保留待处理消息。重复通知、旧通知都可重放 |
| `get ID [MIN_REVISION]` | 只查 MongoDB 一次，默认最低版本为 0 | `Missing` 表示暂无文档，`Behind` 携带实际版本，`Ready` 携带版本和发货状态。损坏文档和后端错误直接报错 |

这组入口固定使用持久化优先的 MongoDB 订单流。原来的 `ship` 保留三种写入模式和重复发货拒绝语义。异步写回的应用应在 `flush()` 之后通知投影。本例每张订单只发一次货，订单 ID 就能判重。允许对同一实体多次执行的操作应另设业务幂等键。单流版本只用于同一订单。

### 接入应用服务

summer-rs 等宿主负责配置、生命周期和请求处理。复用数据库句柄和 [RedisStream](src/messaging.rs)，同步请求直接调用 Kameo，读请求调用 `MongoProjection::get::<Summary>(id, min_revision)`。读服务只需要已有集合的读权限，无需启动 actor 或连接 Redis。[订单处理函数](examples/order/cqrs.rs) 展示每次处理一条消息的接口，示例为便于演练按命令启动和退出，常驻服务可复用连接并自行安排消费。

命令流和通知流各使用独立的键，各投影使用独立的组。新组从头开始，先尝试接管超出空闲期限的消息，再取新消息。示例期限为 60 秒，生产应覆盖正常处理时长。消费者得到 `None` 表示本次未领取，失败时保留待处理项，需修复无法解码的消息。传递允许重复。发布和确认等待 Redis 本机 AOF 刷盘，切换副本需另行保证已确认数据。确认只移除该组的待处理记录，流仍保留原消息。部署方须按最长停机和积压规划容量，仅在所有必要组都处理完相关前缀后裁剪。

复用 [订单验收](examples/order/cqrs_tests.rs) 可验证中断恢复和三段耗时。指定 `TEST_MONGODB_URI`、`TEST_REDIS_URL` 后运行 `cargo test --locked --all-features --example order -- cqrs:: --include-ignored --nocapture --test-threads=1`。每阶段 64 次、最多 8 个并发，耗时单位为微秒。测量包含实际 I/O，提交包含 actor 启停，排除了进程启动和初始建索引。

## 构建查询投影

命令成功后可将流 ID 和提交版本交给独立的投影任务。消费者调用 `Journal::project_at_least`，达到最低版本并写入成功才确认任务。无需最低版本的全量补投仍用 `project`，空流会返回 0 且不写文档。投影以稳定的文档 ID 和事件版本更新，同一任务可重试，较慢的任务无法覆盖较新版本。业务负责重启后重新投递或枚举流。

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

### 补回订单查询文档

在空的 MongoDB 演示数据库中提交两笔订单。只投影 `first`，用第二次 `ship` 成功后直接退出模拟提交后漏掉投影。

```sh
export MONGODB_URI=mongodb://127.0.0.1:27017/orders_reconcile_demo
cargo run --locked --example order -- ship first
cargo run --locked --example order -- project first
cargo run --locked --example order -- ship missed
mongosh --quiet "$MONGODB_URI" --eval 'EJSON.stringify(db.orderSummary.find().sort({_id: 1}).toArray())'
```

此时查询只返回 `{"_id":"first","revision":1,"shipped":true}`。`reconcile` 从同一个 MongoDB 数据库的 `stateSnapshots` 读取已绑定的 `order/` 流 ID，按绑定选择 MongoDB 或 Redis 事件库。Redis 订单使用写入时连接的 `REDIS_URL`。命令对每个流从快照和后续事件恢复，通过相同的 `project` 写入 `orderSummary`。版本为 0 的空流不生成查询文档。直接对空订单执行 `project ID` 会报错并以非零状态退出。

```sh
cargo run --locked --example order -- reconcile
mongosh --quiet "$MONGODB_URI" --eval 'EJSON.stringify(db.orderSummary.find().sort({_id: 1}).toArray())'
```

命令输出 `Reconciled 2 orders`。查询返回 `first` 和 `missed`，两条文档的 `revision` 都是 `1`，`shipped` 都是 `true`。

订单应用在 MongoDB 确认每次投影写入后继续，整轮完成才成功退出。中途退出或失败时，重新执行 `reconcile` 会从头扫描。已写入的文档保留，等版本或更低版本的投影无须替换它们。再次运行也能覆盖上一轮扫描期间新提交的订单。

## 历史验收与路线图

本次审计以已发布的 `v0.4.0` 为基线，按首次运行、写入确认、故障恢复、查询重建和后端替换五个使用场景核对。事件溯源的通行做法包括按流做乐观并发控制、用快照缩短回放以及从事件重建最终一致的读模型。本仓有实际接入证据的应用是订单示例和模板 dev 的 ReplayGuard。生产流量、租户规模和延迟目标仍缺实测数据。[设计参照](https://learn.microsoft.com/en-us/azure/architecture/patterns/event-sourcing) · [基线四服务验收](https://github.com/ChronoAIProject/chrono-kameo-es/actions/runs/46921345721) · [模板接入与恢复验收](https://github.com/ChronoAIProject/chrono-app-template/pull/74)

| 使用者要完成的事 | v0.4.0 基线行为 | 验收与边界 |
| --- | --- | --- |
| 第一次执行命令 | 零参数订单示例通过 Kameo 调用内存实体。命名订单 `ship ID` 默认持久化。 | 内存演示每次启动都得到版本 1。持久模式缺数据库配置时返回错误。 |
| 多副本竞争写入 | `Aggregate` 定义事件和状态转换，`Entity::open` 按预期版本提交，发生竞争时重新求值。 | 失败的状态转换不会追加，恢复后的 ReplayGuard 拒绝重复断言。决策函数须能安全地再次执行。 |
| 控制异步确认与重投 | 单写者按流选择内存、Redis 或 Kafka 队列。入队后返回，`flush()` 等到持久追加和消费确认。 | 内存队列在进程退出时可能丢失待写数据。持久队列需满足各自的副本、保留和故障切换条件。 |
| 修复缺失或乱序的查询结果 | `Journal::project` 按版本写 MongoDB 或 Elasticsearch，订单示例可用 `reconcile` 枚举并补投。 | 重跑可补回漏投订单，旧投影不能覆盖新版本。其他业务自行提供流枚举或任务投递。 |
| 替换单个后端 | 实现 `EventStore` 和 `StateStore` 后用 `Journal(Stores { events, states })` 注入。队列通过 `write_behind_with_queue` 注入 `WriteQueue`。读侧向 `project` 传入 `ProjectionStore`。 | 适配器分别承担版本冲突与持久确认、快照单调性、FIFO 重投、投影版本比较。Kafka 和 Elasticsearch 分别通过同名小写 feature 启用。 |

### 升级与故障报告

从 [GitHub Releases](https://github.com/ChronoAIProject/chrono-kameo-es/releases) 选择目标版本，修改 `Cargo.toml` 中的 `tag`，运行 `cargo update -p chrono-kameo-es`，核对 `Cargo.lock` 中的版本和提交。持久化应用先用已有快照和事件副本验证恢复后的版本与业务状态，再部署升级。从 0.3.x 升级涉及 MongoDB 事件页时，先按[存储说明](#选择存储)协调同流的读写进程。

[提交故障](https://github.com/ChronoAIProject/chrono-kameo-es/issues/new?template=bug.yml)时请附版本标签、启用的 feature、后端版本、复现步骤和预期结果。未公开的安全问题请[私下报告](https://github.com/ChronoAIProject/chrono-kameo-es/security/advisories/new)。

### 路线图

| 阶段 | 交付对象与工作 | 完成条件 |
| --- | --- | --- |
| v0.4.1 稳定基线 | 首次使用者获得无参演示，持久化使用者可按 Git 标签锁版。 | 无服务的演示显示版本 1。命名订单误配时失败。落地检查和四服务合同通过，Cargo 版本、标签、Release 指向同一版。 |
| v0.5.0 功能版 | 存储使用者可配置忙流检查点与 Redis 事件流容量。示例提供三节点订单恢复、赛事公开榜、实时播报与在线会话。 | Redis 达到上限时拒绝追加，安全清理后可继续写入和恢复。三节点验收核对故障恢复、跨节点广播和会话租约。 |
| 业务事件字段演进 | 由需要升级的应用提供一份旧快照、旧事件和期望状态，先试现有 Serde 和 `Aggregate::apply`。 | 旧快照与新旧事件混合回放得到预期状态，重建投影与权威状态一致。如需新公开接口，先用该应用验证。 |
| 1.0 决策 | 在实际采用方完成一次版本升级、一次恢复演练后复核公共接口和运维条件。 | 记录所用存储、升级前后状态及投影版本、恢复耗时；由采用方的恢复目标决定是否满足发布条件。 |

后两个阶段按采用证据推进，版本与日期待定。仓库工具升级另由维护事项跟踪。[历史发布记录](https://github.com/ChronoAIProject/chrono-kameo-es/issues/27)

## 部署与验收

API 副本共享权威存储，负载均衡后可水平扩展。对每条流的读侧写入可分配到不同 worker，部署平台可以按 CPU 或队列积压扩缩容。单个热点流的写入吞吐仍受顺序约束，数据库、连接池和分片需要另外规划。库本身不会创建集群资源。

Cargo 当前发布三个示例入口。每个示例都在 SPEC 的 `example_acceptance` 中逐项登记生产证明、增长评估、压力负载和故障恢复合同。新增示例必须启用 Cargo 测试入口并补齐四项。服务 CI 将登记与 Cargo 的实际示例清单、已编译测试名及 FILEMAP 证明入口核对，再运行含真实服务的测试。仓库检查运行固定的 Verus 证明。[订单各模式与实测](docs/order-acceptance.md) · [三节点运行与增长边界](docs/realtime-audience.md) · [计分负载](docs/cluster-benchmarks.md) · [证明范围](docs/business-verification.md)

以仓库固定的 Rust 工具链运行 `cargo fmt --check` 和 `cargo clippy --all-targets --all-features --locked -- -D warnings`。设置 `TEST_MONGODB_URI`、`TEST_REDIS_URL`、`TEST_ELASTICSEARCH_URL` 和 `TEST_KAFKA_BROKERS` 后，运行以下命令。订单进程测试通过 `TEST_ORDER_EXE` 启动刚刚构建的示例。使用自定义 Cargo 目标目录时，将该路径改为实际构建位置。

```sh
cargo build --locked --all-features --example order
TEST_ORDER_EXE="$PWD/target/debug/examples/order" cargo test --all-features --locked -- --include-ignored
```

[CI 服务配置](.github/workflows/library.yml) · [仓库工具说明](.chrono-harness/USAGE.md) · [逐项业务证明、外部前提与验收](docs/business-verification.md)

验证 Redis 确认条件恢复时，使用两个独立的临时 Redis 实例，均开启 AOF，并用回环地址设置 `TEST_REDIS_URL` 和 `TEST_REDIS_REPLICA_URL`。主实例起初没有副本。设置 `TEST_MONGODB_URI` 后单独运行 `cargo test --locked redis_unconfirmed_tail_cannot_advance_snapshot -- --ignored --nocapture`。测试先验证事件追加确认不足，再通过 `REPLICAOF` 接入副本并验证恢复。随后断开复制，验证实时写者的 XDEL 可见但未确认时，打开仍有积压的队列会失败，独立清理会保留日志头。测试还模拟旧版连续中断后主实例显示队列为空，验证新写者仍无法打开，随后提升副本并核对全部重投载荷、新命令和空闲清理。
