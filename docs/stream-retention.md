# Redis 命令流和投影通知的保留与容量

运维人员只裁掉**每个必要消费组都已处理并确认**的连续前缀。缺组、缺权限、无法阻止并发建组或无法证明进度时，保留整条流并限制新提交。应用没有自动裁剪任务。

本页适用于 [RedisStream](../src/messaging.rs)。订单示例按 [MongoDB 数据库名构造键](../examples/support/business_policy.rs)，下表使用 `cqrs_demo`。其他部署按实际键和消费方维护清单，不能从当前在线进程反推。事件库的 `REDIS_EVENT_MAX_ENTRIES` 和写回队列的清理规则都不适用于这两条流。

| 键 | 必要组 | [处理者](../examples/order/cqrs.rs) 发出 XACK 的前提 |
| --- | --- | --- |
| `chrono:orders:v1:cqrs_demo:ship` | `shipping` | 发货已提交到订单日志，并已发布投影通知 |
| `chrono:orders:v1:cqrs_demo:project` | `summary` | 已写入至少达到通知版本的投影 |

一个组内的多个消费者分担工作。每个独立投影都要列成一个组。下例给通知流增加了第二个投影，数字代表按顺序排列的流 ID。

```text
写者 XADD   ->  1    2    3    4    5
快组 XACK   ->  已   已   已   已   已  -> 最后交付 5，无待确认
慢组 XACK   ->  已   待   已   未   未  -> 最后交付 3，最早待确认 2
运维 XTRIM  ->  删   留   留   留   留
                      |         |    |
慢组恢复      XAUTOCLAIM 2       XREADGROUP > 取 4、5
```

只看快组会丢 2、4、5。只看慢组最后交付位置也会丢 2。组内的待确认清单称为 PEL，`XACK` 只从该组的 PEL 移除记录，流中的原文继续占空间。

## 只读检查

在主实例的正确数据库中使用交互式 Redis 客户端。先核对版本至少为 7.2、`role:master`、`aof_enabled:1`、`aof_last_write_status:ok`、`maxmemory_policy:noeviction` 和可恢复的备份。以下命令沿用上表的单组部署。

```text
INFO server
INFO replication
INFO persistence
INFO memory
TTL chrono:orders:v1:cqrs_demo:ship
XINFO STREAM chrono:orders:v1:cqrs_demo:ship
XINFO GROUPS chrono:orders:v1:cqrs_demo:ship
XPENDING chrono:orders:v1:cqrs_demo:ship shipping
MEMORY USAGE chrono:orders:v1:cqrs_demo:ship
TTL chrono:orders:v1:cqrs_demo:project
XINFO STREAM chrono:orders:v1:cqrs_demo:project
XINFO GROUPS chrono:orders:v1:cqrs_demo:project
XPENDING chrono:orders:v1:cqrs_demo:project summary
MEMORY USAGE chrono:orders:v1:cqrs_demo:project
```

1. 每个键的 `TTL` 应为 `-1`。逐一比对组名，包括暂时离线的组。发现意外组、已删除的待确认正文、未知删改、组被重置或返回错误时停手。检查流可能读到消息正文，留存结果时保护业务数据。
2. 逐组记录 `XINFO GROUPS` 的 `last-delivered-id`，记为 D。未读范围是 **大于 D** 的现存消息。用 `XRANGE key (D + COUNT 1` 找第一条，实际参数例如 `(1700000000000-3`。`lag` 可能为空，不能用它代替 ID。
3. 对每个组读取 `XPENDING key group`。核对总数与该组 `pending` 一致，有待确认时记最小 ID 为 P，用 `XRANGE key P P` 核对正文仍在。需要核对持有者时用 `XPENDING key group - + 1`。任何不一致都停裁剪。
4. 每组取 D 和 P 的较小者，没有 P 时取 D。所有组再取最小值 B。ID 按两个无符号整数先比毫秒再比序号，例如 `9-10` 早于 `10-1`。B 为 `0-0` 或边界前没有条目时不用动。没有待确认的组也保留 D 本身，避免计算后继 ID。

## 一次维护

1. 由部署方独占组和键的管理操作，直到裁剪和复核完成。阻止创建、删除、重置组、删除消费者、替换键、过期、其他裁剪和故障切换。包括可能自动建组的新版本、后台任务和首个 `receive`。无法隔离就暂停相应服务，仍无法保证就停止。Redis [7.2.11 的 XGROUP 实现](https://github.com/redis/redis/blob/7.2.11/src/t_stream.c#L2683-L2722) 在已有流上建组时没有通知 `WATCH`，单靠监视流键不够。
2. 在上述条件下重新执行只读检查，丢弃预查得到的旧边界。既有组可继续按库约定正常领取、接管和确认。接管只换持有者，新领取的 ID 大于旧 D，确认只会减少待办。禁止跳读、`NOACK`、强制补入旧 PEL 或手工提前确认。无法保证这些条件时先停消费者。
3. 用 `XRANGE key - (B COUNT 101` 预览。若返回 101 条，取第 101 条的 ID 作为本次更小的 B，最多删 100 条。下面仅演示已核实 B 为 `1700000000000-2` 的情况。换成实际键和 B，在同一条不中断的连接执行。不要把样例 ID 用到其他流。

```text
XTRIM chrono:orders:v1:cqrs_demo:project MINID = 1700000000000-2
WAITAOF 1 0 3000
XRANGE chrono:orders:v1:cqrs_demo:project - + COUNT 1
XINFO GROUPS chrono:orders:v1:cqrs_demo:project
XPENDING chrono:orders:v1:cqrs_demo:project summary
```

4. 核对删除数等于预览中严格小于本次 B 的条数，`WAITAOF` 本机计数为 1，首条仍为 B，逐组核对未完成工作可领。只确认本机刷盘，副本提升另须保证已确认数据。断线、超时或结果不符时保留原始回复，停止后续删除，核对主实例、流和组的实际状态。每批重新定界。

Redis 7.2 的精确 `MINID =` 不检查 PEL。禁用按年龄或长度强裁、`XDEL` 和键淘汰。Redis [8.2 起的 XTRIM](https://redis.io/docs/latest/commands/xtrim/) 可在同一条命令末尾加 `ACKED`，进一步保护执行时仍存在的组。它不知道本应存在的缺失组，也不能保护未来才建立的组。仍要核对清单和 B，避免跨过未确认的空洞。不要用 `DELREF` 清除恢复依据。

新增或重建组前先停止裁剪，明确从哪一版起负责。库从 `0` 建组只能读到还在的消息。投影先从持久订单日志对账，核对版本，再幂等消费保留的通知。命令若缺少尚未提交的原文，保护原流、PEL、AOF 和备份，从已验证的备份恢复并按业务标识核对，不能仅凭事件库重建。未经核对不要用 `$` 或 `SETID` 跳到流尾。

## 容量测量与验收

[保留测试](../src/retention_tests.rs) 使用 Redis 7.2+、AOF 和 `noeviction`。普通测试只用 `TEST_REDIS_URL` 下的随机流，验证缺组、从零建组、乱序确认、预查后加入新组、裁剪前换人接管和恢复。8.2+ 还用新组挑战旧边界，要求 `ACKED` 删除 0 条。

```sh
cargo test --locked --lib retention_tests::redis_stream_retains_pending_and_unread_across_claim -- --ignored --nocapture
```

**容量测试会临时修改整台 Redis 的 maxmemory。** 只用新建、独占、用后销毁的空实例。单独选择逻辑库无法隔离此操作。测试入口只接受 `TEST_CAPACITY_REDIS_URL=redis://127.0.0.1:端口/0`（可省略 `/0`），并要求将该实例 `INFO server` 中的 `run_id` 显式传入 `TEST_CAPACITY_REDIS_RUN_ID`。先关闭检查连接，再运行。不要将这两个变量配置在共享 CI 中。未设专用 URL 会输出 `SKIP`，此时没有容量或拒写验收结果。

```sh
cargo test --locked --lib retention_tests::redis_stream_capacity_and_oom_recovery -- --ignored --nocapture
```

测试核对身份、单机主节点、无副本、无其他客户端、所有数据库为空、AOF 和内存策略。先采样，再保留一条待确认和一条未读命令，把上限临时降至 1 字节并调用实际的 `publish`。恢复原上限并核实后，检查 `XADD` 确切返回 `OOM`、原 ID 和 PEL 完整、两条命令可恢复、重提第三条可确认。进程中断或管理连接断开可能来不及恢复，直接销毁一次性实例。不要在生产实例上演练改限。

每档 256 条，按顺序发送 16 批管线，每批 16 条 XADD，沿用原请求超时。单字段 `message` 中的 64 和 4096 字节 ASCII 字符串经 JSON 编码后分别是 66 和 4098 字节。采样保留完整的 `empty`、`unread`、`pending`、`acked` 四行输出。以下差值均按同一档计算，实测值以本次 `--nocapture` 输出为准。

| 输出 | 计算和适用范围 |
| --- | --- |
| `stream_B_msg` | `MEMORY USAGE ... SAMPLES 0` 的 (未读 − 空流) / 256，估算每条流内存，包含结构开销 |
| `pel_B_msg` | (全部待确认 − 未读) 的流内存 / 256，含一个组和消费者的新增开销。确认后 PEL 归零，原文仍在 |
| `used_memory_B_msg` | 全实例 `used_memory` 的 (未读 − 空流) / 256。两个读数先转为有符号整数再相减，保留缓冲区释放等造成的负差。已包含流内存，避免重复相加 |
| `aof_B_msg` | 全实例 `aof_current_size` 的 (未读 − 空流) / 256，只计该批写入的 AOF 文件增量。领取和确认也写 AOF，另看后两阶段增量。重写跨越窗口时样本无效 |
| `batch_msg_s` | 256 条 / 从发送第一批 XADD 到第 16 批完成、本机刷盘并完成未读采样的秒数，原始窗口为 `elapsed_us`。实际服务逐条发布的速率须单独观测 |

输出 `at_100_msg_s` 假设消费者完全停机、每秒新积压 100 条、可用内存 64 MiB、AOF 余量 256 MiB。分别乘以每条字节数得到 `memory_B_s` 和 `aof_B_s`，取两种余量各自耗尽秒数的较小值向下取整，得到 `unread_window_s`。这些是示例预算。线上用实际消息分布、峰值和扣除既有占用、故障恢复、缓冲区及重写临时空间后的余量替换。

```text
每秒流内存增量 = 每秒净保留条数 * stream_B_msg
               + 各组每秒新增待确认条数之和 * pel_B_msg
可承受秒数 = min(可用内存字节 / 每秒内存增量, 可用磁盘字节 / 每秒 AOF 增量)
```

同一实例的各条流要合计。没有实际裁剪时，即使一直确认，净保留速度仍等于发布速度。按同一业务窗口核对 `XLEN`、各组 PEL、实例内存和文件系统可用空间，只有正增长项才计算耗尽时间，未知项不能当作零。AOF 重写前删除消息不会立即释放对应磁盘空间。预计余量不足以覆盖停机、排空和恢复时提前限流。

## 拒写与恢复

1. `noeviction` 下遇到 `XADD` 明确返回 `OOM`，对调用方报告未入队，暂停新提交。超时、断线或 `WAITAOF` 未确认时，写入结果未知，保留业务标识并核对，避免重复副作用。
2. 停止有疑问的裁剪。先恢复内存和磁盘余量，满载时领取或发布通知也可能失败。保留原键、原组和待确认记录，禁止通过切换淘汰策略腾空间。
3. 核对 AOF 和主实例。先接管超时工作，再处理未读消息。按业务幂等键和订单版本核对提交，必要时运行 [订单对账](../README.md#订单-cqrs)。确认积压下降、投影追平且新发布和确认都能取得本机刷盘回执后，逐步恢复接收。重新满足维护条件后才能裁剪。
