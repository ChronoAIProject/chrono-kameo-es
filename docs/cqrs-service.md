# 把订单 CQRS 接入服务

应用可以使用 summer-rs，也可以是普通 Rust 进程。v0.5.1 只适合验证旧日志升级。需要 `RedisStream`、版本查询和常驻消费时，按[安装说明](../README.md#执行一条命令)选择 v0.7.0，并将 Cargo.lock 中的完整提交与发行标签核对。Kameo 由应用直接依赖。

## 四步接入

1. 初始化时复用 MongoDB Client 与每个 Redis 流的句柄。写服务打开订单日志，投影服务在启动时准备索引和补投已有订单。读服务仅创建 `MongoProjection(db.collection("orderSummary"))`，只需该集合的 find 权限。
2. 同步请求发给 Kameo 的 `ask`。异步请求用 `RedisStream::<String>::publish`，返回的消息 ID 用于定位本次入队。消费者提交发货后再发版本通知。订单 ID 是本例的一次性发货键。
3. 查询直接调用 `view.get::<Summary>(id, minimum).await?`。同一订单的已确认版本可作最低版本。缺失或落后时让上层决定是否展示旧数据，后端错误向上传递。不能用消息 ID 作版本，也不能以缺失文档判定未发货。
4. 关闭时先停止新请求，通知命令消费者停领并等待它交还所有在途工作，再停投影消费者。进程被强制终止时，保留消费组和原始记录。重启后接管，核对结果，再决定是否需要重投。

[示例处理函数](../examples/order/cqrs.rs) 与订单业务类型在示例内。应用自定义 Kameo 消息、状态折叠和错误映射。库提供 [Entity](../src/entity.rs)、[Journal](../src/journal.rs)、[RedisStream](../src/messaging.rs) 与 [MongoProjection](../src/projection.rs)。无需依赖示例私有模块。

## 常驻消费

下面的函数接收宿主提供的业务处理器和停机信号。两个不同的组分别处理命令和投影。每个实例使用独立消费者名。对每个键有顺序要求时，处理器必须验证前置版本或按键串行分配。

```rust
use chrono_kameo_es::{messaging::{Consumer, RedisStream}, StoreResult};
use std::{future::Future, num::NonZeroUsize, time::Duration};

async fn serve<F>(
    stream: &RedisStream<String>,
    instance: &str,
    stop: impl Future<Output = ()>,
    ship: impl FnMut(String) -> F,
) -> StoreResult<()>
where
    F: Future<Output = StoreResult<()>> + Send + 'static,
{
    let worker = Consumer {
        group: "shipping",
        consumer: instance,
        min_idle: Duration::from_secs(60),
        max_in_flight: NonZeroUsize::new(8).unwrap(),
    };
    stream.consume(worker, stop, ship, |failure| eprintln!("{failure}")).await
}
```

在 `ship` 中只在业务结果和通知均已确认后返回成功。库在处理成功之后确认投递。按正常处理时长设置接管期限，慢任务可能重复执行。处理器要给每次外部操作设置合理超时，关闭信号不会硬中断业务。空闲时使用专用 Redis 连接等待，连接中断时让宿主根据错误与预算重新启动同组消费。

## 如何恢复

| 故障 | 已知事实 | 恢复动作 |
| --- | --- | --- |
| 入队或提交回复丢失 | 未知，消息或事件可能已经存在 | 按相同业务键查证或幂等重试。禁止生成新订单来规避重复 |
| 事件成功，通知未确认 | 可使用该订单已提交的版本 | 原命令重领，或补投查询文档。同步调用可以只发通知或对账 |
| 通知成功，命令确认未知 | 可能发生重领 | 重新核实已发货事实，重发通知不会生成第二次发货 |
| 查询文档落后或更新失败 | 尚未达到目标版本 | 保留投影任务。恢复源数据或目标服务后重放 |
| 多次失败或消息损坏 | 待确认列表保存原件 | 用流、组和 ID 定位消息，修复并验证业务结果后才确认原记录 |

常驻消费最多自动处理同一条消息三次，包含进程中断造成的投递。停止受影响的消费者后用 `XPENDING` 和精确 ID 的 `XRANGE` 核对原件。可解码的消息可用 `receive` 单次接手。损坏消息必须先保存原始证据，在隔离环境修复并按同一业务键重发。验证新结果后才允许手动确认旧记录。不能因修复而跳过同一业务流的前置事件。不要记录原始载荷或凭据。[容量和保留说明](stream-retention.md)

## 升级与回退

先在隔离副本记录快照版本、事件头、查询文档版本、流键、组和待确认项。保持事件、快照与 Redis 载荷的格式和命名。先让新读取端重放旧数据，核对状态后再切换写者和消费者。没有跨库事务，停机期间漏发的通知需要补投。异步写回应用必须等 `flush` 成功再告知投影。

回退前停止新写，排空在途任务，核对事件头，锁定旧提交并在副本验证回放。v0.5.1 不提供 CQRS 消费者，不能接管新增命令流。保留能解码原格式的消费者直到全部必要消息得到处置。破坏性裁剪、变更事件格式和覆盖旧索引都有独立风险，不随版本回退自动恢复。实际下游部署、扩容上限和恢复目标由采用方核实。
