# 业务路径的 Verus 证明与服务合约

维护者修改命令、恢复或示例中的业务判断时，可以从下表找到生产入口、Verus 检查的性质，以及负责验证外部行为的测试。验收编号按 SPEC 中各项 `acceptance` 的顺序，从 1 开始。[需求目录](../spec/catalog.json) · [实施路线图](https://github.com/ChronoAIProject/chrono-kameo-es/issues/65)

## 商户公开资料统计

[统计策略](../examples/statistics/policy.rs)中的 `activity` 证明一次更新只保留已命中窗口或加入本次活跃日所属窗口。独立的 `add` 证明非负整数精确相加，超出 u64 时返回空值。作用域仅限单步。名单唯一性来自 BTreeMap，固定八天由反序列化数组约束。[示例](../examples/statistics.rs)的 MongoDB 读取、版本与删除处理、字段选择、逐卡遍历和最终输出由[行为测试](../examples/statistics/tests.rs)核对，源卡历史、稳定名单及停写前提见[运行说明](../README.md#从商户公开资料生成八天的统计图表数据)。

[按日模式](../examples/statistics/daily.rs)复用同一证明根。`record` 证明同号同额保持原值，同号异额拒绝，新流水精确相加且合计不超过 BSON 有符号整数上限。`ordered` 校验日期区间方向。日期解析依赖 BSON，版本竞争和补投遵循 MongoCrud 与 MongoProjection 合同。`recover_daily` 核对提交后漏投、重开、冲突、闰日和空投影恢复。`measure_daily_scope` 通过驱动事件核对普通处理的每条命令和日期键，另行核对重建处理的日期总数。

## 证明如何接入应用

Cargo 和 Verus 编译同一份 Rust 业务实现。普通构建调用生产函数，验证构建通过 `verus_spec` 增加前置条件、后置条件和循环不变式。例如内存队列入队成功后，新序列必须等于旧序列在尾部追加该记录。失败时整条序列必须保持原值。证明对象包括泛型队列中的任意记录以及所有可表示的容量。[证明根](../business_verification.rs) · [队列源码](../src/queue/mod.rs) · [函数契约](../src/storage_policy.rs)

异步适配器从服务取得结果，把版本、收据、游标或状态码交给业务函数，再发出相应操作。Verus 检查函数对输入的承诺。事务隔离、写入确认、查询执行、网络发现和真实进程恢复在其各自的调用边界验证。数据库和代理的实际版本、测试环境以及 CI 的选择结果属于同一提交的验收证据。[存储合同](storage-contracts.md) · [服务配置](../.github/workflows/library.yml)

## 常驻消费与恢复

普通 [CRUD 投影](crud.md) 使用同一业务证明根。生产函数 `valid_crud_id`、`is_deleted`、`crud_write`、`crud_receipt` 证明非空 ID、删除识别、允许的版本范围、单步递增及创建与修改回执的区别。读路径复用 `query_result`，写目标复用 `revision_predicate`。MongoDB 的条件更新、版本类型、写入确认、游标读取、Serde 编解码与调用方字段选择由[服务用例](../src/crud_tests.rs)核对。公开字段的业务含义和全部写者遵守协议由应用保证。

订单 CQRS 验收 4 至 6 使用 [状态决策](../src/storage_policy.rs) 的 `can_receive`、`retry_pending`、`reclaim_script`、`acknowledge_processed` 限制并发与重投，验证认领脚本字节，要求处理成功才能确认。Redis 命令的执行、网络断连、阻塞等待与停止后的排空由 [消费组测试](../src/messaging.rs) 验证。消息可被重新投递，宿主负责判重。独立的 [容量与保留演练](stream-retention.md) 记录内存和 AOF 范围，只有显式指定空白隔离实例时才运行容量不足的分支。

[订单决策](../examples/support/business_policy.rs) 的 `shipment_notice` 验证已确认版本，`count_projection`、`reconciled_orders` 和 `recovery_limit` 限定批次计数及上限。真实 MongoDB 的快照恢复、并发补投与失败收据见 [故障验收](../examples/order/cqrs_tests.rs)。[端到端验收](../examples/order/service_tests.rs) 在同一进程按订单记录请求、持久提交回执和查询成功时刻。独立消费项目、只读角色和版本安装属于 [发行验收](https://github.com/ChronoAIProject/chrono-kameo-es/issues/105)，下游部署需由采用方核实。

## 持久化、恢复与读模型

| SPEC 验收 | 用户入口与 Verus 性质 | 外部前提与可复验的行为 |
| --- | --- | --- |
| persistence-and-read-models 1 | `Entity::execute`、`Journal::restore` 和两个 EventStore 共享连续版本。`next_revision` 拒绝溢出，`replay_page`、`observe` 和 `has_gap` 只允许连续递增的可见前缀进入 fold。`payload_limit` 和 `page_room` 限定 MongoDB 页的字节预算，`visible_revision` 排除水位前的历史。 | MongoDB 对单个头文档执行原子 CAS、归档和多数写入。Redis 对单流原子执行 EVAL 并提供 AOF 回复。`both_event_stores_recover_prune_and_keep_expected_versions`、`mongo_legacy_pages_recover_and_roll_over_with_concurrent_writers`、`restore_refuses_unordered_pages_even_if_the_snapshot_advances` 覆盖存储和重放。 |
| 2 | 热写入和空闲清理都经过检查点。`checkpoint_due` 判断计数门槛，`checkpoint_limit`、`recovery_prune_limit`、`batch_end` 把删除范围限制在快照、收据和批量上限内，保留重投所需记录。清理入口接收由已加载或成功保存的快照构造的固定终点。保存失败不会产生新的清理凭据。 | 存储适配器的调用顺序以及快照实际持久化由 `write_behind_idle_preserves_a_head_without_queue_acknowledgement` 和 `redis_hot_entity_checkpoints_before_idle_and_reopens_with_bounded_history` 检验。 |
| 3 | Redis 追加先检查预期头。`redis_append` 决定冲突、容量已满或插入，`redis_last_admissible_len` 给原子脚本提供最后可接收的长度。`aof_durable` 要求本机及配置数量的副本确认，`capacity_cleanup_limit` 只允许回收已确认前缀。 | `redis_stream_script` 证明发送给 EVAL 的完整字节串，包括 XINFO 读取、头不匹配先返回 0、XLEN 严格大于上界才返回 -1，以及 XADD 的 ID、载荷和返回值。`append_reply` 证明只有状态 1 加所需的 AOF 确认才报告持久成功。真实 Redis 检验 EVAL 与同一连接上 WAITAOF 的服务语义。对应测试为 `redis_event_limit_survives_concurrent_writers_checkpoint_failure_and_reopen`。模拟副本中断与提升的 `redis_unconfirmed_tail_cannot_advance_snapshot` 另需第二个 Redis 实例。 |
| 4 | `MongoProjection::put` 与快照更新使用 `revision_predicate` 生成实际 MongoDB 的 `$lte` 比较和整数上界。对每个有符号整数版本，允许替换的集合恰好等于比新版本小的集合。`ElasticsearchProjection::put` 通过 `external_version_query` 将请求版本与 `version_type=external` 写入查询参数，通过 `elastic_response` 选择同一目标的响应类别，通过 `elastic_receipt` 检查成功回复的 ID、版本和结果。 | MongoDB 原子更新和 Elasticsearch 外部版本的实际效果由 `mongo_index_can_rebuild_after_compaction_and_ignore_late_updates` 和 `elastic_index_supports_search_and_ignores_stale_revisions` 检验。HTTP 合约另检查重定向、收据不符及 409 的具体错误类型。 |
| 5 | `examples/order` 通过公共 Cargo 接口调用库。`Order::ship` 只接受未发货状态，`Order::fold` 将接受的事件变为已发货，`count_projection` 处理重建计数。 | `reconcile_restarts_and_rebuilds_committed_orders` 运行实际投影。模板 ReplayGuard 属于下游。模板 PR #74 将其依赖锁定到本库 v0.4.0，API 作业通过。本仓 CI 能检查当前库与订单示例，当前候选在模板中的采用须查看该模板的锁文件和作业。[模板采用记录](https://github.com/ChronoAIProject/chrono-app-template/pull/74) · [对应 API 检查](https://github.com/ChronoAIProject/chrono-app-template/actions/runs/46922613635/job/143608324160) |
| 6、7 | `order_cluster` 的宿主选择按稳定节点名遍历，`Owners::consider` 保持已见成员的最高摘要，平分时选择最后一个。`activation` 区分存活演员、失效演员和首次创建。所有者按同一订单流提交，`publish_durable` 只在收到追加确认后替换状态。订单域规则阻止再次发货。 | Peer ID 解析、发现、并发激活、投递、进程退出和 MongoDB 断链由 `cluster_faults`、`concurrent_activation_reuses_the_registered_actor` 和 `placement_uses_the_same_names_after_a_peer_restarts` 检验。 |
| 8 | `order` 的 `assignments` 为默认请求选择三个实例，为具名请求选一个。具名投影通过 `has_projection` 检查已恢复版本。 | 命令解析、环境变量、子进程启动和唯一 reconcile 派发由 `default_entry_runs_three_distinct_orders`、`command_keeps_three_workers_alive_and_propagates_failure`、`every_memory_slot_works_and_each_named_request_has_one_owner` 检验。 |
| 9 | 易失模式和写回模式通过 `stage_local` 取出待提交状态，耐久模式通过 `publish_durable` 在确认后发布。`refreshed` 判定过期拒绝是否重算，`delivery_action` 区分重投、后继和缺口，`flush_complete` 根据已确认水位决定是否完成。 | 应用提供的 `Aggregate::apply` 及取消、重试和后台执行顺序由 Rust 合约检验。包括 `durable_commit_discards_a_fold_that_mutated_before_failing`、`buffered_commands_ack_before_disk_and_reject_overflow_before_applying` 和 `ambiguous_queue_admission_stops_commands_and_flush_until_reopen`。[模式与确认说明](../README.md#写入索引与扩容选型表) |
| 10 | `MemoryQueue` 使用 `enqueue` 和 `acknowledge_front` 保持有界 FIFO。`RedisQueue` 校验队头记录和收据后确认删除。`KafkaQueue` 使用 `kafka_start`、`kafka_available` 和 `next_history_offset` 限定水位内的读取及缺失组位点的恢复。 | `delete_front_script` 固定执行的队头 ID 比较与删除指令，只有删除一条记录才确认。`expected_message` 逐字节核对 Kafka 流名并比较目标位点。热队列与游标恢复均通过 `pending_matches` 核对完整投递，依赖派生的结构相等。Redis 的队头复查和删除须原子执行，Kafka 需专用分区、同一个消费组及满足保留和耐久合同的代理。对应测试为 `memory_queue_releases_capacity_only_after_acknowledgement`、`redis_queue_recovers_into_both_event_stores`、`kafka_queue_recovers_into_redis`。 |
| 11、12、13 | [`storage_scenario`](../examples/support/business_policy.rs) 穷举订单命令。应用显式传入可选模式。[`resolve_storage`](../src/recovery_policy.rs) 证明四个选择器和 Kafka 编译条件恰好匹配[白名单](../README.md#ai-场景白名单)时才成功，并验证返回的模式。 | `order_storage_allowlist` 覆盖九个入口，`reads_only_selected_storage_options` 模拟环境读取，`application_selects_the_mode_independently_of_provider_settings` 核对库接口。AI 选型按根指南逐行核对。Verus 不证明 AI 遵守指令、环境解码和服务可用性。 |
| 14 | [`snapshot_has_payload`](../src/storage_policy.rs) 证明已有绑定不匹配或版本为负时拒绝，仅在绑定匹配且版本为正时解码载荷。`check_unbound_head` 仅接受版本 0 的未绑定日志头。投影的最低版本由 `projection_action` 检查。 | `first_writers_exclusively_bind_even_before_an_event_exists`、`empty_projection_leaves_provider_choice_to_the_writer` 和 `unbound_events_cannot_publish_before_provider_recovery` 核对写者竞争、空流与未绑定历史。`cqrs_measures_bounded_catchup_and_current_round` 核对绑定写命令数。`both_event_stores_recover_prune_and_keep_expected_versions` 核对保留与裁剪恢复。 |

[命令和日志证明](../src/command_policy.rs) · [存储与队列证明](../src/storage_policy.rs) · [Kafka 恢复与载荷边界](../src/recovery_policy.rs) · [日志测试](../src/tests.rs) · [命令模式测试](../src/modes_tests.rs) · [队列测试](../src/queue/tests.rs)

## 订单 CQRS

订单进程通过 `parse_request` 区分命令与查询，`stream_key` 和 `order_stream` 构造消息键和日志流。订单重试由 `shipment_notice` 决定通知中的版本。[订单规则](../examples/support/business_policy.rs) · [实际消息处理](../examples/order/cqrs.rs)

Redis 适配器把空闲时间、消费组错误和认领页交给 `claim_idle_ms`、`group_error`、`claim_step`。投影读端通过 `valid_minimum`、`projection_action` 和 `query_result` 验证最低版本、落后与可读状态。Verus 证明这些决策。Redis 的持久化、MongoDB 写入、进程退出和重投由 [消息流测试](../src/messaging.rs) 及 [订单合约](../examples/order/cqrs_tests.rs) 覆盖。后者在投影失败后重新认领消息，验证超前的通知保持待处理，并测量提交、投影和查询。

## 三节点业务示例

| SPEC 验收 | 用户入口与 Verus 性质 | 服务、进程与验收证据 |
| --- | --- | --- |
| cluster-leaderboard 1、3 | `score` 通过 `submission` 比较完整玩家和分数，区分首次、相同重试与冲突。`record` 只在原贡献为空时写入。重复提交和 `rebuild` 经同一版本化投影补回已提交结果。 | `distinct_ids` 证明有效赛季名和结果名组成的键相等当且仅当两者分别相等。MongoDB 以同一流名作为唯一文档主键。并发 CAS、扫描和补写由 `immutable_scores_recover_and_rank_within_season`、`leaderboard_survives_score_host_exit` 检验。 |
| 2、4 | `top` 校验赛季 ID 和 1 至 100 的限制。`ranked_row` 逐行检查返回数量、总分降序和同分时玩家 ID 的字节顺序。 | `season_filter`、`isolated` 证明半开范围恰好覆盖所选赛季，`ranking` 为生产生成四个有序阶段，依次筛选赛季、按玩家求和、按分数降序与玩家 ID 升序排列、截取前 N。Verus 还核对有序 BSON 对象中的 `$match`、`$gte`、`$lt`、`$group`、`$sum`、`$toLong`、`$sort` 和 `$limit` 的层次与字段路径。适配器将有序字段、字符串和整数转换为驱动 BSON 类型，MongoDB 提供 simple collation、唯一键及算子执行语义。真实服务测试覆盖空榜、前缀相似的赛季、同分及停机重接。主机退出演练核对两个幸存节点的结果。 |
| cluster-tournament 1 | `set_board` 使用 `settings_write` 为版本 0 选择创建，为可表示的正版本选择递增。节点会话经 `follow` 检查赛季并更新本地选择，输入无效时保留原值。`Viewer::board` 取出本地赛季后才能查询。 | 版本 CAS、唯一键和本节点订阅状态的连贯性由 `tournament_serves_one_public_board_across_three_nodes` 检验。 |
| 2、3 | 公共榜单合并设置与限定数量的榜单。写回浏览事件使用 `viewed` 检查计数溢出，父库的写回准入和 `flush_complete` 决定可报告的状态。 | 同一测试从其他节点读到 flush 后的计数，并检查原主机退出后仍可计分、看榜、恢复已刷新的计数。 |
| cluster-score-benchmark 1 | `benchmark` 使用 `valid_load`、`valid_clients`、`range_end` 和 `shard_boundary` 把请求分给三个节点。`expected_points` 对任意合法负载证明 32 名玩家各自的预期积分等于独立逐条累加的数学定义。`bench_worker` 通过正常计分和查询入口取得回复。 | `benchmark_checks_concurrent_scores_duplicates_and_reads` 以及独立计算的完整榜单检验首次录入、相同重试、热点读和最终结果。`bounded_requests_overlap_and_in_flight_work_drains_on_error` 检验并发失败的收尾。 |
| 2、3 | `percentile_index` 对正样本数和 1 至 100 的百分位证明最近秩索引在界内。启动、预热赛季和测量赛季在入口分别执行，计时来自实际进程。 | `percentiles_use_nearest_rank_in_the_combined_population` 和三节点短负载检验统计口径。发布模式的机器、负载、时钟、耗时和吞吐量由实验产生。[已有基准与比较条件](cluster-benchmarks.md) |
| redis-live-audience 1 | `subscribe` 完成后才安装连接，`next` 使用 `valid_wait` 和 `finish_receive`。收到消息保留连接，读取期限到达保留订阅，流关闭则清空订阅。 | Redis Pub/Sub 的季节频道、断线空窗与重新订阅由 `replacement_discards_old_inbox_and_only_delivers_live_messages` 以及 `realtime_delivers_to_both_subscribers_and_expires_presence` 检验。 |
| 2 | `heartbeat`、`audience` 使用按赛季命名的有序集合，并检查租期。`presence_contract` 在同一组有序操作上证明过期会话清除、同名续期去重、计数等于成员数、键到期日等于最晚租期。宏将这组操作展开成生产 Lua 和 Verus 状态转换。 | 脚本假定一次 EVAL 观察一个服务器时间，毫秒到期值可由 Redis 分数精确表示，赛季键由该协议独占。Redis 的 TIME、ZADD、区间删除和 PEXPIREAT 由 `sessions_renew_across_connections_and_expire_independently` 检验，包括同一会话续期、缩短最长租期和最终回收。 |
| 3 | 广播、在线与计分通过各自的存储入口执行。直播演练等待每条样本的两个读者并使用共享的百分位索引。 | `unavailable_redis_still_allows_durable_scores_and_rankings` 验证真实连接错误不会阻断 MongoDB 计分。三节点实时演练核对每次实际投递。[观众流程与测量范围](realtime-audience.md) |
| 4、5 | `follow` 仅接受合法赛季并更新本地选择。`audience_id` 证明书签和缓存键中的账号、赛季或场次标识符合命名规则且各占用至多 128 字节。`submission` 和 `record` 保证同一赛果的业务决定具有不可变语义。 | `bookmark_and_card_expire_on_different_clocks` 检验书签读不续期、卡片读续期、闲置回收和从 MongoDB 重建。三节点演练核对覆盖书签、跨节点冷读与热读，Redis 断链测试核对正式赛果仍可读。 |
| 6 | `watchlist_policy` 将同一组列表步骤生成实际 EVAL 脚本和证明模型。验证加入后置顶、其余顺序、去重、五项上限、返回值和过期时间。标识由生产路径的 `audience_id` 限长。 | 假设 Redis 原子运行脚本，并按原生命令语义维护列表和 TTL。八个写者同时操作同一真实列表，验收次序、容量、用户隔离、删除及过期。 |
| 7 | `phase_lease` 只为三种有效状态给出固定的 120 秒写入租期。生产写入执行单条 SET EX，读路径执行 GET。 | Redis 原子写入与过期属于服务合同。测试使用独立连接读取最近的状态、核对读取不延长到期时间、失效和重新发布。断开广播的节点也通过普通查询取得现场状态。 |

[订单域规则](../examples/support/order.rs) · [订单派发](../examples/support/business_policy.rs) · [赛事和榜单](../examples/order_cluster/board_policy.rs) · [观众与压测](../examples/order_cluster/live_policy.rs) · [排名查询与标识](../examples/order_cluster/ranking_policy.rs) · [在线租期语义](../examples/order_cluster/lease_policy.rs) · [三节点合约](../examples/order_cluster/regressions.rs)

正常写回、恢复重投和检查点清理共用异步函数 `after_confirmation`。第一项操作成功后才以其返回值调用后续操作，并等待后续结果。第一项操作失败则返回原错误。把后续调用移到第一次 await 之前并传入推测值时，Verus 会报告调用前置条件不满足。写回在收到日志确认后取得与原始投递绑定的 `ConfirmedDelivery`，消费确认成功后才能发布进度。放行被拒绝的追加、把失败的消费确认计入进度、把失败的快照视为已保存这三种变异均被证明器拒绝。[顺序验证记录](https://github.com/ChronoAIProject/chrono-kameo-es/issues/66#issuecomment-7532127689)

## 模板首次设置

`template/install-new-template-host` 的两项验收属于绿色模板发行。宿主从登记的 mise 配方执行 `mise run harness-setup`，上游负责无 Python 首装、新仓绑定及 main/dev 发行通道。库业务证明的输入是 Rust 生产规则。模板安装的验收结果应绑定模板版本和目标平台。[宿主入口](../.chrono-harness/verification/README.md) · [上游首次安装验收](https://github.com/chrono-harness/chrono-harness-template/issues/65)

## 复验与成本

`chrono-kameo-es/business-verification` 的第 1 项由登记的生产证明根及固定工具实现，第 2 项由上述各行连接业务入口、性质和外部假设，第 3 项按同一候选的 PR 检查和实际落地提交的 push 检查分别核对。

在 chrono-worktree 创建的集成检出完成首次设置，提交候选后运行 `.chrono-harness/bin/chrono-harness check`。GitHub 的 `Template file checks` 对 PR 合并候选和目标分支推送执行同一入口。[操作登记](../.chrono-harness/projects.json) · [文件登记](../.chrono-harness/FILEMAP.json) · [CI 入口](../.github/workflows/file-checks.yml) · [升级路线图](https://github.com/ChronoAIProject/chrono-kameo-es/issues/90)

1. 文件登记要求新增文件显式分类。Rust 生产文件通过 `test:kameo-tests` 进入全仓 `rust-contracts` 检查。判官枚举实际函数，拒绝缺少后置条件、证明未调度或外部边界摘要过期。新增协议适配器须在 [SPEC 的 rust_sources](../spec/catalog.json) 列明。新增业务判断应在生产证明模块中实现，并由适配器调用。
2. Verus 的 `program` 行必须由所登记的根实际编译。运行器核对编译依赖、长度和 SHA-256。仅调用外部服务、转发协议或适配类型的文件在 Verus 输入中属于 `data`，同时保留 `product` 和逐函数检查。此类文件没有证明根，判官会拒绝在其中声明未编译的后置条件。每个外部函数紧邻的 `verus-boundary` 记录函数摘要和边界理由。改动后先核对其业务判断是否已经提取并证明，再更新摘要，最后运行对应服务合同。
3. `verify.host` 验证安装、平台选择、文件分类和计划判定。Cargo 测试把部署文件的实际 SHA-256 和登记输入交给这些判定。修改安装或工作流时，先核实行为和上游来源，再更新 [宿主策略](../.chrono-harness/ci/host_policy.rs)。`verify.business` 编译上表列出的生产判断。两个操作均使用 Verus `0.2026.12.06.d8ac11a` 和 Rust 1.100.1、两个线程、`--no-cheating`、`--no-external-by-default` 和整根 JSON 结果。应用及原生服务测试保持 Rust 1.97.0。

核对指定提交的 `check` 与 `contract` 两项结果。前者的 `chrono-check-<run>-<attempt>` 附件保存判定报告。后者的 `select` 作业列出固定的两端提交及运行或跳过原因。需外部服务的输入会选中 MongoDB、Redis、Kafka、Elasticsearch 作业，运行包含 ignored 用例的实际 Rust 合约。第二个 Redis 实例的故障切换检查有单独的环境前置条件。[服务 CI](../.github/workflows/library.yml) · [本地服务与额外副本配置](../README.md#部署与验收)

负向核对时，将内存 FIFO 的 `push_back` 改成 `push_front` 会破坏追加后的序列后置条件。该变异曾使 Verus 以 1 退出。Redis 队头确认会多读取一次记录，用于核对解码后的载荷及收据；真实耗时取决于服务往返时间。Cargo 正常构建保留可执行业务校验，条件编译移除 Verus 的证明块。完整 DELTA 检查的延迟增量和存储成本尚无同输入对照测量。[FIFO 反例记录](https://github.com/ChronoAIProject/chrono-kameo-es/issues/67#issuecomment-7531934328)
