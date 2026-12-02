# 绿色模板首次设置登记

绿色模板新仓的维护者执行 `mise run harness-setup`。通用安装器由 Copier 生成。模板自己的任务调用同一次安装所选的 bootstrap，完成当前 origin 的仓库绑定，并处理宿主选用的检查保留策略。

| 路径 | 负责方与输入 | 使用方与操作 | 成本 |
| --- | --- | --- | --- |
| `template_setup.rs` | 绿色模板。此整 crate 包含生产判定、独立边界预期及投影器 | `check.sh` 证明及编译，投影供正常首次设置执行 | 未测 |
| `../setup.sh` | 绿色模板。从 `template_setup.rs` 投影，读取 mise 设置、配置与实际工具文件，也接收 CI 的固定安装 Action 输出 | `harness-setup` 和 Harness setup 工作流执行 `prepare-template` 并处理可选的宿主保留脚本 | CI 增加一次已安装程序的摘要核对 |
| `../../.config/mise/conf.d/template-bootstrap.toml` | 绿色模板。从同一根投影，读取 mise 平台及安装器选择回执或固定配方 | mise 注册 `harness-setup` 并提供实际平台摘要 | 未测 |
| `../check-template-host.sh` | 绿色模板。从同一根投影，读取首次设置后的链接、mise 工具请求和 PR 配置 | Harness setup 工作流在真实模板仓与派生仓核对当前 GitHub 宿主并读取提醒 | 未测 |
| `../install-tools.sh` 与 `../template-answers.yml` | Copier 发行及本模板工具选项 | `harness-setup` 安装所选工具和产生回执 | 未测 |
| `../../.config/mise/conf.d/chrono-harness.toml` 与 `../../.config/mise/conf.d/selected-chrono-harness.toml` | 固定工具、摘要及 Copier 投影的动态覆盖 | mise 安装工具，`template-bootstrap.toml` 读取对应平台摘要 | 未测 |
| `check.sh` | 绿色模板。使用固定工具、同一源码及三份跟踪的投影 | 模板自身的 Harness setup 作业在实际首次设置与宿主绑定检查成功后，执行整 crate 证明及逐字比较 | 未测 |
| `../../.github/workflows/check.yml` | 绿色模板。触发事件、当前检出、GitHub origin 和默认分支 | 模板 PR 必需检查与落地检查。派生仓的继承检查执行正常的首次设置和宿主观察 | 未测 |

模板检出完成 `mise run harness-setup` 后，用 `sh .chrono-harness/verification/check.sh` 运行首次设置的证明和投影核对。证明根在编译时读入检出中的三份投影，投影器将这些字节与新生成的文件逐一比较。修改证明定义后给该命令加 `--write` 刷新三份投影。证明使用固定配方中的 Verus `0.2026.04.24.f8e1704`、同发行 vstd 与 Rust `1.95.0`，参数为 `--no-cheating --no-external-by-default --compile --edition=2021`，证明根为 `template_setup.rs`。运行输出由 Verus 和比较命令直接提供。临时编译物由命令退出时清理。

工作流使用安装 Action 的可执行文件和配方路径运行 `sh .chrono-harness/setup.sh "$platform" "$BOOTSTRAP" "$BOOTSTRAP_PIN"`。本地任务只传入平台。脚本在执行前核对实际二进制的 SHA-256。

mise 提供平台、禁用工具的引号列表、安装路径与固定配置。动态回执由安装器按 Linux、macOS 顺序写入。平台合同为 Linux x64 和 macOS arm64。系统 SHA-256 工具报告文件摘要，`cmp` 比较含前缀及换行的完整值。执行期间 mise 位置的可执行文件需保持稳定，临时可执行文件位于本次私有目录。POSIX shell 传递系统命令、mise、`prepare-template` 以及保留策略脚本的实际失败。成功后的宿主输出与失败时未绑定仓库，由运行真实入口的绿仓验收。

工作流在检出根运行 `sh .chrono-harness/check-template-host.sh "$GITHUB_REPOSITORY" "$HOST_BRANCH" "$CHRONO_PR"`。前两个参数来自当前 GitHub 事件，第三个是按工作流固定 Action 核对 SHA-256 后的程序路径。系统 `readlink -n` 返回链接的目标字节，命令替换使用后缀保留目标内的末尾换行。mise 的 `ls --current --json http:chrono-pr` 返回有效配置所请求的版本，包含已选但缺失的版本，关闭或未选装时返回空数组。jq 解码数组和宿主配置，并用同一种紧凑 JSON 编码比较仓库与分支。链接或宿主绑定不符时退出 1。成功时退出 0。读取选择、定位工具、解析 JSON 或读取提醒失败时，保留对应命令的诊断及退出值。派生仓使用随源码发行的投影，模板仓负责 Verus 证明和生成核对。

## 存储和恢复判定

Verus 直接编译 Cargo 使用的 `src/recovery_policy.rs`。证明覆盖 MongoDB BSON 载荷上限计算、Kafka 已提交位点和保留区间的关系、以及可由快照覆盖的旧版本范围。FILEMAP 的 Rust 验收计划登记 `verify.recovery-policy`。数据库读写、Kafka 回执、HTTP 响应和适配器的调用顺序由 Rust 回归和服务合同验证。
