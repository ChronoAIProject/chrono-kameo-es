# 使用说明

在仓库根目录运行 `mise trust` 和 `mise run harness-setup`。本仓的 `main` 分支使用已发布的正式组件，供创建新仓时使用。`dev` 分支使用组件开发线发布的预览版。各分支将通道写入安装配置，检出对应提交即可复现该通道。安装器按公开发布时间选择该通道的最新发行，并校验当前平台的 SHA-256。Rust 和 Verus 使用模板登记的配套版本。安装成功后取得的版本和 Linux、macOS SHA-256 存在 `.chrono-harness/state/tool-selection/versions.toml`。检出中的 `.config/mise/conf.d/selected-chrono-harness.toml` 为 mise 提供对应的下载地址。读取 GitHub 分页失败时，安装器退出并保留上次成功的选版。

### 保存各工具的版本选择

首次准备完成后，在干净的 Git 工作区运行 Copier 更新。下面的命令把仓库默认值设为最新测试版，让 `chrono-pr` 跟随最新正式版，并把 `chrono-diagnostics` 固定到 `v0.1.0`。其余已选工具跟随仓库默认值。

```sh
uvx --from copier==9.19.1 copier update --defaults --vcs-ref :current: \
  --answers-file .chrono-harness/template-answers.yml \
  -d tool_install_channels=preview \
  -d 'tool_versions={"chrono-pr":"stable","chrono-diagnostics":"v0.1.0"}'
mise run harness-setup
```

首次检出运行 `mise trust` 和 `mise run harness-setup`。本仓默认安装策略为 `pinned`。固定配方读取 [.config/mise/conf.d/chrono-harness.toml](../.config/mise/conf.d/chrono-harness.toml)。模板答案 `tool_versions` 可以为每个工具选择 stable、preview 或精确标签。临时运行 `CHRONO_TOOL_CHANNEL=preview mise run harness-setup` 会为已选组织工具安装各自最新测试版，也可以把 `preview` 换成 `stable` 或精确的 `v` 标签。再次运行普通安装即可恢复本仓选择。CI 使用 `sh .chrono-harness/install-tools.sh`，支持相同设置。各分支、标签和 detached HEAD 使用相同规则。


安装器查询 GitHub 发行时沿用显式 CI 凭据或本机 `gh` 的 github.com 登录。可运行 `gh auth status --hostname github.com` 核对。没有凭据时，公开查询共用 GitHub 的匿名配额。请勿把令牌写入模板答案或版本文件。


要临时让全部已选组织工具跟随最新测试版，在仓库根目录运行 `CHRONO_TOOL_CHANNEL=preview mise run harness-setup`。下次运行普通的 `mise run harness-setup` 会再次采用保存的逐工具选择和仓库默认值。`CHRONO_TOOL_CHANNEL` 也接受 `stable` 或完整标签；每个已选工具都须提供对应发行。用 `mise current` 查看实际安装的版本。

在 mise 配置的 `[settings]` 中设置 `disable_tools = ["http:chrono-cache"]` 可停用对应工具，再次运行安装即生效。

首次准备宿主使用 Git、mise 和系统命令。模板会从 origin 识别 GitHub 仓库及其默认分支，再用本次核验过的 `chrono-host-bootstrap` 执行 `prepare-template`。若用户禁用该工具，首次准备仍会从随附配方临时安装一份，校验摘要并在用完后删除。

本仓默认接纳全部上游规则，可在 `.chrono-harness/rules.json` 按 ID 选择。安装后即可从根 [CLAUDE.md](../CLAUDE.md) 阅读本仓选中的规则与追加说明。

用 `mise exec -- chrono-pr pr-reminders` 查看本地提醒，再运行 `mise exec -- chrono-pr pr-status --pr NUMBER --head-sha SHA` 查询 GitHub。

chrono-pr 的仓库和目标分支来自 origin。平台提供的事件或 Git 远端 HEAD 决定默认分支。PR 查询的必需检查与时限可在 `.chrono-harness/pr-policy.json` 配置。


需要查询指定 PR 时，运行 `mise exec -- chrono-pr pr-status --pr NUMBER --head-sha SHA`。有相关本地提醒时，PR 命令会在标准错误流中附上一行提示。




要切换项目语言，在干净的工作区运行以下命令选择英文或简体中文。将生成文件和答案一起提交。

```sh
uvx --from copier==9.19.1 copier update --vcs-ref :current: --answers-file .chrono-harness/template-answers.yml --skip-answered --ask language
```


## Verus 能启动，Z3 却无法运行

模板支持固定 Verus 发行包随附的 Z3 求解器。即使系统无法加载 Z3，`verus --version` 也可能成功。Linux x86_64 上，Verus `0.2026.12.06.d8ac11a` 随附的 Z3 需要 glibc 提供 `GLIBC_2.38`，libstdc++ 提供 `GLIBCXX_3.4.32`。本机和 CI 运行环境都要满足这些要求。

查看本项目失败的 Verus 操作的原始 `stderr`。如果加载器报告 Z3 缺少运行库，请换用提供这些库的兼容系统镜像。模板不支持自定义求解器路径。保留环境隔离和固定的发行包。

用相同源码重跑同一检查，确认该项证明实际执行、通过且验证了预期项目。跳过操作或验证数为零都不能证明已经恢复。

本仓在 [FILEMAP.json](FILEMAP.json) 中登记逐文件依赖和检查。业务输入、使用方和成本见[实现说明](../docs/storage-contracts.md)。

### Rust 合约检查

PR 的 `contract` 和合入 main 后的同名检查会报告四服务合约的结果。修改已登记的 Rust 合约输入或运行步骤时，可在 `Run four service contracts` 中查看 MongoDB、Redis、Kafka 和 Elasticsearch 的执行结果。仅修改与合约无关的已登记文件时，选择作业会列出本次比较的提交和跳过原因。登记缺失会使检查失败。

<a id="rust-contracts"></a>

## Rust 生产函数契约

在应用实际调用的函数上用 `ensures` 写明业务要求及边界输入的结果。外部边界函数声明前紧邻一行 `// verus-boundary <sha256> <理由>`。摘要取自源码检查诊断，理由写明行为测试覆盖的外部操作。

在 FILEMAP 中为生产源码登记证明根与操作，在所属测试计划中调度同时带 `--no-cheating` 和 `--no-external-by-default` 的 Verus 操作。登记判官核对函数与计划，Verus 验证后置条件。

接入 Rust 单元时，在所属测试计划加入操作，工具为 `chrono-judge-registration`，参数为 `["rust-contracts", ".chrono-harness/config.json", "UNIT"]`。将 `UNIT` 换成生产项目或脚本 ID，并以 test-execution 边把生产源码连到该计划。首次采用和变更项目或源码登记时，调度参数为 `["rust-contracts", ".chrono-harness/config.json"]` 的全仓操作。使用自定义检查的宿主在自己的登记中完成接入。本地和 CI 使用本仓正式检查入口。
本仓的唯一 Rust 生产单元是 `kameo`。其测试计划始终执行全仓契约检查，随后验证部署和业务证明根。
