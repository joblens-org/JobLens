# JobLens HPDC 分阶段实验计划与摘要草稿

版本：2026-12-20

## 0. 当前开发状态与实验边界

当前 HEAD 已经包含 versioned capture capabilities discovery（`protocol_version`、`capture_protocol_version`、preset limits、follow reader limits）。仓库已有：

- Trigger point-capture 单元测试：本地 `145 passed`；
- profile stream、point capture、Gunicorn 相关测试：本地 `159 passed, 1 failed`。失败发生在受限环境中绑定 Unix socket 的 `PermissionError`，不是产品断言失败，但仍需在正常 CI/主机环境复核；
- Condor/Slurm 的 opt-in integration cases，覆盖 `point-getrusage`、`span-wall`、`file-io`、`on-cpu`、`off-cpu`，以及无 reader、分页、断连恢复、作业退出、成员变化和 execution 绑定；这些需要真实节点 pilot，当前不能当作生产结果。

因此实验不应一开始就把 profile preset、Agent prompt、优化轮次和真实用户一起冻结。前两阶段先取得可以独立发表的系统证据，再根据证据选择主 profile 手段；Agent 闭环只在工具合同稳定后冻结。

## 1. 分阶段路线图

| 阶段 | 现在能否开始 | 实验对象 | 主要输出 | 允许的论文声称 |
|---|---|---|---|---|
| S0 合同与回归 | 现在 | Trigger/Core/API、已有集成测试 | 版本合同、生命周期和失败语义证据 | 已实现的接口能力 |
| S1 隔离节点能力 | 需要获批测试节点 | 真实 capture、五类 preset、已知真值 workload | 绑定正确性、记录质量、释放、上限和基础开销 | bounded job-scoped capture |
| S2 真实应用 profile 校准 | S1 通过后 | 一个真实应用的短切片 | preset 可用性、阶段覆盖、证据表达力、开销 | selected application 上的 on-demand evidence |
| S3 Agent 流程 dry-run | S2 通过后 | 沙箱/代表性应用，不进生产主表 | 工具选择、假说质量、rescue、时延和失败恢复 | Agent can consume the interface in a controlled setting |
| S4 主 campaign | S3 通过后 | 一个真实应用、P/M 两臂、两轮优化 | held-out 等价性、逐轮收益、P/M 对照 | 单站点两轮 case study |
| S5 外部用户/生产运营 | S4 通过后 | 非作者用户和长期运行 | 生态效度、采用、成本和运维边界 | descriptive external pilot |

S0–S2 可以并行推进；S3 之前不把 Agent 流程写成已验证结果；S4 之前不使用 `verified speedup` 作为论文标题。

## 2. S0：现在立即开展的实验

### E0.1 API/能力合同

对每个部署构建记录以下字段：版本、schema hash、preset 名称、`protocol_version`、`capture_protocol_version`、`max_active`、`max_slots`、`max_records`、`max_record_bytes`、`retention_seconds`、follow reader 上限。

测试内容：

1. capabilities/presets 是只读、排序稳定、字段严格校验；
2. 未知 preset、未配置 preset、capture disabled、unsupported follow 的错误码稳定；
3. `execution_id`、`JobID`、preset、duration、request_id 的合同与幂等语义稳定；
4. 记录分页、stream backlog、断连恢复和 terminal receipt 的 sequence 不重复、不跳号；
5. 旧客户端面对新 capability 字段仍保持兼容。

产物是 API contract table 和 raw response corpus，不需要真实科学应用。

### E0.2 生命周期和绑定正确性

复用仓库现有 integration cases，至少覆盖：

- 正常活跃 execution 的 capture；
- 同一 execution 的 reattach 产生新的 capture id；
- JobID 相同但 execution 过期、作业退出、starter/PID 复用、成员变化时拒绝或正确结束；
- 旧 receipt 不能读取新 execution；
- 无 reader 时仍能采集，reader 断开不停止 capture，恢复 reader 从保存的 seq 继续；
- stop、TTL、自然退出和撤销均有 `released`、`coverage_state`、`tail_complete` 和原因。

这里的真值不是性能，而是 scheduler/job identity、syscall 次数、span 边界和文件 I/O 调用序列。任何“无记录”都必须先分类为 valid zero、unobserved 或 failure，不能直接记零。

### E0.3 已知真值 workload 的五类 preset 契约

在隔离节点上对现有五类 preset 各做至少 5 次短运行；每次记录：

- 是否成功绑定和 armed；
- 记录 schema/kind、时间边界和 target identity；
- 记录数量、质量标记、丢样、partial、open interval；
- 与 workload 生成的 syscall/span/I/O/CPU/wait 真值的匹配率；
- stop 后释放时间和 retained log 可读时间。

五类 preset 的角色先这样区分：

- `point-getrusage`：系统调用计数/摘要正控，不作为主要瓶颈画像；
- `span-wall`：已知函数或 USDT 区间的局部耗时；
- `file-io`：I/O 调用、偏移、大小和返回值；
- `on-cpu`：CPU-hot path 候选；
- `off-cpu`：阻塞/等待候选。

若某个 preset 的真值匹配、覆盖或质量字段不稳定，它不得进入 S4 主 campaign，只保留为失败边界。

### E0.4 当前可先做的开销实验

在同一隔离节点、同一 workload、同一资源请求下做 N/K 配对：

- N：capture disabled；
- K：一个指定 preset、一个固定窗口；
- 每个条件至少 8 个交错配对 block；
- 记录 target wall time、CPU time、helper/service CPU（能测则测）、记录数、丢样和 capture 请求/释放时延。

这一步只给出该节点、该 preset、该 workload 的增量区间，不写“JobLens 低于某个固定百分比开销”。常驻采集不能关闭时，只报告 point capture 的增量。

## 3. S1：隔离节点上的 profile 能力实验

S1 的目标是回答“能否可靠取得可解释证据”，而不是“Agent 是否优化成功”。

### 3.1 绑定和授权矩阵

建立 P（允许 capture）和 M（服务端拒绝 capture）两种 capability token/mediated route。验证：

- P 只能绑定自己的 execution；
- M 得到 `policy_denied`，且没有 probe/helper/record/节点状态增量；
- 跨用户、同 UID 多作业、跨 schedd、旧 execution、过期 token 全部拒绝；
- Agent 不接触 node token；controller 代发请求并写 ledger。

若当前服务只支持 node/backend token 而没有 arm 级策略，S1 先只做 P 能力实验，暂缓 P/M 因果对照，不提前写强基线结果。

### 3.2 失败注入分表

生产安全负控和隔离破坏注入分开：

- 生产/正常节点只测错误请求、过期绑定、无效 preset、stop、TTL、作业提前退出和清理；
- helper crash、ring 满、挂载失败、驱逐重试、槽位饱和、跨账号越权只在隔离/获批节点测；
- 每个 injected failure 都记录环境、预期状态、实际状态、残留和恢复时间。

S1 通过条件是：主路径没有越界/串账/误停；失败不产生假零；残留作业和后台 capture 为零；P/M 授权边界可审计。

## 4. S2：真实应用上的 profile 手段调优

选择一个真实应用短切片，但不让 Agent 修改代码。先确定哪种 profile 能支持后续闭环。

### 4.1 profile 选择实验

对同一 Baseline 做四个 profile 条件：

1. 现有常驻监控/日志；
2. `on-cpu`；
3. `off-cpu`；
4. `span-wall` 或 `file-io`，按应用实际瓶颈选择。

每个条件使用预先登记的阶段窗口和相同作业切片。独立评审者只看 Agent 可见字段，评分：

- 是否能定位到具体阶段/函数/I/O 机制；
- 是否能提出可证伪预测；
- 是否有足够覆盖、质量和时间锚点；
- 是否能在不拿 root、不改初始作业的情况下取得。

输出不是“哪个 preset 永远最好”，而是该应用的主 preset、备用 preset、不可用条件和每次 evidence 的成本。

### 4.2 阶段触发调优

比较固定窗口、Agent 选择窗口和阶段 marker 三种方式。记录：请求到 armed 的时间、有效覆盖比例、证据到达决策前的比例、partial/loss 比例和错误选择窗口的原因。

只有当 Agent 选择窗口的规则已经冻结，并且失败窗口也进入分母后，S3 才可以使用 Agent 自主取证。

## 5. S3：Agent 闭环 dry-run

这一步允许调 prompt、工具说明和流程，但所有改动必须在正式 S4 前冻结。

### 5.1 三个受控任务

使用同一代表性应用或隔离 workload 构造三个任务：CPU-hot、I/O-heavy、wait-heavy。每个任务只给 Agent：目标、输出约束、预算、源码入口、可用工具和 dev 输入；不透露答案。

每个任务最多两轮、三次 attempt。每轮必须产生：

1. 两个竞争假说；
2. 预测指标和阶段；
3. capture 请求和质量判断；
4. diff、构建结果和配对验证；
5. 接受、回滚或停止理由。

### 5.2 S3 指标

- 首个有效证据时延；
- 无效/拒绝/重复 capture 比例；
- 假说是否引用了真实字段和阶段；
- profile 到 diff 的证据链完整率；
- 失败恢复和是否需要 rescue；
- token、墙钟、capture 秒数和作业数。

S3 只用于调优，不进入论文主结果。若 prompt 或工具 schema 改过，旧 S3 轨迹不能和新版本混合。

## 6. S4：主实验（仅在 S0–S3 通过后）

主实验沿用两臂、两轮和独立留出验证，但缩小到一个 campaign：

- 一个真实应用、两个实验前登记的独立优化机会；
- P 使用选定的主 preset，M 不能使用新的 JobLens capture，但可在相同预算内加入普通计时/日志；
- P/M 使用相同模型、prompt skeleton、attempt、token、墙钟、作业和重试预算；timing blocks 交错执行；
- 每轮两个配对 dev blocks，结果只记 provisional；
- 最多两个 accepted rounds，不允许拆 patch 刷轮数；
- held-out 验证 Baseline/Round 1/Round 2，至少 4 个 block、至少两个输入分片、探针关闭，共 12 次执行；
- 输出/科学约束全部通过，两个相邻版本分别达到预注册 MWE；
- 所有 rescue、失败、回滚、partial、基础设施失败保留并计入 ITT 分母。

主终点为 `verified_two_round_campaign`。单案例只做 case study，不做 pooled success rate 或总体显著性推断。

## 7. S5：独立用户和生产运营

S5 只在 S4 的控制面稳定后开展：

- 至少一名独立于项目组/共同作者的用户；
- 用户提供自己的目标、约束、作业和业务验收；
- 作者不提供技术瓶颈或改法；
- 记录事前行动意向、Agent 轨迹、证据到达、采用/取消/回滚和用户确认；
- 只作描述性生态效度证据，不与 S4 合并统计。

## 8. 现在可以写的摘要与最终替换项

### 8.1 当前安全版摘要（匿名评审稿，暂不虚构结果）

**Title:** *Job-Scoped On-Demand Profiling for Agent-Led Performance Engineering on Shared Batch Clusters*

> Performance engineering on shared batch clusters remains difficult for ordinary users: the execution that needs investigation is already scheduled, node-level profiling is privileged, and pre-instrumenting an application is often impractical. We present a job-scoped on-demand profiling service that gives an analysis agent bounded measurements of a specific live execution without requiring node root access or application pre-instrumentation. The service exposes versioned profiling presets for CPU time, off-CPU waiting, function spans, file I/O, and syscall summaries, and binds every capture to a verified execution identity. Captures return explicit coverage, loss, quality, retention, and release state, so an agent can distinguish evidence from an empty or failed observation. We describe the control and failure semantics needed to use these measurements in a multi-round optimization loop, including bounded resources, retry-safe record delivery, execution fencing, and cleanup. Our evaluation is staged: first we validate the capture contract against known-truth workloads and lifecycle failures, then calibrate preset usefulness and cost on a real scientific application, and finally run a controlled two-round optimization campaign with an instrumented measurement arm and a matched no-new-capture baseline. **[RESULTS TO FILL AFTER S1–S4: number of presets/workloads, valid-capture rate, coverage/loss, incremental cost, held-out equivalent speedup, and number of completed rounds.]** The study reports the limits under which an agent can use live job evidence safely on a shared cluster and separates system capability from end-to-end optimization success.

### 8.2 适合摘要提交的结果替换表

| 占位符 | 必须由哪一阶段提供 | 不能替代的证据 |
|---|---|---|
| `[P] presets / [W] workloads` | S1/S2 | 不能用配置文件数量代替实际成功运行 |
| `[valid-capture rate]` | S1 全部请求漏斗 | 不能只统计成功 capture |
| `[coverage/loss]` | S1/S2 质量字段和真值匹配 | 不能把 valid zero 当 coverage |
| `[cost]` | E0.4/S2/S4 | 不能把单次请求时延写成总开销 |
| `[held-out speedup]` | S4 独立 verifier | 不能用 dev timing 或 Agent 自报 |
| `[completed rounds]` | S4 ledger | 不能把尝试次数写成 accepted rounds |
| `[external pilot]` | S5 | 没有独立用户就删除该句 |

### 8.3 何时改标题

- 只有 S0–S2：使用 profiling service / operational experience 标题，不写 Agent optimization result；
- S3 通过但 S4 未完成：使用 *Agent-Consumable Job-Scoped Profiling on a Shared Batch Cluster*，只写 controlled workflow；
- S4 Primary 通过：才使用 *From Scientific Goal to Verified Two-Round Speedup* 一类标题；
- S4 只完成一轮或 held-out 不复现：使用 exploratory multi-round case study；
- S0/S1 控制面失败：写 capability/failure-boundary paper，不用生产优化叙事。

