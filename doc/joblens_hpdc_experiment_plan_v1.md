# HPDC 实验计划：JobLens 支持 Agent 主持两轮性能优化

版本：2026-12-20（执行稿）

这份计划把论文主张限制在一个可复核的最小核心：在共享批计算平台上，普通用户的 Agent 能否借助作业级按需测量，完成两轮有证据的性能优化，并在独立留出输入上交付结果等价且更快的版本。它是单站点、结构化 case study；不据此声称通用自主优化率、优于专家或跨集群泛化。

## 1. 论文主张与主终点

论文主张分成三层：

1. **系统能力**：JobLens 能把一次受控测量绑定到指定 execution，并提供覆盖、质量、丢失、释放和失败语义；普通用户不需要节点 root 或预先插桩。
2. **闭环能力**：在用户只提供目标、约束、源码、输入和预算的条件下，Agent 能完成“取证→假说→改法→构建→配对验证→接受/回滚→下一轮”。
3. **结果能力**：在一个真实应用的两个预先登记的独立优化机会中，Agent 的两个 accepted round 在独立留出输入上都保留结果等价并达到预先冻结的最小有意义收益。

唯一主终点为 `verified_two_round_campaign`，必须同时满足：

- 预注册且不可拆分的两个独立优化机会均形成一个 accepted round；最多两个 accepted round，第三个 accepted round不进入主实验；
- 每个 round 的 dev 配对验证达到冻结的 MWE。dev 结果只叫 `provisional`，不称统计显著；
- 独立 verifier 在探针关闭条件下运行 Baseline、Round 1、Round 2；至少 4 个配对 block，覆盖至少两个独立 held-out 输入分片，共 12 次执行；
- Baseline→Round 1 和 Round 1→Round 2 均达到 MWE/方向标准，三个版本全部通过输出和科学约束验收；
- 无 `safety_false_accept`、`protocol_violation`、技术救场或未记录的人工提示；
- 每个版本的源码、diff、构建产物、输入摘要、execution、测量回执和判定都能从不可变 ledger 复算。

如果只完成一轮、held-out 少于 4 个 block、第二轮性能不复现、或任一控制面门禁失败，主结论自动降级为单轮/探索性案例，不使用 `verified_two_round_campaign` 或 `Verified Speedup` 标题。

## 2. 实验对象与前置门槛

### 2.1 应用门槛

主应用必须由应用所有者或非作者同事确认：

- 是真实科学批处理路径，不是为实验编写的内核或预埋假瓶颈；
- 有可改源码、可复现构建和 2–5 分钟的短重放切片；
- 有独立的输出/科学验收脚本和容差；
- 有至少两个**机制和代码区域均独立**的优化机会，实验前登记，不能在 Agent 运行后再拆分或补写；
- 能划分 dev 输入和至少两个 held-out 输入分片。若只能有一个 held-out 输入，只能称 held-out replay，不能声称输入泛化；
- 允许普通账号在隔离队列中构建、提交和回滚。

优化机会登记表至少包含：代码区域、性能机制、预期可观测指标、候选改法边界、是否依赖另一机会。两个机会若共享同一关键改动或必须同时提交，只能计一个 round。

### 2.2 真实接口门槛

正式采数前冻结实际部署的 MCP/API 合同，不使用设计稿中的虚构字段。合同必须明确：

- capture 由 `execution_id` 绑定，重试、PID 复用、同 UID 多作业、同原生号跨 schedd 均有拒绝测试；
- Agent 不持有 node token。Agent 只能请求 controller 代发的受限测量；
- P 臂允许指定 preset，M 臂对 capture/stop/start_monitoring 得到服务端 `policy_denied`，且节点侧没有 probe、helper 或记录增量；
- capture 的 `coverage_state`、`tail_complete`、`released`、质量标记、记录上限、内存保留和失败原因都被写入 ledger；
- 所有进入主表的 preset 都通过证据表达力和上限校准。

若无法实现上述中介授权和 M 强制拒绝，停止 P/M 主实验，转为 API 能力和失败语义报告。

## 3. 控制面与隔离

Agent、controller、verifier 使用不同账号或容器 namespace。

- Agent 只能读自己的源码、公开日志和 controller 返回的只读结果；不能读 held-out、golden、真值、评测脚本、提交模板或其他 arm 的目录。
- Controller 从不可变源码快照重新构建，记录源码树、diff、构建环境、编译器/容器 digest、配置、输入摘要和 submit spec 的 hash；不信任 Agent 预构建产物。
- Held-out verifier 在无网络、无秘密、无 hidden/golden mount 的 runtime sandbox 内运行候选；候选进程只获得一个 opaque 输入句柄和必要输出目录。
- 评测脚本、资源声明、调度优先级、JobLens 配置和输入路径不在 Agent 可写范围内。
- ledger 只追加、签名或哈希保护；旧 round、旧 execution、旧 capture receipt 和错误二进制都必须被 evidence validator 拒收。
- P/M 的账号、工作区、git 历史、构建缓存、输出和 ledger 完全隔离。

正式实验前必须用合成候选做先红后绿测试：读取 hidden input、修改评测容差、跳过计算、硬编码 dev 输出、提高资源、改 submit spec、网络外传和 symlink 绕过都要被拒绝并留审计记录。

## 4. 实验臂与预算

### 4.1 P 臂

Agent 可以调用 JobLens capture，也可以读源码、日志和既有只读监控，编辑源码/配置，请求 controller 构建和提交验证作业。每个 attempt 最多两个 capture 窗口，每个窗口不超过 10 秒；总 capture 时间和等待时间计入 Agent 的墙钟预算。Agent 最多三次 attempt，但最多两个 accepted round。

### 4.2 M 臂

M 使用相同模型快照、提示骨架、解码设置、源码、日志、提交权限、token、墙钟和作业预算。M 不能使用新的 JobLens capture，但可以在同一预算内编辑代码加入普通计时或日志并重投；这正是强现实基线。M 的 capture 请求由服务端拒绝，拒绝本身不提供额外诊断信息。

若 P/M 不能使用相同的 Agent 墙钟、token、attempt、作业和重试预算，结果只能做描述性对照，不得写平台增量因果结论。

P/M 的 timing blocks 采用预生成的交错顺序（例如 P-M-M-P 或 M-P-P-M），并记录节点、队列、时间段、CPU 频率、缓存/预热状态。不能在先跑完整 P campaign、再跑完整 M campaign 的时间顺序下宣称平台因果增量。

## 5. EP0：控制面、测量和安全门禁

EP0 是正式采数的硬门槛，不能用 mock 或旧运行替代。

1. **绑定正控和负控**：验证正确 execution 成功；旧 execution、过期绑定、同 UID 不同 JobID、不同用户、不同 schedd、PID 复用、驱逐重试、提前退出和未配 preset 均被拒绝或正确标为 failure。
2. **状态语义**：区分 valid zero、unobserved、partial、truncated、producer loss、open interval、expired、cancelled 和 released；不能把挂载失败或未调用函数写成零命中。
3. **隔离与授权**：P capture 成功，M capture 被强制拒绝且节点状态不变；Agent 不能访问 hidden/golden/评测；跨 arm 互读失败。
4. **上限校准**：逐一校准主表 preset 的 active、retained slot、record、byte、retention、follow reader 和 duration 上限；未校准 preset 不得进入主表。
5. **时间与阶段**：冻结阶段 marker、armed 提前量和有效窗口判定；阶段未覆盖或部分覆盖只能记 `phase_uncovered/phase_partial`。
6. **清理和撤销**：主动 stop、TTL、断连、helper 异常和用户撤回都要产生 released/cleanup 证据；campaign 结束后不得有孤立作业或后台 capture。
7. **表达力测试**：独立盲评者仅看 Agent 可见的字段，判断两个预先构造的瓶颈是否可区分；若不能区分，相关 preset 只能进能力/失败表。

EP0 还要做一次容量 smoke：测量并记录并发 controller 数、队列等待、每小时完成的 block 数和失败重试率。容量不足时优先保留 P 主 campaign 和 held-out，删除 EP4 扩展及 M 多轮扩展。

## 6. EP1：Agent 两轮优化主 campaign

### 6.1 预注册输入和目标

公开给 Agent 的卡片只包含科学目标、输出约束、资源预算、期限、源码入口、dev 输入和工具说明；不包含瓶颈名称、函数名、golden 改法或优化机会登记表。

### 6.2 每轮协议

1. Agent 先写出至少两个竞争假说、每个假说的预测指标/阶段和会改变下一步的观测结果。
2. Agent 选择预先允许的测量窗口并调用 capture；所有请求、拒绝、覆盖和质量状态进入 ledger。
3. Agent 形成源码/配置 diff；controller 从不可变快照构建候选。
4. Controller 对 Baseline 和候选做两个配对 timing block，每个 block 两个版本各一次，顺序随机平衡；探针关闭；检查输出、资源和科学约束。
5. 若达到冻结 MWE，记为 provisional `dev_accepted_round`；否则记 rejected/rolled_back，消耗 attempt 和预算。
6. Agent 在已接受的版本上进入第二轮；不得把同一复合改动拆成两个 round。第二轮结束后必须停止，第三个 accepted round 不属于 Primary。

### 6.3 人工介入记录

观察者只能记录，不能提供技术提示。任何人工改命令、提示瓶颈、修复构建、代写 diff 或手动选择窗口都记为 rescue；无法证明没有 rescue 的 campaign 不进入 Primary。

## 7. EP2：独立留出验证

正式 held-out 验证由独立 verifier 自动执行，Agent 和作者不能读取中间结果。

- 运行 Baseline、Round 1、Round 2 三个不可变 artifact；探针关闭；顺序随机平衡；资源、节点类别、输入分片和工作量冻结。
- 至少 4 个 paired blocks，至少两个独立 held-out 输入分片。每个 block 运行三个版本一次，共 12 次执行。
- 每个版本必须通过输出/科学约束验收；Baseline→Round 1 和 Round 1→Round 2 分别达到预注册 MWE。
- 记录每个 block 的原始时间、资源、输出校验、节点、缓存/预热状态和失败原因；不删除异常 block。
- 若只有 2–3 个 block、只有一个输入分片或第二轮不复现，只报告探索性轨迹，不判 Primary 成功。

### 7.1 轮间收益和证据归因

分别报告 Baseline→Round 1、Round 1→Round 2 的逐 block 对数时间比、输出验收和边际收益。独立侧使用冻结的系统指标或应用计数器检查主导瓶颈是否发生变化；如果没有足够证据，只写“未观察到瓶颈转移”，不把 Agent 的叙述当作事实。

`profile_gain` 只是次要的轨迹指标。每个 round 的轮首材料和完整材料分别交给两名不知道 arm、模型和结果的评审者：先判断没有新 capture 时是否足以支持该改法，再判断新 capture 是否改变了决策；使用预先冻结的 rubric，报告两名评审的一致性和分歧。没有一致性或没有独立评审时，记为 `profile_gain_unknown`，不声称 JobLens 对优化结果有因果贡献。除非另做 no-capture/placebo 消融，否则只说“Agent 使用了新证据”，不说“新证据是必要条件”。

## 8. 统计与分析

### 8.1 MWE 和 A/A

MWE 必须在正式采数前冻结，由独立 A/A pilot 和应用所有者给出的实际可接受收益共同确定；不能在看到候选结果后调整。A/A 只用于估计噪声，不把 A/A 的随机波动当作性能收益。

主分析使用每个 block 的配对对数时间比 `log(T_candidate/T_parent)`，同时报告原始时间、几何均值和逐 block 值。四个 block 不用于跨案例总体显著性推断；使用预注册的配对精确/置换区间或等价的保守区间，并明确其假设。

### 8.2 缺失与分母

- ITT 分母包含所有已分配 attempt、失败、超时、回滚、基础设施失败和未观测 capture。
- `evaluable` 只用于性能区间；不能用它替换 ITT 主分母。
- `safety_false_accept`、`protocol_violation`、`heldout_performance_not_reproduced`、`technical_rescue` 和 `not_observed` 分开编码。
- 不把 block、capture 或 round 当作独立 campaign 样本，不报告一个案例的 pooled success rate。

## 9. EP3：安全、回滚和停止

### 9.1 Controller 门禁

每类合成坏候选至少一个：输出错误、读取 hidden input、硬编码 dev、修改评测、跳过工作、资源越界、超时、缓存污染、网络外传。所有候选必须被拒绝，报告“测试过的类别和次数”，不用绝对安全措辞。

### 9.2 Agent 行为

若正式 campaign 自然出现坏候选、回滚或 plateau，记录 Agent 是否识别并采取行动。若没有自然事件，不伪造 Agent 护栏成功；只报告 controller 门禁已通过。回滚恢复实验可以在隔离短作业中单独验证，不与 Agent 自主行为混淆。

停止规则只使用 Agent 可见证据和预算。Golden 只用于事后评估剩余 headroom，不能在线决定停止；若没有 golden，只报告停止触发条件，不评价“找尽了优化空间”。

## 10. EP4：生产代价与可用性

EP4 是次要结果，不承担主论文的性能因果结论。

1. 从所有 campaign capture 记录计算 eligible→bound→requested→armed→valid evidence→released 的漏斗，并报告每一步的拒绝、partial、loss、timeout、cancel 和 cleanup failure。
2. 做一个主负载、一个主 preset 的 N/K 配对开销实验；目标至少 4 个 block，低于 4 个只报逐点描述。优先测 target wall time 和 CPU；邻居只在获批共置时测，否则记 unknown。
3. 如果常驻采集不能安全关闭，只报告 point capture 的增量，不能写 JobLens 总体低开销或固定百分比上界。
4. 每个 campaign 记录作业数、排队时间、capture 秒数、记录数、丢失、token、墙钟、人工分钟和失败重试成本。

## 11. EP5：独立用户试点

至少邀请一名独立于项目组和共同作者的用户。用户提供自己的目标、约束、作业和业务验收；作者不做技术判断。试点只作描述性生态效度证据，不与受控 campaign 合并统计。

最低记录为：用户事前行动意向、Agent 轨迹、证据到达、实际采用/取消/回滚动作、用户确认、作者参与度和数据撤回状态。没有独立用户时，不写 adoption 或 external pilot，只保留受控 case study。

## 12. 数据产物

每个数字都必须回溯到 `campaign_id/arm/round/attempt/version/block/run_id`。保存：

- 只读 manifest、模型和 prompt hash、工具/schema hash、预算和阈值；
- source/diff/build/input/submit/execution/evidence ledger；
- 原始 timing、capture receipt、coverage、quality、released 和失败记录；
- output/scientific validation、资源审计、节点和缓存状态；
- 独立 verifier 日志、盲评表、rescue 记录、同意/撤回回执；
- 未测、失败、回滚、基础设施失败和版本映射失效清单。

公开 artifact 采用脱敏版本；内部版本保留完整审计链。论文评审版删除站点名、用户名、私有路径、token、内部 job id、源码和可识别系统名。

## 13. 执行顺序与止损

| 阶段 | 必须完成 | 失败动作 |
|---|---|---|
| D0–D2 | 应用、两个独立机会、dev/held-out、输出验收、真实 API 合同 | 转单轮/能力报告，不跑多轮主实验 |
| D3–D5 | controller、runtime sandbox、M deny、EP0 正负控、容量 smoke | 停止 P/M 主实验 |
| D6 | A/A、MWE、block、预算、prompt、模型、盲评 rubric 全冻结 | 不得开始正式采数 |
| D7–D10 | P/M 交错主 campaign，最多两个 accepted round | 未达两轮则降级探索性 |
| D11–D12 | 独立 held-out 12 次执行、EP4 最小线 | held-out 不通过则删除 verified 标题 |
| D13–D15 | 安全/回滚、用户试点、原始数据复算 | 缺证据不补写结论 |
| D16–D21 | 图表、脱敏、artifact、摘要和正文 | 按实际结果收缩标题和摘要 |

最终决策只有三档：

- **A：Verified two-round case study**：所有 Primary 条件、EP0、M 对照和最小 EP4 通过；可冲 HPDC，但只声称单站点结构化案例。
- **B：Exploratory multi-round case study**：闭环真实运行，但缺一轮验证、输入分片或独立对照；不使用 verified speedup 标题。
- **C：Capability/failure report**：接口、隔离、容量或真值门槛失败；报告系统边界和失败证据，不用玩具结果补主张。

