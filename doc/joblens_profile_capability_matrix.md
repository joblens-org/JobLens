# JobLens Profile Collector 能力矩阵

版本：2026-12-20

本矩阵以 collector 的原子职责为基本单位。一个 collector 只负责一种主要证据来源、绑定方式和生命周期；相近能力通过配置参数或 preset 参数实现。USE、TSA、瓶颈判断和性能复验属于派生分析层，不拆成重复 collector。

## 1. 参考框架

Greg 官方站点列出的两本互补书是：

- [BPF Performance Tools](https://www.brendangregg.com/bpf-performance-tools-book.html)（2019）：bcc/bpftrace、CPU、Memory、File Systems、Disk I/O、Networking、Security、Languages、Applications、Kernel、Containers、Hypervisors。
- [Systems Performance, 2nd Edition](https://www.brendangregg.com/systems-performance-2nd-edition-book.html)（2020）：Methodology、Operating Systems、Observability Tools、Applications、CPUs、Memory、File Systems、Disks、Network、Cloud Computing、Benchmarking、perf、Ftrace、BPF、Case Study。

官方页面没有列出 BPF Performance Tools 的第二版；本文所说的第二版按 Systems Performance, 2nd Edition 处理。

方法层只保留四个：

1. **Problem / Workload**：问题、版本、输入、阶段、资源约束和验收目标；
2. **USE**：对资源检查 utilization、saturation、errors；
3. **TSA / Off-CPU**：解释线程处于 executing、runnable、paging、sleeping、lock、idle 哪种状态；
4. **验证层**：基线、测量、假设、改法、配对复验、结果等价和成本。

对应方法页面：[Performance Analysis Methodology](https://www.brendangregg.com/methodology.html)、[USE Method](https://www.brendangregg.com/usemethod.html)、[TSA Method](https://www.brendangregg.com/tsamethod.html)、[Off-CPU Analysis](https://www.brendangregg.com/offcpuanalysis.html)。

## 1.1 本轮职责边界

本轮只改以下内容：

- 可靠、低开销、可热插拔的遥测；
- 低成本 summary、histogram、folded stack 和计数；
- execution identity、时间窗、coverage、loss、partial、released 和失败原因；
- Agent 可以直接消费的原始证据格式。

本轮不做以下内容：

- 自动根因分析；
- 自动判断 CPU-bound、memory-bound、I/O-bound 或 network-bound；
- 自动关联多个 collector 并生成瓶颈结论；
- 自动选择优化方案；
- 修改当前没有投入使用的 TaskstatsCollector、BasicInfoCollector、PowerCollector。

这些判断由 Agent 或 controller 的派生分析层完成。JobLens 只保证输入证据可信、边界清楚、开销可控。

## 2. Collector 原子性规则

每行能力固定维护：owner、source、binding、config_axes、record_schema、quality、truth_test、cost_test。

- USE 摘要由多个 collector 字段计算，不另写 CPU-USE、IO-USE、Network-USE collector；
- TSA 由 CPU、scheduler、memory-pressure、off-CPU 证据派生，不让单个 collector 猜完整线程状态；
- profile_gain、瓶颈转移、优化接受和结果等价由 controller/analysis 层负责；
- 不能用 CPU 时间代替 IPC/cache/memory bandwidth，不能用 RSS 求和代替 job peak，不能把 off-CPU 直接命名为 I/O 等待。

状态：stable=已有代码和测试；periodic=已有长期采集；capture=已有短窗 preset；partial=字段或语义不完整；next=近期扩展；blocked=受硬件、内核或外部运行时限制。

## 3. 现有 Collector 清单

| ID | Collector | 原子职责 | 配置轴 | 主要输出 | 状态 | 主要缺口 | 优先级 |
|---|---|---|---|---|---|---|---|
| C01 | CPUMemCollector | /proc 进程 CPU/内存快照 | freq、summary、PSS 策略 | CPU ticks、CPU%、RSS/PSS/HWM、VIRT、threads | periodic | RSS 求和不是峰值；swap/page fault/退出收尾需明确 | P0 |
| C02 | TaskstatsCollector | taskstats ABI 任务统计 | freq、任务明细/summary | CPU、delay、I/O、memory 字段 | deferred_no_change | 当前未投入使用，本轮不改 | — |
| C03 | BasicInfoCollector | 作业基础 CPU/内存/I/O 摘要 | freq、summary | 基础 job facts 和 taskstats 摘要 | deferred_no_change | 当前未投入使用，本轮不改 | — |
| C04 | PowerCollector | sched runtime + RAPL 能耗分摊 | freq、runtime/energy summary | runtime、package energy、frequency、estimated energy | deferred_no_change | 当前未投入使用，本轮不改 | — |
| C05 | JobFlamegraphCollector | on/off CPU 火焰图 | mode、sample_hz、min_block_us、stack/record limits | folded stacks、sample/blocked time、loss/quality | capture | off-CPU reason、async idle、stack quality需标准化 | P0 |
| C06 | PointCountCollector | syscall/function/USDT 计数 | target、operation、aggregation、window | event count、target、execution、quality | capture | count 不能说明 latency 或因果瓶颈 | P0 |
| C07 | SpanWallCollector | 函数或 USDT begin/end span | mode、target、pairing、tail、phase | span count、duration summary、open interval、coverage | capture | 目标需预配置 | P0 |
| C08 | FileIOSampleCollector | POSIX 文件 I/O 样本 | ops、sample_every、identity、tail/stack | op、fd/file、bytes、offset、ret/errno、latency、loss | capture | sample 与完整计数需分开，路径要脱敏 | P0 |
| C09 | FSMetadataCollector | 文件系统 metadata 操作统计 | freq、process details、operation set | metadata count/latency/error | periodic | 未统一为 capture evidence；文件身份隐私 | P0 |
| C10 | NewIOUsageCollector | 作业/文件 I/O 使用和延迟摘要 | freq、process/file details、read/write | I/O bytes、ops、latency distribution | periodic | 与 C08/C09 字段边界需冻结 | P0 |
| C11 | NetUsageCollector | 作业 TCP snapshot/TCP_INFO | freq、use_netlink、summary、connection detail | endpoints、state、bytes/rates、RTT、retrans、queues | periodic | 不是短窗 network event trace | P0 |
| C12 | GPUUsageCollector | 作业 GPU 设备快照 | freq、summary、device/process detail | utilization、memory、power、temperature | periodic | 缺 kernel timeline、copy/queue | P1 |
| C13 | JobWatcher / identity layer | job、execution、member 生命周期 | scheduler、attempt、phase/retirement policy | JobID、execution_id、PID/TID、member changes | stable | profile record 要统一携带 identity chain | P0 |

### 3.1 现有 collector 的合并原则

| 关系 | 决策 |
|---|---|
| C01/C02/C03 | 不立即合并类。C01 负责 /proc，C02 负责 taskstats 原始事实，C03 负责基础摘要；先确定字段 owner 和 schema。 |
| C05 | on/off CPU 保持一个 collector，通过 mode 配置，共享绑定、ring、stack 和质量代码。 |
| C06 | syscall、function、USDT 计数保持一个 PointCountCollector，通过 target 配置。 |
| C07 | function span 和 USDT span 保持一个 SpanWallCollector，通过 mode/target/pairing 配置。 |
| C08/C09/C10 | 暂不强行合并。短窗样本、metadata 统计和周期 I/O 摘要的事件来源与质量语义不同；先统一 schema，再评估共享 helper。 |
| C11 | socket snapshot 和接口/协议事件只有在生命周期、绑定和质量语义一致时才增加 mode。 |
| C12 | NVML snapshot 保持独立；CUDA/HIP kernel timeline 属于外部 runtime adapter。 |

## 4. 后续候选 Collector（不属于本轮改造）

| ID | Collector | 原子职责 | 配置轴 | 输出 | 真值测试 | 优先级 |
|---|---|---|---|---|---|---|
| N01 | SchedStateCollector | sched wakeup/switch、run delay、migration、context switch | mode、sample_hz、stack、summary、phase | thread states、run delay、CPU、migration、loss | sleep/runnable/spin workload | future |
| N02 | MemoryPressureCollector | paging、reclaim、PSI、OOM 事实 | mode、include_psi、include_oom、summary | faults、swap、scan/reclaim、PSI、OOM | page-touch/swap/OOM workload | future |
| N03 | BlockIOCollector | block issue/complete、queue、device error | mode、device/op filter、stack、sample rate | queue、await、bytes、device、error、loss | fio 顺序/随机/队列 workload | future |
| N04 | CgroupResourceCollector | CPU/memory/io quota、throttle、pressure | resources、freq、events | quota、throttle、memory events、io pressure | cgroup quota/memory/io limit | future |
| N05 | PMUCollector | 可用硬件 performance events | event list、group、interval、scale | cycles、instructions、IPC、cache、bandwidth、unsupported | perf stat oracle；无 PMU 明确 blocked | future |
| N06 | LockWaitCollector | futex/pthread/kernel lock 等待 | mode、stack、threshold、sample/summary | wait/hold、lock identity、owner、stack | mutex/futex contention | future |
| N07 | NetEventCollector | socket/protocol event latency 和错误 | mode、port/process filter、sample rate | syscall/protocol latency、retrans cause、state transition | TCP/UDP、重传、队列压力 | future |

以下不新增为 JobLens Core collector：MPI collective、NFS/Lustre RPC、语言 runtime、CUDA/HIP kernel timeline、scheduler match reason。它们由外部 adapter 提供 identity/phase/evidence-quality 合同，JobLens 负责绑定、窗口、回执和质量。

## 5. Collector 接入合同

每个新 collector 按以下顺序落地：

1. 写清原子职责和不负责的推断；
2. 定义 schema、单位、时间语义、binding 和配置参数；
3. 定义 valid zero、unobserved、partial、loss、unsupported、released；
4. 写已知真值 workload 和 integration test；
5. 做 N/K 开销、事件率、记录上限和清理测试；
6. 通过 capability discovery 后才加入 Agent 可用列表；
7. 同步更新字段 owner、源码入口、文档、preset 配置和本表。

优先复用这些配置轴：mode、target、operation_set、device_filter、phase、sample_hz、sample_every、threshold、stack、summary、include_process_details、record_limit。

## 6. 本轮开发顺序

### P0

1. C13 identity chain 和所有 profile record 的统一 execution 字段；
2. C01 的 CPU/内存遥测字段、PSS 状态、窗口和缺失语义；
3. C05/C06/C07/C08 的统一 quality/release contract；
4. C09/C10/C11 的低开销 summary、窗口和脱敏字段；
5. capability discovery 与 paired N/K benchmark harness；
6. Agent 可见的 evidence schema 和禁止推断清单。

## 6.1 后续再评估

N01–N07 只有在现有 telemetry 合同稳定、Agent 已经能消费基础证据后再评估。届时仍然只新增遥测 collector，不把 root-cause rule 写入 Core。

## 7. 维护规则

新增或修改 collector 时必须同步更新：

1. 本表的原子职责、状态、配置轴、schema 和优先级；
2. collector/preset 文档；
3. capability discovery 返回的版本和限制；
4. 真值 workload、生命周期测试和开销测试；
5. Agent 工具说明和禁止推断清单。

建议未来把 Collector 行迁移为 config/profile_capabilities.yaml，再生成 Markdown；在此之前，本文件是人工维护的设计源。新增 preset 不能只改 C++ 或 YAML 而不更新 owner 和质量边界。

## 8. 热插拔适配性

JobLens 当前的热插拔主要是“运行中的服务把已注册 collector 实例挂到某个 job，再摘除并完成 drain”，不是运行时加载新的 C++/BPF 插件。按这个边界，collector 分成三类。

| 生命周期类 | 适合的能力 | 热插拔难度 | 约束 |
|---|---|---|---|
| periodic_job | C01/C02/C03、C09/C10、C11、C12、C04 | 低 | init/deinit、timer 注册、首样本和历史状态清理；修改频率通常按 detach→restart instance 处理 |
| event_job | C05、C08、N01、N03、N06、N07 | 中到高 | source registrar、ring buffer、事件尾部 drain、loss/partial、stop 边界和高事件率开销 |
| ephemeral_capture | C06、C07 以及 point-capture presets | 低到中 | 不把它当长期 collector；每次 operation 绑定一个 execution/window，结束后释放并保留 receipt |

具体判断：

- **最适合热插拔**：CPUMem、Taskstats、BasicInfo、Net snapshot、GPU snapshot、FSMetadata、NewIO。它们是周期快照，挂载和摘除边界清楚，主要成本是一次初始化和一个 timer。
- **可以热插拔但必须有 drain 协议**：on/off CPU、file I/O、scheduler state、block I/O、lock wait、network event。它们拥有 BPF link、ring 或 pending state，摘除不能只取消 timer，必须先停止 admission、排空已接受事件，再写 released/partial。
- **不适合做成普通长期热插拔 collector**：PMU 事件组、NFS/Lustre/MPI、语言 runtime、CUDA/HIP profiler。它们有硬件独占、外部运行时或应用语义依赖，应做 capability-gated adapter 或短窗 operation。
- **派生分析不热插拔**：USE/TSA 摘要、profile_gain、瓶颈转移和优化判定由 controller/analysis 读取已有证据，不应该变成 collector。

每个 collector 的 capability contract 建议增加：

| 字段 | 含义 |
|---|---|
| lifecycle_class | periodic_job、event_job、ephemeral_capture |
| hotplug | 是否支持 attach/detach |
| reconfigure | live、restart_instance 或 unsupported |
| drain | none、bounded、quality_dependent |
| scope | job、execution、node、device |
| resource_budget | BPF links、ring bytes、CPU、records、duration |
| stop_semantics | released、partial、unobserved 的判定 |

推荐的运行协议是：

1. attach 前冻结 collector config、execution identity 和 attach token；
2. attach 后只允许该 execution 的成员产生记录；
3. detach 先关闭新事件 admission，再 drain 已接受的事件；
4. drain 完成后写入 released；超时或 producer loss 写 partial/failure，不能伪造完整结果；
5. 重新挂载使用新的 generation/attach token，旧 receipt 不得引用新实例；
6. 配置变化默认走 restart_instance，不在回调中修改正在运行的 BPF maps 或共享状态。

因此，profile 能力设计应采用“周期 collector + 事件 collector + 短窗 capture”三种热插拔生命周期，而不是要求所有能力都支持同一种 attach/detach 语义。

