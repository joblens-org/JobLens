# 经典性能工程流程对 JobLens 采集设计的核验

日期：2026-12-22

本文用一手资料核对 JobLens 当前的 JobScope / NodeScope 采集设计。结论只用于实验设计，不把经典方法直接等同为实现要求。

## 一、经典流程的共同结构

### 1. 先定义问题和工作负载，再选工具

Brendan Gregg 的 Performance Analysis Methodology 将 Problem Statement、Workload Characterization、USE、CPU Profile、Off-CPU、Time Division 和 TSA 列为不同方法，并明确反对没有方法论地随意查看指标。一次性能调查应先说明问题、工作负载和比较基线，再选择能回答当前假设的观测方法。

来源：

- [Performance Analysis Methodology](https://www.brendangregg.com/methodology.html)

### 2. 先做系统级资源筛查，再做局部剖析

USE 方法要求对每个资源检查 Utilization、Saturation、Errors。它的价值是先快速识别系统资源瓶颈和错误，再决定是否需要更昂贵的局部 profile。Gregg 也明确指出，USE 是较大方法工具箱的一部分，不能解决所有问题。

对 JobLens 的含义是：节点级低成本压力采集应先于 JobScope 的高成本 trace/PMU，而不能把每个作业的局部 profile 当成系统状态的替代品。

来源：

- [The USE Method](https://www.brendangregg.com/usemethod.html)

### 3. 再按线程状态拆分 CPU 与等待时间

TSA 方法把线程时间分成 executing、runnable、sleeping、blocked、paging、idle 等状态，再决定每种状态需要哪一种工具。Off-CPU Analysis 进一步说明，on-CPU profile 和 off-CPU profile 是互补的，合起来才接近线程总时间的完整解释。

对 JobLens 的含义是：

- on-CPU 不能单独解释作业慢；
- off-CPU 不能直接命名为 I/O 或锁等待；
- JobSchedState、JobLockWait、JobBlockIO 等采集器应作为竞争假设的证据，而不是直接输出根因结论。

来源：

- [TSA Method](https://www.brendangregg.com/tsamethod.html)
- [Off-CPU Analysis](https://www.brendangregg.com/offcpuanalysis.html)

### 4. 只有确认需要时才做高成本细分

Gregg 的 off-CPU 文档特别提醒：调度事件可能达到每秒数百万次；把每个事件直接写到用户态会产生巨大开销和反馈回路。因此应优先做内核内聚合、短时间试探，再逐步延长窗口。PMU 和详细 trace 也属于需要受控使用的高成本手段。

对 JobLens 的含义是：NodeScope 的 summary 可以常开；详细 scheduler trace、block trace、lock trace、NetEvent 和 PMU 应按窗口、预算和目标作业受控开启。

来源：

- [Off-CPU Analysis: overhead and in-kernel summarizing](https://www.brendangregg.com/offcpuanalysis.html)

## 二、微架构分析对 PMU Collector 的核验

Intel 的 Top-down Microarchitecture Analysis 将 pipeline slots 分成 Retiring、Bad Speculation、Frontend Bound 和 Backend Bound 四类，再向 Memory Bound、Core Bound 等方向分解。它强调先找占比最高的主导瓶颈，避免在非主导类别上浪费优化时间。

这支持 JobPMUCollector 的存在，但也限制了它的使用方式：

1. PMU 不应成为默认常开采集器；
2. 只有 CPU profile 已确认热点、且系统级压力筛查不能解释时才启用；
3. JobLens 应返回原始计数、比例、scale 和 unsupported，而不直接返回“memory-bound”根因结论；
4. PMU 事件组、硬件型号和 multiplexing 必须由 perf/PMU 中间层处理，JobLens 只负责作业绑定、时间窗和结果传递。

来源：

- [Intel Top-down Microarchitecture Analysis Method](https://www.intel.com/content/www/us/en/docs/vtune-profiler/cookbook/2024-0/top-down-microarchitecture-analysis-method.html)
- [perf-stat(1): cgroup, system-wide, interval and top-down options](https://man7.org/linux/man-pages/man1/perf-stat.1.html)

## 三、Linux cgroup 资料对 JobScope 边界的核验

Linux cgroup v2 官方文档同时提供 `cpu.stat`、`memory.pressure`、`io.stat`、`io.pressure` 和 memory events。这些接口可以直接按作业 cgroup 读取，因此支持 JobCgroupResourceCollector：

- CPU：quota、throttled time、number of throttled periods；
- Memory：memory pressure、high/max、OOM 事件；
- I/O：按 cgroup 的 bytes、I/O 次数、延迟/节流信息（取决于内核和 controller 配置）。

这类数据与 NodeScope 的全局 PSI、设备队列和网卡压力必须分开。一个作业的 cgroup pressure 不能替代节点 pressure；节点 pressure 也不能复制到某个作业记录。

来源：

- [Linux cgroup v2 documentation](https://docs.kernel.org/admin-guide/cgroup-v2.html)

## 四、对 JobScope 采集器判断的结论

| Collector | 经典流程中的位置 | 结论 |
|---|---|---|
| JobCgroupResource | USE 的作业资源限制/节流检查 | 低成本、适合常开；优先级高 |
| JobSchedState | TSA 的 runnable / scheduling state | summary 可常开，trace 受控 |
| JobBlockIO | off-CPU / I/O 细分 | 受控开启，不能替代 NodeBlockPressure |
| JobPMU | Intel Top-down 后续微架构细分 | 仅短窗受控，必须先有 CPU hotspot |
| JobLockWait | off-CPU 的竞争假设验证 | 受控开启，不直接给根因 |
| JobNetEvent | 网络延迟和重传细分 | 仅网络型应用按需开启；NodeNetworkPressure 先常开 |
| JobFlamegraph on/off CPU | CPU Profile + Off-CPU | 受控开启，不能单独作为根因证据 |
| Node CPU/Memory/Block/Network pressure | USE 第一轮筛查 | 低成本 summary 适合常开 |

## 五、被核验后的推荐性能工程流程

```text
1. 定义问题、工作负载、阶段和成功标准
2. 读取 NodeScope USE summary：利用率、饱和度、错误
3. 读取 JobScope 常开摘要：CPU/内存/cgroup quota/基础 I/O
4. 形成两个以上竞争假设
5. 选择一个受控 profile：on/off CPU、sched、block I/O、lock、PMU 或 network
6. 检查 coverage、loss、window、binding 和 cleanup
7. 修改一个变量并做配对复验
8. 用独立 held-out workload 验证结果
9. 没有收益就回滚，不以“做过一次采集”作为结论
```

这个流程验证了当前 JobLens 的总体判断，但有两个需要收紧的地方：

- **NodeScope 应承担 USE 第一轮筛查**，不能只做展示型节点监控；必须有 utilization、saturation、errors 三组字段。
- **JobScope 需要明确“状态证据”和“原因证据”的层次**：JobSchedState、JobBlockIO、JobLockWait 和 JobNetEvent 都只能缩小假设空间，不能在 Core 里写成根因标签。

## 六、对当前实验冲刺的直接建议

真实应用 profile 校准时，不应一次实现所有 JobScope Collector。建议先使用：

1. NodeCPU/Memory/Block/Network pressure summary；
2. JobCgroupResource summary；
3. JobSchedState summary；
4. 根据初始 profile 只选择一个受控 Collector：
   - CPU/等待不清楚：scheduler trace；
   - I/O 延迟不清楚：block I/O trace；
   - CPU hotspot 不清楚：PMU；
   - off-CPU 不清楚：lock wait；
   - 网络应用异常：network event。

这样既符合经典性能工程的“先筛查、后钻取”流程，也能控制 JobLens 在共享节点上的额外开销和数据边界。
