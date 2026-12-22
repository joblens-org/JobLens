# 新增 JobScope / NodeScope Collector 第一波实现计划

版本：2026-12-22

## 目标

为真实应用 profile 校准提供两层最小闭环：

- JobScope：作业自己的调度摘要、cgroup 资源状态和受控 Block I/O 证据；
- NodeScope：节点 CPU、内存、块设备、网络压力摘要。

JobLens 只输出遥测和低开销汇总，不写根因标签，不把 NodeScope 数据复制到 JobScope，也不返回其他作业的身份信息。

## 第一波任务

### Task A：JobScope 常态摘要

实现：

- `JobSchedStateCollector`：summary 模式，读取目标作业成员的调度统计；
- `JobCgroupResourceCollector`：读取目标 execution cgroup 的 CPU、memory、I/O 资源状态；
- 仅输出目标 `JobID + execution_id`，无法绑定时输出 unsupported/unobserved；
- 添加最小回归测试和配置文档。

### Task B：NodeScope 常态压力

实现四个独立 `IPeriodicSystemCollector`：

- `NodeCPUPressureCollector`；
- `NodeMemoryPressureCollector`；
- `NodeBlockPressureCollector`；
- `NodeNetworkPressureCollector`。

输出只包含 `scope=node`、node/boot identity、时间窗、质量字段和节点/设备聚合指标；禁止 PID、UID、JobID、execution_id、cgroup path、socket endpoint。

### Task C：JobScope 受控 Block I/O

实现：

- `JobBlockIOCollector`，以 execution/cgroup 过滤 block issue/complete；
- 输出设备、方向、bytes、延迟 histogram、错误和 loss；
- 不输出其他作业的事件、PID 或原始 cgroup 路径；
- 添加 capture 配置和最小真值测试。

## 第二波（第一波验收后）

- `JobLockWaitCollector`；
- `JobPMUCollector`；
- `JobNetEventCollector`；
- `NodeSchedTraceCollector`；
- `NodeBlockIOTraceCollector`；
- `NodeMemoryTraceCollector`；
- `NodePMUCollector`；
- `NodeLockPressureCollector`；
- `NodeNetEventCollector`。

## 全局约束

- 不修改 C13 identity layer；沿用现有 Job 字段和 CollectorScope/Trigger 接口。
- 不修改 Taskstats、BasicInfo、Power。
- 不实现根因分析、自动瓶颈分类或 Agent 决策。
- 子代理不提交、不推送、不派发其他代理；只修改任务指定文件。
- NodeScope 记录绝不包含其他作业信息。
- 先写测试或真值夹具，再实现最小采集逻辑；测试失败不得放宽断言。
