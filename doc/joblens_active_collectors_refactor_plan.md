# JobLens 当前投入 Collector 改造计划

版本：2026-12-21

## 0. 边界

本轮只改 JobLens 的遥测和低开销汇总，不把根因分析写进 Core。TaskstatsCollector、BasicInfoCollector、PowerCollector 当前没有投入使用，本轮不修改；它们保留在矩阵中，后续重新启用时再单独评估。

Agent 负责组合证据、提出假设、选择下一步 profile、判断根因和提出优化。JobLens 负责提供带 execution identity、时间窗、质量状态和失败原因的证据。

## 1. C01 CPUMemCollector

### 缺口

- CPU、RSS、PSS、HWM、线程数没有统一的证据 schema 和窗口字段。
- 进程 HWM、当前作业 RSS/PSS、作业时序 peak 容易被误解为同一种 peak。
- PSS 降级、进程数上限和单进程读取失败缺少统一的状态字段。
- minor/major fault、进程状态、swap 状态没有进入稳定输出。
- PID baseline 与 execution 生命周期需要更严格绑定。

### 修改

- 保留一个 collector，不拆 CPU 和内存；
- 增加 schema version、observed window、execution identity；
- 增加 pss_state：observed、disabled、unsupported、skipped_process_cap、read_failed；
- 区分 process current、job current、process HWM 和 job peak over samples；
- 增加 minor fault、major fault、process state；
- execution 结束时清理 baseline，TTL 只作兜底。

### 验收和收益

PID 复用、进程退出和作业重启不产生错误 CPU delta；PSS 不可用不写零；Agent 可以分别使用 CPU、当前内存和峰值内存证据。

## 2. C05 JobFlamegraphCollector

### 缺口

- on-CPU/off-CPU 已共用实现，但 quality、stack state、loss 和 drain 状态需要统一。
- off-CPU 结果容易被误读为 I/O 或锁等待。
- ring full、pending full、locator error、stack unavailable 等状态没有统一到公共 evidence contract。
- 事件 collector 的 retire、reclaim、released/partial 边界需要明确。

### 修改

- 保持 mode=oncpu/offcpu；
- 增加 coverage_state、stack_state、loss_reason、drain_state、generation；
- off-CPU 只输出 blocked time，不在 JobLens 内解释原因；
- detach 采用停止 admission、drain ring、release links、写 released/partial；
- 将 sample_hz、min_block_us、pending_limit、record_limit 纳入 capabilities。

### 验收和收益

on/off CPU 共享同一 execution binding 和质量语义；丢样、未完成等待、栈不可用不会伪造成有效零；Agent 可以用同一接口比较运行时间和阻塞时间。

## 3. C06 PointCountCollector

### 缺口

- syscall、function、USDT 计数虽然已配置化，但 count 与 latency/根因之间的边界不够明确；
- target 缺失、未绑定、挂载失败和有效零需要区分；
- receipt 需要绑定 execution、target 和 window。

### 修改

- 保持单一 PointCountCollector；
- target 通过 kind、symbol/USDT、operation、aggregation、window 配置；
- 增加 target_state：observed、valid_zero、not_found、not_bound、partial、failed；
- 默认 summary，sample 只用于受控调试；
- 文档明确 count 只是 Agent 的假设验证证据。

### 验收和收益

已知 syscall/function/USDT workload 可以精确对账；旧 execution receipt 不能复用；Agent 能验证事件是否出现，但 JobLens 不替 Agent 判断根因。

## 4. C07 SpanWallCollector

### 缺口

- function 和 USDT span 的 target、pairing、open interval、phase coverage 需要统一；
- 源码改动后 symbol/USDT 失效不能被写成零 span；
- summary 和 sample 的职责边界需要固定。

### 修改

- 保持 mode=function/usdt；
- 增加 begin/end、thread identity、phase、open_interval、censored、coverage；
- 增加 target mapping digest 和 build identity；
- summary 默认输出 count、sum、min、max、quantile；
- mapping 失效写 failed/unknown，不写 valid zero。

### 验收和收益

span 边界和时长可对账，Agent 可以做阶段级推理，而 JobLens 只负责提供可信时间证据。

## 5. C08 FileIOSampleCollector

### 缺口

- event population、selected samples、retained records 的分母容易混淆；
- sample omission、ring drop、VFS identity 不确定性需要分开；
- fd、inode、device 和路径隐私需要统一。

### 修改

- 保持一个 collector，通过 operations、sample_every、identity_mode、tail、stack 配置；
- 分开记录 event population、selected samples、retained records；
- 统一 sampling_state、ring_state、identity_state、stack_state；
- summary 和 sample 使用相同 operation/result/error schema；
- 文件引用只输出稳定脱敏 ref。

### 验收和收益

Agent 能区分没有 I/O、没有采中、ring 丢失和身份不可解析；JobLens 不把这些情况合并成一个“低 I/O”结论。

## 6. C09 FSMetadataCollector

### 缺口

- metadata 统计和 File I/O sample 的边界不清晰；
- 文件系统类型、latency bucket、errno 和路径脱敏需要统一；
- 目前更适合周期 summary。

### 修改

- 保持 metadata summary 的原子职责；
- 配置 operation set、summary/detail、latency bucket 和 path identity；
- 输出 filesystem type、operation、count、latency distribution、errno、quality；
- 可以复用 file identity helper，但不复制 File I/O ring。

### 收益

Agent 可以把 metadata 压力和数据读写压力分开分析，默认成本较低。

## 7. C10 NewIOUsageCollector

### 缺口

- 与 FileIOSampleCollector 的 summary 字段 owner 未固定；
- 首样本、计数器 reset、作业退出和窗口语义需要显式；
- 不应在这里复制高成本 sample 逻辑。

### 修改

- 定位为低频 I/O 使用摘要；
- 保留 freq、process/file detail、read/write 配置；
- 统一 window、counter reset、unknown、job exit、file identity；
- 固定 bytes、ops、latency histogram、errors、quality。

### 收益

Agent 可以先用低成本 I/O 摘要筛查，再按需请求 File I/O capture。

## 8. C11 NetUsageCollector

### 缺口

- 当前主要是 TCP connection snapshot/TCP_INFO；
- socket 归属、连接生命周期、rate baseline 和连接重用需要统一；
- 不应把 packet/protocol event 直接混进 snapshot。

### 修改

- 保持 snapshot 原子职责；
- 增加 connection identity、window、state transition、baseline_state、unknown；
- 未来的 connect/send/recv/retrans event 另做 NetEventCollector；
- 先保证低开销 snapshot 的单位和生命周期正确。

### 收益

Agent 可以先判断网络方向，再决定是否需要更高成本的网络事件观测。

## 9. C12 GPUUsageCollector

### 缺口

- NVML snapshot 的 job/device attribution、missing reason 和窗口语义需要固定；
- GPU kernel timeline、copy engine、queue wait 不应塞入 NVML collector。

### 修改

- 保持 NVML snapshot；
- 输出 device identity、job mapping、utilization、memory、power、temperature、unsupported reason；
- CUDA/HIP timeline 留给外部 adapter；
- 明确 node snapshot 与 job attribution 的不确定性。

### 收益

Agent 能使用 GPU 遥测判断是否存在显存或设备利用率问题，但 JobLens 不生成 GPU 根因结论。

## 10. C13 JobWatcher / identity layer

### 缺口

- 不同 collector 的 execution identity 字段还不完全统一；
- job removal、execution replacement、PID reuse、member change、capture generation 需要共同 identity chain；
- desired/applied collector 状态需要与 receipt 关联。

### 修改

- 公共字段统一为 JobID、execution_id、attempt、start time、scheduler namespace、member identity、attach token、generation；
- 所有 collector 通过同一个 helper 写入；
- receipt 拒绝旧 generation、旧 execution 和错误 collector instance；
- job close 先停止 admission，再 drain，最后归档。

### 收益

消除跨作业串账和旧 receipt 复用，让 Agent 可以验证每条证据属于哪个 execution、窗口和 collector 实例。

## 11. 本轮不修改

以下 collector 明确不进入本轮代码改造：

- TaskstatsCollector；
- BasicInfoCollector；
- PowerCollector。

原因不是它们永远没有价值，而是当前没有投入使用；在当前主路径中修改它们不会提升现有 Agent profile 能力，反而会扩大字段、测试和兼容性范围。

## 12. 改造顺序

1. C13 公共 identity chain 和 evidence quality/release contract；
2. C01 CPU/内存遥测口径；
3. C05/C06/C07/C08 Agent profile 主路径；
4. C09/C10/C11 低开销周期 summary；
5. C12 GPU snapshot；
6. 后续再评估新的 scheduler、memory pressure、block I/O 等遥测 collector。

