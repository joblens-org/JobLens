# JobLens eBPF 内核兼容性审计

Linux [不保证 tracepoint ABI 稳定](https://docs.kernel.org/bpf/bpf_design_QA.html)。
[CO-RE 重定位](https://docs.kernel.org/bpf/llvm_reloc.html#co-re-relocations)在加载时修正字段位置；
它不保证字段含义、枚举值、函数签名、可挂载性或 helper 可用性。以运行内核的 BTF、
[tracefs format](https://docs.kernel.org/trace/events.html#event-formats) 和已知负载的输出为准，不按版本号放行。

| 路径 | 当前依赖与保护 | 仍需验证的边界 |
|---|---|---|
| [NewIO](../src/ebpf/job_io_new.bpf.c)、[FSMetadata](../src/ebpf/fs_metadata.bpf.c) | 具名 syscall 事件使用内核 `syscall_trace_enter.args`、`syscall_trace_exit.ret`。加载前[逐节校验](../src/collector/monitor_io_trace.cpp)目标 BTF、系统调用号、fd、flags/flag 和有符号返回槽。简单元数据入口不读参数。 | 仅接受 64 位参数槽；需要任务存储及对应 helper。缺类型、事件或权限时初始化失败。不能把 raw_syscalls 上下文用于具名事件。 |
| [fork/exit](../src/ebpf/job_pid_track.bpf.c) | fork 通过 `tp_btf/sched_process_fork` 访问父子 task 的 pid/tgid；exit 由 helper 取得当前 tid/tgid，不读事件布局。 | 要求 typed tracepoint、ring buffer；CO-RE 不适配参数重排。主线程早于其他线程退出时，当前按 leader 退出清理，不保证覆盖其余线程。 |
| [Off-CPU](../src/ebpf/job_flamegraph.bpf.c) | 通过 BTF 访问 sched_switch 的 prev_pid、next_pid、prev_state；先完成切入线程的等待，再判断切出者。读取 task 的 start_boottime、flags，采集用户栈。 | [状态判定](../include/ebpf/job_flamegraph.h)只计 S/D（1/2），不计抢占和其他状态。状态编码、栈可用性不能靠偏移重定位验证。定时采集还要求 libbpf ≥ 1.5。 |
| [Point](../src/collector/point_count_collector.cpp)、[Span](../src/ebpf/profile_span.bpf.c) | Point 校验 syscall 名与编号字段，不读取参数。函数依赖 uprobe、cookie；严格函数配对检查 x86 寄存器 sp、cs；USDT 取决于构建能力。 | [公共路径](../include/ebpf/profile_observation.h)通过 bpf_get_current_task_btf 直接读取 thread_info 的兼容模式位及进程出生时间。[运行时](../src/collector/profile_runtime.cpp)限定原生 x86-64、USER_HZ=100、CPU 数不超过 512。 |
| [FileIOSample](../src/collector/file_io_sample_collector.cpp) | 独立的固定布局，通过 [tracefs 校验](../src/collector/profile_io_trace.cpp)后才读取；object 模式额外校验 VFS fentry 原型。 | fd/ret 不在 16 或参数宽度变化时报告 unsupported；不会跟随 Monitor 的动态偏移。ring 消费要求 libbpf ≥ 1.5，用户栈另需 helper。多操作时用 attach cookie 区分共享出口；单操作或缺少 cookie helper 时使用独立出口。 |

## 回归入口

- `core.execution`：`bash tests/integration/run_execution_tests.sh build --suite observations`。覆盖 8/12 字节头、移动后的合法布局、错误宽度、符号、字段名和重复字段。
- `kernel.profile-observations`：在隔离 EL9 KVM 运行 `tests/integration/run_profile_observations_test.sh`。依次运行本机对象、编译时插入填充的对象、私有挂载空间中的错误格式、同一候选 RPM 的对象。对两个 Monitor 对象检查 CO-RE 字段依赖。日志保留对象摘要和各组结果。门禁外可用 `JOBLENS_PACKAGED_BPF_DIR` 指向从 RPM 提取的完整 bpf_obj 目录。
- `vm.kernel-attribution-condor` 和 `vm.kernel-attribution-slurm`：[真实作业](../tests/integration/test_cases/test_job_flamegraph_flow.py)核对 ON/OFF 栈、阻塞时长、邻居隔离、背压恢复与生命周期。监控器的内核 fixture 不代表这些端到端场景已通过。

候选 RPM 使用构建机的内核 BTF，加载发生在 EL9 来宾。两种真实布局可能恰好有相同的有效偏移，故另做偏移注入；注入不是另一个运行内核。新增架构、发行版或内核时应复用同一 RPM 再跑，不能只在目标机重编。
