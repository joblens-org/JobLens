# 预设 YAML Schema 定义

> 集成测试预设文件的 YAML schema 文档。`run_preset.py` 使用此 schema 验证预设文件。

## 一、总体结构

```yaml
# ── 必填顶层字段 ──
name: <string>              # 预设名称，见 §2
topology: <map>             # 节点拓扑定义，见 §3
network: <map>              # 网络配置，见 §4
schedulers: <map>           # 调度器配置，见 §5
joblens: <map>              # JobLens 配置，见 §6
tests: <map>                # 测试配置，见 §7
```

未出现在上表中的任何顶层字段（如 `box_version`、`description` 等）为可选字段，**不做校验**。

## 二、`name` — 预设名称

| 属性 | 值 |
|------|-----|
| **类型** | `string` |
| **必填** | 是 |
| **格式** | `^[a-z][a-z0-9_-]*$`（小写字母开头，仅小写字母、数字、连字符、下划线） |

**校验规则**：
- 非空字符串
- 必须以小写字母开头
- 仅含小写字母 `[a-z]`、数字 `[0-9]`、连字符 `-`、下划线 `_`
- 不含大写字母、空格、中文、特殊符号

**示例**：
```yaml
name: alm9-default          # ✅ 合法
name: my_preset-v2          # ✅ 合法
name: Bad Preset!           # ❌ 含空格和特殊符号
name: 中文预设               # ❌ 含中文
```

## 三、`topology` — 节点拓扑

| 属性 | 值 |
|------|-----|
| **类型** | `map` |
| **必填** | 是 |

**校验规则**：
- 必须包含 `controller` 节点
- 必须包含 `worker` 节点
- 每个节点 key 必须匹配 `^[a-z0-9_-]+$`（纯小写）
- 每个节点为 object（可空或包含可选属性如 `box`/`hostname`/`ip`/`cpus`/`memory`）
- 节点属性不做校验（可选字段）

**示例**：
```yaml
topology:
  controller:               # ✅ 合法
    box: almalinux/9
    hostname: controller
    ip: 192.168.56.10
    cpus: 2
    memory: 2048
  worker:                   # ✅ 合法
    box: almalinux/9
    hostname: worker
    ip: 192.168.56.20
    cpus: 2
    memory: 3072
```

**错误示例**：
```yaml
topology:
  Controller: {}            # ❌ key 含大写 (必须是 controller)
  worker: {}
# ── 缺少 worker 节点 ──

topology:
  controller: {}
  worker@node: {}           # ❌ key 含 @ 非法字符
```

## 四、`network` — 网络配置

| 属性 | 值 |
|------|-----|
| **类型** | `map` |
| **必填** | 是 |

### 4.1 `network.subnet`

| 属性 | 值 |
|------|-----|
| **类型** | `string` |
| **必填** | 是 |
| **格式** | 合法 IPv4 CIDR（如 `192.168.56.0/24`） |

**校验规则**：
- 必须是 `x.x.x.x/n` 格式
- IP 部分每段为 0–255
- 子网掩码为 0–32

**示例**：
```yaml
network:
  subnet: 192.168.56.0/24   # ✅ 合法
```

**错误示例**：
```yaml
network:
  subnet: not-a-cidr        # ❌ 不是 CIDR 格式
  subnet: 192.168.56.0/33   # ❌ 子网掩码超出范围
  subnet: 999.999.999.0/24  # ❌ IP 段超出范围
```

### 4.2 其他 `network` 字段

`network` 下未列出的字段（如 `gateway`、`dns` 等）为可选字段，**不做校验**。

## 五、`schedulers` — 调度器配置

| 属性 | 值 |
|------|-----|
| **类型** | `map` |
| **必填** | 是 |

### 5.1 `schedulers.htcondor`

| 属性 | 值 |
|------|-----|
| **类型** | `map` |
| **必填** | 是 |

| 子字段 | 类型 | 必填 | 说明 |
|--------|------|------|------|
| `enabled` | `boolean` | 是 | 是否启用 HTCondor |

### 5.2 `schedulers.slurm`

| 属性 | 值 |
|------|-----|
| **类型** | `map` |
| **必填** | 是 |

| 子字段 | 类型 | 必填 | 说明 |
|--------|------|------|------|
| `enabled` | `boolean` | 是 | 是否启用 Slurm |
| `oversubscribe` | `integer` | 否 | 一次性测试 VM 的 debug 分区共享数；仅允许 `2`，省略则保持默认；提交作业时还须显式 `--oversubscribe` |

**校验规则**：
- `schedulers.htcondor.enabled` 必须是 `true` 或 `false`
- `schedulers.slurm.enabled` 必须是 `true` 或 `false`
- `schedulers.slurm.oversubscribe` 如出现必须是整数 `2`，不能是布尔值或字符串，且 Slurm 必须启用
- 任一 `enabled` 为 `true` 即表示启用该调度器

**示例**：
```yaml
schedulers:
  htcondor:
    enabled: true           # ✅ 合法
  slurm:
    enabled: false          # ✅ 合法
```

**错误示例**：
```yaml
schedulers:
  htcondor:
    enabled: "yes"          # ❌ 不是 boolean
  slurm:
    enabled: 1              # ❌ 不是 boolean
```

## 六、`joblens` — JobLens 配置

| 属性 | 值 |
|------|-----|
| **类型** | `map` |
| **必填** | 是 |

### 6.1 `joblens.core_config`

| 属性 | 值 |
|------|-----|
| **类型** | `string` |
| **必填** | 是 |
| **格式** | 有效文件路径（引用路径，不作存在性检查） |

### 6.2 `joblens.trigger_config`

| 属性 | 值 |
|------|-----|
| **类型** | `string` |
| **必填** | 是 |
| **格式** | 有效文件路径（引用路径，不作存在性检查） |

**校验规则**：
- 必须是字符串类型
- 非空字符串
- 路径格式不作强制要求（接受相对路径和绝对路径）

### 6.3 `joblens.mode` 与历史基线

`mode` 省略时为 `install`。`upgrade` 仅能配合 `--gate --report-dir`
运行，禁止保留或复用 VM；普通 `--match` 只选择 install 模式（严格模式
可选择升级 preset）。升级配置还须提供 `baseline_tag`、`baseline_rpm` 与
`baseline_sha256`：tag 格式须为 `ver-X.Y.Z`，资产名必须为对应版本的
`joblens-X.Y.Z-el9.x86_64.rpm`，摘要须为 64 位小写十六进制。版本控制、
评审过的 preset 中的摘要是信任根；新增基线只需新增同形 preset 和清单项。
旧包存于 `rpms/baseline/`，既有文件摘要不匹配
直接失败；不存在时从本仓库固定 Release URL 获取并验证。host 在启动 VM 前
验证，guest 安装前重新验证。候选 RPM 同样要求唯一文件与候选 SHA。

controller 是不替换配置或数据库的原样新装对照，worker 专供旧库升级和
回滚；两条结果独立记录、任一失败整个 case 失败。隔离 VM 的常规初始化会
设置 SELinux permissive 并准备 EPEL，worker 才为测试夹具显式准备输出目录。
原样新装不得预建该目录；如失败，另测准备目录后的原配置并继续升级链路，
但原样新装红项仍阻断。

**示例**：
```yaml
joblens:
  core_config: /vagrant/rpms/joblens-core-config.yaml    # ✅ 合法
  trigger_config: /vagrant/rpms/joblens-trigger-config.yaml # ✅ 合法
```

**错误示例**：
```yaml
joblens:
  core_config:                                            # ❌ 空值
  core_config: 12345                                     # ❌ 不是字符串
```

## 七、`tests` — 测试配置

| 属性 | 值 |
|------|-----|
| **类型** | `map` |
| **必填** | 是 |

### 7.1 `tests.pytest_files`

| 属性 | 值 |
|------|-----|
| **类型** | `list[string]` |
| **必填** | 是 |
| **说明** | pytest 测试文件列表 |

**校验规则**：
- 必须是列表类型（YAML `- ` 项）
- 非空列表（至少 1 个元素）
- 每个元素为字符串类型

**示例**：
```yaml
tests:
  pytest_files:
    - test_cases/test_01_health.py
    - test_cases/test_02_htcondor_discovery.py
    - test_cases/test_03_slurm_discovery.py
```


**错误示例**：
```yaml
tests:
  pytest_files: []          # ❌ 空列表
  pytest_files:             # ❌ 缺失
```

### 7.2 `tests.required_cases` — 严格门禁必跑节点

普通诊断模式可省略；`--gate` 必须提供非空、无重复的列表，元素为本仓库
`tests/integration/test_cases/test_*.py::test_*` 的精确 pytest node ID。参数化用例
必须显式写出参数 ID。文件必须存在且不能通过符号链接越出 `test_cases/`。

```yaml
tests:
  pytest_files: [test_cases/test_example.py]  # 普通模式选择器
  required_cases:
    - test_cases/test_example.py::test_scenario[condor]
    - test_cases/test_example.py::test_scenario[slurm]
```

示例仅说明协议，不是已验收的 VM 场景。现有三个 preset 尚无 `required_cases`，
不得以这些未就绪 preset 的普通运行结果替代严格门禁。

```bash
python3 tests/integration/run_preset.py alm9-default --gate --report-dir /path/to/reports
```

每个 preset 在 `<report-dir>/<preset>/` 下留下 `pytest.log`、`junit.xml`、
`verdict.json`；失败发生在 pytest 之前时不会伪造 JUnit。严格模式不使用
`pytest_args` / `pytest_files`，以参数数组传入精确节点、启用 `xfail_strict`，
并额外拒绝单个 marker 设置 `strict=False` 的 XPASS。pytest 必须成功退出且
新生成的 JUnit 只能包含所要求的唯一、全部通过的节点。缺失、跳过、失败、
错误、超时或预检失败均拒绝。`DRY_RUN`、复用 VM 的选项和 `KEEP_VMS=1`
不能用于严格模式；每个 preset 使用临时 Vagrant 状态和私有 SSH 配置。

`verdict.json` 含 preset、结果、必跑节点与通过结果、失败阶段/原因，以及
可选环境变量 `JOBLENS_GATE_CANDIDATE_SHA`（40 位十六进制）和
`JOBLENS_GATE_RPM_SHA256`（64 位十六进制）的值；未提供为 null。M0 只记录这些值，
不验证它们是否来自实际候选或安装的制品，制品溯源由 M3 负责。
`--match` 为各 preset 独立输出，任一失败则整体非零。普通模式可使用
`--report-dir` 分开保存日志与 CI JUnit，但不产生严格 verdict。CI 普通模式要求
新鲜 JUnit 中至少一个测试实际通过，允许其他可选测试跳过；仅收集、全部跳过、
无报告、失败或错误均不通过。普通诊断输出和严格输出均在发布前脱敏。

严格模式在启动 VM 前将 Vagrantfile 所需拓扑变量以 JSON 保存于本次私有状态；
销毁失败时将该路径交给 workflow 定向重试，重试使用白名单数据而非 `source`/`eval`。
重试成功也不覆盖本次已记录的失败。真实环境仍需验证 Vagrant provider 和 KVM。

## 八、错误消息格式

校验失败时，`run_preset.sh` 输出以下格式的错误消息到 stderr：

```
ERROR: <field_path>: <具体错误描述>
```

示例：
```
ERROR: name: invalid characters '!' at position 8 (allowed: ^[a-z][a-z0-9_-]*$)
ERROR: topology: missing required key 'controller'
ERROR: network.subnet: invalid CIDR format 'not-a-cidr'
ERROR: schedulers.htcondor.enabled: expected boolean, got string 'yes'
```

## 九、完整示例

最小有效预设文件：

```yaml
name: alm9-default
topology:
  controller:
    box: almalinux/9
    hostname: controller
    ip: 192.168.56.10
    cpus: 2
    memory: 2048
  worker:
    box: almalinux/9
    hostname: worker
    ip: 192.168.56.20
    cpus: 2
    memory: 3072
network:
  subnet: 192.168.56.0/24
schedulers:
  htcondor:
    enabled: true
  slurm:
    enabled: true
joblens:
  core_config: /vagrant/rpms/joblens-core-config.yaml
  trigger_config: /vagrant/rpms/joblens-trigger-config.yaml
tests:
  pytest_files:
    - test_cases/test_01_health.py
    - test_cases/test_02_htcondor_discovery.py
```

## 十、校验流程

```
run_preset.sh validate_preset <yaml_file>
    │
    ├─ 1. 读取 YAML 文件
    ├─ 2. 逐行解析为嵌套 dict（python3 stdlib，无外部库）
    ├─ 3. 对以下字段逐项校验：
    │   ├─ name: 字符串 + 字符白名单
    │   ├─ topology: map + controller/worker 节点 + key 格式
    │   ├─ network.subnet: CIDR 合法性
    │   ├─ schedulers.{htcondor,slurm}.enabled: boolean
    │   ├─ joblens.{core_config,trigger_config}: 非空字符串
    │   └─ tests.pytest_files: 非空列表
    ├─ 4. 任一校验失败 → stderr 输出具体字段 + exit 1
    └─ 5. 全部通过 → exit 0
```
