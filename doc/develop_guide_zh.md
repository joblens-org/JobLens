# 开发协作规范

## 1. 分支结构说明

### 1.1 核心分支
- **main**: 生产稳定分支
  - 维护稳定版本，已发布版本由 `ver-X.Y.Z` 标签标识
  - 只接收同一仓库的 `develop` 提交的合并请求（PR）
  - 受保护分支，禁止直接推送
  - 触发 GitHub Actions CI/CD 工作流进行生产验证

- **develop**: 开发与集成分支
  - 日常开发集成分支
  - 所有功能开发完成后合并至此
  - 受保护分支，禁止直接推送
  - 触发 GitHub Actions CI/CD 工作流进行开发/测试验证

两条分支均要求经 PR 合并，且至少一名审查者批准。新变更使旧批准失效。

### 1.2 临时分支
- **feature/\***: 功能分支
  - 格式：`feature/功能名称-日期` 或 `feature/issue编号-简短描述`
  - 示例：`feature/user-auth-20231015` 或 `feature/#123-add-login`
  - 从`develop`分支创建
  - 开发完成后合并回`develop`
  - **不触发自动部署**

- **hotfix/\***: 紧急修复分支
  - 格式：`hotfix/问题描述-日期`
  - 示例：`hotfix/fix-crash-20231015`
  - 从`main`分支创建
  - 修复先合入 `develop`，再随 `develop` 合入 `main`
  - **不触发自动部署**

## 2. 开发流程

### 2.1 功能开发流程
```
1. 从develop创建功能分支
   git checkout develop
   git pull origin develop
   git checkout -b feature/your-feature-name

2. 在功能分支上开发
   # 进行开发工作，多次提交

3. 推送到远程仓库
   git push origin feature/your-feature-name

4. 创建合并请求（Pull Request）
   - 目标分支：develop
   - 添加描述和审查者
   - 等待CI检查通过

5. 代码审查和合并
   - 至少1人审查通过
   - 解决冲突（如有）
   - 合并到develop分支
```

### 2.2 热修复流程
```
1. 从main创建热修复分支
   git checkout main
   git pull origin main
   git checkout -b hotfix/issue-description

2. 进行修复和测试
   # 修复问题并充分测试

3. 发起 hotfix 到 develop 的合并请求
   - 审查和必需检查通过后合并

4. 将 develop 合入 main
   - 另开一个同仓 develop 到 main 的合并请求
   - 审查 develop 到 main 的完整差异，等待必需检查通过
```

## 3. 提交规范

### 3.1 提交信息格式
```
类型(范围): 描述

正文（可选）

脚注（可选）
```

### 3.2 类型说明
- `feat`: 新功能
- `fix`: 修复bug
- `docs`: 文档更新
- `style`: 代码格式调整（不影响功能）
- `refactor`: 重构代码
- `test`: 测试相关
- `chore`: 构建过程或辅助工具变更

### 3.3 示例
```
feat(auth): 添加用户登录功能

- 实现JWT token认证
- 添加用户登录接口
- 更新相关文档

Closes #123
```

## 4. 合并请求（PR）规范

### 4.1 PR标题格式
```
[类型] 简要描述
```
示例：`[Feature] 添加用户管理系统`

### 4.2 PR描述模板
```markdown
## 变更说明
简要描述本次变更的内容

## 相关Issue
关联的问题编号：#123

## 测试说明
- [ ] 单元测试通过
- [ ] 集成测试通过
- [ ] 手动测试步骤...

## 检查清单
- [ ] 代码已自检
- [ ] 文档已更新
- [ ] 无编译警告
- [ ] 遵循代码规范

## 截图（如适用）
```

## 5. 稳定版本发布

1. 从 `develop` 建分支，更新 `CMakeLists.txt` 中的项目版本，在 `CHANGELOG.md` 添加对应的 `## vX.Y.Z (YYYY-MM-DD)` 段落并以 `---` 结束。通过 PR 合入 `develop`。
2. 核对实际合并候选，等待适用的 CI 和 develop 门禁通过。稳定分支上尚未同步的修复应先并入开发线。
3. 仅从同仓 `develop` 向 `main` 提交发布 PR。审查完整发布差异，等待检查通过后用合并提交保留两条分支的历史。
4. 核对合并后的 `main` 代码树与审查过的版本一致，再在该提交上推送新标签 `ver-X.Y.Z`。不移动已发布标签。
5. 标签触发 Release 工作流。核验发布的 RPM、TGZ 及 `SHA256SUMS.txt`。分支 CI 和版本发布均不会自动向生产主机安装软件。

## 6. C++开发注意事项

### 6.1 代码规范
- 遵循项目代码规范（如有）
- 使用`clang-format`统一格式
- 禁止提交编译警告

### 6.2 编译检查
```bash
# 本地预提交检查
mkdir build && cd build
cmake .. -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
ninja
cpack -G TGZ  # 最小打包验证
```

### 6.3 依赖管理
- 更新依赖时在PR中说明
- 重大版本变更需单独评估

## 7. 冲突解决

### 7.1 基本原则
- 及时合并上游变更
- 小步提交，减少冲突
- 解决冲突后充分测试

### 7.2 解决步骤
```bash
# 1. 拉取最新代码
git fetch origin
git rebase origin/develop

# 2. 解决冲突
# 编辑冲突文件...

# 3. 继续rebase
git add .
git rebase --continue

# 4. 强制推送（功能分支）
git push origin feature/xxx --force-with-lease
```

## 8. 紧急情况处理

### 8.1 生产问题
1. 立即创建`hotfix`分支
2. 优先修复问题
3. 遵循热修复流程
4. 事后分析根本原因

### 8.2 CI/CD故障
1. 检查流水线日志
2. 回滚有问题的提交
3. 修复构建脚本
4. 重新触发部署

## 9. 最佳实践

### 9.1 分支管理
- 及时删除已合并的分支
- 保持分支生命周期短
- 避免在临时分支堆积大量变更

### 9.2 提交策略
- 原子提交（一次提交一个完整变更）
- 有意义的提交信息
- 频繁提交，定期推送

### 9.3 代码审查
- 认真对待审查意见
- 审查他人代码要仔细
- 使用 GitHub Pull Request 审查评论进行讨论

---

## 版本记录

| 版本 | 日期 | 说明 | 更新人 |
|------|------|------|--------|
| 1.0 | 2026-01-27 | 初始版本 | wzycc |

---

**注意**: 本规范为团队协作基础，特殊情况下可灵活调整，但需团队讨论同意。如有疑问，请及时咨询技术负责人。
# develop PR 测试门禁

每个功能 PR 请列明新增行为、不得回归的既有保证、覆盖它们的业务函数/模块/VM 测试，以及命中的专项和对应实际合并候选 SHA 的证据。唯一清单与扩展方法见 `tests/gate/catalog.yaml` 和 `tests/integration/README.md`；删除或削弱断言时说明替代保证并接受评审。

PR 页面按 workflow / job 显示为 `JobLens / develop-gate`；GitHub check-run 名称和保护规则 context 为 `develop-gate`，来源是 `github-actions` app。GitHub check-run 的 `head_sha` 是 PR head，计划和证据绑定的则是实际 merge candidate SHA。当前尚未设为必需检查；启用前须先对隔离环境中的真实合并候选完成验收，再获管理员批准。离线 fixture、仅构建成功或 skipped/neutral 均不能代替验收。
