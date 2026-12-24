# 变更验证与合并

## 验证顺序

1. 执行 `python -B scripts/verify_changed.py --plan` 只查看计划。范围包含相对当前 HEAD 的增删改、已暂存和未跟踪文件。
2. 运行 `python -B scripts/verify_changed.py` 做本地检查。在发布目录提交前，`scripts/ai-ship.ps1` 默认执行相同流程。新分支从已审阅的 origin/main 创建，已有分支必须在对应的发布目录中更新。只暂存完成审阅的项目文件。
3. 在推送前检查工作区、暂存内容和待推送历史。发布脚本核对候选指纹、分支名、提交树和主线保护。凭据或保护状态不可读时，停止默认发布。
4. GitHub Actions 在本次 PR 的最新修订上执行完整验收。主线必须要求下表列出的检查。出现失败时更新原 PR，之前版本的结果不能替代新版本的验收。高风险改动在 PR 说明中列出影响，由所有者对当前提交添加 `approved-high-risk` 标签。

| 必须通过的检查 | 范围 |
| --- | --- |
| unit-and-static | Java 单测、架构规则、Checkstyle、SpotBugs 和变更覆盖率下限 75% |
| integration-test | Testcontainers、分片升级、物理路由与秒杀冒烟 |
| formal-tla | 协议关联检查、所有模型及其配置 |
| frontend-build | 内容与边界检查、脚本测试、数据库迁移合约、前端测试和构建 |
| secret-scan | Gitleaks |
| high-risk-gate | 高风险文件和当前版本的所有者批准 |

## 本地选择与复用

Java 默认按改动模块、同名测试以及直接引用变化类名的测试选择，公共模块变化会检查其他模块中的引用。没有匹配测试时只编译相应模块与测试。集成用例由云端执行。本地定向 Maven 使用离线依赖且不生成 JaCoCo 报告。反射、配置、传递依赖和跨服务行为仍需全量 CI 覆盖。

前端变化执行类型检查和现有 Node 测试。脚本、迁移及压测驱动按文件选择对应测试。工作树内容、协议映射、容器边界及校验工具自身的测试每次执行。其余检查只复用相同提交、源文件内容、命令和运行环境指纹下的成功结果。Java 必须产生新的、包含实际通过用例的 Surefire 报告。只在忽略目录 `target/change-verification` 保留最近 32 份定向检查凭据。依赖缓存被手工替换或调试时使用 `--fresh` 强制执行。云端不会读取这些凭据。

需要完整离线复现时运行 `scripts/verify-all.ps1` 或 `bash scripts/verify-all.sh`，发布时也可以显式指定 `-FullLocal`。本机容器仍需明确授权。仅预览和验证不会提交、推送或合并。默认创建草稿 PR 或更新已有 PR，并在推送前取消已有的自动合并请求。兼容旧参数 `-NoAutoMerge`。只有所有者明确授权合并该版本后，才可以使用 `-AutoMerge` 请求按已验证的提交进行 squash 合并。两个参数互斥。
