# 211 三源 Web 发布审批与回执

## 当前版本

2026-12-23，217 提交 commit 6d0523797455a7735f3fc1d386789136c737116e 的三份 Web 发布申请。原收件器只接收注册归档和 typed approval.json，未处理这三份普通发布请求，故 8789 无按钮。三端发布使用同一冻结源码。193/A800 归档 SHA 为 b3537efb5bec4c007d4dbf062f0d6bb8624cd52611e14de4d9f2136a1af6174a，136 使用其专用包 0d39f139fcd5dbee4ca9772010bd60512423513aa34c94667c3d01ba37123b19。74 个运行文件重叠内容一致；193 和 A800 实际变化限 7 个文件，未动独立研究 worker。217 报告 1178 项测试通过，211 再对冻结候选运行 MR semantics、MR stacks、series filter 共 319 项，全部通过。

8789 新增“更新三台影像下载服务器”，对同版本只需一次人工批准。用户已批准当前申请。首次任务提交因核心服务不可写的新状态路径受阻，已迁至现有受保护的 collector 状态目录，原人工批准经台账校验恢复，无第二次授权或重复生产发布。三端完成 APPLIED、5005 HTTP 200、并发槽位 3。193 和 A800 74 个运行文件再次逐项核对一致；136 签名部署状态确认 APPLIED。217 已实际领取签名 grant 及三端结果。真实新检查的临床和几何正确性由项目后续核验。

## 后续使用

217 仍使用已安装的 dicom193 stage、dicom136-release pack 和 inbox211。一次统一 Web-only 发布使用同一冻结源，提交如下五件材料。C 为完整 40 位源码提交标识，S 为前 8 位。原文件名加 inbox211 固定传输 ID 后由 211 自动识别。

- dicom193-web-release-request-S.json，schema 为 dicom193-web-signature-request-v1，target 192.0.0.193，component web，release、baseline_sha256、manifest_sha256 来自实际 stage/inspect。
- a800-web-release-request-S.json，schema 为 a800-dicom-web-release-request-v1，target 172.21.0.27，component web，release 和 bundle_sha256 等于 193 的冻结完整包 SHA，bundle_name 为实际投递归档名。
- dicom136-web-release-request-S.json，schema 为 dicom136-web-release-request-v1，target 172.17.250.136，component web，bundle_name、bundle_sha256、expected_release_sha256 来自 136 专用 Web 包。
- 与 193 冻结归档逐字节一致的 A800 完整包。
- 136 专用 Web 包，从同一源使用原 pack 命令生成。

三份 JSON 共同包含 source_commit、source_manifest_sha256、purpose（短语数组）、tests（passed、failed 等）、component_changes。component_changes.code 必须列出实际变化的运行文件，research_worker_changed=false。禁止编造基线、通过候选传递命令或指定任意目标。自动入口只允许既有 Web Python/标签 JSON 配置的精确变化；依赖、额外运行文件、系统配置、凭据及研究 worker 的变更必须走相应可信维护通道。

正常情况下 211 收件后核验三份请求、签名候选描述、两个归档及现役基线，登记同一个待办。用户在 8789 批准后，后台依次执行 193 签名固定版本发布、A800 定点 Web 文件替换与健康核对、136 签名 Web 发布。繁忙时保留同一任务，等待队列和待导入结果排空；状态显示等待或失败，禁止默认重复签发或重启。217 不需要自行部署已经 APPLIED 的版本。

领取名称：
- dicom-web-release-progress-S.json
- dicom193-grant.json 或 dicom193-grant-S.json
- dicom193-web-release-result-S.json
- a800-web-release-result-S.json
- dicom136-web-release-result-S.json

以各服务器结果 APPLIED 为完成标准，审批已接受或 STAGED 不代表生产成功。若投递回执 dicom-web-release-intake-S.json 返回 NEEDS_REVIEW，说明范围、包或基线未通过校验，按具体原因修订候选。发布状态由 8789 的相同卡片更新。若页面会话失效，使用原 Research-Approval.cmd。

## 实现和边界

211 控制器增量及固定模块保存在 deploy/project_ops/h211_web_release/。根目录状态为 /var/lib/research-approval/collector/dicom-web-releases，根保护的冻结计划以内容 SHA-256 为主键。collector 用固定的系统服务准备候选，保持原 ProtectHome 与权限；执行器不读取申请中的命令，只调用既有固定发布器及 A800 受限到 Web 文件和精确容器的可信维护程序。审批要求 human_web 或可信 root，模型不能自己批准。没有开放 217 管理员权限，没有把签名密钥或生产配置交给 217。原审批及每台服务器执行记录与公开回执分别保存。
