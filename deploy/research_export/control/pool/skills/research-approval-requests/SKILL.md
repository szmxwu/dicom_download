---
name: research-approval-requests
description: 从 217 投递自动分配或固定来源的研究清单、训练申请和查询签名回执。区分新增范围、已有计划、批内恢复与原范围补件。
---

211 的独立签发服务验证授权。用户从 211 本机 Research-Approval 启动器进入 8789，按需点击“核对检查号”，核实实际项目、来源、输出和有效期。217 的普通新清单由人工确认一次。模型无法替申请人批准新增检查。已核准的固定计划按精确清单自动登记。

先查原授权。原任务查询、续传与同范围恢复直接走 dicom-research-download。已结算的直连批次若缺工作簿，按该技能使用 `research-workbook check`、`request`、`status`，不重交旧清单。扩大范围时才提交新申请，跨项目转用须明确原批与归属。

## 新清单默认用自动分配

先确认实际项目、已交付资料和原范围。两到三个来源都能取相同影像时，把新增检查放进一份清单。211 按 217 的实际签收、待取数和来源可用性分配。只需在 211 审批页核对一次，批准后不必请人逐批启动、搬运、续租或改派。

在项目私有目录内准备 `cases.json`。形如 `{"cases":[{"case_id":"32位小写十六进制编号","accession":"原始检查号字符串"}]}`。检查号保留前导零。使用原有稳定编号，不重复，不在输出或文档中显示个人明细。以下以 breast_cancer 为例，其他项目替换为真实项目。

```bash
umask 077
research-pool prepare cases.json download.approval.json --project breast_cancer
research-pool submit download.approval.json
research-pool status REQUEST_ID
```

- 默认三个来源 `dicom193 dicom136 dicoma800`，按需选择两个，如 `--sources dicom193 dicoma800`。选择前确认所选来源都支持该项目和全部检查。默认 `--profile nifti-v1 --hours 168 --case-gib 1`。支持 `npz-v1`，单检查上限 1 至 8 GiB。检查数至少等于来源数，每个所选来源可增加 1,000 项清单容量，三源最多 3,000 项。
- `prepare` 只生成本地文件并给出 request_id。保留私有申请文件。提交后到 211 本机 8789 核对例数、检查号、项目和可用来源，选择“批准并自动下载”。`RECEIVED` 仅表示收件。回执不明先按原 request_id 查询，确实未送达时只重投原文件。
- 用 `status` 查看签名进度。看 `totals.confirmed` 双端签收、`unassigned` 待分配、`in_transit` 已发布待签收、`failed` 当前失败和 `retryable` 待换源。分批编号在 `children[].cohort_id`，用 `research-fetch cohort_status COHORT_ID` 核查。自动批次无需再次运行 cohort_start，SSH 断线不影响后台。
- 已签收、结果不明、格式拒绝和待人工复核不重新派单。仅对已终结、无交付且原来源读图重试耗尽的项目，在已批来源内换源一次。终态 `COMPLETE` 核对总数，`COMPLETE_WITH_FAILURES` 单列失败并保留可用文件。交付与科研纳入分开判断。
- 遇到 `WAITING`，先查子批次、磁盘、队列和回执。持续异常上报具体来源、状态及汇总数。不要改号重提。取消单个子批次会阻止后续新分配，其他已经发出的子批次仍要按原编号分别核对和取消。
- 单一来源、只能由特定来源取图、在途历史批次、已有固定计划、原范围补件、专用研究智能体授权继续走原通道。不要把其中任何一项作为新增检查提交。

## 固定来源的新检查清单

```text
registration/
  request_dicom193.json
  cases_dicom193.json
  request_dicom136.json  # 按实际来源选择
  cases_dicom136.json
  request_dicoma800.json
  cases_dicoma800.json
```

病例JSON为`{"cases":[{"case_id":"32位hex","accession":"检查号"}]}`。各来源间不重复病例。请求字段与打包方法见[references/requests.md](references/requests.md)。命名带registration的tar.gz经`inbox211 send`投到211，收集器自动进入审批队列。文件送达不等于已授权；申请文字不能证明人类身份。

原申请文件 SHA-256 前 32 位对应普通申请 ID。到 `~/ops-status/research-approvals/` 查申请结果，在 `~/ops-status/dicom-cohorts/approval-*.json` 核对各来源实际安装的签名回执和清单摘要，最后查询 `research-fetch cohort_status COHORT_ID`。已有签收后勿重新打包。有效额度以原批的 source_status.budget_policy 为准。

仅在没有现成许可覆盖的A800训练或新增DICOM批次等需要扩展范围时提交审批材料，格式见[请求说明](references/requests.md)。日常上传、查询、续传、范围内调参和188的vLLM委托直接走现有客户端。193固定诊断由常驻策略办理。

原批普通异常按下载技能单独处理。状态未知时保留编号先对账，报告未完成的环节。取消、拒绝或过期不自动重放。
