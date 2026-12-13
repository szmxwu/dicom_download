---
name: dicom-research-download
description: 在 217 用 research-pool 自动分配多源取图，提交原范围工作簿补件、查询回执、启动和恢复已批准下载。
---

在 research-dev 下使用 research-fetch。服务端检查原授权、来源、检查集合、输出格式、期限和预算。项目名用于路由，命令和 skill 均不持有签发权限。

若任务涉及生产代码更新，使用 `dicom193-project-maintenance` 的三台发布流程。136 当前使用 Ubuntu，研究 worker 由 211 审查签名上传后在 136 控制台启用。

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

## 固定来源登记与执行

从`~/ops-status/dicom-cohorts/`取真实签名cohort回执，核对project/source、精确清单、检查例数、期限和预算。申请ID、case_id与传输ID不是cohort。新清单通过research-approval-requests或`inbox211 send`登记；同一已批准清单的查询、传输、续租和恢复不再重复审批。

用实际项目登记。211 已核准的固定计划可自动分批。其它新清单须在 211 的本机审批页确认一次，未登记项目先请求来源准入。已有任务的查询、原编号传输与恢复直接执行。收件成功和模型回复不代表授权已安装。

三源可选 dicom193、dicom136、dicoma800。需固定来源并行时提交一份固定申请，按来源拆为互不重叠的检查清单，分别核对签名回执。直连批次由 217 分别接收，旧中转批次按原回执交付。用 source_status.execution 和真实 ACK 判断各来源当前吞吐。

`WAITING_FOR_SLOT` 表示原启动命令已持久入队，后台空出跟随名额后会按源补位。用 `cohort_status` 查询即可。`PARTIAL_REVIEW_REQUIRED` 且 `follow_pause=REVIEW_ONLY` 表示已发布文件的双端回执齐全，剩余异常保留待核验，该批不再占用跟随名额。异常核对完、确有原范围内的工作要恢复时，才执行 `cohort_resume`。

恢复时保留原 cohort、grant、job 和版本。启动前查状态，已有运行或跟随记录的批次无需重复启动。

```bash
research-fetch cohort_start COHORT_ID
research-fetch cohort_status COHORT_ID
research-fetch cohort_resume COHORT_ID
research-fetch cohort_cancel COHORT_ID
```

关SSH/VS Code不停止后台下载。600秒机器租约由独立线程在原多日批准内续租；expiry/revoke仍生效。源端COMPLETE只表示发布完；217 ACCEPTED才表示整批交付校验完成。PARTIAL_REVIEW_REQUIRED或失败样本不能冒充全部完成。训练准入、患者去重、标签与几何仍另验。

## 已交付检查缺少工作簿

当用户已委托修复原范围资料，按原来源的 cohort_id 处理。每次处理一个已结算的直连批次。先检查 `/srv/research/research_exports/EXPORT_ID/` 的原件和项目已有回填。缺少项目副本时，复用原交付并核对文件摘要，保留患者 ID 格式与序列关系。

```bash
research-workbook check ORIGINAL_COHORT_ID
research-workbook request ORIGINAL_COHORT_ID
research-workbook status ORIGINAL_COHORT_ID
```

- `check` 只核验。present 表示本地原件完整，excluded 表示须单独核实，missing 是有研究卷且原始交付没有 XLSX 的数量。缺件为零就结束，质控专用产物不视为缺件。
- 确有缺件且在委托范围内才执行 `request`。它扫描该来源整个原批，最多生成一批，可能重新获取整项影像。211 核原授权、原归属和剩余额度，只有原清单内确认缺件的检查能进入补件。不能借此扩大范围。命令不启动下载。
- DELIVERED_FOR_VERIFICATION 表示已投递。用 `status` 查回执，INSTALLED 时读取新 cohort_id 和 download。仅在 NOT_STARTED 时用 `research-fetch cohort_start` 启动新编号。补件按旧检查归并，不能增加样本数。
- TRY_LATER 先间隔 5 秒。PARENT_NOT_SETTLED 继续原批，SOURCE_NOT_VERIFIED 查原批来源。NO_RECEIPT_YET 等待接收，超过 5 分钟按原编号对账。历史补件、已撤销、超期、项目变化、预算不足或结果未明时报告具体原因和原编号。不会用另一个项目重新登记。
- 普通命令无需提供密码或签名。证据读取器按固定入口以下载服务账户执行，211 英文状态码保留在回执中。源端失败、已确认格式拒绝或图像缺失应按下面的恢复规则处理。

## 运行中断与恢复

```bash
research-fetch health
research-fetch recover
dicom193 repair-download COHORT_ID
```

- health含状态更新时间和独立lease_heartbeat。通信、状态或进度异常时先检查真实接收字节、ACK、阶段与健康信息。5005空闲可能是校验、发布或等待交付，不单凭RUNNING/空闲判定正常或失败。
- recover只恢复217固定research-fetch服务，队列、原批准和部分文件保留，有60秒冷却；无需输入密码，不授予通用sudo。守护进程假死另由180秒systemd看门狗自动恢复。调用后重新查原任务，不能把重启成功当成交付成功。
- 来源服务重启后，已经有来源task ID、状态变为404丢失且无本地载荷的已批准读取，由常驻服务同case自动重试，最多3次并保留历史；纯读取提交结果不明时，仅在来源无外部任务、无本地载荷时最多重试1次；未知发布等写操作和用户取消不被重放。未验证的私有传输前缀可在保留计费/记录后废弃重取，已提交/已验证产物不删除。
- 来源HTTP暂时不可达、超时或429/5xx时，原任务按5–120秒退避恢复；不因连续3次网络故障就永久失败。认证、文件版本/格式错误、本地文件系统故障分别处理，不混为网络故障。来源明确404丢失与临时断网使用不同规则。
- 来源读取重试耗尽时，从cohort_status的source_status.incidents读取message、source_failure_code和automatic_retries_used；这些是固定净化分类，不是医院原始日志。“来源未收到图像/未找到序列”仅在当前来源任务身份一致、无载荷且3次重试耗尽后自动单列失败。source状态COMPLETE_WITH_FAILURES、客户端ACCEPTED_WITH_FAILURES表示可用检查已真实交付，失败仍失败；读取outcomes和incidents告知失败数及原因，不申请隔离审批，不重复整批，不声称PACS中一定没有图像。
- repair-download只针对当前身份已批准且未过期/撤销的原cohort：续原租约、启动固定后端；只重试已确证失败、无本地载荷且未隔离的来源读取，每例最多3次。保留历史和累计计费，不清空数据库，不绕过质量审查或重放未知发布。
- 原grant/job的可恢复传输失败可用research-fetch job/manifest核对后执行research-fetch resume，不另建任务。持久队列会对暂时网络/磁盘压力退避。
- 证书、摘要、版本核验失败及撤销、到期继续执行原有拒绝规则。格式拒绝按源端 `outcomes` 和 `incidents` 核查。若失败已单列、`requires_action=false` 且调度窗口已释放，其余病例自动继续。明确需要可信复核或动作时，提交原批次、原因和证据。禁止以重登记、换名或伪造审核跳过验证。
- 临时容量/队列等待在原门槛下自动重评，不为纯等待请求批准；真正低于磁盘底线、预算不足、持续临床资源冲突或硬件/受保护配置故障必须告知具体原因和选择；不静默停整夜，不抢占临床任务、RAGFlow或模型服务。自动恢复失败时报告结果与原ID，不循环无上限重启。

## 容量、并发与交付不变量

当前缓存窗口和线程数以各来源的 source_status 为准。对照 cache.used_bytes、working_bytes、source_free_bytes 和 delivery.acknowledged 判断空间与背压，已保留的异常输入单独统计。

193本地源任务临时副本由每分钟定时器自动回收，覆盖已登记并真实交付的dicom193批次，新批次不另申请缓存回收权限。须同时绑定真实ACK、DELIVERED授权及manifest，任务无其他引用、文件超过30分钟，并以其普通文件属主身份删除固定UUID任务目录/ZIP；不清理未接收病例或共享原始缓存。源服务重启后内存task状态404不否定已有持久交付证明。旧wmx与新dicom-app文件分别处理。源队列空闲且8例completed待导入时，检查中转free、CACHE_BACKPRESSURE与发布/接收增长；不要重启整批、降低底线或另建cohort。

源端获取、发布和 217 接收分开计量。BOUNDED_CACHE_BACKPRESSURE 时先查接收字节和双端签收，确认哪一批占用窗口。临床服务及其他已批准任务保留，避免为提速而重放或取消整批。

217 按服务并发上限和每个 grant 的流限制传输。经 Range、SHA、fsync 和文件身份核验后自动签收。未签收文件保留。APPROVED_CASE_SET_V1 按例数和单例额度计费。

上游声明为脱敏研究文件；worker绑定真实文件版本并重建NII/NPZ/PNG/Excel白名单，但不保证排除像素烧录文字。已有有效上游约定不逐例追加人工SHA像素审查。原C-STORE接收锁、2GiB接收内存和低内存保护不由agent去除。

接收账本在新增SSD受保护目录，使用WAL/FULL；不可手动打开/删除SQLite、WAL、SHM，伪造成功或移动服务状态。新的维护与恢复细节见项目`docs/H217_DOWNLOAD_AUTORECOVERY_AND_H193_ISOLATION_20261112.md`。

## 固定多批清单

原有固定计划按已核准的来源、清单摘要、配置和期限自动分波。登记 UNCERTAIN 需核实原签收和状态，未决发布不重放。历史登记和活动传输分别计数，运行容量看 research-fetch health。
