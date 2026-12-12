---
name: dicom-research-download
description: 在217管理193、136与A800固定批准病例的多日研究影像下载、进度核验和自主故障恢复。
---

使用research-dev的`research-fetch`，维护入口为`dicom193`。证书、病例授权和策略由专用服务保管；Skill不能识别同UID木马。通道只接受已登记cohort，不接受任意URL、AE、SQL或新增病例。

若任务涉及生产代码更新，使用 `dicom193-project-maintenance` 的三台发布流程。136 当前使用 Ubuntu，研究 worker 由 211 审查签名上传后在 136 控制台启用。

## 登记与执行

从`~/ops-status/dicom-cohorts/`取真实签名cohort回执，核对project/source、精确清单、检查例数、期限和预算。申请ID、case_id与传输ID不是cohort。新清单通过research-approval-requests或`inbox211 send`登记；同一已批准清单的查询、传输、续租和恢复不再重复审批。

项目使用实际的 `project_id` 登记。若该项目尚未注册，提出开通该项目的申请并等待维护方确认来源准入。现有缓存可以在授权范围内复用，但新队列不得借用缓存所属项目的身份。217 提交的 `breast_cancer` 和 `MR_YOLO` 新清单在 [211 本机审批页](http://127.0.0.1:8789/) 确认一次。客户端确认框和投递回执只表示本地操作或收件，启动下载以真实项目和新清单对应的签名回执为准。

登记新批次时可选择 `dicom193`、`dicom136`、`dicoma800`。需要三源并行时，把病例划成互不重叠的三份，在同一登记申请中分别指定来源。三份清单各自收到签名回执后，对各自的真实 cohort ID 执行 `cohort_start`。每来源最多3个在途任务，共享中转和217接收资源。

`WAITING_FOR_SLOT` 表示原启动命令已持久入队，后台空出跟随名额后会按源补位。用 `cohort_status` 查询即可。`PARTIAL_REVIEW_REQUIRED` 且 `follow_pause=REVIEW_ONLY` 表示已发布文件的双端回执齐全，剩余异常保留待核验，该批不再占用跟随名额。异常核对完、确有原范围内的工作要恢复时，才执行 `cohort_resume`。

每份签名回执绑定来源、项目和传输方式。新直连批次从该来源交付，旧中转批次沿原回执交付。恢复时复用原cohort、grant、job和版本。

```bash
research-fetch cohort_start COHORT_ID
research-fetch cohort_status COHORT_ID
research-fetch cohort_resume COHORT_ID
research-fetch cohort_cancel COHORT_ID
```

关SSH/VS Code不停止后台下载。600秒机器租约由独立线程在原多日批准内续租；expiry/revoke仍生效。源端COMPLETE只表示发布完；217 ACCEPTED才表示整批交付校验完成。PARTIAL_REVIEW_REQUIRED或失败样本不能冒充全部完成。训练准入、患者去重、标签与几何仍另验。

## 自主恢复：不找211管理员救火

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

每来源最多3个在途任务；研究缓存96GiB，每cohort最多8个未回收病例，源端保留50GiB空闲。远端预取只预留本地元数据；导入前先绑定强ETag和ZIP实际长度，再为ZIP、完整解包/发布及其他已承诺增长预留空间。未知体积仍保守预留；真正写入前检查原授权和空间，不降低底线。当前规则取代旧文档一律要求3B后才派发的做法。

193本地源任务临时副本由每分钟定时器自动回收，覆盖已登记并真实交付的dicom193批次，新批次不另申请缓存回收权限。须同时绑定真实ACK、DELIVERED授权及manifest，任务无其他引用、文件超过30分钟，并以其普通文件属主身份删除固定UUID任务目录/ZIP；不清理未接收病例或共享原始缓存。源服务重启后内存task状态404不否定已有持久交付证明。旧wmx与新dicom-app文件分别处理。源队列空闲且8例completed待导入时，检查中转free、CACHE_BACKPRESSURE与发布/接收增长；不要重启整批、降低底线或另建cohort。

研究中间处理与源端获取/217接收分离；源任务进入终态即释放源端在途名额，但8例有限缓冲仍可产生正常背压。当前193中间处理为3线程、最多4核CPU/4GiB内存、Nice5、best-effort I/O，不再使用单核与idle磁盘调度。检查速度时对比实际ACK/字节增长、源端队列和处理阶段，不能以始终3/3作为唯一验收，也不要单纯增大预取窗口掩盖压缩/磁盘瓶颈。详项目`docs/H217_BATCH_CPU_IO_EFFICIENCY_20261112.md`。

217最多4条不同授权数据流、每grant一条；Range、SHA、fsync和文件身份验收后自动回ACK。未ACK文件不强制GC。病例数计费旁证APPROVED_CASE_SET_V1保持固定N/B与有限累计额度，不是预占整批磁盘或新增病例许可。无有效旁证时用原有限额度。

上游声明为脱敏研究文件；worker绑定真实文件版本并重建NII/NPZ/PNG/Excel白名单，但不保证排除像素烧录文字。已有有效上游约定不逐例追加人工SHA像素审查。原C-STORE接收锁、2GiB接收内存和低内存保护不由agent去除。

接收账本在新增SSD受保护目录，使用WAL/FULL；不可手动打开/删除SQLite、WAL、SHM，伪造成功或移动服务状态。新的维护与恢复细节见项目`docs/H217_DOWNLOAD_AUTORECOVERY_AND_H193_ISOLATION_20261112.md`。

## 固定多批清单

CT 20261111计划的9,728例按已冻结的来源、病例清单SHA和配置一次授权，后续分批自动登记；不包含新清单或任意API能力。登记UNCERTAIN先核对原签名回执，自动续同一登记，不能新建cohort绕过。客户端保留最多128个登记历史、同时follow最多8个，历史成功job不占用活动队列额度；不要删除旧回执或手改计数。批次成功ACK数加单列失败数等于原计划数才能推进。详`docs/H217_DOWNLOAD_CONTINUITY_20261113.md`。
