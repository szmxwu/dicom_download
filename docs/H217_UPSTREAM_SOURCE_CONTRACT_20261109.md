# 已脱敏上游来源契约与开批前审批

2026-11-09：用户明确以193/136上游交付研究影像已经脱敏、清单已人工处理为工作前提，要求按开批前的来源/病例范围/期限/预算审批正常推进，不能每例再等待211强agent手写像素review。此路径不声称做过OCR或独立逐像素隐私审核。

## Root契约

研究worker root配置可增加`source_contracts`，值为绝对JSON文件路径，例如`/etc/research-cohort/source-contracts.json`。文件与父目录必须root拥有、不可由组/其他用户写；禁止链接/多硬链接。217控制请求不能提交或覆盖此字段。未配置或cohort不匹配时，原人工SHA绑定review行为不变。

```json
{
  "version": 1,
  "contracts": [{
    "version": 1,
    "contract_id": "11111111111111111111111111111111",
    "basis": "USER_DECLARED_DEIDENTIFIED_UPSTREAM",
    "source_id": "dicom193",
    "profile": "nifti-v1",
    "project_id": "CT_YOLO",
    "not_before": 1794182400,
    "expires_at": 1825718400,
    "cohorts": [{"cohort_id": "22222222222222222222222222222222", "spec_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}],
    "formats": [".nii", ".nii.gz", ".npz", ".png", ".xlsx"]
  }]
}
```

示例ID/SHA只是结构，不可作为真实授权。契约期限最多366天，单cohort仍受原7/14天批准约束。必须精确匹配project/source/profile/cohort及不可变完整spec SHA；没有通配符、任意URL或额外字段。Root可原子更新cohort绑定列表，无需每次重启worker；生效契约摘要只纳入当前cohort的绑定，添加其他批次不打断当前合法发布。

撤销可移除当前cohort绑定（最后一项时移除整个契约）或移除契约；过期同样停止新发布。准备、最终发布rename前和发放新grant前重新核对契约；已发布子批仍按其原grant/父cohort期限与撤销规则传输，不因后续来源契约退役而伪造已交付状态。

## 真实证据与现有净化

新增证据类型`upstream-source-contract-v1`，basis为`USER_DECLARED_DEIDENTIFIED_UPSTREAM`，provenance为`UPSTREAM_ASSERTED_NOT_INDEPENDENTLY_VERIFIED`。实际绑定：契约摘要、完整cohort spec摘要、源task/强ETag/长度版本摘要、source-manifest摘要和每个实际文件SHA。版本元数据缺失、文件变化或scope不匹配不放行。

不会生成假的`pixel_review.status=approved`或人审quality evidence；证据明确`pixel_review=NOT_PERFORMED`、`independent_privacy_verification=false`。只有所有格式净化和输出摘要完成，发布manifest与私有`source-contract-evidence.json`才记录`FORMAT_REBUILD_AND_SHA_PASSED`。

复用原publisher：NIfTI清空字符串头和扩展但保留数值/几何；NPZ仅有限数值数组；PNG重建而不继承文本/EXIF；Excel重新创建、仅保留数值/枚举白名单及ResearchID，拒绝多病例表。原DICOM、源ZIP、原始Excel和自由患者字段不发布。没有改变临床转换、几何解释、标签或训练准入；上游声明不等于对像素内容作了新的独立判断。

## 已有待审恢复与异常

worker在自身独占锁、active lease和未撤销父cohort下，调用`source_contract.resume_review_holds(worker,s)`：只处理`HOLD + REVIEW_REQUIRED + resume_state=VERIFYING`，并先核对精确契约、源版本和已有本地文件。恢复到VERIFYING，保留源task与全部累计计费，不重新提交PACS。CAPACITY、未知提交/发布、坏格式及其他HOLD不由此恢复。失败恢复保留有限contract_error并在公开incidents中报告。

坏格式或净化拒绝生成`SOURCE_FORMAT_VALIDATION_REJECTED`及有限事件文件；源空间不足使用CAPACITY。公开状态新增最多64项opaque case_id/state/reason事件，不输出检查号、文件名、原日志或异常正文。已批准等待时仍持久报告CAPACITY/CLINICAL_QUEUE_BUSY，不因wait许可假报RUNNING；条件恢复后按原等待许可继续。

公平轮转保持，异常cohort不饿死其他cohort；已获取的ACQUIRING/VERIFYING优先于新PENDING，避免较早ID的准入背压挡住已有文件验证。默认没有实现同cohort自动额外隔离窗口：未确认坏病例仍占原有窗口和32GiB实际用量，后续病例可能显式显示`CASE_INCIDENT_BLOCKS_BOUNDED_WINDOW`。不得无限积压、自动删未确认内容或跳过真实异常；同cohort继续隔离能力需另有明确病例/字节上限。

worker每tick热读root rolling/source-contract路径；SIGTERM/SIGINT只置退出标志，完成当前tick后退出。未知提交仍不得重提；SIGKILL等强制中断保留原RECONCILE_REQUIRED规则。

## 长动作状态心跳与人工隔离标记（2026-11-09补充）

worker另开每5秒只读心跳，读取ledger/spec和实际数据树用量，仅写有限public status；不在该线程ingest、恢复、提交、下载、发布、回收或修改ledger。投影写通过独立短锁串行，防旧心跳在主tick完成后覆盖新状态。counts包含SUBMITTING/PUBLISHING，公开phase为有限枚举；正在VERIFYING/PUBLISHING时，旧PENDING的CACHE_BACKPRESSURE理由不再把正在进行的工作显示为全批等待。真实CAPACITY/CLINICAL_QUEUE_BUSY、HOLD及incident仍保留。

并发rename/reclaim导致数据树遍历FileNotFound时只跳过该次投影，保留上次完整状态和原时间，不用0伪装用量，也不取消业务。正常退出等待心跳停止；服务管理器必须给长tick足够停止窗口，代码不能抵抗TimeoutStopSec后发出的SIGKILL。大CT运行维护窗口应保留现场600秒停止配置，不复用旧40秒默认。

可由root的人工作业隔离决定设置`quarantined_by_operator=true`：仅HOLD且该值为真才从正常pending窗口排除，文件实际用量仍全部计入全局32GiB，源/发布/传输累计计费不改，不删除/移动内容，也不把HOLD改成PUBLISHED。主处理循环和正常来源契约待审恢复都跳过此标记。公开incident仍列该HOLD及标记；其他合格病例可沿原窗口推进。

该标记没有研究侧API或模型自动设置入口。本库只解释可信root状态；设置端的root RPC/human审批必须另行强制最多3例/合计8GiB和精确HOLD身份限制，未设置标记时仍是原窗口行为。此为有界人工例外，不是自动忽略所有异常或额外不计容量的隔离区。

## 验证与部署边界

`python -m pytest test/test_source_contract.py test/test_cohort_delivery.py test/test_research_cohorts.py test/test_research_export.py -q`：146通过（114原研究回归＋32新测试）。覆盖无契约旧门、跨scope/过期/非法字段、文件与版本摘要、真实四格式净化、独立来源声明、旧HOLD无重取恢复、撤销/过期发布前拒绝、预算/确认回收不变、显式资源等待、跨批公平与优雅停止。

再加入`test/test_cohort_heartbeat.py`后的完整研究套件157通过（49.21秒），新增11项覆盖：主发布未返回时真实独立线程已更新PUBLISHING且未额外submit、资源/HOLD不被覆盖、并发目录丢失不写伪0、全部中间计数、root隔离只释放逻辑窗口而不释放实际用量/预算、坏例保留HOLD后好例可继续，以及研究请求不能自设隔离标记。

开发验证使用本地无临床来源样本，没有调用真实医院获取、测试生产启停或清理源。现场部署、启用与真实批准scope/回执以可信维护者的实际回执为准。代码位于source_contract.py、cohort_worker.py、publish.py、cohorts.py；原临床服务不需要为本功能重启。

## 实际上线与当前边界（2026-11-09）

可信维护回执 `~/pi_offline_approval_20261109/SOURCE_CONTRACT_DEPLOYMENT.json` 记录：193 root来源契约已按原三个批准scope启用，旧heart4例与两路X-ray各首例的`REVIEW_REQUIRED`审核门已按精确原spec/源版本/文件SHA恢复既有本地验证，随后有真实发布记录。没有重提这些病例的临床任务、清零累计计费或伪造像素人工审核；来源证据仍为`UPSTREAM_ASSERTED_NOT_INDEPENDENTLY_VERIFIED`，不能解释为实际OCR或独立逐像素隐私验收。

`HEARTBEAT193_DEPLOYMENT.json` 记录只读5秒心跳已部署、worker active，原5005未重启、共享源文件未删除；心跳仅投影状态，不执行业务。实际大CT维护发现旧40秒停止上限可强杀长tick，现场已保留600秒停止窗口；仍需警惕停机超时或掉电造成的未知结果，不能自动重提。后续固定病例预算部署覆盖worker/cohorts时保持该心跳能力，最新三运行模块SHA与198项回归一致，详[固定病例预算交付](H217_APPROVED_CASE_BUDGET_POLICY_20261109.md)。

原三个scope的root病例预算已生效，spec/registry/source-contract哈希及登记瞬间旧计费完全保留；签名预算旁证三份已到217研究账户的`~/ops-status/dicom-budget-policies`（UID1003、0600），原签名登记回执与审批状态也完成闭环。登记/发布/交付确认/项目验收仍是不同状态：这些结果不能代表全批完成，正常来源路径也不承诺永不暂停。当前记录中193的X-ray仍因`CLINICAL_QUEUE_BUSY`等待用户有界等待决定；缓存/minfree、真实格式错误及未知发布保护继续生效。

本地审批页面`http://127.0.0.1:8789/`可在模型不可用时由用户处理有限待办；193:9997当前`NOT_CHAT_CAPABLE`，不可当成已可用聊天备用。页面读取运行投影并从原审批队列作出决定，状态展示本身不授权病例、签发grant或启动训练。
