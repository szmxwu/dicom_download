2026-12-13，[217 自动按需取图](H217_POOLED_DISPATCH_20261213.md)的控制程序、签发和接收差异、隔离测试及技能在 `deploy/research_export/control/pool/`。客户端跟随修复位于 `src/research_export/cohort_fetch.py` 和 `test/test_follow_state_resilience.py`。

2026-12-23，三源 Web 发布的统一批准、受保护准备与执行器源码见 deploy/project_ops/h211_web_release/，使用说明见下文。 [三端发布与审批](H211_THREE_SOURCE_WEB_RELEASE_20261223.md)

2026-12-13，`src/research_export/fetch.py` 和 `test/test_research_manifest.py` 定义已签收清单的核验与只读查询。[历史交付](H217_BREAST_MANIFEST_READBACK_20261213.md)

## 217 研究交付（2026-12-13）

`src/research_export/queue.py` 在持久化接收队列选取下一项，`cohort_fetch.py` 维护来源绑定、跟随与双端确认。`test/test_fetch_turns.py` 覆盖轮转、恢复、登记变化和文件保护。工作簿核验由 217 的 research-workbook 与 211 的签发服务协作。[接收调度与补件](H217_DELIVERY_TURNS_20261213.md)

[研究 CT 源端取证](RESEARCH_CT_CAPTURE.md) 说明 `src/research_export/ct_capture_bridge.py`、本机 Web、转换清理和发布回执的接入及验证入口。

2026-12-10，`src/research_export/capture_delivery.py` 负责在现有直连网关发布和收取固定范围的签名补采回执。217 使用 `deploy/research_export/research-fetch-ct-capture.timer`，实机范围和配置见[自动收取](RESEARCH_CT_CAPTURE.md#直连补采回执自动收取)。

2026-12-04，`deploy/h136_release/h136_candidate.py` 将 217 选定的研究 worker 源码作为待审核候选投递到 211。`dicom136-release review-candidate` 与 `push-candidate` 分别供 211 审查和签名上传。[217 提交流程](H217_H136_RESEARCH_RELEASE_20261204.md)。

2026-12-04，`deploy/h136_release/h136_research_update.py` 实施 136 研究 worker 控制台版本切换，`install_research_console.py` 引导一次性安装。211 的 `dicom136-release push-research` 复用现有 HTTPS 入口及签名。详[一条命令更新](../../remote136/NEXT_STEPS.md#研究下载代码的一条命令更新)。

2026-12-03，`deploy/h136_release/` 为 136 DICOM Web 签名发布、接收和本机切换代码。8445 经 `deploy/research_export/control/direct_enrollment_https.py` 分派至独立版本路由。测试为 `test/test_h136_release.py`，现场安装见[136 发布说明](../../remote136/NEXT_STEPS.md#136-的-dicom-web-版本上传)。

2026-12-02，`deploy/project_ops/dicom_download_hourly.py` 与同目录 systemd 单元负责 211、193、217 整点巡检。`test/test_dicom_download_hourly.py` 验证接收器重启不会刷新历史落盘计数。详[巡检说明](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-02-每小时巡检与夜间排查)。

2026-11-13 新增deploy/project_ops/manual136.py及manual136_skill/SKILL.md、test/test_manual136.py；136共享手工更新指南H217_H136_MANUAL_STAGING_20261113.md。

2026-11-13：src/research_export/case_outcomes.py负责受保护账本技术失败分类与部分完成验证；deploy/research_export/control/plan_policy.py为211固定病例计划消费/自动登记策略；docs/H217_DOWNLOAD_CONTINUITY_20261113.md记录协议与验收。

# FILE_MAP.md — 目录职责与高风险区域

2026-11-12：docs/H217_BATCH_CPU_IO_EFFICIENCY_20261112.md记录来源终态释放/中间处理限速与性能观测；deploy/research_export/install_cohorts193.py含新的4CPU/Nice5/BE4/IOWeight50默认值，download_skill说明各阶段实际并发边界。

[CT双来源闲置与回收生命周期](H217_CT_IDLE_SOURCE_CACHE_LIFECYCLE_20261112.md)：1058处容量停滞、旧heart/UID策略遗漏、registered_acked_dicom193选择器、私有bind及72测试；代码`src/research_export/legacy_reclaim.py`、`test/test_legacy_reclaim.py`。
`H217_DOWNLOAD_AUTORECOVERY_AND_H193_ISOLATION_20261112.md`：独立续租/状态/看门狗与固定恢复、ZIP目录实际预留、SSD私有状态及193应用降权；`deploy/project_ops/recover_fetch.py`为固定本机恢复入口，`download_skill/SKILL.md`为研究下载规范。

## 217研发与193项目维护

- `H217_MIGRATION_AND_PROJECT_OPS_20261112.md`：目录、凭据边界、发布流程及验收/未覆盖项。
- `deploy/project_ops/server.py` 安装在 193 项目之外，负责固定操作、隔离解析、签名发布、服务身份与双账本核验。见[发布工具验收](H193_RELEASE_AND_CMOVE_20261213.md)。
- `deploy/a800/relay_audit.py` 在 RH72 限时核对 5002 入站和 1103 出站，`test/test_relay_audit.py` 覆盖握手、复位、重叠和采样边界。见[回传核查命令](H193_RELEASE_AND_CMOVE_20261213.md#限时复查)。
- `deploy/project_ops/client.py`：217 `dicom193`；`publisher.py`：211 root签发固定版本，不含193管理口令。
- `deploy/project_ops/skill/SKILL.md`及`test/test_project_ops.py`：维护技能与路径/签名/恢复/保密反例。
- `MIGRATION_MANIFEST_20261112.json`：217导入基线及SSD/HDD映射，不含原始.env。

2026-11-11：`test/test_source_queue_reservations.py`覆盖来源预取和本地持久预留；[双来源恢复](H217_DUAL_SOURCE_PREFETCH_20261111.md)记录当前验收。临时监测和原失败一次恢复源码/证据在211私有`~/ct_dicom_parallel_20261111/`，实际部署及回退边界见报告。

- [heart持续batch修复](H217_HEART_BATCH_RECOVERY_20261109.md)：193临时RAGFlow暂停/恢复、8例缓冲、阶段预留、三库WAL/FULL长期连接、4MiB配额及217 2GiB和现场边界；新增契约回归test/test_heart_pipeline_recovery.py。


## 2026-11-09 heart吞吐与交付恢复

`test/test_heart_pipeline_recovery.py`覆盖同NIfTI cohort不同病例重叠/NPZ串行/同源公平、源块先计费/拒绝不写/原版本续传，以及真实TLS单grant/多grant/证书上限。`cohort_source.py`4MiB有界源读取；`cohort_worker.py`全局3/来源2/NIfTI cohort2；`gateway.py`单grant1/证书4流；`deploy/research_export/research-fetch.service`512MiB有限内存。现场配置为217 `/etc/systemd/system.control/research-fetch.service.d/50-MemoryMax.conf`，持久且不需重启。私有部署、完整性和持续观察 `/home/ubuntu/h217_heart_download_repair_20261109/`。

## 2026-11-09 有界batch与状态恢复

`src/research_export/batch_pipeline.py`：root有限策略、来源任务归属、缓存最坏预留、空闲及空载失败窗口恢复；`cohort_worker.py`：每cohort处理名额及受限线程池；`queue.py`：原子认领/单grant流；`cohort_fetch.py`：5秒跟随、低频租约和只读状态重查。`test/test_batch_pipeline.py`及[部署说明](H217_BATCH_PIPELINE_20261109.md)。

## 2026-12-13 Web 取图与验收

193 使用 `dicom193-managed.service`，A800 使用 `dicom-download-a800`，136 经签名 Web 发布。通过 `/api/queue/status` 核对 `pacs_retrieval_version=2`。检查下载完整性时结合 `result.retrieval`、`result.retrieval_errors` 与 `conversion_errors`。参见[旧包定位与验收](PACS_RETRIEVAL_COMPLETENESS_20261213.md)和[新版索引排除与补取统计](H193_RELEASE_AND_CMOVE_20261213.md)。

## 2026-10-23 v4 部署历史

生产当前为`wmx@192.0.0.193:/home/wmx/work/dicom_download_prod`，解释器`/opt/ia-runtime/bin/python3.12`，5005；研究双3090迁188。旧下方yusi／work2路径及“尚未部署v3”是历史。**v4完整CT源集合补丁已于2026-10-23部署193并重启**（PID 2223784，队列空闲窗口，v3备份在`backups/pre_v4_20261023_convert_constants.tar.gz`；部署后生产解释器核心回归131通过／0失败／0跳过含eventlet专项），详见[K13续](KNOWN_ISSUES.md)与[v4交接](CT_GEOMETRY_V4_COMPLETENESS_HANDOFF_20261023.md)。**136仍待手动更新**。

## 源码布局

```
src/
├── __init__.py              # 导出 ClientConfig, SeriesInfo, WorkflowResult, DICOMDownloadClient
├── models.py                # 数据类
├── client/
│   ├── unified.py           # DICOMDownloadClient 查询计划、重连与重试、工作流和线程管理
│   └── retrieval.py         # C-FIND/C-MOVE 终态、双模型 IMAGE 索引、逐实例 C-STORE 核验（D51/D53）
├── core/
│   ├── organize.py          # 上传筛选、已验收目录和最低文件数核对，兼容入口委托给 constants（D1）
│   ├── series_filter.py     # 实例角色、科研体积完整性、定位像和西门子 MOSAIC 识别（D57）
│   ├── convert.py           # DICOM → NIfTI/NPZ（dcm2niix + python 回退；转换时方位/灰度探针修正）
│   ├── metadata.py          # DICOM tag 提取 → Excel
│   ├── qc.py                # 图像质量控制（模态阈值；方位/灰度启发式已退役，见 D11/D12）
│   ├── fix_nifti.py         # NIfTI 方位/灰度自动修正
│   ├── preview.py           # PNG 预览（保持长宽比；窗口不信任校验，见 D13/D14）
│   ├── mr_clean.py          # MR 序列分类（规则在 mr_clean_config.json）
│   ├── mr_stacks.py         # 普通 MR 分组、逐张回读、科研体积与 MOSAIC 解包校验（D55、D57）
│   └── constants.py         # 过滤关键词/例外表/白名单/非图像模态/模态同义词/规则指纹
├── web/app.py               # Flask + SocketIO：任务队列（`MAX_CONCURRENT_TASKS` env，默认3；冗余线程+3h看门狗）、REST API、清理守护
├── cli/download.py          # HTTP API 批量客户端（4 级流水线，串行模式重叠提交与本地下载）
├── cli/download_batch.py    # 批量客户端（轮询看到终态即释放 inflight 槽）
├── cli/copy_files.py        # 多线程 PNG 拷贝（mask 过滤）
└── utils/
    ├── offload.py           # run_cpu_bound（eventlet tpool 卸载）+ fix_logging_locks_for_eventlet
    ├── memory.py            # 跨任务转换/预览/QC 重内存闸门（green 工作流边界，D25）
    ├── packaging.py         # 单检查输出核验、原子写 ZIP、批量合并成功检查
    └── cache.py             # PACS 计划摘要、取图回执和磁盘缓存（LRU 自管理，清理守护不得触碰）
```

## 配置文件

- `.env` — PACS 连接、QC 阈值、磁盘水位、HTTPS（gitignored，含凭据）
- `dicom_tags/{ct,dx,mg,mr}.json` — 各模态元数据 tag 列表
- `mr_clean_config.json` — MR 分类规则（改规则改这里，不改代码）
- `keywords.json` — 默认 tag 列表（当前同 mr.json）

## 高风险改动区域（改动前必读对应 DECISIONS 条目）

| 文件/区域 | 风险 | 必读 |
|-----------|------|------|
| `constants.py`、`series_filter.py` 过滤规则 | 误杀诊断序列、混杂卷、MOSAIC 层数及顺序 | D1–D7, D57, X1–X4, X26 |
| `retrieval.py` 索引与 C-STORE 落盘 | 过滤误排、preamble 缺失、过滤返回失败码、重复或错投实例导致漏图 | D2, D9, D51, D53, X3 |
| `unified.py` 取图与 `packaging.py` 打包 | 断线漏掉后续序列、失败检查被打包或缓存，回归在 `test/test_pacs_retrieval.py` | D8, D24, D51, D53, X20, X22 |
| `unified.py` 任何 `join(timeout)` / CPU 密集段 | eventlet BaseException / hub 冻结 | D19 |
| `app.py` 任务队列 | 槽位泄漏、end_time 遗漏、双实例 | D17, D18, D20 |
| `preview.py` 窗口/极性/懒重定向 | 厂商标签说谎；轴交换+翻转时读错切片；整卷 canonical 内存峰值 | D13, D14, D25, X10–X13, X19 |
| `qc.py` 方位/灰度/抽样 | 盲改会产生静默数据破坏；NaN 抽样顺序和缩放影响 QC 口径 | D11, D12, D25, X8, X9, X14, X19 |
| `memory.py` / 重处理边界 | green 锁跨真实线程、槽位泄漏、低内存叠加或饿死 | D19, D25 |
| `cache.py` / 磁盘清理 | 缓存误删、新任务 ZIP 被清、旧包冒充完整检查 | D10, D51, X5, X6 |

## 运维要点速查

- 2026-10-02方向事件补丁：已复现超过1,024层的转换器提前返回；本地`convert.py`、`unified.py`、`metadata.py`与v3缓存几何版本及完整真实17导出重放已验证，本地46通过/2环境专项跳过、193独立运行环境48通过/0跳过，**136/193生产尚未部署**。见KNOWN_ISSUES K13；不要把本地修复误报为生产已生效。

- 193 的生产目录为 `/opt/dicom193-app`。维护先查 `dicom193 status` 和 `dicom193 check`，按[签名发布与双账本核验](H193_RELEASE_AND_CMOVE_20261213.md)操作。旧开发目录和手工启动方式已退役。
- 136 已迁至 Ubuntu。5005 通过 211 签名 Web 更新，确认 `APPLIED` 和运行版本。研究 worker 单独发布，需要控制台启用。见[维护流程](../deploy/project_ops/skill/SKILL.md)。
- A800 的 Web 与研究 worker 是独立容器。核对 Web 队列和未导入结果后只切换相关组件。72 负责通用 TCP 转发。
- 原机排障使用任务状态和 `logs/app.log`，日志可能包含患者标识。只对外提供去标识化统计。

- 2026-10-02：生产几何v3剩余验收已移交[具体交接清单](CTA_GEOMETRY_V3_PRODUCTION_ACCEPTANCE_HANDOFF_20261002.md)，下载空闲时实施；不阻塞CT_YOLO存量数据清理与主线。

## 217受限研究下载设计（2026-10-30）

`H217_RESTRICTED_RESEARCH_EXPORT_DESIGN_20261030.md`：新增193研究出口、217独立下载身份与按批次授权的设计蓝图；阶段1与多日传输现已部署，当前实测与限制以交付说明为准，新PACS获取仍未接入。

## 217受限研究出口（阶段1已部署）

- `src/research_export/`：独立网关、可信发布、root审批CLI和217受控代理，不导入旧5005服务。
- `deploy/research_export/`：root部署、systemd与专用UID出站限制，私钥不在仓库。
- `test/test_research_export.py`：合成数据隐私/几何保持、TLS授权、撤销、限额、续传与客户端范围测试。
- `H217_RESEARCH_EXPORT_DEPLOYMENT_20261030.md`：当前入口、用法、边界、发布门、部署回执与定点回退。

多日增量：`src/research_export/leases.py`维护固定批准内的短租约，`queue.py`负责217持久串行队列/批次/恢复/退避；`deploy/research_export/upgrade_multiday.py`校验包摘要后仅更新并重启研究服务。当前上线状态以部署说明的增量回执为准。

## MR 语义扩展（2026-10-31）

- `src/core/mr_semantics.py` 管理多值解析、属性证据、冲突、规则版本与监督掩码。
- `src/core/mr_clean.py` 的 `_diffusion_output` 使用 `mr_clean_config.json` 的扩散输出规则，区分 DWI、ADC、EADC（D58）。
- `src/core/mr_index.py`：增强 MR 功能组来源解析、可选 header 帧索引及 Excel 摘要；不声称转换体积已对齐。
- `test/test_mr_semantics.py`：语义反例、标准/增强 DICOM、缓存与 Excel 集成回归。
- `docs/MR_SEMANTICS_V2.md`：输出契约、默认开关、兼容性与未完成的实证验证。

## 固定研究cohort（2026-11-05）

`src/research_export/cohorts.py`：不可变范围、控制队列与预算账本；`cohort_source.py`：固定loopback来源与ZIP续传；`cohort_worker.py`：私有获取、复核与子批发布；`cohort_admin.py`：193 root登记/复核/撤销；`cohort_fetch.py`：217后台跟随和已发布子批接收。独立安装器在`deploy/research_export/install_cohorts{193,217}.py`，回归`test/test_research_cohorts.py`。契约与覆盖见`H217_RESEARCH_COHORT_WORKFLOW_20261105.md`；真实PACS和真实像素策略仍需具体范围，不能由合成证明代替。

2026-11-08双来源增量：cohorts.py固定source_id及URL表、cohort_source.py有限适配，cohort_worker.py按每个不可变cohort选源，cohort_fetch.py核对本地来源绑定。新申请/已登记ID查找及投递说明见H217_RESEARCH_COHORT_WORKFLOW_20261105.md末节；不对217开放136原5005。

2026-11-08滚动交付：`cohort_delivery.py`负责root限定缓存/专属回收，`bounded_output.py`限制发布编码写入；`cohorts.py`持久确认及幂等扩展预留，`cohort_fetch.py`自动确认，`fetch.py`提供持久文件身份。`test/test_cohort_delivery.py`覆盖回收安全/恢复/输出边界；部署及尚待的旧缓存调整见H217_ROLLING_CACHE_20261108.md。

2026-11-09 `cohort_worker.py`按最后处理批次轮转，避免旧审核/交付背压饿死新来源；root滚动登记列表按tick读取，无需为新登记重启下载。相关回归在`test/test_cohort_delivery.py`，部署证据211私有`~/xray1202_registration_20261109/FAIRNESS_DEPLOYMENT.json`。

2026-11-09 固定病例预算（193已部署、原三scope启用）：`src/research_export/case_budget_policy.py`提供root固定原spec授信、确定性累计限额及登记hook；`cohorts.py`双额原子幂等预留，`cohort_worker.py`独立effective_limits及有限诊断，`test/test_case_budget_policy.py`回归。schema与边界见[固定病例预算说明](H217_APPROVED_CASE_BUDGET_POLICY_20261109.md)。

### 已确认本地任务副本回收（2026-11-09）

`src/research_export/legacy_reclaim.py`：独立root策略固定原heart；研究账本只读，不调用worker恢复构造，不重放来源请求；真正unlink降权到原wmx UID。193 `/etc/research-cohort/legacy-results-reclaim.json`及`research-legacy-results-reclaim.timer`；30分钟保护、目标110GiB、每轮32例/每分钟，仅已验证ACK/DELIVERED且原任务completed的本地UUID结果目录/ZIP。策略到期无动作，共享cache及未知历史保留。测试`test/test_legacy_reclaim.py`、边界D37、验收H217_CT_CAPACITY_ALERT_20261109.md。

`src/research_export/queue.py`的`write_db()`协调接收daemon内部写事务；`db()`仍供WAL状态读取。写锁不跨网络/产物传输。真实争用/并行读取/回滚反例在`test/test_fetch_write_serialization.py`；四流及同grant互斥验收在`test/test_batch_pipeline.py`。运维报告`RAGFLOW_RESUME_AND_HEART_STATUS_20261109.md`。
