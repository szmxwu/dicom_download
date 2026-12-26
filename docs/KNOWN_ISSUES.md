2026-12-25，136 语料库最新批次 85/86 已签收，余一项为无匹配序列并终结。研究 worker 新诊断已启用，217 直连 136 可读失败阶段和分类。[核查与版本](H136_CORPUS_INCIDENT_20261225.md)

### K35. PACS 查询数量大于实际回传的轴位 CT（2026-12-26）

193 的两个轴位原始 CT 序列，SERIES 索引及 IMAGE 枚举均为 324，连续两次 C-MOVE 分别只收到 320 个且无本地过滤。旧路径因此拒绝整组。新路径要求两次成功回传的唯一 SOP 集合一致，并验证收到的 CT 自身形成连续单卷，再按实收图像打包，同时记录差异并跳过缓存。[现场与证据边界](H193_RELEASE_AND_CMOVE_20261213.md#2026-12-26-ct-查询实例数与实收数量不一致)

### K34. 科研 CT 的采集编号分组误拒连续空间卷（2026-12-26，已修正判定）

193 一项肺部平扫在 12:08–12:09 收齐计划的 5 个序列、616 个实例。三个 Philips iDose 多层序列（71、71、472 个实例）整组被 `mixed_acquisition_groups` 排除，另外两个单实例序列也未保留。`research_volumes=True`，无最少文件数、模态或关键词覆盖。约 45.3 秒在等待 C-MOVE 锁，约 15.4 秒用于取图及接收校验。当前 PACS 的 SERIES 和 IMAGE 查询复核了实例数，但未在 IMAGE 响应中返回采集编号、图像位置和方向。用 71 层与 472 层连续合成 CT 复现了仅因采集编号分段而拒绝的路径。原始卷仍须逐层检查编号分布、位置、方向和间距，见[排查与证据边界](H193_RELEASE_AND_CMOVE_20261213.md#2026-12-26-科研-ct-采集编号分组)。

12 月 26 日，193、A800 和 136 的已有日志确认有 ZIP 的任务同样少交付序列。完整单帧 CT 在传输和三维几何均核验通过时可跨采集编号成卷，旧规则缓存失配。真实受影响卷由客户端重新提交后核查。[三端日志交叉核对](H193_RELEASE_AND_CMOVE_20261213.md#有-zip-的检查也受影响)

### K33. 193 的 `7/8 verified` 混合报告两类故障（2026-12-25）

193 的生产日志按一次 `C-MOVE lock acquired` 与一次取图终态配对。09:07 之前 41 次 `7/8` 的下载中断均紧跟 `Workflow stopped before delivery: No safe memory budget`。扩容后至 17:14，未再出现这两条报错组合。10:24 至 17:06 的另 24 次 `7/8` 来自 6 项检查，每项 4 次均卡在同一个序列号。8 个计划序列均进入处理，7 个通过校验。失败序列两次整组均收到 `0xCC00`，Study Root 和 Patient Root 的单实例补取也收到 `0xCC00`，193 接收器记录的回传关联、收到实例和接收错误均为零。PACS 内部失败环节待查。见[取图对照时间窗](H193_RELEASE_AND_CMOVE_20261213.md#2026-12-25-193-再次出现-78-verified)。

### K32. 193 文件缓存长期挤占转换预算（2026-12-25，已在线缓解）

193 主机仍有 36.8 GiB 可用时，DICOM 服务组接近旧 10 GiB 软限。约 8.4 GiB 活跃文件页未计入应用的可回收抵扣，转换可用预算不足 1 GiB。Web 队列接口仍响应，服务组无 OOM。已定向回收缓存，在线提高限额至 24/28 GiB，并接入定时预防回收。变更后的自然任务已有 ZIP 产出。见[现场数据与维护命令](H193_MEMORY_DIAGNOSIS_20261212.md#2026-12-25-193-文件缓存复发与在线扩容)。

## 2026-12-23 乳腺动态期相误判修复

19次人工补档的6个GE检查共73个真实独立期相卷曾因全采集期相数标签被判 missing_temporal_positions。新规则按独立空间卷恢复，保留缺层、混期、错标签拒绝。211补交的5次DCE检查中4次Siemens的20个旧减影卷全部与原DICOM全体素匹配，但旧文件顺序均与实际采集顺序不一致。Philips一次原始四维卷含7个时间位置，每个150层；7期分开导出的 sdyn_e 在各相具有不同灰度缩放，不能直接相减。采用原始四维卷的统一缩放，真实7帧、430,080,000体素和空间坐标逐项通过。源时序证据在转换删除源副本之前保存，MR_Clean V2 混合布尔/文本列也修复了 pandas 3 初始化类型冲突。目前217源码与离线回放完成，生产三端待相应受控版本发布。

### K31. 共享协议名和 b 值掩盖实际扩散输出（2026-12-21，217 源码已合并）

2026-12-23，三台生产 Web 发布的普通投递 JSON 过去未被 8789 收件器识别。已接入统一冻结版本、人类审批和三端独立后台回执，状态路径和收件服务保护环境均已修复。 [三端发布与审批](H211_THREE_SOURCE_WEB_RELEASE_20261223.md)

[规则和实证](MR_SEMANTICS_V2.md)覆盖 EADC 错归 ADC 或 DWI、共享 ADC 协议的 TRACEW、低 b 原始采集、掩膜和单张截屏。训练或消费旧清洗表仍需复核原始字段，不能批量改名。无逐帧证据时不得按代表层 b 值索引 4D 输出。

同日全套测试中两项 `test_ct_capture_bridge.py` 均要求 `ct-source-capture-v2`，本机相邻 Research Agent 提供 v1。旧 MR 源码复现两项相同的断言失败。参见 [CT 接口](RESEARCH_CT_CAPTURE.md)，不放宽签收要求。

### K30. 二维 X 光预览重复反相（2026-12-18，193、A800、136 新渲染已修复）

193 上三次 DX 的转换日志有两次负相关纠正和一次正相关布局校正。第一张的 MONOCHROME1 标签在窗变换被重复使用，原卷与预览相关 −0.9981。第二张相同标签因设备窗口回退避开了二次反相。原工作簿三张 Low_quality 均为 0，该字段不能证明预览极性正确。源 DICOM 按原流程清除，复验依据为转换探针日志、元数据缓存、NIfTI 及 PNG。

修复只影响重新渲染。既有 ZIP、已签名交付和标注包不自动重写。原课题第一张已另存校正副本，在 217 课题私有目录 preview-qc-20261218/provenance.json 记录原卷、原图、校正 PNG 和像素摘要，像素与 193 复渲染一致。三端 Web 均已更新。原有预览缓存未批量修改，复用旧包时仍可能复现。

### K29. PACS 查看器可见的 DWI 未进入 193 的序列查询结果（2026-12-16，待 PACS 核查）

20:24 至 20:26 在 193 重下载用户指定的单项 MR 检查，未命中缓存。Study Root 和 Patient Root 返回同一项检查，均声明并返回 26 个序列。关闭衍生筛选时，原始 C-FIND 响应仍无第 5 组 `ep2d_tra_4b_spair_REVEAL`。分别按完整描述和序列号查询均成功结束、零匹配。第 6 组带 `_ADC` 后缀，两个模型均查到 24 个实例，重下载收齐并转换通过。第五组未进入 C-MOVE 计划。下一步需要以查看器中的 Study Instance UID 和 Series Instance UID 核对归档查询视图。

同次重下载的第 2、3 组另收到 `0xB000`，22 组计划中 20 组完成核对、2 组取图失败，最终 ZIP 返回 HTTP 404。该警告与第 5 组查询缺失分开记录。证据为 193 原机应用日志、取图状态和本机脱敏汇总 `test/output/dwi193_20261216/`。

### K28. 科研 MR 混杂和 ROI 掩膜引发的质量误报（2026-12-13）

193 的 481、486、501、483 张 MR 不能核实为完整的多期体积。按 D57，科研任务排除整组。193 与 A800 共 246 条 MR 记录仅因附带 ROI 触发告警，另有 64 条为分数尺度 EADC 或离散 TTP。见[逐文件复核](QC_AUDIT_193_A800_20261213.md)。已覆盖公开西门子样例与合成时序，现场 fMRI、灌注仍待自然业务核验。存量包和既有评分未修改。

### K27. 全部 HOLD 时提前暂停跟随（2026-12-13，已修复）

193 在两项读图分别只重试 2 次和 1 次时，217 一度提前暂停。保留受保护的常规重试和续租后，两项都自然耗尽 3 次并各自结算。全量验证签收需看目标端、来源端与实际文件。登记上限 256，与并发槽数分计。旧的按源固定清单不能自动改派。见[217 自动按需取图](H217_POOLED_DISPATCH_20261213.md)。

### K26. 已签收旧清单三源拒绝（2026-12-13，已修复）

ACK 后不再以失效的来源租约查询。旧版本系列号可能为空，需另核源成员及工作簿。见[回填及限制](H217_BREAST_MANIFEST_READBACK_20261213.md)。

### K25. 193 重复层位 MR 收齐后仍有 4 组转换失败（2026-12-13，已修复，待原检查重下验证）

10:52 至 11:01 的任务已核对 31/31 组。4 组中 1,951 个 MR 对象均已接收，每组有 144 个层位，各重复 3 至 4 次。原生转换失败，Python 回退以零步长求方向导致仿射分解失败。旧任务按 D24 排除了失败输出。按 D55 隔离原生残留，逐张验证空间分组、内容和输出清单。四种分布的全尺寸合成复现已通过。原始帧已清理，待下游按原流程重提，勿用旧检查主动取图。[证据和限制](MR_REPEAT_AND_CARESTREAM_20261213.md)

### K24. 193 发布工具误判服务身份与待导入结果，PACS 重复返回 0xCC00（2026-12-13）

193 旧 UID/GID 与服务账户不符，运行文件摘要已过时，发布工具只检查中转账本。已校正并上线双账本、进程及文件核验。10:10 队列清空后仍有两份结果待导入，工具正确阻止重启。10:11 经签名通道成功发布。09:18、09:58 阻断的检查在 10:18 再现同一响应，按 D53 识别到一项策略排除，26 个影像目录通过核验。PACS 内部原因仍未知。[现场、验证和回退](H193_RELEASE_AND_CMOVE_20261213.md)

217 已签收 54 份文件，4 个单层全零卷仍须项目复核。A800 新版首项业务的 25 组均通过 RH72 两段回传核验。历史失败时缺少逐连接记录，尚不能归因。见[中转链路核查](H193_RELEASE_AND_CMOVE_20261213.md#a800-与-rh72-的回传核对)。

2026-12-13 12:02，在 A800 对两组已批准失败序列完成[限量复测](H193_RELEASE_AND_CMOVE_20261213.md#两组限量复测)。7 个不同实例共 10 次 IMAGE 请求全部返回 `0xCC00`，包含 5 个必取的原始 MR。同步观测未见回连到达 RH72。没有收到影像或创建临时影像文件，原交付与账本未改。此次额度已用完，勿把这份记录当作再次取图的授权。

### K23. 217 全局文件排队导致新批次占满源端缓存（2026-12-13 修复）

两源各有 8 项发布待签收，最早待处理任务排在第 949 和 1,015 位。按批轮转已恢复接收。服务健康汇总仍含五条更早的受阻记录，按批核对真实落盘和签收，保留历史状态。[接收调度与补件](H217_DELIVERY_TURNS_20261213.md)

### K22. 旧版 PACS 取图缺项仍发布和缓存 ZIP（2026-12-13 修复，存量待核查）

12 月 11–12 日留存日志中，193 有 17 项、A800 有 5 项取图统计未对齐。其中 3 项和 5 项仍生成 ZIP。触发条件包括断线重连后提前退出、两次 `0xCC00` 后漏记失败、首个衍生实例导致整组 MR 被过滤。按 [D51](DECISIONS.md) 修复，193/A800 补丁 `144599fbc773`，136 Web `3bcc113524f8`，三端已重启验收。

旧缓存自动失配。8 份历史 ZIP 见[时间与缺口表](PACS_RETRIEVAL_COMPLETENESS_20261213.md)，其中 7 份已见接收回执。未重取整项、替换旧包或改写研究账本。12 月 13 日 09:18，193 真实业务再次遇到同一检查的首序列整组与逐实例请求均返回 `0xCC00`，26/27 的结果已被阻断。后续限量取图及现存限制见 K24。[新版验证记录](PACS_RETRIEVAL_COMPLETENESS_20261213.md#193-真实故障复现)

2026-12-13，217 确认科研交付后来源可正常回收临时文件，后续再请求租约会导致已交付检查无法复核。已恢复 research_agent 专用清单缓存，按原导出及摘要核验，保留其他项目现有流程。217 已离线回放 19 份，相关回归 49 项通过。[验收记录](../../research_agent/docs/AUDIT_20261213.md#清单恢复与验证)

2026-12-12 16:08，193、A800、136 Web 已上线内存与队列修复。三端合成 CT/MR 上传、转换与 ZIP 回传通过。193 隔离高缓存实测连续五次准入，未触发硬限。仍需长时间 PACS 负载验收。193 旧发布配置的服务 UID 与实际账户不一致，21 条历史账本引用仍会阻挡旧工具，未修改账本。详见[193 内存诊断和三端验收](H193_MEMORY_DIAGNOSIS_20261212.md)。

2026-12-12，193 的 D47 首发版存在长时间等待风险。12 月 11 日 10:00–18:06 的 954 条看门狗采样中，服务组文件内存占比中位数 92%，主进程 RSS 不到 0.48 GiB。以默认估算回放 D47，954 次都不能启动首个重处理操作。另复现 pydicom 估算回退、满队列持有 C-MOVE 锁、整理超时提前成功。12 月 12 日 15:46 systemd 重启后任务、转换线程、重处理并发配置变为 3/2/2，尚未验证大批次。详见[193 内存诊断和分阶段修复建议](H193_MEMORY_DIAGNOSIS_20261212.md)。

2026-12-12，D47 的 P0/P1 已在 193 和 A800 上线。193 从手工 SSH 进程切回 `dicom193-managed.service`，固定 ACME1:1235，首发三个并发参数为 1；A800 保持 4 CPU/16GiB 容器边界。两端生产 eventlet 烟雾测试通过，真实 DR 下载和 ZIP 回传成功，部署后内存预算及整批转换错误均为 0。136 Web 包已生成，但 211 可信签名需要 root，当前待操作者推送；本次没有 `src/research_export/*` 专用改动，不生成空 worker 发布。回退备份分别为 193 `/var/backups/dicom193-p01-5277e63734d78cf57633b09a256de3b0af564a9d3a2c5445a60cb4f43ba3adaf`、A800 `/home/srmyy/dicom_download/backups/p01-5277e63734d78cf57633b09a256de3b0af564a9d3a2c5445a60cb4f43ba3adaf`。

2026-12-11，193 多任务内存累积使 `heavy_processing_slot()` 在服务组预算持续不足 120 秒后抛出 `Service memory budget remained unavailable`，表现为整批 `Series conversion failed (all series)` 和任务停滞。临时将 Web 的 `MAX_CONCURRENT_TASKS`、`NUM_CONVERTERS`、`HEAVY_PROCESSING_MAX_WORKERS` 全限为 1；真实 2 序列 DR 用时 7.28 秒、25 序列 MR 用时 56.08 秒均完成，未再出现预算错误。研究 worker 的 `MemoryMax=16G` 不等于 Web 也有硬限：复查时 Web 位于手工 SSH session cgroup，`memory.max=max`，后续应纳入独立 systemd 边界。当前开发树仍可见 NPZ float64+float32、部分预览 canonical 整卷及 `fix_nifti` 整卷 copy，与 D25 的降峰值目标存在复核缺口；背压超时应改为可取消排队/任务级降级，不能逐序列制造全失败。同次重启从 `/opt/dicom193-app` 启动但未加载原生产 `.env`，回退 `WMX01:1103` 导致 C-FIND 正常而 C-MOVE 全零；加载原 `ACME1:1235` 后恢复，部署时必须固定环境文件来源。

2026-12-11，193 乳腺 MRI 的 12 项格式失败已确认体素拒绝正确。对原 ZIP 按精确序列目录核对，12 个首个失败文件均缺少可自动确认的辅助角色，部分同目录标签为 `ORIGINAL/PRIMARY`。新发布策略可排除有明确角色证据的坏辅助文件。这 12 项的历史处置仍需补齐序列角色，不可按全零、层数或矢状位自动推断。[核查结果](BREAST_MRI_NIFTI_VOXEL_VALIDATION_RESULT_20261211.md) · [发布决策](DECISIONS.md#mr-研究交付中的辅助序列排除2026-12-11)

2026-12-04，直连窗口恢复后，136 原直传队列剩 33 例待核查和 2 例终态失败。结果保留在原批次供核查。详[早间复查与恢复](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-04-直连派单恢复)。

2026-12-03，193 旧中转十个整点样本均有较高 I/O 等待，A800 尚有一个旧中转批次等候共享跟随名额。193 已采集后的容量暂停恢复分支已上线，重新使用原文件和校验流程。详[夜间巡检验收](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-03-夜间巡检验收)。

2026-12-02 晚间，193 机械盘短时接近满负载，旧中转和直连 worker 的 I/O 停顿仍明显。217 有两个旧中转批次继续等待共享跟随位。三路网关已通过 TLS 探测，实际交付按晚间巡检时间线复核。详[每小时巡检](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-02-每小时巡检与夜间排查)。

2026-12-02 14:57，136 从 193 和 211 Windows 对 TCP 5005 及 445 均不可达。此前同一中转路径已实际交付 136 数据，活跃病例保留原任务身份，按短时故障退避。需从 136 本机确认服务监听及院网可达性。A800 的窗口背压随账本移回 NVMe 已恢复，当前完成结果以 217 回执为准。详[现场诊断](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-02-中转并发与账本写入延迟)。

2026-12-02 14:18，193 旧中转已迁至独立 3 TB 磁盘，2 GiB 容量探测恢复。A800 新批次默认直连，旧 A800 和 136 正在导入切换前已采集的积压，切换后的持续派单和投递速率仍需采样。原系统 NVMe 保留切换前的回退副本，193 自身直连的盘余量单独核对。详[切换验收](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-02-193-旧中转新盘切换验收)。

2026-12-01，A800 的研究接收通路可完成双向 TLS，但实际签名登记在 SSH 会话建立阶段不稳定。136 为 Windows 6.3.9600，不能部署当前 Linux WSL 方案。详[退出共享中转](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-01-退出-193-共享中转的方案与前置验证)。

2026-12-01 晚间，A800 与 136 的原中转仍共用 193 的磁盘和处理线程，采集会随回执和预取窗口波动。13 个冻结格式校验条目的未来预留已释放；实际文件仍计入磁盘用量。详[现场复查](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-01-晚间-a800-空闲与中转容量)。

2026-12-01，193 自 10 月 18 日开机的内核 `oom_kill` 累计为 0。历史 5005 内存停顿证实为服务组软限回收，11 月 30 日两次为看门狗主动重启。12 月 1 日近期超时样本的内存压力为 0。详[历史 OOM 核查](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-01-193-历史-oom-核查)。

2026-12-01，193 直连已可达 3 个采集任务，仍受共用 ZFS/NVMe 写延迟影响，切换后 20 次采样中 5005 状态查询有 13 次超时。A800 同期 20 次 3/3。详[并发复查](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-01-下载并发与回执复查)。

2026-12-01，A800 旧批次仍通过 193 中转。源端 5005 的任务数随中转预取及导入窗口起伏。三个批次均达到预取上限时曾观测到 23 例采集完成待导入。验收以实际收件和双端回执为准。详[并发复查](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-01-下载并发与回执复查)。

2026-12-01，193 直连和中转共用 ZFS 池，旧回收器遗漏直连账本，约 50.1 GiB 时停止派发。现已覆盖两路并检查跨账本引用，实测三路恢复。详[现场验收](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-01-直连临时副本回收与下载恢复)。

2026-11-30 修复 `active_cohort_limit` 导致已批准请求被拒的问题。只剩异常且双端已确认的旧批次停用跟随，阻塞批不计入运行容量。待空位的原命令以 `WAITING_FOR_SLOT` 持久保留。真实全量落盘进度由项目继续跟踪。详[现场验收](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-11-30-h217-跟随队列启动修复)。

2026-11-30，193 的 5005 在早间修订后仍有两次持续内存回收事故，由看门狗在 09:49 与 10:27 自动恢复。11:52 实测 3/3，宿主机可用 17.4–18.9 GiB，当前无回收停顿。故障前服务组余量曾降至 0，触发内存累积的阶段仍待定位。详[内存复查](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-11-30-193-内存复查)。

2026-11-27 开发树修复通用 FS 造成的无依据频选推断及 Multiva 两个冠状位 BTFE 协议误归 T1。方案见 D45／D46，范围和证据由 [MR_YOLO D-091 全库回放](../../MR_YOLO/docs/PROJECT_STATE.md) 保存。

2026-11-26 H217 开发树的 `pytest test/` 中，下载、交付和回收相关 37 项失败，主要表现为预期发布的合成病例保持 HOLD。用 FLAIR 修正前的 MR 引擎重跑，复现同一 37 项。MR 专项 80 项通过，真实全库影响见 MR_YOLO D-086。

2026-11-28 语料库1,840例三来源批次从470例停滞恢复到486例双端确认，三路均新增交付。仍有136的3项和A800的4项处于隔离或待核验状态，保持原授权和诊断记录。193与A800新直连接口仅完成合成批次验收，真实批次仍沿用中转，136独立 worker 待 Windows 兼容运行环境。详[现场核对及实施](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md)。

2026-11-27 语料库原1,841例许可登记因1例与旧CT_YOLO批次重复而被拒。1,840例去重申请沿用原范围和期限，经Pi正常批准，193、136、A800三份签名许可均在217安装；8789原申请已移入历史，并显示重复原因。真实传输进度由项目另行跟踪。详[三来源登记](H217_THREE_DICOM_SOURCES_20261127.md#1841-例登记恢复)。

2026-11-13 136暂存已验收；其真实执行目录另在Windows且未被本通道访问/更新。冷启动后的Windows SMB会话恢复待测；传输未完成/共享暂不可用查询原release，不拿暂存成功代替部署或重复改病例/下载任务。

2026-11-13：已修正NO_IMAGES_RECEIVED误报格式异常、重复隔离待办与后续波次停转；来源未收到图像仍可能是PACS缺数据或上游链路问题，失败清单需业务核查。登记历史有限128，不是无限任务数据库。

# KNOWN_ISSUES.md — 已知问题与环境约束

2026-11-29，193的5005在进程存活时完全失去HTTP响应。监听积压51，服务匿名内存约11.3 GiB，高于10 GiB软限且低于12 GiB硬限，内存停顿约90%，无OOM记录。精确重启后恢复。生产同源码合成验证影像几何校验峰值与Python回退的分配器留存，旧进程的分配构成无法回溯。详[内存压力复现](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#193-内存压力复现)。

2026-11-30，服务组准入、大CT峰值和分配器留存已上线修复，并加入连续本机探测失败且内存回收时的自动恢复。已实际恢复217实收。线上多日观察仍在进行。详[上线验收](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-11-30-193-内存修复与自动恢复)。

同日13:09，217客户端证书到期，旧三批同时失去租约续期。续签证书有效至2027-02-27 15:21 CST。193中转和直连网关将续签证书的精确指纹关联到原身份，mTLS、登记范围与累计账本继续生效。A800直连的证书映射尚待其管理链路可用后验证。

2026-11-12：研究worker单核/idle I/O瓶颈已在线调整为4核与BE4，未重启业务。原136一例来源无图像重试耗尽仍HOLD，其余持续；未全2000完成，不以短窗口加速声称多日恒定速度。

2026-11-12 已定位并修复1058处再次闲置：来源各8个completed待导入，约61.4GB空闲不足领取，定时回收只含旧heart/旧UID。现按已交付登记批次及真实文件UID自动回收，源历史404以强交付证明处理，已不存在条目不耗执行窗口；实际空闲已升89GB、ACK开始增长，三业务PID保持。详H217_CT_IDLE_SOURCE_CACHE_LIFECYCLE_20261112.md；仍不将全部2000例视为完成。
2026-11-12 来源失败已提供固定净化分类/可读原因及自动重试次数。现场136有1例3次后仍无图像，保持单独HOLD、其余继续；不能以基础设施恢复承诺所有医院影像都存在。research-dev已实际读取原因，无需211 root查原始日志。

2026-11-12 已修下载断管/共享锁/idle I/O及最坏容量误阻塞；看门狗和固定恢复已实测。193普通UID边界通过，但不能据此约束任意更新代码的PACS病例范围；无SocketBind防护声明、冷启动/全2000例未验。详H217_DOWNLOAD_AUTORECOVERY_AND_H193_ISOLATION_20261112.md。

2026-11-12 历史预检（随后已切换，见上文）：待接管unit的真实权限导入预检发现python-dotenv缺失，已在独立/opt/dicom193-project-runtime/python补入1.2.4并固定PYTHONPATH；同权限依赖及src导入已通过，共享运行时/既有实例未动。真正HTTP/C-STORE切换及冷启动仍未验，不凭导入成功宣称完成业务接管。

## 2026-11-12 217开发与193发布边界

迁移初期5005为wmx手工实例、托管unit仅准备；本轮已切换dicom193-managed.service专用UID995并验证真实新增交付，旧模式退役。root研究worker仍独立受保护；普通代码免签涉及PACS数据范围的选择尚未答复，保持211固定版本确认。217只使用本地开发.env，源8GB下载/历史输出/Git未迁移或删除。MCP只暴露研发树/只读数据，维护密钥在项目外。普通操作免批，BUSY/来源漂移须明确告知，完整范围见H217_MIGRATION_AND_PROJECT_OPS_20261112.md。

## 2026-11-12 已修：历史账本大于1MiB使续租停机

固定7历史批账本1,048,845字节触发UNTRUSTED_FILE并掩码REQUEST_FAILED；已用有限协议容量替代通用默认值。不要清空历史账本或重置子任务/累计计费。项目协调器的永久退出也已修复，17项测试及实际接收增长通过；完整记录见H217_FOLLOWER_RESILIENCE_20261112.md。

2026-11-11 15:42：用户授权后，72透明转发与A800独立容器部署完成，Web真实检查下载/转换/ZIP验收通过；不导入项目代码的标准DICOM客户端经72获取2实例、两次最终0x0000，host网络调整后复测通过。72转发已active/enabled，原sink disabled；A800入口172.21.0.27:5005，140项所选核心测试通过。多个独立接收程序仍共享WMX02/1103，须轮流使用，未宣称支持通用网关并发。见[A800部署说明](A800_DICOM_DEPLOYMENT_20261111.md)及72排障报告第14节。

2026-11-11 15:32：72的WMX02 C-MOVE闭环已用真实DICOM验证成功（2序列/2实例，35,688,000字节PixelData，两次最终0x0000，失败/警告0）。旧“PACS未向72回连”推断已更正；5002原监听为ncat字节计数器，不能完成DICOM协商。用户批准的临时Storage SCP已退出、原sink已恢复，影像未落盘；A800转发/完整应用尚未验收。详见 [72排障报告第13节](PACS_CMOVE_72_TROUBLESHOOTING_20261111.md#13-2026-11-11-15281532-实测更正与闭环验收)。

2026-11-11 15:14：下述PACS阻塞已由用户重启上游解决，监测实际自动恢复并退出。两来源3/3、确认34+11、HOLD/接收失败0；20个断连失败病例已原范围有界恢复一次，旧记录/计费保持。全2000项仍在进行，短窗验收及限制见H217_DUAL_SOURCE_PREFETCH_20261111.md。

2026-11-11：来源缓存竞争已修复，但CT首波被PACS关联失败阻塞。两台原任务均报关联未建立；193至172.17.250.192:2104 TCP可达，来源队列清空后原FIND/MOVE关联仍失败。3/3任务不能证明交付正常。当前研究派发暂停、限时自动恢复至16:05左右；原27+9确认、14个失败及原授权均保留。见H217_DUAL_SOURCE_PREFETCH_20261111.md。

2026-11-09 RAGFlow已按最新指令提前恢复（OPERATOR_NOW），原5容器running/四依赖healthy、前端及healthz200，恢复后最低可用内存12.89GiB/无新增OOM。2026-11-09T22:56:10+08:00 heart220发布/212真实ACK（共240）、HOLD0/当前8例待交付占满8窗口，源可暂为0或1；未全量完成。原2失败子batch及2源ZIP超时在原ID/版本内恢复；217接收3次非OOM OperationalError重启已补写事务协调与安全错误码，178测试通过；新PID2592671观察约5.7分钟+最终复查NRestarts0，实测源峰值2/接收峰值4，不宣称持续满并发或无网络短流。临床5005 PID及原授权/预算保持，三处skill校验一致。详dicom_download/docs/RAGFLOW_RESUME_AND_HEART_STATUS_20261109.md。


2026-11-09 CT容量与旧告警修复最终验收（2026-11-09T20:29:02+08:00）：原240例141发布/137真实确认、HOLD0/RUNNING、217 heart失败0；原3子批同ID续传成功。源results遗漏已ACK副本，新增root原CID/ACK/终态/30分钟/降权有界回收，已处理52例/59.82GB逻辑量，源当前空闲117.65GB；原50GiB/3B保留。283研究回归+最后24回收专项、79控制页测试和真实浏览器通过，三处下载skill校验一致。旧3容量申请仅显示归档、原账本/状态及core/collector/Pi PID保持；投影窗口4→8修复，待审批0/需核对0/进度3卡。全240/多日/整机重启未验，RAGFlow仍待原240ACK完成自动恢复。报告dicom_download/docs/H217_CT_CAPACITY_ALERT_20261109.md；本次P0/P1完成。


2026-11-09 容量暂态已修：空间高于真实底线、自己已发布可回收载荷足以补齐预留差额时只等待ACK，不记成全局硬CAPACITY；仅恢复无未知任务/载荷的从未提交入口，原3B门槛不降低。现场原case已进入获取、HOLD0。 详[持续batch报告](H217_HEART_BATCH_RECOVERY_20261109.md)。

## 2026-11-09 heart并发与持续吞吐

低内存保护与总窗口4、各阶段3B过度预留、256KiB配额FULL提交和状态库频繁关连接共同限制流水线。现8窗口、阶段预留、三库WAL/FULL长期连接、4MiB预扣及217 2GiB已验收，原失败子批已原ID续传。仍受固定C-MOVE接收锁、磁盘/页缓存和偶发源HTTP短超时约束；无OOM/服务重启不等于线速/全240完成。RAGFlow经用户批准暂停，自动/手工恢复入口见[报告](H217_HEART_BATCH_RECOVERY_20261109.md)。


## 2026-11-09 heart交付窗口受接收失败与旧资源限制阻塞（已修复机制）

源256KiB块重复全缓存扫描实测每次约40ms；网关错误用peer作单流键，多个合法grant仍互斥；217接收服务128MiB硬限累计逾125万次触顶，导致文件缓存反复回收/IO等待且整机尚有约52GiB可用。现源块4MiB先计费写入、同NIfTI cohort2阶段、grant1/证书4流、接收512MiB持久上限，原失败heart job已同授权续传。原始REQUEST_FAILED未留异常类型，不能将其历史具体异常伪称已确诊内存不足；该错误的重试由原grant/manifest核验及有界一次resume完成。CPU/内存仍有限，5005空闲可处于合法发布/交付窗口；按实际字节/ACK判断，不要求永远三源采集。当前统计见PROJECT_STATE和私有验收。

## 2026-11-09 下载状态与已修复误阻塞

5005队列空闲不覆盖独立研究净化/发布/交付阶段；以phase/counts/execution/delivery和217队列判断。旧己方任务误判临床忙、空载终态失败占窗口、原子状态替换造成短时404误永久BLOCKED已修复。截点2026-11-09T13:14:45+08:00，5个源端失败保留HOLD，空载窗口已释放；有载荷/未知结局仍需原处理渠道。病例技术/临床准入另验收，数据尚未全量完成。

## 未解决 / 待复核

### K1. Windows 下运行一段时间后自动崩溃（未确诊）
- 首次记录：2026-07 前；2026-07-07 已加崩溃监控日志（commit aea551b）。
- 现象：136（Windows 单机）运行一段时间后进程退出，难以定位。
- 已排除方向：队列槽位泄漏已修（D17，但那是并发减少不是崩溃）；Windows emoji 输出崩溃已修（commit 7418c22）。
- 下次发生时：查 `logs/app.log` 末尾、`faulthandler` 输出、Windows 事件查看器；重点怀疑 eventlet/线程/文件句柄。

### K2. Completed 但 ZIP 404 —— 已修复（2026-09-08）
- 报告：2026-08，136 上 3933963、Z19121200215 任务状态 Completed 但 `/api/download/{task_id}/zip` 稳定 404（ZIP 未生成）。
- **根因确认**：这两个 accession 反复出现 → 每次走缓存命中。`copy_from_cache` 用硬链接把缓存的 `result.zip` 链到 `results/result_{task_id}.zip`；**Windows NTFS 建硬链不刷新 mtime/ctime**（沿用缓存原件的数天旧值，`shutil.copy2` 回退同样保留旧 mtime）。缓存命中任务秒级 Completed 后，磁盘紧张时清理守护进程把这条"旧" ZIP 当作超出 `CLEANUP_MIN_AGE_MINUTES` 保护窗的文件立即删除 → 404。Linux 的 `link(2)` 会刷 ctime，故只在 Windows 复发。
- **修复**：`copy_from_cache` 链接/复制目标 ZIP 后显式 `os.utime(target_zip, None)` 刷新时间戳（同时 `os.utime(cache_dir)` 刷新缓存条目 atime，保证 LRU 顺序准确）。已用 10 天前旧时间戳的模拟缓存验证：修复前目标 zip mtime 保持 10 天前，修复后为当前时刻。

### K3. Windows 缓存 LRU 淘汰偶发 WinError
- 2026-08：136 缓存超 20GB 限额时 LRU 清理报 WinError 3/5（文件被占用/路径不存在）。已做：淘汰改异步后台线程、失败条目 30 分钟冷却、清理不再触碰 `results/cache/`。不影响新下载，但老旧 accession 缓存可能失效，重复下载需重新走 PACS。

### K4. 厚层序列三视图的 Z 轴比例 —— 已复核排除（2026-09-08）
- 2026-08：排查缺 preamble 文件时自绘三视图曾忽略层厚导致冠状/矢状位压扁或拉长——那是临时脚本的 bug；**项目自身预览即三视图设计未被改动**。
- 2026-09-08 复核：`preview.py:_generate_3d_triplane_preview` 有完整的体素各向异性修正（`_scale_height()` 按 PixelSpacing 拉伸面内高度，矢状/冠状面板按 SliceThickness 修正层间距；nii 路径用 header zooms，npz 路径用 DICOM tag）。合成数据（19 层×5mm → 高度 95px）与真实数据（`MRplusDownloads/0000000099/004_t1_tse_sag_384`，dz=4.9mm）双验证通过，重新生成与存量预览一致。**项目三视图无此 bug**。若预览出现 Z 轴比例异常，先确认是否真是项目预览输出。

### K10. 单张转换部分失败后删除失败原件 —— 已修复（2026-09-13，未 commit）
- 审查实证：两张 DX 输入，模拟第二张转换失败，旧代码仍返回 success=True 且删除两张 DICOM；Python 回退分支同样只检查 success_count > 0。
- 修复：逐张转换必须全部成功才删除原件；部分失败保留整组 DICOM，允许完整 Python 回退；最终失败由整理层传递到工作流，禁止作为成功检查写入缓存。既有缓存中的历史缺片结果不会自动修复。
- 回归：`test/test_conversion_failures.py` 覆盖两种转换器、内存返回模式、完整回退、串行整理和并行工作流失败传播。仅用合成 DICOM，无 PACS 连接。

### K11. Windows/eventlet 子进程管道阻塞 —— 本机 Windows 原生回归通过（2026-12-13）
- 审查实证：eventlet 0.41.0 + 标准库 Windows 管道读取逻辑的 Linux 模拟中，50ms 超时仍阻塞事件循环约 572ms。
- 修复：dcm2niix 执行及 `-h` 探测统一有超时，在真实线程内使用原生 subprocess/threading/time；输出写临时文件，避免 Windows PIPE 读取线程被绿化；原生串行锁只在真实线程内获取。Windows 超时先 taskkill 整棵树，再兜底 kill/wait。
- 2026-12-13 在本机 Windows、Python 3.11.17、eventlet 0.41.4 下运行 `python -m pytest test/test_conversion_failures.py test/test_memory_pipeline.py test/test_task_recovery.py -k "subprocess or eventlet or windows_timeout"`，8 项通过。包括实际子进程超时、事件循环心跳与嵌套并发。进程树终止顺序用模拟进程验证。此结果不覆盖 K1 长期运行时的自动退出。

### K12. Windows 启动环境与离线安装环境分离 —— 已修复（2026-09-13，未 commit）
- 代码实证：旧 `run_on_windows.bat` 创建新 venv 并联网安装，安装失败仍启动；`offline_packages/install.ps1:11` 的 `2&1` 为错误重定向。
- 修复：启动脚本使用当前已激活环境，显示解释器路径，依赖/导入检查失败即退出，不安装包；PowerShell 重定向改为 `2>&1`。离线 wheel 和 requirements 未调整，用户自行补齐。
- 2026-12-13 本机原生 Windows 的 pip 24.0 按 GBK 读取含中文注释的 `requirements.txt` 时抛出 `UnicodeDecodeError`。使用 `python -X utf8 -m pip` 可读取原文件。项目虚拟环境中的 pip 26.3.1 不加该开关也通过了 `install --dry-run --no-index -r requirements.txt`。激活后启动脚本的依赖及导入检查均通过。

## 环境约束（长期有效，不是 bug）

### K5. `.env` 只由 web app 加载
`src/web/app.py` 在 import 时 `load_dotenv()`。脚本/测试直接实例化 `DICOMDownloadClient` 必须自己加载 `.env`，否则静默回退到 `unified.py` 硬编码默认值（错的 CALLING_PORT/CALLING_AET → PACS 无法回连 C-STORE → C-MOVE "成功"但 0 文件，status 0xCA36）。

### K6. eventlet 三大纪律
见 DECISIONS D19。排查工具：193 上有 `~/py-spy`（需 sudo，ptrace_scope=1）可 dump 运行中进程全线程栈定位冻结点。

### K7. 无包安装 / 测试现实
不能 `pip install -e .`，必须从仓库根目录运行（PYTHONPATH 含根）。`pytest test/` 覆盖 MR clean、方位修正、转换失败和子进程回归；eventlet 专项在未安装 eventlet 时跳过。`test.py` 是上传流程集成测试且硬编码只测 nifti。

### K8. `offline_packages/` 版本可能与 requirements.txt 不一致
离线安装时以 requirements.txt 为准逐个人工核对。

### K9. 双实例与端口
见 DECISIONS D20。重启纪律：先杀旧进程（精确 `kill <pid>`），再启动。

## 已修复的事故模式（保留作参考）

| 日期 | 事故 | 修复 |
|------|------|------|
| 2026-08-27 | 缺 preamble 的隐式 VR 文件被 dcm2niix 拒收 → 整序列走 50s 慢速路径 | 398731f（D9） |
| 2026-08-27 | 缺 IOP 的 2D DR 布局不稳定 + 少数 CT 反转 | 6d9d93e（D11） |
| 2026-08-27 | 双实例抢端口撕裂任务状态 | 单实例锁（D20） |
| 2026-08-26 | tpool offload 内碰 green 锁 → lost wakeup → 全站假死 | 77e8c6d（D19③） |
| 2026-08-26 | 缓存淘汰机制 bug / 清理删掉 38GB 缓存并竞争 | 2d58c4d + D10 |
| 2026-08-29 | Mindray DR 诊断序列 ImageType=DERIVED 被误杀，136 失败率 85% | X 光宽容（D4） |
| 2026-08-31 | KEY_IMAGES PR 无像素对象泄漏进结果包（nonce 关键词拆防线） | d67c171（D3/D7/D21） |
| 2026-08-31 | Mindray MONO1 预览纯白/反转/对比度极差 | 7418c22/0b1278a/a1970bb（D14） |
| 2026-08-31 | QC 边框-中心启发式反转健康胸部 CT | 判据退役（D12），存量 33364 个 nii 已批量恢复并验证 |
| 2026-08-31 | 监控页 failed 任务耗时无限增长 | d67c171（D18） |
| 2026-09-05 | 卡死任务取消后并发通道永久 3→2 | 2b6a2e4（D17） |
| 2026-09-13 | C-STORE SCP 启动失败（CALLING_PORT 被占）异常在 try 之外 → `_cmove_lock` 永不释放 → 全部任务永久卡在 acquire；线程静默死亡无任何错误日志 | SCP 启动移入 try（finally 兜底 shutdown+释放锁）+ `_download_worker` 补 except 日志（未 commit） |
| 2026-09-17 | 超大老序列（单层 1711 文件、6.4GB）metadata 提取超 600s 超时 → `success` 依赖 excel_file → 下载转换全部成功却报 "Unknown error during process"（193 上一批 2019 年 CT 全部因此失败） | metadata 变为可选产物：超时/失败仅记 warning，success=True；超时改 `METADATA_TIMEOUT_SEC`（默认 1800）（未 commit） |
| 2026-10-02 | 拼装序列（printingSeries/shukunlist，混合矩阵尺寸）dcm2niix+python-libs 双失败 → `Series conversion failed` 株连整个任务不出 zip（136 一天 20 次）；几何头损坏的 CT 触发 nibabel SVD 崩溃；K13 严格门禁拒绝的 CT 同样株连 | D24：任务级部分成功 + 混合 shape 多数派容错 + `_safe_as_closest_canonical` 全面替换裸调用（未 commit） |
| 2026-10-01 | 队列满拒绝路径调用 `update_status('failed', error=...)` 但该方法无 error 形参 → TypeError → 兜底 except 里再调一次又炸 → 客户端收到 500 而非 503 → 礼貌退避失效，客户端狂轰滥炸（136 实证 3033 次 ERROR、队列持续爆满）；附带监控接口裸迭代 `processing_tasks` 偶发 dictionary changed size | `update_status` 增加 `error=None` 形参；所有 `processing_tasks` 迭代改为 `list(...)` 快照（未 commit） |
| 2026-09-20 | tpool 真实线程在 `logging` 里触发 eventlet green `current_thread()` → `patch_function` → `imp.acquire_lock()`，导入锁被主线程挂起 greenlet 持有 → worker 永久阻塞 → 任务持 `_cmove_lock` 不放 → 全站假死 24h+（HTTP 200 但零处理，py-spy 实证） | `fix_logging_locks_for_eventlet()` 增加 `logging.threading = original('threading')`（未 commit） |
| 2026-09-18 | GE 乳腺 DCE 减影序列（ImageType `DERIVED\SECONDARY\OTHER\SUBTRACT`）被衍生过滤误杀：pydicom `MultiValue` 非 `list/tuple` 子类 → 白名单对 ImageType 其余值从未生效 | 白名单加 `SUB`；`is_derived_series` 与 `organize._is_derived_series` 入口统一 MultiValue→list（未 commit） |
| 2026-05-14 | '3D' 关键词误杀原始 MR 序列 | 17ee220 移除 |
| 2026-05-14 | QueueWatchdog 误报 | e8da48b |
| 2026-05-15 | GE Propeller (RM) 序列 MR_clean 不识别 | d2530db |

## 存量数据修复记录（一次性行动，勿重复执行）

- **Y 轴翻转 nii 批量恢复（2026-08-30 完成）**：33364 个受影响文件全部恢复并逐像素 GT 验证（corr=1.0000），header 标记 `REVERTED_2026-08-28`。脚本：`test/verify_restore.py`、`test/backfill_marker.py`、`test/gt_check.py`；清单：`test/output/xray_affected.json`。
- **预览图全量重生（2026-08-31 完成）**：35014 个序列目录，34926 ok / 88 SKIP / 0 ERR，用 D14 最终代码覆盖全部旧预览。日志 `logs/regen_all.log`。
- **PR 垃圾目录清理（2026-09-01 完成）**：75 个 `*_KEY_IMAGES_PR` 目录删除，75 个 xlsx 清除 152 行 PR 记录（备份 `.bak_pr_clean`）。脚本：`test/clean_pr_junk.py`。
### K13. 长CT超过1,024层跳过几何计算及历史校验放行缺口（2026-10-02，本地修复、生产待部署）

CT_YOLO第17项用户提供2,432层PACS客户端导出，与历史C-MOVE的Series/SOP UID及HU不同，保留来源差异。导出IPP步进−0.45mm、SliceThickness=0.9mm、SpacingBetweenSlices=0.45mm。直接跑本项目捆绑dcm2niix独立生成+0.45mm错误头；全部637,534,208源HU体素与本次转换精确相等，原2,432文件SHA未变。此前历史NIfTI派生修正版与历史旧图像素全等，不能称作等于新导出。

已定位执行文件触发边界：1,024层正确，1,025层开始错误。上游2025-05-19 f6b6cda在sliceTimingCore加入dim3>kMaxEPI3D的early-return，跳过headerDcm2Nii2；2026-05-13 1cd1620修复。仅加/删该条件的编译实验能切换6项合成序列的故障；带guard构建与捆绑执行文件的Z列/原点/层序/q-s冲突全部一致。版本横幅v1.0.20250505不能唯一证明构建commit，绑定执行文件SHA与行为。C++float层距仍能积累约0.178mm误差，最终出口按全部IPP重建及角点位置校验。

本地v3修复：源像素无法匹配则CT拒绝成功、保留DICOM；全部源头可读、Study/Series/Frame UID一致、SOP唯一、矩阵维度一致及非多帧才可建立当前真值几何；缺身份或头子集不得默许。preferred affine正确但有效q/s冲突也修正；shear无法由qform表达时禁用qform、保留精确sform。物理角点误差>0.05mm即修正，真实HU精确保留。缓存几何策略20261002-source-pixel-geometry-v3，阻止旧NIfTI缓存静默复用。此前O(N)排序、Python行列/有符号步进、wrapper output_format传参、可选metadata成功语义及所有校验状态留痕修复保留。

最终补丁对完整真实17导出转换重放通过，全部637,534,208体素保持原值与次序，q/s一致且匹配源几何。历史Python防线究竟为何没有修正那次旧下载，具体运行时分支仍不能唯一恢复；不把故障注入当历史诊断。没有技师或FFS错误证据。

本地python3 -m pytest test/ -q：46通过、2eventlet专项因未安装环境跳过。生产136/193未部署、未重启，Windows实证待复核；193于2026-10-02核对3运行/17排队/3并发上限，不能为本补丁中断其他下载。独立193环境验证目录使用生产解释器及同SHA转换器48通过，包含2项eventlet专项、无跳过；不属于生产部署，原进程及生产源码未动。

全CTA1,831序列重新审计风险：1,138序列超过1,024层，不是1,138均已污染；16几何候选人工12颠倒/4头脚正常，全部继续隔离。旧53/65拉伸分别有约2倍/1.64倍q/s间距冲突。新CTA门禁1123待源复核/16隔离/692头相容，整库源像素验证未闭环。详../CT_YOLO/docs/CTA017_DIRECTION_INCIDENT_20261002.md。

存量修复检查点：本项目test/output/cta_slice_count_v1、cta_slice_count_guard_injected_v1、cta_slice_count_no_earlyreturn_v1为无患者信息的可恢复根因实验；真实源审计和独立修正版在CT_YOLO/derived/anatomy_sensor_v3/20261001_phase0/direction_incident_v2。未覆盖原下载目录或批量修改1,831源图。

- 2026-10-02：生产几何v3剩余验收已移交[具体交接清单](CTA_GEOMETRY_V3_PRODUCTION_ACCEPTANCE_HANDOFF_20261002.md)，下载空闲时实施；不阻塞CT_YOLO存量数据清理与主线。

**2026-10-22补充：K13历史存量四肢范围（非本次生产代码故障复现）**。CT_YOLO对2609＋supplement索引7051原生NIfTI核验，43初始header／metadata／解剖冲突及4同检查保守隔离，47原源held。5项q/s冲突有限计划中4项通过同次重建物理对齐与元数据端点佐证，发布保留头后载荷的独立修正版，原源SHA不变；PJT151为旧+0.9mm／qform约+0.45mm而端点及厚重建支持−0.45mm，兼有倒置与两倍拉伸。1项未达冻结门槛不放行。并非246个>1024层序列全部有错。

PJT059原1025层与153层厚重建在原物理框架下对齐但共享解剖方向疑点，不能单因>1024盲修；PJT124仅691层但xlsx数量／面内间距／IPP与图像身份冲突，需匹配原始DICOM。FFS／mirror_relayout均不足以唯一归因。PJT203用户撤回，为正常上举摆位。当前无证据证明新生产转换路径仍有同一缺陷，未部署／重启或修改本项目生产代码。技术恢复角色不解封临床测试。

可复用入口为兄弟项目[治理报告](../../CT_YOLO/docs/LIMB_NATIVE_GEOMETRY_AUDIT_AND_REPAIR_20261022.md)、`configs/native_geometry_holds.json`与222独立`derived/native_geometry_consumer_release_20261022_v1/`。4份修正仅为同次重建／元数据佐证等级，非完整原DICOM像素验证；剩余原源保持隔离，原始DICOM补齐后按源探针路径继续，不在QC／预览层盲改源CT。

### K14. PACS 返回重复序列条目 → 二次 organize 崩溃并覆盖首次成功结果（2026-10-09，本地已修复、193 待重启）

- 事故：M26052802565 任务整体失败，报 `Series conversion failed (all series): cannot access local variable 'pydicom'`。
- 完整链条（193 日志实证）：
  1. C-FIND 返回的序列列表中 Series 401/402 各出现**两次**（同一 accession 下多 study 复用相同 SeriesNumber+SeriesDescription，或 PACS 重复返回）。`_query_series_metadata` 不去重。
  2. 下载循环对重复条目各发一次 C-MOVE（日志：Series 402 完成于 16:12:00 和 16:12:58 两次），`on_series_downloaded` 回调也触发两次。
  3. 第一次 organize：无缓存 → `if not modality:` 分支内 `import pydicom` 正常执行 → 写 metadata 缓存（含 modality）→ 转换成功。
  4. 第二次 organize：缓存命中使 modality 非空 → 条件分支被跳过 → `import pydicom` 未执行 → 函数末尾 `isinstance(sample_dcm, pydicom.Dataset)` 抛 `UnboundLocalError`（HEAD 快照复现验证通过）。异常被 organize worker 记为 conversion_error，**覆盖了第一次的成功结果**。
  5. 附带数据风险：若重复条目是**不同 SeriesInstanceUID**（多 study 同 SeriesNumber），两序列文件会混入同一 `{num}_{desc}` 目录，转换出混合体积。
- 修复（三层）：
  1. `organize.py`：`import pydicom` 提升为无条件导入（消除崩溃本身）。回归 `test/test_organize_cached_modality.py`。
  2. `unified.py:_query_series_metadata`：按 SeriesInstanceUID 去重，重复条目记 warning 丢弃（消除重复下载/回调）。
  3. `unified.py:download_study`：新增 `_resolve_series_dir()`，检测目录名冲突——不同 UID 映射到同一 `{num}_{desc}` 目录名时追加 UID 后缀（防止数据混合）；同一 UID 重复解析（主流程/重试）返回同一目录。
- 教训：目录命名键（SeriesNumber+Description）不是唯一键，只有 SeriesInstanceUID 是；任何"以缓存存在与否分支"的代码路径都要保证分支两侧的局部变量一致可用。

### K15. RF 模态未列入 2D X-ray 家族导致预览三视图化 + nii 布局未归一 —— 已修复（2026-10-19，待同步服务器）

- 现象：X-ray_YOLO 侧发现 RF（胃肠机）胸片预览为 8838×2946（3× 宽黑画布，仅左 1/3 有图像），平台 nii 视图旋转 90°。实证 accession 521112900030DR。
- 根因（两处同源遗漏）：
  1. `convert.py` dcm2niix/python-libs 的逐文件 2D 分支 `modality in ['DR','MG','DX','CR']` 不含 RF → RF 落入"整序列单 nii"的 3D 分支，`normalize_2d_nifti_display` 探针归一化未执行，nii 保持 dcm2niix 原始 (cols,rows) 布局。
  2. `preview.py is_2d_xray` 同样不含 RF → 单文件 2D RF 序列走进 `_generate_3d_triplane_preview`，三面板横拼（3×宽），仅 axial 面板有内容。
- 修复（2026-10-19）：5 处 2D X-ray 模态清单统一补 'RF'（convert.py 两分支、preview.py is_2d_xray、metadata.py read_all ×2、unified.py read_all）。`pytest test/` 139 passed。
- 未纳入 XA/US：XA 常见多帧造影（cine），逐文件 2D 化可能误拆 multi-frame；如出现需求再专项评估。
- 存量数据：修复前下载的 RF 序列 nii 布局与预览均不可信，需重下；X-ray_YOLO 侧以 preview/nii 长宽比一致性扫描圈定（geometry_audit）。
- static/src 为旧快照，本次未同步。

### 2026-10-23 K13续：v3部署状态已更新，v4完整CT输入门禁新增修复

10月9日HANDOFF已记录136／193部署，2026-10-23对现193 P3650生产目录只读核SHA确认v3，旧“生产待部署”系10月2日历史。研究双3090已迁188。新审计实际复现Python读头／读像素丢末片、混矩阵保留多数片、缺源身份后仍success，以及单文件多帧CT绕过门禁。新增v4本地修复且普通单层保持通过；全套152通过／2 eventlet环境跳过，24层真实HU逐值全等。当前生产仍v3，未部署或重启，不能宣布新缺口已在生产消失。具体补丁与空闲验收见[完整交接](CT_GEOMETRY_V4_COMPLETENESS_HANDOFF_20261023.md)，现场解释器独立验证证据亦在交接链接。

转换阶段保留原件，不等于10月18日最终交付清理后永久保存原件；本轮不更改D24。源标签自身错误、均匀缺失输入和探针外像素损坏仍是证据边界。

2026-10-23补充验收：当前生产Python3.12／eventlet／实际生产转换器副本的独立快照全集154通过、0跳过、0失败，源码绑定一致且生产4文件SHA前后未变；无全局包安装、部署或重启。这取代“仅本地152／2跳过”作为候选补丁运行环境证据，~~生产切换及Windows实证仍pending~~。

**2026-10-23 生产切换已完成（193）**：队列空闲窗口部署 convert.py/constants.py（md5 与本地补丁一致），`backups/pre_v4_20261023_convert_constants.tar.gz` 留存 v3 备份；生产解释器对部署后源码跑核心回归（test_ct_source_completeness/orientation_fix/conversion_failures/d24_delivery/organize_cached_modality/mr_clean_exclusions）**131 通过／0 失败／0 跳过**（eventlet 专项真实执行）。旧 PID 544624 精确 SIGTERM 后确认退出，新实例 PID 2223784 监听 5005，HTTP 200、PACS connected，`CONVERSION_GEOMETRY_VERSION='20261023-complete-ct-source-geometry-v4'` 生效（缓存指纹自动失配旧产物）。unified/metadata/preview 的 RF 补充此前已在产（SHA 核对一致）。**136 仍待用户手动更新**，正常生产下载路径验收（≤1024/>1024 层、斜位、缺片拒绝等）随真实任务持续观察。

### K16. 多任务大体积 QC/预览的整卷副本导致内存墙风险 —— 已修复并部署193（2026-10-24）

- 现场：193（46.8 GiB）运行多个服务，可用内存约 2.75–4.8 GiB、2 GiB swap 已满，但当前无持续 swap I/O；可查日志未见 OOM/MemoryError。DICOM 服务 RSS 约 1.5–2.5 GiB、VmHWM 5.2 GiB，任务间回落，未证明存在泄漏。
- 根因：单序列 QC 先 `get_fdata()` 生成 float64 整卷，再转 float32、做全量 `np.isfinite` 和索引复制；三视图 canonical 后又复制 float32 整卷。默认 3 任务 × 每任务 2 converters，峰值可在阶段重叠时叠加。`MAX_PENDING_SERIES` 只管目录队列，不能限制这些数组。
- 修复：见 D25。QC 延迟缩放并先抽样（浮点仍先过滤非有限值），三视图用懒重定向仅读取切片；全局重处理默认 2 槽并带低内存防叠加/单工作防饿死。代码审查曾发现 `np.asanyarray(dataobj)`、直接 canonical、NaN 抽样顺序及循环轴排列问题，均已补真实回归后解除。
- 验证：166 passed / 2 skipped；48 方向逐一对照；512³ 非单位仿射基准 QC 2326→663 MiB、预览 920→168 MiB，p98/切片值一致。193 已同步全部改动并核对 md5，生产解释器 145 项回归全过后于 2026-10-24 重启（PID 2002530）；HTTP 200、PACS connected，客户端已自动重试原任务。136 未同步，生产内存峰值仍需随真实大体积任务持续观察。

### K17. 下载恢复水位高于清理能力，C-MOVE 持锁永久等待 —— 已修复并部署193（2026-10-24）

- 现象：重启后 3 个 running、6 个 pending，最早任务超过 2 小时停在 40% `Downloading DICOM files`，无 C-MOVE 网络连接；C-ECHO 正常、SCP 1235 在监听、HTTP 正常。
- 根因：任务 519102102092CT 于 16:09:28 读到 `Disk free space low (129.65GB < 130.0GB). Pausing downloads until free >= 160.0GB...`，随后在 `_wait_for_disk_low()` 内持 `_cmove_lock` 等待。实际配置为下载暂停 130/恢复 160，但自动清理只在空闲 <60 或 results ≥180 时触发，且清理目标最多 70，不可能满足 160 的恢复条件。等待只记录一次日志，表现为“卡死”；与新增内存背压无关。
- 处置：用户选择不删除文件，将 193 的 `DOWNLOAD_LOW_WATERMARK_GB` 改为 100、`DOWNLOAD_HIGH_WATERMARK_GB` 改为 120（当前空闲约 129.7，重启即恢复）；`_wait_for_disk_low` 增加每 5 分钟等待日志。`test/test_disk_backpressure.py` 覆盖恢复线和周期日志。
- 验证：本地 168 passed / 2 skipped，生产解释器 147 passed；193 新 PID 2676150。重启后 C-MOVE、转换和 ZIP 均恢复，M20091202427 已完成，其他任务继续推进。D10 已记录水位一致性要求；136 未同步。

### K18. 136 旧版 X-ray 全黑/全白/XY 颠倒 —— 当前193未复现，已补交付门禁（2026-10-24）

- 用户报告：Z21050200397 的 V04_0016/V04_0014 全黑，Z24031801632 与 Z21051000117 胸部横向/XY 颠倒，Z21052001013 全白。`logs/app (4).log` 未覆盖这些检查，无法从该文件还原旧处理链。
- 从193重下四个检查并逐张读取预览与主 NIfTI：均为正常直立胸片，灰度分布非恒定，方向无横向；旧问题在当前版本未复现。Z21051000117 目录中的 `*_ROI1.nii.gz` 是 ROI 而非主图，不能误作主图比较。
- 决策见 D26：真正空白源图放弃、不可信归一化回退、最终失败不交付、NPZ/源文件递归清理且 fail closed。新增回归 175 passed / 2 skipped，终审无阻断项。193 已完成同步、生产解释器 154 项回归并重启（PID 3086791），新缓存/水位配置同时生效，重启后已有 3 个任务完成。136 仍是旧版，需用户手动同步后才能获得这些保证。

### K19. 缓存达到180GB后普通清理无法恢复下载水位 —— 已修复（2026-10-25）

- 现象：3 个 running 超过 1 小时，24 个 pending；磁盘空闲约 39.95GB，下载等待恢复到 60GB。普通清理反复报告“所有文件都属于活跃任务”，仅删除少量非缓存旧结果，无法达到恢复线。
- 根因：缓存上限扩至 180GB 后占满空间，LRU 只在保存后按容量淘汰，普通结果清理排除 cache；磁盘水位不足时下载持锁等待，客户端断连也无法解除。不是 PACS 故障，也不是新增内存闸门故障。
- 修复：见 D27。LRU 同时按容量与 `CACHE_MIN_FREE_GB` 淘汰，并在启动及普通清理 `finally` 中异步执行；真实空闲重采样处理硬链接；save/copy 与淘汰互斥，锁为 eventlet 原生 OS 锁。运行中同 accession+options 复用任务，避免断连重试制造重复下载。
- 验证：本地 193 passed / 3 skipped；193 生产解释器 173 passed（含 eventlet 专项）。新进程 PID 4066592，启动 LRU 淘汰 107 个旧缓存条目，空闲恢复至 60GB 以上（复核时 81.84GB），C-MOVE 与完成任务继续推进。真实重复提交复用原 task_id；M23110801983 重连后 `Completed (from cache)`，ZIP 下载 234,724,037 字节成功。

### K20. 单序列几何标签为空导致 `float(NoneType)` —— 属源数据拒绝，非转换器故障（2026-10-25）

- 案例：Z23063000083 的唯一序列 101_Unknown。dcm2niix 已生成 NIfTI，但 CT 几何核验在 `build_dicom_truth_affine()` 的单层步进计算中读取 `SliceThickness=None`，直接 `float(None)` 报错，最终按 `CT geometry not verified` 拒绝。
- C-FIND 同样未返回 SliceThickness/PixelSpacing/IOP/IPP 等可选几何标签（PACS 不保证这些字段完整），说明属于源数据几何信息缺失/不完整，不能靠 dcm2niix 成功输出反推坐标可信。失败序列按隐私策略删除，整检查因唯一序列全部失败而失败，无 ZIP。
- 阻断语义：部分序列失败不会株连整检查；有任一成功序列时任务部分成功，失败清单写入 `conversion_errors`。只有全部序列失败（本例仅 1 个）才使整个检查失败。若需处理此类数据，应补充可靠几何标签或明确人工可接受的回退规则，不能静默假定层厚。

### K21. 结果 ZIP 权限异常导致 HTTP 回传 Permission denied —— 已修复（2026-10-27）

- 现象：其他 agent 报告部分结果为 200（只写不可读），日志确认 Z24030601798、M21053102971 的下载请求连续 `PermissionError: [Errno 13] Permission denied`。排查时异常文件已于 15:27 被外部改为 600，279 个现存 ZIP 均可读，无法从日志唯一确定 200 的初始来源；进程 umask=0002，不是当前进程默认权限导致。
- 修复：`create_result_zip` 完成后显式 `chmod 0o640`；缓存保存和缓存命中复制也显式设置 0o640，避免依赖 umask 或历史权限。新增生成与缓存权限回归。
- 验证：本地 195 passed / 3 skipped，193 生产解释器 175 passed；重启 PID 313858。重新注册两个原失败检查后均 `Completed (from cache)`，HTTP HEAD 200（约 887MB/935MB），新结果 ZIP 权限均为 0o640。

### 2026-10-30：217研究导出缺少独立权限与发布门（设计阶段）

本机app.py的任务、下载、配置等路由未见按客户端/数据集隔离；状态包含logs/result/error，元数据Excel默认含PatientID/AccessionNumber/StudyDate。现有网络阻止217访问193，不能据此把原API或原ZIP视为安全研究出口。候选方案见H217_RESTRICTED_RESEARCH_EXPORT_DESIGN_20261030.md，未部署；生产逐文件版本一致性未在本次重验。

2026-10-30更新：上方217导出缺口已通过独立出口阶段1解决，详H217_RESEARCH_EXPORT_DEPLOYMENT_20261030.md。5005原API未作全局认证改造，旧Excel仍含原字段；仅新出口使用净化后发布物。原生DICOM/新PACS获取/OCR与面部处理未实现，真实病例须可信端逐文件像素证据，未做临床数据发布验收。193时钟当前未NTP同步；不能把证书/授权正常联调视为可信授时验收。新服务启用后的整机重启持久性也尚未实测。

2026-10-30 多日传输补齐已部署193/217：固定批准最长14天、600秒自动续租，持久队列/退避/断点/重启恢复及磁盘背压；249本机通过/3跳过，193生产解释器229通过，54研究专项。真实SIGKILL与网关重启后续传/SHA、安全撤权均通过。并发冲突404误判、成功后残留error和网关TIME_WAIT重绑失败均已修复；证据详部署说明。原5005 PID2166351保持；新PACS获取未接入、整机重启/14天现场耐久未测。211直连217/187管理SSH仍异常，本次通过222既有SSH转发完成且不改防火墙；根因待独立查验。

### 研究cohort实际范围（2026-11-05）

固定获取/审核/子批发布/自动接收后台已部署并通过两个无临床来源的合成检查；真实病例尚未登记，真实PACS新获取、实际像素/质量审核规则、持续多日与整机重启仍未实测。未知来源的像素不得因NIIfTI/NPZ转换或元数据清理而自动获批。临床5005进程保持，新增组件不修改原转换/QC策略。队列和实例边界见`H217_RESEARCH_COHORT_WORKFLOW_20261105.md`。

2026-11-08：193/136固定来源已接入受控研究通道，两源真实队列、历史产物强ETag及Range通过；不代表已做136真实新获取/像素审核。CT_YOLO固定240检查已在双端登记，原选单SHA绑定，尚未启动。193研究区约83GiB空闲，保留50GiB且逐检查需3倍单例上限的容量闸门；源获取/发布/传输累计预算不预留磁盘，240例完成时间及全量容纳不能保证。缺真实文件审核仍HOLD；不自动删临床结果。

2026-11-08研究滚动缓存已上线并真实合成回收/重启验收：未确认不删、全局32GiB/逐cohort窗口1、原预算保持。真实心脏3待审/1容量/236未获取；没有真实ACCEPTED。原5005缓存约146GiB且上限180GiB仍是独立容量来源，40GiB/80GiB空闲线方案等待用户批准自然空闲重启，当前未改。详H217_ROLLING_CACHE_20261108.md；此前“研究副本永不回收”描述只适用于未启用此root策略的旧批次。

2026-11-08末次更新：原5005已按既有授权空闲维护，cache上限40GiB/空闲线80GiB生效、原LRU降至约39.96GiB，实际空闲180.4GiB；此前“等待重启许可”是已纠正的中间状态。真实heart为4待审/236待取，容量HOLD已解除、源预算保持；原5005实际为手工进程，开机托管未变。最终113项专项通过，详滚动报告。

## 2026-11-09 旧cohort背压导致新来源饥饿——已修复

固定注册顺序的worker在旧批次PENDING/CACHE_BACKPRESSURE时每tick消耗唯一processed机会，使新登记来源一直全PENDING。现轮转最后处理cohort，114相关测试通过；研究worker已部署，临床5005未重启。公平调度不解除真实审核或临床队列/容量限制。

2026-11-09 固定集内部配额设计修正（193原三scope已生效）：旧登记100GiB下载累计上限按发布量约三倍预留时，可能在240例固定集尚未完成前耗尽；源剩余空间充足不等于累计预算未耗尽。新独立root病例策略按原N/B推导有限上限，保留计费和原spec身份；双额原子扣账避免transfer失败后遗留仅published扣费。源实际不足、异常单例及未知发布仍明确告警/对账，不自动清零或重提。详H217_APPROVED_CASE_BUDGET_POLICY_20261109.md。

2026-11-09实际交付补充：原heart4/X-ray2旧待审已按root上游来源契约恢复本地验证并有真实发布，5秒只读心跳已上线；固定病例预算198项版本三运行SHA已与193一致，原spec/registry/source-contract哈希及登记瞬间计费不变，5005未重启。217收到三份签名预算旁证（research-dev UID1003、0600），原登记回执/审批状态闭环不代表下载或项目验收完成。193的X-ray当前仍CLINICAL_QUEUE_BUSY，需用户决定有界等待；193:9997当前NOT_CHAT_CAPABLE，模型失败时使用本机8789人工审批页。完整边界与私有维护回执名见上述两份交付说明。

2026-11-30，固定分片耗尽后其余两台空闲的问题已在现役1,840例获准范围修复。完整批次及多日吞吐仍需以最终回执核对。详[三来源实际回执](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-11-30-三台采集服务器共用剩余工作)。
2026-12-12 晚间，A800 临床 Web 和 8444 读取在线时，独立研究 worker 仍可处于 `Exited (0)`。复查停在 `PENDING` 的批准任务时同时核对 worker 实际运行和新派单，不能仅用 HTTP 健康判断。已在原容器恢复并分担 32 项未派检查。[现场验收](H217_THREE_DICOM_SOURCES_20261127.md#2026-12-12-晚间恢复-a800-并分担未派项)

2026-12-12，A800 Web 的 ZIP 成功状态不能证明每个序列都已收到。容器 `app.log` 中 10:34、11:15 UTC 启动的两次工作流分别有 1、6 个序列在 C-MOVE 初次请求和重试时均返回 `0xCC00`，两次均生成 ZIP。前一项已获回执，后一项最初被研究端格式校验拒绝。旧版重试分支对非成功状态只记日志，未更新永久失败计数。2026-12-13 已替换该逻辑，另见 [K22 现场核查](PACS_RETRIEVAL_COMPLETENESS_20261213.md)。
