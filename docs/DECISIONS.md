## D61 · 大序列独占重处理与 CT 分层写盘（2026-12-25）

重处理估算达到服务有效限额的四分之一时，先让在途重处理结束，再准入一个大作业。阈值最高 16 GiB，未读到限额时用 8 GiB。等待可取消，普通序列沿用加权并发。对尺寸一致的多文件单帧灰度 CT，转换支持独占下逐层解码并写入磁盘映射，NPZ 沿用原有逐层归一化与隐私清理。记录独立操作编号、失败阶段、估算、服务余量、并发和 cgroup 事件，避免将内存故障写成普通 QC 低质量。见[内存诊断与验收](H193_MEMORY_DIAGNOSIS_20261212.md#2026-12-25-大序列独占和逐层写盘)。

## D60 · 193 转换容量与服务组文件缓存回收（2026-12-25）

193 Web 服务组软限 24 GiB、硬限 28 GiB，沿用 D48 按体素估算与 2 GiB 转换余量。任务并发按现有 4 CPU 配额维持 3。每 30 秒检查在途任务、PSI、文件页和有效预算。干净文件页造成明显预算缺口时，向目标服务组的 `memory.reclaim` 发起最多 2 GiB 的缓存回收请求。回收阈值仅用于保留转换通道，应用仍可使用软限以内的预算。按 cgroup 样本、自然任务完成情况及 OOM 增量验收，依据见[193 内存诊断](H193_MEMORY_DIAGNOSIS_20261212.md#2026-12-25-193-文件缓存复发与在线扩容)。

## D59 · 独立动态期相的空间卷资格与源时序证据（2026-12-23）

真实乳腺 MR 回放表明 GE VIBRANT Mph+C 的 PhN 和厂商减影公式系列，在每个独立 SeriesInstanceUID 中保留整次采集的 NumberOfTemporalPositions。只在厂商、3D、明确期相标签/公式、TemporalPositionIdentifier 与每层一致的单期标记齐全，且实际层位无重复时接受独立空间卷。原有方向、矩阵、层距、SOP、完整性等核验继续执行。73 个已恢复的真实空间卷通过新筛查及原输出体素数量核验。缓存指纹同步升版。

Siemens dynaVIEWS/quick3d 1+N 的完整减影组优先使用逐实例 AcquisitionNumber 和 AcquisitionTime，看到真实时钟与标签冲突保留待核。仅在声明组完整且系列号唯一时允许编号顺序。Philips sdyn_eN、sdyn_N 与 dyn_eTHRIVE 的来源和期相独立登记，源 temporal ID 不等于 NIfTI frame index。实际 sdyn_N 的 ImageType 可为 ORIGINAL，仍按明确厂商减影命名分类。新源证据包括源帧数、层位摘要、唯一时钟、采集与时间标记、缩放对和引用实例集合摘要；输出位次及跨期灰度可比性仍须独立确认。MR 语义版本 v2.4、研究空间筛查指纹更新。详情见 [本项目真实回放](../../breast_cancer/manifests/inbox_dicom_evidence_20261223.json)。

## D58 · 区分 DWI 信号、普通 ADC 和指数 ADC（2026-12-21）

同一采集可输出三类图，协议名和代表层 b 值可相同。用 `ImageType` 的独立多值项区分，明确的定量图标记优先于共享的 `TRACEW` 等采集标记。沿用协议名的图像仍需看具体输出。相冲突的定量图标记保留待核原因。证据见 [MR 语义和回放](MR_SEMANTICS_V2.md)及 `test/test_mr_semantics.py`。

`EADC` 独立命名及分组，防止纳入普通 ADC 计算。只调整清洗表、语义和可选命名，PACS 收取、逐实例排除、像素和层序不变。D6 的接收过滤指纹不变，D30 的 MR 结果缓存使用新版语义和配置摘要。

## D57 · 科研任务整组核验，西门子 MOSAIC 按卷计数（2026-12-13）

用户查看 [481 张示例](../test/mr_481.html) 后确认，科研任务遇到混杂、残余层或无法核实相位归属时排除整个序列。D55 保全分段仅用于普通任务。先按 D51 核对传输，再逐实例及逐帧核实方位、网格、图像类型和分组。明确标注、关键帧、定位像、剂量记录、AI 结果优先排除。合格的 T1WI、ADC、rCBF 等可以保留。

西门子 MOSAIC 的一张拼图代表一个体积。核对私有层数、时间顺序与解包结果，不能套用单层或最低文件数规则。研究进程提交前核验 Web 能力，科研与普通缓存分离。见[判定和验证](MR_REPEAT_AND_CARESTREAM_20261213.md)和[两机 QC 复核](QC_AUDIT_193_A800_20261213.md)。

## D56 · 新清单一次授权，按实际交付分配来源（2026-12-13）

同一项可由多个指定来源取图时，211 以经核准的检查并集作为范围。未分配项在 211 保留。发送前先固定子批次、来源与成员。217 独立验签安装、启动和签收。读取失败只在证据充分时允许一次换源。已有固定任务都保留原语义。见[217 自动按需取图](H217_POOLED_DISPATCH_20261213.md)的签名回归和不同吞吐模拟。

## D55 · 重复层位 MR 按实测空间网格保全原始实例（2026-12-13）

193 的四组经典单帧 MR 已收齐，层位重复次数不齐。原生转换失败会留下可读三维文件。现在每次原生尝试独立暂存，失败、总量不符或重复不齐时按 IPP、IOP、间距和源身份重建。优先按采集属性区分，只在完整重复的层位排列可复验时按实例顺序输出空间卷。其余按独立平面或同位置重复图像保存。逐张核对像素，时相映射统一标为未验证。元数据、打包、缓存校验均保留分段界限。证据见 [K25 复现与验收](MR_REPEAT_AND_CARESTREAM_20261213.md) 和 `test/test_mr_stacks.py`。

## D54 · 已签收乳腺 MR 的清单独立于临时下载许可（2026-12-13）

217 保留原批次、来源和完整发布摘要绑定的公开清单。读取单据与获取新文件分别执行相应权限核验。证据见[三源验收](H217_BREAST_MANIFEST_READBACK_20261213.md)。

## D53 · 对重复空回的 0xCC00 逐实例核对交付范围（2026-12-13）

193 同一检查两次只取到 26/27。双模型 IMAGE 查询确认，失败序列只含一个按既有策略应排除的 MR 衍生对象。两个模型来自同一 PACS，不能证明像素可读。两次整组空回后，仅在同一检查、序列、SOP 清单及过滤依据全部吻合时按实例排除。原始图像、白名单和不确定对象仍须实际取回。允许对同一实例使用一次已协商的 Patient Root 补取，计入 D51 原预算。索引排除单列，禁用该结果的缓存。见[实测、条件和边界](H193_RELEASE_AND_CMOVE_20261213.md)。

## D52 · 研究交付按受保护的批次绑定轮转（2026-12-13）

新登记会因早期大批产生的数千个文件而长期等候。217 在单个写事务内从所有可执行授权选择最久未轮到的批次，批内优先收完已展开的检查。普通程序无法用请求中的项目名创建调度优先级。只复用未变的登记索引，逐次核对配置、文件属性和源端许可。[接收调度与补件](H217_DELIVERY_TURNS_20261213.md)

## D51 · 按取图计划验收，分开记录传输、过滤和转换（2026-12-13）

12 月 11–12 日，193 和 A800 的旧日志中有 8 份取图缺项但已生成 ZIP 的结果。一次断线能让后续 15 个序列从未发出请求，重试仍失败的序列也能进入成功统计。见[日志、旧包与发布核对](PACS_RETRIEVAL_COMPLETENESS_20261213.md)。

- 同一次工作流复用一次成功结束的 C-FIND 清单。核对可用的检查级序列数、序列级实例数、C-MOVE 终态和实际接收的去重 SOP 数。数量未知时要求完整 IMAGE 索引。关闭旧关联后继续剩余计划。
- 每次尝试独立暂存，核验通过才交给转换。整序列最多请求两次。小序列满足补取条件时按 IMAGE 索引逐项重取，每序列最多 16 项，每次检查最多 64 项，限制对 PACS 的额外负载。
- 2026-12-26，科研、浏览器和 API 默认按序列交付。计划执行完且至少有一个合格序列时打包已核验输出。科研参数仍负责每组影像的适用性，专用签名 CT 取证流程仍执行其独立的完整性契约。缺项 ZIP 含 `retrieval-warning.json`，记录计划数、验证数和跳过的位置，并跳过服务器缓存。
- 2026-12-26，普通单帧 CT 两次 C-MOVE 都成功且收到同一批唯一实例时，以实收头核验三维连续性。仅当一个规则网格符合一致的坐标系、轴向、像素间距、期相和重建属性，且无重复或过滤实例时，允许查询数与实收数不同。差异进入 ZIP 警示并禁用缓存。明确的 DIMSE 失败以及无法核验的网格仍按失败组排除。[193 实证](H193_RELEASE_AND_CMOVE_20261213.md#2026-12-26-ct-查询实例数与实收数量不一致)
- 页面以黄色显示部分取图的 `Complete (n/总数)`，可用时同页提供 ZIP。全组失败显示红色 `Retrieval failed (0/总数)`。流程中止、查询失败和无可交付序列仍失败。批量 ZIP 可同时包含完整检查和有缺项说明的检查。

## D50 · 乳腺项目保留报告关联键（2026-12-13）

用户明确 217 是院内受限科研端，乳腺项目的 `PatientID` 和 `AccessionNumber` 保留源原值用于报告匹配。脱敏字段为姓名、电话、身份证号和住址。按现有源授权交付其余技术数据，多期检查以检查号核对，患者 ID 用于患者级关联。[现场与候选](BREAST_RESEARCH_DELIVERY_AUDIT_20261213.md)

## D49 · A800 Web 资源与并发（2026-12-12）

仅调整 `dicom-download-a800`。Docker 上限设为 16 个逻辑 CPU、64 GiB 内存，保持 512 PID。沿用 193 的 3 个 Web 任务、每任务 2 个转换线程、全局 2 个重处理槽。研究端每个来源最多派 3 项，C-MOVE 仍串行，等待取图时可并行转换或打包。保留 D48 的按体素预留、2 GiB 安全余量与磁盘清理阈值。

重建时使用 [A800 配置示例](../deploy/a800/runtime.env.example) 中的容器参数。`python -m src.web.app` 导入 `src` 时即初始化重处理槽，早于 Web 读取 `.env`。本次实测默认值为 2。若需覆盖该值，必须在启动进程前设置 `HEAVY_PROCESSING_MAX_WORKERS`。详见[现场验证](H193_MEMORY_DIAGNOSIS_20261212.md#a800-web-扩容)。

## D48 按 cgroup 工作集准入并等待队列完成（2026-12-12）

12 月 11 日 193 的 954 条采样显示文件内存占比中位数 92%，D47 首发门控回放全部等待。12 月 12 日 A800 同类任务在定向释放旧 ZIP 缓存后恢复。重处理准入只在低回收压力且统计完整时计入非活跃干净文件页，保留 2 GiB 安全余量。按实际 DICOM 头预估，空闲且持续无预算时停止工作流，禁止在转换线程未退出时交付。保留 C-MOVE 互斥与原资源限制。大压缩源的跨轴读取使用临时映射，NPZ 三视图单遍取片。见[三端实证与剩余边界](H193_MEMORY_DIAGNOSIS_20261212.md)。

## D47 · 可取消的按体素加权背压与分块处理（2026-12-12）

固定 120 秒内存等待会把暂时压力放大成整批转换失败，单纯扩大 cgroup 或限制 worker 数又不能区分大小体积。决定保留现有工作流，在 heavy 闸门上同时限制 worker 数和已预留 GiB；按 DICOM/NIfTI/NPZ header 估算峰值，等待期间响应 Web 任务取消，不再逐序列超时判失败。等待循环必须显式 `time.sleep()` 让出 eventlet hub：空闲 worker 会使 acquire 立即返回，生产烟雾测试曾复现 busy-spin 饿死取消回调。QC 保持“先过滤非有限值、后等距抽样”语义并按块读取；NPZ 按 canonical Z 轴流式写 float32；NIfTI 修复使用磁盘 memmap 和分块 gzip；三视图继续懒重定向。首发三端并发保持 1，是否恢复 2 由 soak 另审。设计见[内存背压与分块处理](superpowers/specs/2026-12-12-memory-backpressure-streaming-design.md)。本地全量 827 passed / 4 skipped；512³ 合成峰值 QC 172.7 MiB、NPZ 138.1 MiB、NIfTI 修复 682.0 MiB。193 与 A800 的生产 eventlet 烟雾测试均通过，真实 2 序列 DR 分别用时 12.40 秒、14.64 秒，ZIP 回传 HTTP 200，未再出现内存预算或整批转换错误。

2026-12-04，217 可经现有反向信箱提交 136 研究 worker 源码。211 可信操作者审核候选内容，以候选编号绑定内容，使用仅保存在 211 的密钥签发研究版本。136 保留控制台启用。信箱收件本身不会触发签名、上传或执行。详[发布流程](H217_H136_RESEARCH_RELEASE_20261204.md)。

2026-12-04，确认已永久失败的检查在下载流程自动结案。保留原诊断及实际文件占用，释放活动窗口和未来预留。成功项仍按来源及接收回执结清。临时容量等待及提交或发布结果不明走原保护路径。详[验收与安装](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-04-已确认失败自动结案)。

2026-12-04，带已绑定源清单、未进入发布阶段的格式校验失败项，保留异常状态和实际占用，退出普通派单窗口及未来写入预留。未知提交和发布状态继续使用原保护。直传来源应验证这条用例，防止只在中转版本修正。详[现场验收](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-04-直连派单恢复)。

2026-12-03，既有已授权批次的未派单病例可沿同来源迁移到直连。旧账本在同一事务中冻结病例并划转额度，保留原权限范围和过期日。直连登记复用现有签名和接收回执。已开始的病例沿原路径收尾，旧状态明确显示可查询的直连续批。详[正式切换](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-03-136-真实批次切换)。

2026-12-02，193 旧中转的 SQLite 账本和 WAL 放在原 NVMe 的 root 专属目录，按既有 SQLite 文件路径访问，影像与发布数据放在独立 ext4。生产解释器已验证原路径的读写和只读 URI 均解析至同一 NVMe 账本，且 WAL／SHM 同目录。systemd 通过挂载依赖和精确路径权限保留故障关闭边界。详[账本写入优化](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-02-中转并发与账本写入延迟)。

2026-12-02，193 的旧中转工作区和发布区共同使用同一块独立 ext4 磁盘，原路径通过 bind mount 提供。研究中转、发布和回收服务依赖两个挂载，且两个子挂载绑定新盘的 UUID 挂载。停写后的 SQLite 校验和 systemd 依赖复核通过才恢复写入。5005、本机直连与 RAGFlow 使用原 NVMe。详[切换验收](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-02-193-旧中转新盘切换验收)。

2026-12-02，A800 研究许可走仅授权给 211 的独立 HTTPS 登记服务，来源验证原 Ed25519 签名并幂等安装。影像经现有 8444，已登记批次保持原路由。详[切换与验收](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-02-a800-新批次默认直连)。

2026-12-01，区分源端预取、本地导入名额与实际磁盘占用。确证无本地载荷的异常可释放活动名额，过期且已排空的批次释放未来预留。结果仍以两端回执为准。详[实施记录](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-01-下载并发与回执复查)。

2026-12-01，193 共用源端结果目录的回收同时核对直连和中转账本引用。保持双端回执及发布清单绑定、源文件属主和最小年龄规则。详[现场证据](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-12-01-直连临时副本回收与下载恢复)。

2026-11-30，217 活动跟随与已登记批次分开计数。跟随满载时持久保存同一启动命令，名额释放后优先补活跃批次较少的来源，同源按入队时刻。仅剩待核验异常的批次必须先核齐既有产物的双端回执，才释放跟随名额。此设计保留许可范围和异常证据。详[现场证据](H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md#2026-11-30-h217-跟随队列启动修复)。

2026-11-13 136共享仅作为手工中转，不是执行目录。217不持有SMB/Windows凭据；复用211 LAN文件投递，普通受限服务只写固定from217下的版本包，所有真实复制/启动仍由人工完成。同行UID木马可投递候选更新，不能自动执行；人工复制恶意版本的风险不由文件扫描消除。

2026-11-13：技术无数据在当前task身份+无载荷+有限重试证据下单独结案，不扩大访问权。整计划按冻结病例SHA授权一次，分波/重试/等待免重复批准；未知身份、格式、隐私等保持隔离。

# DECISIONS.md — 架构与设计决策

2026-11-12：批量研究流水线的获取/处理/交付应解耦并有限背压；性能按真实ACK与字节增长验收，不以始终3/3为唯一指标。明确低优先级任务不等于必须使用idle I/O或单核限速；193当前4核/4GiB、BE4/Nice5/IOWeight50。

## D41 · 已交付源副本按登记范围持续回收（2026-11-12）
固定dicom193源的临时结果回收不再按旧heart清单逐批追加。root standing v2策略从受保护账本选择已登记研究批次，必须完整验证唯一task/真实ACK/DELIVERED grant/manifest；按旧UID1001与新UID995分别永久降权删除，固定路径及30分钟年龄保持。源内存任务404不能推翻持久交付证明；网络未知、未确认、另一来源和共享缓存不因此删除。原50GiB/96GiB不降，回收策略不授予新数据权限。
## D40 · 下载恢复归属常驻服务与固定能力（2026-11-12）
原批准内续租、失败重试、假死恢复由专用常驻服务与有限恢复接口承担，不依赖211 agent/root在线。研究病例/期限/计费/质量边界保留；低危固定服务恢复不重复审批。193应用改独立无管理权限身份；新普通代码免签须明确是否授予该应用已有PACS数据能力，root研究组件保持独立受保护。

## D39. 研发源码、真实配置与生产代码执行权分离（2026-11-12）

研发工作树含未提交修改迁217，真实.env与临床存量/Git历史保留可信端；217新建loopback开发配置。维护采用专用强制命令18593，服务端固定协议/路径和非特权无网络解包。检查/上传/暂存/原版本对账免复批；因193现行业务身份及root研究组件的真实权限，新代码按可信211对服务器/组件/包/清单/基线/期限签名发布，217不能自行签发。理由、Skill或同UID agent身份不作为授权证明。冻结控制器/策略/凭据不由项目包改写，低危可用性影响与新的生产执行权分开。详H217_MIGRATION_AND_PROJECT_OPS_20261112.md。

2026-11-12 同账号重复获取已批准数据不视为新增医院权限；安全关注固定来源/病例/不可变产物、密钥和管理API边界。以已有幂等/缓存/并发/速率限制控制重复调用成本，不新增重复审批或仅为此另建agent身份。

## 2026-11-12 授权与持续下载分离

在原有效固定病例批准内自动续租、查询、重试、续传，不要求人工反复批准。授权过期/撤销、证书或文件身份错误继续失败关闭。独立fetch UID保护密钥，但同research-dev UID程序仍可调用已授权接口；Skill不构成agent身份认证。

## 2026-11-11 来源预取与本地输入预留分离

2026-11-28补充：旧193中转可由管理员启用最多3例的源端预取余量。余量限于身份明确、无私有输入的源端任务。领取本地输入时仍锁内检查原8例上限、完整字节预留和原容量水位。

仅root已启用batch/rolling的legacy_http使用有限来源预取，来源真实队列、各3任务、每cohort 8个未回收病例及原空间门保持。已知ACQUIRING且无任何本地输入时标记source_queue_only，计入有限元数据；来源完成后，跨线程互斥检查完整3份空间并先持久清除标记，再允许HEAD/接收/解包。未知SUBMITTING、HOLD、旧无标记行及partial/version/manifest继续保守预留。原病例、累计计费及授权不变，详H217_DUAL_SOURCE_PREFETCH_20261111.md。

2026-11-09 源容量判断区别实际不足与自己待交付载荷的暂时背压；不提前入队，只在原free门槛恢复后提交。确实低于底线、无可回收量、未知任务/载荷或回收失败保持原显式渠道。 详[持续batch报告](H217_HEART_BATCH_RECOVERY_20261109.md)。

## 2026-11-09 让采集、处理与交付重叠

root总缓冲8例，来源在途3/来源、研究处理3全局且NIfTI同cohort2、接收4；96GiB/50GiB线与原授权保持。只对已有强版本/长度或manifest绑定的固定字节收敛预留，未知/HOLD保守预留。三库WAL+FULL长期连接、每块≤4MiB预扣再发送；217内存持久2GiB，依据512MiB触顶及主机余量。资源冲突由用户决策，本次RAGFlow临时暂停有明确同意与恢复timer。


## 2026-11-09 研究交付在既有授权内采用有界并行

依据heart原240批次现场及233研究回归：单授权数据流1、同证书最多4流，不能误按证书全局单流；NIfTI同cohort最多2个不同病例阶段，全局3/来源2和NPZ1及其它cohort公平保持。源ZIP使用4MiB有界块，每块先核对授权、容量及持久计费再写盘。217接收内存持久512MiB、CPU1核，依据128MiB反复触顶且主机有余量的现场证据。以上均不改变原病例/spec/registry/期限/预算，也不重提源任务或替代医学准入。

## 2026-11-09 有界batch保持原授权和交付边界

已接受在原cohort/spec/registry/预算内并行不同病例：源端3在途/来源、3处理线程且每cohort1、每来源2、NPZ1；2174线程/每grant1流。只有确定终态失败且无任何研究载荷才释放窗口，保留HOLD/任务/预算；没有审核通过或重新提交。root缓存96GiB/窗口4，物理容量仍受原底线；来源/权限和PACS/转换规则保持。详H217_BATCH_PIPELINE_20261109.md。

## D35. 上游已脱敏声明与独立像素人审证据分离（2026-11-09）

按用户开批前审批及已脱敏上游的明确工作前提，root精确source/profile/project/cohort/specSHA契约可授权现有数值格式净化后自动发布；来源声明的provenance不得冒充独立像素人审/OCR。契约根保护、版本与文件摘要、最终净化、原累计预算/期限及ACK回收仍生效，未启用保持旧人工门。已有REVIEW_REQUIRED只恢复本地VERIFYING；异常公开有限incident并保持窗口/空间上限。理由、schema、146项验证及未覆盖边界见[来源契约说明](H217_UPSTREAM_SOURCE_CONTRACT_20261109.md)。

每条决策记录：日期、背景、决策、理由。推翻旧决策时不删除，移到 `DEAD_ENDS.md`。

## 过滤体系

2026-12-26，科研 CT 的采集编号可以在同一空间卷内变化。仅在常规单帧 CT 的必需实例收齐、每层一张、方向与重建属性一致且完整三维坐标形成连续网格时允许跨编号。发现重复层、缺层或其它相位证据时继续执行原完整性检查。规则指纹变更使旧缓存失配。[K34 的日志及回放](H193_RELEASE_AND_CMOVE_20261213.md#2026-12-26-科研-ct-采集编号分组)

### D1. 三阶段序列过滤共用同一判定函数（2026-05 起，2026-08 强化）
查询阶段从 SERIES 级 C-FIND 取回 Modality、ImageType、SeriesDescription、SliceThickness 和实例数。2026-12-13 起，科研 MR 和多实例或数量未知的普通 MR 仅命中 ImageType 条件时，推迟到接收阶段逐实例判定。接收端和上传端共用 `series_filter.instance_exclusion()`，整理时核对已验收目录的文件数，避免首文件误删整组。见 D51、D57。
**理由**：C-FIND 返回可能不全（缺 ImageType/SeriesDescription），单靠查询阶段会漏网；三阶段共用同一函数避免逻辑漂移。
**维护**（2026-12-13） `organize._is_derived_series` 兼容入口已委托给 `constants.is_derived_series`。修改行为需检查入口一致性、更新 D6 指纹并运行 `test/test_series_filter.py`。

### D2. 接收端拒收序列时 C-STORE 仍返回 0x0000（2026-05）
**理由**：返回失败码会导致部分 PACS 中止整个 C-MOVE，宁可接收后丢弃。
**副作用**　按策略排除的实例计入已接收数，整项检查没有可交付文件时任务失败。身份错误、写盘失败仍返回失败码。

### D3. 非图像模态无条件过滤（2026-08-31）
PR/KO/SR/OT/DOC/REG/FID/RWV（`constants.NON_IMAGE_MODALITIES`）无条件过滤，与 `exclude_derived` 开关无关。接收端额外逐实例检查 PixelData（D51）。
**理由**：这些对象无像素数据、无法转换，下载下来只是几 KB 垃圾 dcm 混进结果包。实证：Carestream DR 的 `KEY_IMAGES PR` 序列（客户端用 nonce 关键词覆盖默认过滤后漏网，见 D7）。

### D4. 2D X 光模态的 DERIVED 宽容（2026-08-29）
DR/DX/CR/XR/RF/XA/MG 等模态（`XRAY_DERIVED_TOLERANT_MODALITIES`）仅凭 `ImageType[0]=DERIVED` 不判衍生，仍需 SeriesDescription 命中关键词；CT/MR 行为不变。
**理由**：DR 探测器输出的 for-presentation 诊断图像常规就是 `DERIVED\PRIMARY/SECONDARY`。实证：Mindray DR 唯一诊断序列被误杀 → 136 上任务失败率 85%。

### D5. 衍生关键词例外表 + ImageType 白名单（2026-08 厂商命名调研）
`DERIVED_KEYWORD_EXCEPTIONS`（iDose≠剂量报告、MRCP≠厚层MPR、veLOCity≠定位像、KEYHOLE≠关键图像…）与 `DERIVED_IMAGE_TYPE_WHITELIST`（ADC/Dixon/DWI + DR 全脊柱/全长下肢拼合 SPINE/STITCH/LONGLEG）。
**理由**：各厂商迭代/深度学习重建（iDose/IMR、ASIR、SAFIRE/ADMIRE、AIDR/AiCE、KARL/DELTA、ClearView、IPV、iDream）均为 ORIGINAL 诊断序列，命名与过滤关键词存在大量子串碰撞；短子串关键词（REF/LOC/KEY/SUM/VR）有误伤面。实证事故：Philips iCT iDose 被整体剔除只剩定位像（2026-08）；Philips DR 全脊柱拼合 520010500096DR 无法下载（2026-08）。
**规则**：新增关键词前先排查是否命中真实诊断序列命名；关键词匹配时两侧都 upper 归一化（历史上混入小写 'nodule' 成为从未生效的死代码）。
**补充（2026-09-18）**：白名单新增 `SUB`（乳腺 DCE/血管减影，GE `SUBTRACT`、Siemens `_SUB` 命名）。**陷阱**：pydicom 的 `MultiValue` 不是 `list/tuple` 子类（是 `ConstrainedList`），`isinstance(image_type, (list, tuple))` 为 False 会落入 str 分支，白名单只查 SeriesDescription——ImageType 其余值（SUBTRACT/SPINE）形同虚设，此前 SPINE 案例只是侥幸靠描述里的 "LongSpine" 命中。`is_derived_series` 与 `organize._is_derived_series` 入口已统一把 MultiValue 转 list。实证：GE SIGNA Voyager 乳腺减影 `DERIVED\SECONDARY\OTHER\SUBTRACT` 被误杀（/mnt/h/dicom/breat/）。

### D6. 过滤规则指纹并入缓存键（2026-08）
`get_filter_rules_fingerprint()` 覆盖关键词+例外表+白名单+行为版本标志，任何规则修改使旧缓存条目自动失配。
**理由**：规则修复后（如 iDose 误过滤、无全脊柱白名单、X 光 DERIVED 误杀），旧缓存会拉回错误过滤的结果，必须自动失效，不能靠人工清缓存。

### D7. 任务级关键词覆盖保持"替换"语义，追加走 `extra_derived_keywords`（2026-08-31）
`options.derived_keywords` 整体替换默认列表（web 页面关键词编辑器依赖此语义删除关键词）；API 客户端应用 `extra_derived_keywords` 追加。服务端 INFO 级审计日志记录每次提交的 IP + options 全文。
**理由/事故**：192.0.0.211 的 agent 传 `derived_keywords: ['XRAY_GAPFILL_NONCE_20260827']`（不可能命中的 nonce 词）变相关闭全部 48 个默认关键词 → KEY_IMAGES PR 垃圾下载。替换语义不能改（web 编辑器需求），只能加审计 + 提供安全的追加通道 + skill 红线。

## 下载与传输

### D8. C-MOVE 全局串行（`_cmove_lock` 类级锁）
**理由**：每个 C-MOVE 需要在同一本地端口启动 C-STORE SCP，并发会冲突。
**边界**：僵尸任务只要不持有该锁，其他任务下载不受影响（2026-09-05 卡死任务实证）。

### D9. C-STORE 落盘原样序列化 + preamble 回填（2026-08-27, commit 398731f）
`dataset.save_as()` 不重编码（pydicom 3.x 默认 `enforce_file_format=False`），写前必须补 128 字节 preamble（`getattr(dataset,'preamble',None) is None → b"\x00"*128`），整个写盘走 `run_cpu_bound()`。
**理由**：网络接收的 dataset 无文件 preamble，原样保存缺 DICM 魔数——显式 VR 文件 dcm2niix 能启发式嗅探，隐式 VR LE（老 Philips，UID 前缀 1.2.840.113704）直接拒收 → 整序列回退 ~50s 的 python-libs 慢速路径。pynetdicom 解码的 Dataset 可能没有 preamble 属性，直接访问会 AttributeError，必须 getattr 且在 try 内。

### D10. 磁盘背压与清理策略
下载暂停/恢复按 `.env` 水位线；清理按 max(mtime, ctime) 排序（**不用 atime**——relatime 下清理自身的遍历会刷新 atime，Windows NTFS 常不更新 atime）；`CLEANUP_MIN_AGE_MINUTES`（默认 60）保护新生成的 ZIP；`results/cache/` 不参与清理（LRU 自管理——历史上清理删掉 38GB 缓存并与淘汰竞争 → WinError 3/5）。
**理由/事故**：磁盘清理曾把新下载的批量任务 ZIP 清掉（2026-08）；Windows 上 atime 不可信。
**配套陷阱（2026-09-08，K2）**：缓存命中用硬链接把缓存文件链入 `results/`，**Windows NTFS 建硬链不刷新 mtime/ctime**——链出的 ZIP 带着缓存原件的旧时间戳，会被 min-age 保护漏掉而遭立即清理。`copy_from_cache` 必须在链接/复制后显式 `os.utime` 刷新目标 ZIP（并顺手刷新缓存条目 atime 保证 LRU 准确）。任何"从旧文件硬链/copy2 出新结果文件"的路径都要想到这一点。

**水位一致性（2026-10-24，K17）**：`DOWNLOAD_LOW_WATERMARK_GB`（暂停）、`DOWNLOAD_HIGH_WATERMARK_GB`（恢复）与 `CLEANUP_MIN_FREE_GB`（清理触发/目标）必须作为一组审查；若清理不会在暂停线附近触发，或清理后的空闲量达不到恢复线，C-MOVE 会永久等待且持锁阻塞全部任务。193 的 130/160 与清理 60 即此配置事故，已按用户选择改为 100/120 且不删除文件。`_wait_for_disk_low()` 等待时每 5 分钟重复记录当前空闲量和恢复线，禁止只记录一次后静默数小时。

**193 缓存扩容（2026-10-24）**：用户确认该机不再部署其他大型软件，`CACHE_MAX_GB=180` 利用剩余空间；配套下载暂停/恢复为 40/60，`CLEANUP_MIN_FREE_GB=50`（清理目标 60），保留 60GB 恢复缓冲并避免缓存扩张再次形成 K17 死锁。不得只提高 CACHE_MAX_GB 而不同步审查水位；`results/cache/` 仍只由 LRU 自管理。

## 转换、QC 与预览

### D11. 方位/灰度修正在转换时探针验证，不在 QC 时盲改（2026-08-27 起）
`convert.normalize_2d_nifti_display()` 对 2D 缺 IOP 图像在 8 个二面体变换上探针验证源 DICOM 像素；`verify_and_fix_orientation()` 校验内容-仿射一致性、纠正左手系镜像、强负相关时灰度再反转（3D CT/MR 同样适用，布局探针本来就跑，零额外成本）。日志 `ORIENTATION_MIRROR_CORRECTED`。
**理由**：dcm2niix 对缺 IOP 的 2D DR 输出布局不稳定（观测到 `(cols,rows)+flipud` 和 `(rows,cols)+fliplr` 两族）；QC 阶段的盲翻转（`detect_nifti_orientation_error`）会对已归一化的数组二次翻转，已退役。见 DEAD_ENDS。

### D12. QC 不做灰度反转启发式判定（2026-08-31 强化）
`GRAYSCALE_INVERTED` 的边框-vs-中心判据已退役。
**理由**：胸部 CT 解剖学上恒成立（边框=胸壁软组织 > 中心=肺野空气），曾把健康体数据静默反转（儿童胸 CT 实证：62% 体素被背景规则排除 → 动态范围被压 → 阈值失效 → 误判反转 → `max+min-v` 把好数据反转）。真实反转（含 PI 标签说谎）由转换时探针捕获（D11）。MR 偶尔存在的反转也由探针路径处理，不能简单禁止 3D 反转修正。

### D13. 预览图保持原始长宽比，`PREVIEW_TARGET_SIZE` 只限最大边（2026-08-19, commit 14c1146）
不用居中画布（`normalize_2d_preview` 的缩放+居中设计已移除）——居中画布破坏长宽比信息；DR 原始分辨率高，仅需限制最大径线。预览 `_load_image_2d` 对 2D 直接用原始数组，**永远不要在预览层加 canonical/翻转逻辑**。

### D14. 预览窗宽窗位不信任校验（2026-08-31, commits 7418c22/0b1278a/a1970bb）
2026-12-18 更新（K30，193 三次 DX 真实重放）。逐文件 DR、DX、CR、MG、RF 的 NIfTI 和派生 NPZ 在转换时已确定显示极性。预览明确传入 display_normalized，只做单调窗变换。缩放前同网格检查最暗和最亮位置，端点颠倒或相等则拒绝该 PNG，禁止二次翻转。此检查验证预览相对原卷的方向，不判断原始设备标签是否可信。下面关于标签回退的规则仅适用于未经极性归一化的输入。

`apply_windowing()`：窗口覆盖率 <1% 或**2D X 光数据中位数落在窗口外** → 判定窗口不可信 → 回退数据百分位 p1–p99.5 自适应窗；回退时对 2D X 光模态忽略 MONOCHROME1 标签、一律按 MONO2 诊断极性渲染。
**理由**：Mindray DX 的 MONO1 元数据两层说谎（窗宽窗位与像素完全不匹配 + PI 标签假，实际按 MONO2 极性存储）；LandWind 部分序列窗口开在数据范围外；按位深全范围渲染会导致解剖集中在低端时对比度极差。覆盖率判据存在中间地带漏网（coverage=29% 但 71% 像素堆在窗下方），中位数判据补齐。泛化验证：LandWind/SIEMENS/Mindray/EOS 四厂家抽样正确。仅影响预览渲染，不改像素数据。

### D15. 元数据 JSON 缓存（`dicom_metadata_cache.json`）
转换可安全删除源 DICOM，Excel 生成走缓存。

### D16. MR 序列分类规则在 `mr_clean_config.json`，不在代码里
改规则编辑 JSON；`mr_clean.py` 只做解释执行。

## 并发与运行时（eventlet/Windows）

### D17. 任务队列：闸门计数 + executor 冗余 + 超时看门狗（2026-09-05, commit 2b6a2e4）
`_running_task_count` 闸门限 3 并发；`task_executor` 线程数 = 闸门 + 2 冗余吸收僵尸线程；取消运行中任务时 `_release_task_slot()` 主动归还槽位（`slot_released` 防双减）；`_task_timeout_watchdog` 每 5 分钟检查，运行超 `MAX_TASK_DURATION_HOURS`（3h，app.py 常量）自动取消并释放槽位；取消/看门狗触发时 dump 卡死 worker 调用栈（`_dump_worker_stack`）。
**理由/事故**：标志位取消是协作式的，worker 卡在不可中断阻塞调用（无超时网络 recv）时永远不到检查点 → 闸门计数和 pool 线程永久泄漏 → 并发通道 3→2 不可恢复（136 实证，卡死任务不持 `_cmove_lock`，否则全站冻结）。

### D18. `update_status` 终态自动补设 `end_time`（2026-08-31, commit d67c171）
**理由/事故**：`process_single_task` 的 "No result returned" 失败分支漏设 `end_time` → `get_duration()` 退化为 now-start_time → 监控页耗时无限增长（实际 2.4 分钟的任务显示 11+ 分钟）。

### D19. eventlet 三大纪律
① `Thread.join(timeout)` 在 monkey-patch 下抛 `BaseException`（eventlet.Timeout），统一走 `_safe_thread_join()`，任务处理兜底 catch `BaseException`；② CPU 密集/阻塞磁盘 I/O 必须走 `run_cpu_bound()`（tpool → 真实线程，可重入），否则饿死事件循环（py-spy 实证 python-libs 转换曾在 hub 线程冻结全站 7-10s/次；GB 级 ZIP 打包/缓存写盘同理）；③ tpool 真实线程内禁止碰 green 锁/队列（lost wakeup → `greenlet.error` → C-MOVE 永不返回 → 全站假死），logging 由 `fix_logging_locks_for_eventlet()` 双重加固：锁替换为真实锁，且 `logging.threading` 重绑原生 threading 模块——py3.13 `LogRecord.__init__` 的 `threading.current_thread()` 在 green 版下会经 `patch_function` 抢 CPython 导入锁，被挂起 greenlet 持锁即永久死锁（2026-09-20 全站假死 24h 实证）。

### D20. 单实例锁（`logs/app.lock`，posix flock / windows msvcrt）
eventlet 下两进程可同时 LISTEN 同一端口（SO_REUSEPORT 语义），任务状态与 C-STORE SCP 被撕裂 → 僵尸任务（2026-08-27 实测）。**重启纪律**：先确认旧进程已死再启动；远程重启用 `kill <pid>` 精确杀（`pkill -f` 会匹配到 ssh 远程 shell 自己的命令行导致会话自杀）。

### D24. 任务级部分成功 + 混合尺寸容错 + SVD 崩溃安全化（2026-10-02，用户决策）
单序列转换失败不再株连整个任务：只要有序列成功转换，任务部分成功，失败清单记入 `results['conversion_errors']` 并在任务日志显性提示；全部失败仍判任务失败。**修订 D23 的序列级传播**（D23 的序列内逐张完整性约束不变）。
**理由/事故**：136 一天 20 次任务失败中，多数是打印排版（printingSeries）/数坤 AI 报告（shukunlist）等拼装序列毁掉了整个检查——这些任务由客户端以 `exclude_derived: False` 主动提交，过滤不是答案。
配套：① python-libs 回退路径对混合 shape 序列保留多数派尺寸切片、丢弃少数派并记录数量（原 `np.stack` 整体崩溃）；② 所有裸 `nib.as_closest_canonical` 改为 `_safe_as_closest_canonical`——affine 含 NaN/inf（几何头损坏）时 nibabel `io_orientation` 的 SVD 直接崩溃（"SVD did not converge"），安全版退化为可分解 affine 不抛异常，CT 序列随后仍由几何验证门禁兜底。

**2026-10-18 修订（用户决策，隐私）**：失败序列的原始 DICOM **不再随 zip 交付**——DICOM 含完整患者头信息，随结果包下发有隐私泄露风险。`_accept_series_results` 汇总失败清单后调用 `_drop_failed_series_files` 删除失败序列目录中的全部数据文件（原始 DICOM + 转换残留的部分 nii/npz），仅保留 `dicom_metadata_cache.json` 供 Excel 记录失败信息；任务失败（全部序列失败）时同样清理。旧口径"kept as raw DICOM"（PR #1 统一进 `_accept_series_results`）作废，测试契约同步反转（`test_d24_delivery.py: assert_zip` 断言失败序列的 dcm 不在 zip 中）。

### D23. 转换完整性与原生子进程边界（2026-09-13）
逐张转换仅在全部输入成功后删除原始 DICOM；部分失败保留整组输入以支持完整回退，最终失败传递到工作流。理由：旧代码在 1/2 成功时删除失败原件且报告成功，合成 DX 故障注入已复现（K10）。

dcm2niix 的原生串行锁、创建进程、等待和清理均位于真实线程；eventlet hub 只派发任务。原生 subprocess 的 threading/time 引用也必须为原生模块。输出使用临时文件而非 PIPE，Windows 超时先终止进程树再回收父进程。理由：Windows 管道读取在绿化线程下可阻塞整个 hub，导致超时失效（K11）；禁止把包含 green 锁/队列的整个转换流程直接卸载（D19）。

## 可观测性

### D21. 提交审计日志（2026-08-31）
`/api/process/single` 和 `/api/process/batch` 以 INFO 记录来源 IP + options 全文；任务级关键词覆盖打 WARNING 并打印完整列表。
**理由**：D7 事故在 DEBUG 级日志下无法溯源。

### D22. Windows 崩溃监控日志（2026-07-07, commit aea551b）
Windows 下存在运行一段时间后自动崩溃的未定位问题，已增强日志记录便于事后定位。根本原因仍未确诊——见 KNOWN_ISSUES。
### D24. CT转换源像素几何未验证时禁止放行（2026-10-02）

多层CT转换必须取得源DICOM几何与像素布局证据；skipped/not_verifiable返回失败并保留原件，不得用文件存在清除处理异常。保留所有校验结果和策略版本，NIfTI缓存指纹纳入几何版本；FFS不作为翻转规则。affine修复必须保持物理像素值，不引入整数header自动量化。源DICOM几何一致不自动证明解剖方向真值；源标签自身错误仍需独立图像/人工证据。依据：CTA017源DICOM与旧NIfTI Z符号冲突及故障注入复现，见K13。本次只完成本地代码与验证，未部署生产服务。

## D23：长CT最终坐标必须独立验证，不由转换器成功或版本横幅担保（2026-10-02）

CTA017真实完整DICOM及1,024/1,025层边界实验确认dcm2niix超1,024层提前返回可跳过方向及q/s更新；加/删同一guard可切换故障。转换器returncode=0、q/s相等及FFS均不能作为坐标正确证据。最终CT出口以完整源几何和源像素布局重建实际步进；未验证失败且保留原件，源头子集/身份混合/有效q-s冲突不得默许，缓存包含几何策略版本。对长体积按物理角点检查累积误差，不只比较局部置换容差；shear无法由qform精确表达时仅启用源证明的sform。生产部署与源修复须检查运行任务、保留备份和逐项检查点。本地46测试及637,534,208体素真实重放通过；生产/Windows复核不由本地结果代替。见KNOWN_ISSUES K13及CT_YOLO事件报告。

### D25. QC/预览先消除整卷副本，再以全局重处理闸门限制叠加峰值（2026-10-24）

193 多服务共存时可用内存仅约 2.75–4.8 GiB、swap 已满；服务未见 OOM 或持续泄漏，但旧 QC 的 `get_fdata()`、float32 转换、全量有限值掩码与索引复制会在抽样前叠加整卷副本，三视图也会为三张切片 canonical 整卷。决定：
- QC 用 `get_unscaled()` 保留原始 dtype；整数直接抽样，浮点仍先过滤 NaN/Inf 再抽样以保持旧口径；slope/intercept 只应用到样本和分割检测中间层。
- NIfTI 三视图恒等方向直接按 `dataobj` 取切片；非恒等方向用 `_LazyReorientedData` 把 canonical 索引映射回源数据，按 nibabel 的源轴翻转 + `argsort` 转置语义仅重排小切片，禁止用整卷 `as_closest_canonical()` 充当低内存方案。
- `heavy_processing_slot()` 在串行整理、单序列转换和元数据提取的外层工作流边界限制全局重处理并发（默认 2）；可用内存低于 `MEMORY_MIN_AVAILABLE_GB`（默认 2 GiB）时暂缓附加工作，但始终允许唯一工作防饿死。不得在 `run_cpu_bound()` 真实线程内取闸；PACS 接收不等待，序列队列继续背压。

验证：166 passed / 2 skipped；48 种空间方向的 shape/affine/zooms/三视图值与 nibabel 全部一致；512³、非单位仿射合成 NIfTI 的 QC p98 不变，峰值 2326→663 MiB，预览切片值不变，峰值 920→168 MiB。193 于 2026-10-24 完成源码同步、生产解释器 145 项回归并重启（PID 2002530），HTTP 200、PACS connected；136 未同步。

### D26. X-ray 只交付源像素可信的图像；空白、不可信输出和残留源文件不得入包（2026-10-24）

136 旧版本出现全黑/全白/XY 颠倒报告后，从 193 当前版本重下 Z21050200397、Z24031801632、Z21051000117、Z21052001013，四个目标序列的预览和主 NIfTI 均为正常直立胸片，证明旧问题在当前代码未复现。质量规则明确为：
- 仅当源像素真正恒定、全为 NaN/Inf 时判空白并放弃；窗口错误造成的全黑/全白预览不等于空白源图，禁止据此删除有效诊断图像。合法小 RescaleSlope 不得用绝对动态范围阈值误杀。
- dcm2niix 的 2D 归一化若非 `normalized/inverted_normalized/ok`，该输出不计成功并触发 Python 源像素回退；最终失败按 D24 不交付。
- 成功路径也必须递归清理源 DICOM（任意后缀/无后缀及 temp_* 副本）；NPZ 交付前清理所有中间 NIfTI，包括曾被拒绝的输出。任何删除失败均 fail closed，不能打包。
- `_drop_failed_series_files` 同步递归并 fail closed，避免“只删顶层、失败仍打包”的隐私与质量缺口。

回归覆盖空白、小 slope、不可信归一化、锁定拒绝输出、无后缀源文件、NPZ 回退与递归清理，全套 175 passed / 2 skipped，独立终审无 Critical/Important。193 已部署并重启（PID 3086791），生产解释器 154 项回归全过。

### D27. 客户端断连不影响服务端续跑；任务去重与缓存自愈（2026-10-25）

保持现有无状态客户端模型：服务端工作流不依赖轮询连接，完成后按 accession+options 保存缓存；客户端重跑时，运行中的同工作负载复用 task_id，完成后命中缓存，ZIP 下载中断不回滚缓存。`process_single` 在 `_task_lock` 临界区内原子查找并登记，pending/running 且未 `slot_released` 才复用，响应 `status='existing'`、`reused=True`，无需客户端协议修改或持久化数据库。

缓存淘汰同时约束 `CACHE_MAX_GB` 和 `CACHE_MIN_FREE_GB`（默认跟随下载恢复线）：任一越线均按 atime 淘汰，直到容量与真实空闲均达标。删除后必须重新 `disk_usage` 采样，硬链接不能按逻辑大小虚增空闲量。save/copy 与 LRU 按 cache key 互斥，冲突时回退 PACS 或下轮重试；互斥锁在 eventlet 下必须来自 `original('threading')`，只允许微秒级状态操作。普通结果清理的 `finally` 和服务启动都会异步调度缓存维护，避免“没有普通可删项”阻断恢复。

options 指纹补入 `auto_metadata/auto_organize/rename_mr_series/extra_derived_keywords`，防止不同交付语义错误合并；该变更使旧缓存键失配一次。回归覆盖并发重连、options 差异、容量/空闲双阈值、硬链接、活跃 IO 与 eventlet 原生锁竞争，全套 193 passed / 3 skipped。

### D28. 217研究下载采用独立出口与发布授权（2026-10-30）

用户已批准并部署阶段1：193独立8443 mTLS出口，5005保持对217阻断；独立217 fetch身份保管密钥，研究Agent通过Unix socket提交受控ID。可信root发布工具按单文件摘要/像素复核记录净化已有NII/NPZ/Excel/PNG结果，服务端按证书、数据集manifest和额度授权并可撤销。原ZIP不直接发布，原生DICOM和新PACS获取不隐含在诊断或下载授权内；同UID不同Agent及完整root维护者不纳入强隔离保证。具体实现与验收见H217_RESEARCH_EXPORT_DEPLOYMENT_20261030.md。

### D29. 多日批准与短租约分离；队列持久化而非延长HTTP等待（2026-10-30）

用户批准多日传输。root可用--days 1..14一次批准固定export/manifest/证书/病例及总额；服务账号只能取得600秒租约，在原批准内自动刷新，租约token稳定并由SQLite保存以支持网关重启，服务端逐块重查root批准及租约；刷新不写policy、不清零usage。217单worker持久SQLite队列先提交后回复，断网退避、重启恢复、If-Match续传和SHA终验；撤销/过期/配额拒绝停止，不能创建新grant自救。发布区无自动清理，磁盘水位暂停而不删数据。覆盖已发布产物，不接入原5005/PACS写接口。理由：数天工作不能依赖终端或单个24小时令牌，同时不能靠续期扩大批准范围。验证与部署进度见部署说明增量节。

多日现场验收补充：并发名额冲突用429与授权拒绝404区分；短租约续期不清零额度；持久任务成功清除历史error。网关启用SO_REUSEADDR以恢复TIME_WAIT后的监听，不启用SO_REUSEPORT，重复监听由专项证明仍失败。源码/193/217部署与故障证据见交付说明。

### D30. MR 属性证据与交付分类分离（2026-10-31）

依据 main `062ff9e` 的源码及 `test/test_mr_semantics.py` 合成反例，移除 T1+对比剂字段强制增强、重复采集自动 PRE/POST、Dixon 全输出压脂等路径。保留旧分类/命名接口，新增 MR_Cleaned_v2 逐属性证据、未知/冲突状态与监督掩码；历史 `_FAT` 必须从原始证据重新判定，不批量迁移。多帧/多回波/多 b 值 header 索引通过 MR_FRAME_INDEX_ENABLED 显式启用，默认不增加生产全量头部 I/O；候选体积与转换输出的映射保留 UNVERIFIED。结果缓存包含语义版本/配置/索引开关。理由：交付便利与可用训练真值是不同契约，缺失或重复采集不能自动成为阴性或增强证据。边界与真实队列后续验证见 [MR_SEMANTICS_V2.md](MR_SEMANTICS_V2.md)。此次没有部署生产。

### D31. 固定cohort获取与发布分离，未知结果不得重提（2026-11-05）

以root登记不可变病例/模板/证书/期限/预算，客户端仅提交cohort_id。可信worker通过固定loopback API复用原生产调度，不另开C-STORE；原队列繁忙/容量冲突先返回用户决策。元数据、来源任务、部分ZIP和复核证据留193；未知提交/发布结果HOLD，网络读可在同ETag续传。真实像素/质量审核绑定实际文件SHA，缺证据不自动放行；合格子批独立发布，子grant受父撤销/累计预算约束。理由：数天任务需要持久恢复，但不能使217取得全5005/PACS权限或把转换成功等同脱敏。现场两个合成检查、8产物、SHA/体素/仿射/元数据与父撤销通过，未取真实PACS。详cohort工作流说明。

### D32. 固定双来源在cohort登记时绑定（2026-11-08）

新增root登记字段source_id枚举dicom193/dicom136，分别固定127.0.0.1:5005及172.17.250.136:5005，由193同一可信worker调用；217仍仅访问193:8443并核对本地映射中的来源。旧spec不注入默认值以保留历史SHA，缺字段沿用193。禁止任意URL、重定向、环境代理或客户端换源。真实队列/HEAD强ETag/单字节Range两源均通过，worker仅增加136/32出站；原5005进程保持。来源声明不代替文件SHA绑定审核。

### D33. 持证下载服务确认后回收专属研究工作集（2026-11-08）

用户批准193作为有限中转、217 HDD长期保留。root限定cohort的32GiB全局缓存和每cohort单个未确认病例；只有全部SHA/持久化/文件身份通过的子批可由专用服务确认，绑定证书及cohort/grant/export/manifest。回收先保审计/退役grant，再仅删自有临时及发布副本，幂等恢复；预算不清零、共享5005目录不动，未确认/审核HOLD不按时间删。输出编码写入同样受限，容量冲突需用户决策；依据H217_ROLLING_CACHE_20261108.md。

## D34. 研究批次公平轮转与滚动登记热读取（2026-11-09）

多cohort时，旧批次的CACHE_BACKPRESSURE仍被标为本轮processed，固定注册顺序使新来源长期全PENDING。改为从上次尝试的cohort之后轮转，保持每tick最多一个病例动作，cleanup/status仍覆盖全部登记；不增加PACS并发、不改变窗口/预算/审核。worker每tick仅热读取root配置rolling_cache，固定文件系统根保持。114项相关回归通过，含旧批次待确认而新来源仍可发布的无临床合成反例；仅重启研究worker，原5005 PID773531保持。

## D36. 固定批准病例集的累计预算独立于原spec（2026-11-09，193已部署）

用户明确按固定清单/例数在开批前审批，旧内部100GiB传输额度会因三倍预留提前截断批次。root精确原CID/specSHA/scope/N/B/期限的APPROVED_CASE_SET_V1可确定性导出累计上限；不改原spec、病例、SHA、旧grant或已用计费。published与transfer必须同事务幂等扣账，重复预留不授权重放未知grant；真实minfree/滚动缓存不放宽。格式、公式与回归见[固定病例预算说明](H217_APPROVED_CASE_BUDGET_POLICY_20261109.md)。

## D37. 仅原批准研究任务的已确认中间结果回收（2026-11-09）

修订D33中“5005共享目录一律不动”的绝对说法：共享cache及其它任务仍排除，但固定root策略可回收原heart已ACK研究任务在5005 results内的UUID目录/ZIP副本。必须PUBLISHED/ACK/manifest/grant/证书/DELIVERED/专属副本回收/原任务completed/独占引用全部验证，并保留30分钟；仅原UID降权unlink，不chmod文件，保留审计且不修改病例/配额账本。真实空闲110GiB即停，每轮≤32例/每60秒/原批准期限，未知历史状态保留。理由是共享cache已空而这层重复输出154GB使真实free不足；仅改变等待分类不能解除实际磁盘不足。详H217_CT_CAPACITY_ALERT_20261109.md。

## D38. 接收服务内部写事务协调，保留4路网络与WAL读取（2026-11-09）

多线程接收对同一个SQLite只有一个writer；所有服务内部写事务使用专用RLock，写锁不跨网络请求/文件传输，状态读取不用该锁。保留WAL/synchronous=FULL、同grant单流和原资源限额；不能把任意OperationalError静默吞掉或清数据库。fatal记录附安全sqlite_errorname以供后续归因，旧日志缺错误码不编造唯一原因。真实低busy_timeout与并行读取/回滚及4传输测试通过，178相关回归；部署后NRestarts0、ACK继续。RAGFlow手工恢复与实际并发限制见RAGFLOW_RESUME_AND_HEART_STATUS_20261109.md。

## D42 · 研究 CT 源端净化前取证（2026-12-09）

固定研究范围由原 worker 的受保护配置选择。签名请求仅在本机受理，验证后进入现有取图队列。签发程序在几何已核验后及源 DICOM 清理前运行。有效回执绑定实际 NIfTI 和原授权检查，经现有源契约净化发布链传递。普通任务保持原缓存域，取证任务以已认证范围及来源公钥摘要区分缓存。[接入与验证](RESEARCH_CT_CAPTURE.md)

已发布检查的补采绑定双端确认的原导出，复用仍有效的批准、租约及来源额度。补采使用独立账本保存作业身份和回执，原交付计数沿用已确认的结果。[补采入口](RESEARCH_CT_CAPTURE.md#补采已交付检查)

2026-12-10，补采回执通过来源原直连网关提供，沿用该批次证书、来源、许可、租约和原导出双端确认。217 只按已配置的病例及原导出范围收取，签名通过后落入原研究下载卷的项目回执目录。原影像包括已回收的临时副本，仍按原交付记录对账。[直连验收](RESEARCH_CT_CAPTURE.md#直连补采回执自动收取)

## MR 研究交付中的辅助序列排除（2026-12-11）

193 的乳腺 MRI 现场核查确认，首个坏文件可以阻断同项检查中仍有效的 DCE。研究发布按 ZIP 内的精确序列目录匹配私有 DICOM 元数据缓存。明确标为定位像或扫描仪占位图的文件可记为辅助，角色依据与其元数据摘要及实际文件摘要一起进入源清单。角色冲突、路径歧义、缺失元数据和未识别的角色继续按必需文件处理。[193 核查结果](BREAST_MRI_NIFTI_VOXEL_VALIDATION_RESULT_20261211.md)

源契约针对原已批准病例读取绑定后的角色。经确认的辅助 NIfTI 如果触发恒定体素或不支持的体素类型校验，或辅助 PNG 如果触发恒定预览校验，发布器保留该项排除记录并继续验证其余文件。任何必需文件失败仍阻止发布，发生排除时也须至少有一个有效的必需 NIfTI。清单标识 `FORMAT_REBUILD_WITH_AUXILIARY_EXCLUSIONS`，逐项记录角色、拒绝码和摘要。DCE 期相、关键序列完整性和科研纳入另由项目核对。规则只改变有源契约的研究发布，不修改原临床 ZIP 生成、体素校验、签名或访问范围。

用保留的 193 原 ZIP 对 12 个已知失败文件逐项核对，均能回溯到原成员，但没有一项具备本规则所需的明确辅助角色证据。原取消批次保留既有结果，不自动重放。

2026-12-11，按三台实际代码基线合入四个研究模块，隔离测试各通过 10 项。193 和 A800 顺次停止原 worker，在新进程读入候选后核验四模块摘要、原病例记录和工作锁，分别保留 3,152 和 2,365 条原研究记录。193 临床、网关和旧中转 PID 未变。A800 在途发布随原 worker 正常退出，临床与网关容器保持原 PID。两台 5005 都返回 HTTP 200，新乳腺癌批次继续获取。

136 的签名版 `6e91611b5fc8f1d600b7bb275bc55d55e848e260dd23e09c902e264d65019854` 在 12:44:27 经控制台启用。211 查询结果为 `APPLIED`，四模块摘要均匹配候选版，5005 返回 HTTP 200，8445 登记入口通过双向 TLS 探测并返回 `READY`。切换后 217 读到 136 的原 219 项 cohort 仍为 `RUNNING`，有 3 项正在获取，7 项已确认接收。[136 控制台发布](H217_H136_RESEARCH_RELEASE_20261204.md#136-启用)
