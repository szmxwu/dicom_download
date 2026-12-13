# 193 重复层位 MR 与 Carestream C-MOVE 故障核查

2026-12-13，时间均为北京时间。两类故障需要分开判断。重复层位发生在收齐对象后的转换阶段。另一批请求由 PACS 明确返回失败，接收服务没有收到图像。

## 四组 MR 的证据

[原机日志与既有 IMAGE 索引统计](H193_RELEASE_AND_CMOVE_20261213.md#收图完整但转换失败的独立任务)表明，10:52 至 11:01 已核对 31/31 组，保留 5,149 个实例。每个失败组另有一个二次捕获对象按既有规则排除。留存工作簿的技术字段相符，均为 SIEMENS 3D MR、384×384、12 位、MONOCHROME2、TE 2.39 ms、TR 5.16 ms、层厚约 1.1 mm、像素间距约 0.8854 mm。工作簿只代表样本帧。原 DICOM 已按 D24 清除，没有重新请求患者数据。

| 原始 MR | 层位数 | 每位置 3 张 | 每位置 4 张 | 含 ORIGINAL/SECONDARY | 三段各 144 个层位的顺序 |
|---:|---:|---:|---:|---:|---|
| 481 | 144 | 95 | 49 | 2 | 单调 |
| 486 | 144 | 90 | 54 | 3 | 非单调 |
| 501 | 144 | 75 | 69 | 4 | 单调 |
| 483 | 144 | 93 | 51 | 3 | 非单调 |

二次捕获与 ORIGINAL/SECONDARY 是不同对象。四组原始 MR 合计 1,951 个。旧实现将重复层位按单一三维卷排序，前两层步长为零，单位向量计算产生非有限值，随后仿射分解失败。捆绑的原生转换器在四个相同数量的合成例子中均返回失败，仍留下可打开的三维文件。432 张的规则对照可以得到 144×3 的四维结果。

## D57 科研任务的整组排除规则

2026-12-13，用户复核[离线合成示例](../test/mr_481.html)后确定科研任务的取舍。上表四组都应排除，连同其中看似完整的三段，不再输出分片、预览或清单行。同一检查中其他独立、合格的序列可以交付。全部被排除时任务明确失败。下节 D55 仅适用于普通任务。

1. 研究进程先检查 `/api/queue/status` 的 `research_volume_version=1`。常规研究请求发送 `options.research_volumes=true`，签名 CT 取证请求由 Web 自动启用，保持签名范围。科研仅交付整理后的 NIfTI 或 NPZ。缓存按模式和规则指纹隔离。
2. 先核对查询计划、C-MOVE 终态和实例数。缺传仍按取图失败处理。传输完整后复核原始实例与增强多帧，排除关键帧、定位像、分割、剂量记录、分析结果和截图。独立二次捕获可单独剥离。若被排除的是真实 MR 采集帧，整组放弃。原始图像附带的 ROI 位面只去掉掩膜。
3. 普通切片按 IOP 法向、位置、矩阵、像素间距、参考系、时间位置、采集、回波和扩散等核验。缺层、位置重复数不齐、方位混杂、时间标签互相矛盾或无法验证分组时排除整组。没有显式相位时，须能按唯一实例或帧顺序验证重复的完整层位排列。相位序号与总数定义见 [DICOM C.8.3](https://dicom.nema.org/medical/dicom/current/output/chtml/part03/sect_C.8.3.html)。只有文件名、同一方向或层数相等不足以认定完整。
4. [西门子 MOSAIC](https://nipy.org/nibabel/dicom/dicom_mosaic.html) 允许单张拼图，跳过普通最低文件数和单层判定。优先核对 `SIEMENS MR HEADER` 下的 `(0019,100A)` 与 [CSA](https://nipy.org/nibabel/dicom/siemens_csa.html) 的 `NumberOfImagesInMosaic`。两者至少有一个提供有效层数，同时存在须一致。拼图原点可变化。多张拼图还须核实实例顺序、方向和已声明的时相。原生解包后复核矩阵、层数、体积数、体素字节数和 gzip 校验。禁止降级为一层大图。

历史科研 ZIP 续传若发现 `mr_0001_stack`、`mr_0004_part` 一类旧重建文件，提取时整目录跳过。历史未带这些标记的文件不能仅凭压缩包追溯所有 DICOM 证据。已签收结果保持原样。质量告警与筛选依据见[两机 QC 复核](QC_AUDIT_193_A800_20261213.md)。

## D55 普通任务的适用范围与输出契约

- 每次 MR 原生尝试使用独立临时目录，检查经典单帧 MR 的体素总量和重复网格。规则、完整的原生四维输出保持原路径。多文件 NPZ 转换覆盖本轮全部原生卷。
- 新路径限定经典单帧单通道 MONOCHROME2 MR，排除 mosaic。核对检查、序列、参考坐标系、唯一实例和统一矩阵。按 IOP 法向投影 IPP，层位容差 0.05 mm。验证每个源位置，拒绝平面内位移、非均匀网格和无效仿射。详见 [DICOM 图像平面定义](https://dicom.nema.org/medical/dicom/current/output/chtml/part03/sect_C.7.6.2.html)。SliceLocation 是相对参考，不能独立恢复仿射。
- 先按时间位置、采集号、回波、扩散和图像成分等属性分开，遇空间缺口切断。若同组仍有重位，只在唯一实例号下有至少两段重复的完整空间排列时分卷。其余零散层位逐张保存。无法可靠跨层配对时，每位置单独保存，可有多个重复图像。绝不插值、填零、扔掉重复图像或补造时相。[InstanceNumber](https://dicom.nema.org/medical/dicom/current/output/chtml/part03/sect_C.7.6.html) 仅用于排序，[时间位置标记](https://dicom.nema.org/medical/dicom/current/output/chtml/part03/sect_C.8.3.html) 和其他分组依据仍需看实际头信息。
- 每次只映射一个分段，逐张解码与缩放。保持原始物理位置，镜像重排须通过既有源像素探针。gzip 回读核对每张像素摘要和仿射。NPZ 分块核对归一化数组和索引变换。全组通过后发布。无法验证的输入按 D24 清理和显式记录，禁止作为完整结果缓存。
- 文件名如 mr_0001_stack.nii.gz、mr_0004_part.nii.gz。dicom_metadata_cache.json 的 mr_reconstruction 保存输出清单、字节数、层位、实例号、实例轴和最终数组的 RAS 仿射。层位索引从 0 开始。Excel 的 mr_spatial_stacks 与 mr_spatial_parts 区分完整与局部空间覆盖。mr_heterogeneous 为真，时间对应关系统一标为 UNVERIFIED。单位置多帧的第 4 维只表示同位置重复，没有时间单位。下游不得根据编号推断增强期相。研究出口不导出元数据 JSON。
- 关闭临时 ZIP 后比对清单和大小，再原子替换目标，读缓存时也检查。Windows 3.11 写入中的 ZipInfo 仍有反斜线，直接回读会误报文件名不匹配，原生 Windows 测试已覆盖。

## 2026-12-13 部署和验收

初次更新统一了实例筛选、科研模式、QC 和归档。随后四文件补丁补上 CSA 单独识别、时相和层数冲突、截断校验及请求校验。研究进程只更新 `cohort_source.py`，与 Web 分开发版。

| 来源 | Web | 科研进程 |
|---|---|---|
| 193 | 16:48 签名发布成功，13 个文件摘要一致，双账本待导入为 0，恢复派单 | 中转、直连均已重启并核验 |
| A800 | 16:47 原容器重启，13 个文件摘要一致，保留 16 核、64 GiB 和并发 3 | 直连容器已重启并核验 |
| 136 | 16:47 签名 Web 包状态 `APPLIED`，核对包内 13 个文件和行为 | 18:44:50 控制台更新状态 `APPLIED`，生效模块摘要与签名包一致 |

193 和 A800 的 Web 补丁依次为 `8557439e0318e3a55fc027889dd53c8d95568c498c8dedef6b6899eca55ba84b`、`d735752791da57bf2f68f6897f8b98207b3cba9acbf01672f0b8397a16de0f07`。136 最终 Web 包为 `ba93cf576e01beaedce13cf375ace6107b3034a3c888ef36d1984f44c051820c`。用户运行 `sudo dicom136-research-update` 后，从 211 确认科研更新包 `a107dc68a6d85315d52bc4c429316980058b7ffeb5e6f197cf4889e1190fd42e` 为 `APPLIED`，生效模块 `cohort_source.py` 的 SHA256 为 `2d1228c886440bbd50af1942449d5709c157ec96cee230cc69f4c2caaa62c0c3`。更新器在确认科研进程启动稳定并加载新版本后记录成功。随后 136 Web 队列返回 HTTP 200、科研筛选版本 1，运行和等待均为 0。

- Linux `python -m pytest test/ -q --tb=short --disable-warnings` 通过 1,311 项。原生 Windows 子集 654 项，193 和 A800 生产依赖下的隔离子集各 525 项。四组同尺寸合成数据在科研模式全部排除，普通模式校验 287,686,656 个像素。
- 每台 Web 跑三次纯合成上传。普通组保留 69 层。科研组从 9 组筛至完整 CT、T1WI 各 16 层。拼图组从 12 组筛至只带 CSA 的 48 层单卷和只带私有层数的 15 层 × 5 期，123 层逐像素和顺序完全匹配。核对 ZIP、预览、Excel、无源 DICOM。10 组反例包含缺相、重复、错序、轴向变化、层间距冲突、混合图种及空格补层风险。
- 本地回环模拟 C-FIND、C-MOVE、C-STORE，逆序发回拼图，验证科研程序提交、NIfTI、NPZ、重复请求、批量缓存和提取后哈希。仅有混杂序列时无下载包。NiBabel 自带的西门子样例验证真实格式，含非空 36×36×48 两卷及像素已清零的 128×128×48 格式对照。未从现场 PACS 重取 fMRI 或灌注。

复核材料位于 `test/output/mr_repeat_20261213/rc4/research/` 和 `rc5/`。回退时先核对当前摘要、任务和待导入结果。科研进程依赖 Web 的版本声明，退回不支持该接口的 Web 前必须联动核对科研进程。

## 八份旧 ZIP 的处理

[存量清单](PACS_RETRIEVAL_COMPLETENESS_20261213.md#存量复核清单)由下游复核后决定是否重提。保留原件、研究账本和回执。没有在生产重放或手动改写缓存。单项和批量都先核查询计划及回执。模拟可读旧 ZIP 缺回执、必需图像首次获取失败、同项重试成功、再次命中正确缓存四个步骤，原 ZIP 硬链接内容不变。该验证保证缺件不会冒充完整取图，PACS 持续拒绝必需实例时仍会明确失败。

## Carestream 的 0xCC00 能说明什么

[DICOM PS3.4 表 C.4-2](https://dicom.nema.org/medical/dicom/current/output/chtml/part04/sect_C.4.2.html)将 Cxxx 列为 C-MOVE 失败，可表示无法处理或所有子操作均失败。具体低位由实现分配。失败 SOP 列表指明受影响对象，不能单凭清单判定失败原因。

[Carestream Vue PACS 11.4 第 130 页](https://www.carestream.com/en/us/-/media/publicsite/resources/radiography-and-health-it/regulatory-information/dicom-statements/ris-pacs/pdf/vue-pacs-v11-4-6k3699-dicom.pdf#page=130)、[12.0 第 135 页](https://www.carestream.com/en/us/-/media/publicsite/resources/radiography-and-health-it/regulatory-information/dicom-statements/ris-pacs/pdf/vue-pacs-v12-0-6k9404-dicom.pdf#page=135)、[12.2 第 133 页](https://www.carestream.com/en/us/-/media/publicsite/resources/radiography-and-health-it/regulatory-information/dicom-statements/ris-pacs/vna-vue-pacsv12-2dicom.pdf#page=133)及 [Philips Vue PACS 12.2.8](https://www.documents.philips.com/assets/Conformance%20Statements/20240227/2487af8d70ea49e4853cb12300b0e290.pdf#page=133)的公开资料未找到 CC00 独立释义。12.2 区分未知目的地 A801、单实例获取失败 C003、归档缺数据 C500、无法从归档获取 C501、目的端不可达 C502、关联被拒 C503、存储失败 C504。不能将 CC00 等同其中某项。院内部署版本和具体模块仍需厂商核实。

[已批准的限量实测](H193_RELEASE_AND_CMOVE_20261213.md#两组限量复测)于 12:02:07.917 至 12:02:11.711 对 7 个不同对象共发起 10 次 IMAGE 请求。全部返回 CC00 且列出所请求的 SOP。RH72 两段未见符合过滤条件的新连接，A800 无关联和 C-STORE。稍后的正常业务观察到 28 次两端建连。故障更早出现在预期 RH72 入站之前，仍须排查 PACS 选错回连节点、未发起连接或流量在抵达前丢失。该证据不能外推到所有历史故障。

管理员可按时间对照执行取图的服务节点、归档读对象结果、实际目的地址、是否创建存储子操作、第一条失败的内部代码和厂商日志。新客户端区分未返回计数与明确的零，记录失败对象数和 [ErrorComment、OffendingElement](https://dicom.nema.org/medical/dicom/current/output/chtml/part07/sect_C.5.html) 是否存在，避免将自由文本和实例标识写入错误信息。原请求预算及重试规则不变。
