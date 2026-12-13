# DICOM 下载与处理客户端

这是一个统一的 DICOM 文件下载和处理工具，可以直接从 PACS 服务器下载数据，并进行元数据提取和格式转换。

## 文档

217 新清单可在两个或三个来源取图时，优先使用 [research-pool 自动分配](docs/H217_POOLED_DISPATCH_20261213.md)。原固定来源和历史补件沿用既有回执。

开发/agent 文档位于 `docs/`（结构说明见 `docs/DOCUMENTATION_SYSTEM.md`）：架构决策（`DECISIONS.md`）、已知问题（`KNOWN_ISSUES.md`）、已否定路线（`DEAD_ENDS.md`）、文件地图（`FILE_MAP.md`）、部署指南（`DEPLOY_INSTRUCTIONS.md`）。代理协作原则见 `AGENTS.md`。

## 功能特点

- **PACS 直接集成**: 使用 DICOM 协议 (C-FIND, C-MOVE) 直接与 PACS 服务器通信。
- **元数据提取**: 将 DICOM 标签提取到 Excel 文件中。支持不同模态（MR, CT, DX, MG）的自定义模板。
- **MR 元数据治理（MR_clean）**: 当存在 MR 序列时，导出的 Excel 会额外生成 `MR_Cleaned` 工作表，包含标准化的特征与分类结果（如 `sequenceClass`、`standardOrientation`、`isFatSuppressed`、`dynamicGroup`、`dynamicPhase` 等）。
- **图像转换**: 将 DICOM 序列转换为 NIfTI 格式。
- **Web 界面**: 提供友好的 Web 界面用于查询患者和管理任务。
- **多模态支持**: 针对 MRI、CT、数字X光 (DX/DR) 和乳腺钼靶 (MG) 提供专门的元数据提取支持。
- **衍生序列过滤**: 自动过滤 MPR、MIP、3D VR 等人工重建序列（默认启用）。
- **智能过滤**: 支持按模态、最小序列文件数（3D体积默认为10）和衍生序列排除进行配置过滤。

## 安装说明

1. 克隆项目代码。
2. 安装依赖包：
   ```bash
   pip install -r requirements.txt
   ```

## 配置说明

### PACS 连接配置
在项目根目录下创建 `.env` 文件，并填入 PACS 服务器信息：

```ini
# DICOM Server Configuration
PACS_IP=172.17.250.192
PACS_PORT=2104
CALLING_AET=WMX01
CALLED_AET=pacsFIR
CALLING_PORT=1103
```

### 磁盘清理策略
Web 应用在 `results/` 目录过大时会自动清理，清理规则同样通过 `.env` 配置：

```ini
# 当 results/ 目录超过该大小（GB）时触发自动清理
CLEANUP_THRESHOLD_GB=200
# 清理目标：将 results/ 降到该大小以下（GB）
CLEANUP_TARGET_GB=160
# 最短保留时间（分钟），新完成的任务结果默认 30 分钟内不会被删除，
# 避免用户还没来得及下载批量 ZIP 就被清理掉
CLEANUP_MIN_AGE_MINUTES=30
```

元数据提取带超时保护，避免卡死永久占用任务线程。超大老序列（数千层）在慢速
磁盘上可能需要更长时间；元数据失败不会导致任务失败（下载/转换结果保留，
仅跳过 Excel）：

```ini
# 元数据（Excel）提取超时时间（秒，默认 1800）
METADATA_TIMEOUT_SEC=1800
```

清理规则：
- `running` / `pending` 状态的任务结果永远不会被清理。
- 生成时间小于 `CLEANUP_MIN_AGE_MINUTES` 的结果会被跳过。
- 其余结果按修改时间 `mtime` 从旧到新删除，直到占用低于 `CLEANUP_TARGET_GB`。

### 内存感知处理
转换、预览生成和元数据 QC 在所有任务之间共享一个全局重处理闸门，限制叠加的内存峰值，同时不停止 PACS 接收；现有待处理序列队列继续提供生产者背压。

```ini
# Web 任务并发数（默认 3；内存故障恢复期建议 1）
MAX_CONCURRENT_TASKS=3
# 全系统同时执行的转换/预览/元数据QC单元数（默认 2）
HEAVY_PROCESSING_MAX_WORKERS=2
# 准入重处理后需要保留的可用内存（单位 GiB，默认 2.0）
MEMORY_MIN_AVAILABLE_GB=2.0
# 无法估算时的峰值与转换体素工作字节（默认 2.0 GiB / 12）
MEMORY_DEFAULT_ESTIMATE_GB=2.0
MEMORY_BYTES_PER_VOXEL=12
# 磁盘空闲低于40GiB暂停PACS下载，恢复到60GiB时继续
DOWNLOAD_LOW_WATERMARK_GB=40
DOWNLOAD_HIGH_WATERMARK_GB=60
# 空闲低于50GiB时清理旧结果（恢复到60GiB）
CLEANUP_MIN_FREE_GB=50
# 专用下载服务器的大缓存上限
CACHE_MAX_GB=180
# 磁盘空闲低于该值时，缓存也会按LRU淘汰旧条目
CACHE_MIN_FREE_GB=60
```

重处理同时受并发数和估算内存约束。无需读取像素即可根据 DICOM/NIfTI/NPZ 头按体素估算峰值，后续准入会扣除已预留内存。内存不足时记录日志并等待，可响应任务取消，不再因固定超时把单个序列判为失败。未安装 `psutil` 时，Linux 会读取 `/proc/meminfo`；其他平台若没有 `psutil`，则仅应用 worker 和 cgroup 限制。`NUM_CONVERTERS` 仍表示单任务内的转换线程数。

**客户端断线恢复**：客户端断连不会取消服务端任务。使用相同 AccessionNumber 和 options 重新提交时，若任务仍在运行，会复用原任务（`status='existing'`、`reused=True`），避免重复下载；任务完成后，相同请求直接从磁盘缓存读取。ZIP 下载中断不会使缓存失效。

### 元数据模板配置
您可以通过编辑 `dicom_tags/` 目录下的 JSON 文件来自定义不同模态提取的 DICOM 标签：
- `mr.json`: 磁共振 (MRI)
- `ct.json`: CT
- `dx.json`: 数字X光 (DR/DX/CR)
- `mg.json`: 乳腺钼靶 (Mammography)

MRI 治理相关说明：
- `mr.json` 需要包含 `ImageType` 字段（`MR_clean.py` 用它做 refined image type / subtype 识别）。

### MR_clean 规则配置
MRI 治理的规则（关键词/阈值/正则等）已抽离到 `mr_clean_config.json`，便于后续直接改配置而不改代码。

- 默认行为：`MR_clean.process_mri_dataframe(df)` 会自动加载 `mr_clean_config.json`。
- 高级用法：可通过 `cfg=...` 直接传入配置字典，或通过 `config_path=...` 指定自定义配置文件路径。
- 常见可调项：
   - `thresholds.field_strength.*`：不同磁场强度的 TR/TE/TI 阈值
   - `classification.ruleA`：名称优先的特殊序列识别
   - `classification.sequence_family`：GRE/SE/TSE 家族判断规则
   - `dynamic.*`：动态增强分组与增强判定规则

### 质量控制 (QC) 阈值配置
质控系统支持基于模态（Modality）的可配置阈值，通过 `.env` 文件自定义各模态的质控标准。

**默认配置示例**（`.env` 文件）：
```ini
# 动态范围最小阈值（2D 模态 + CT，绝对单位；CT 为 HU 校准）
QC_DEFAULT_DYNAMIC_RANGE_MIN=20
QC_CT_DYNAMIC_RANGE_MIN=20
QC_DX_DYNAMIC_RANGE_MIN=10
QC_DR_DYNAMIC_RANGE_MIN=10
QC_MG_DYNAMIC_RANGE_MIN=10
QC_CR_DYNAMIC_RANGE_MIN=10

# MR 使用相对阈值（MR 信号为任意单位，绝对阈值无意义）：
# 当 (p98 - p2) < QC_MR_DYNAMIC_RANGE_REL_MIN * p98 时判低动态范围（下限 2.0）
# 当 std < QC_MR_STD_REL_MIN * mean 时判低对比度（下限 0.5）
QC_MR_DYNAMIC_RANGE_REL_MIN=0.01
QC_MR_STD_REL_MIN=0.005

# 标准差最小阈值（对比度，2D 模态 + CT）
QC_DEFAULT_STD_MIN=5
QC_CT_STD_MIN=5
QC_DX_STD_MIN=3
QC_DR_STD_MIN=3
QC_MG_STD_MIN=3
QC_CR_STD_MIN=3

# 复杂度阈值
# X-ray 图像（DX/DR/MG/CR）使用唯一值比例（2D 图像像素数有界，比例可用）
QC_DEFAULT_UNIQUE_RATIO_MIN=0.01
QC_DX_UNIQUE_RATIO_MIN=0.001
QC_DR_UNIQUE_RATIO_MIN=0.001
QC_MG_UNIQUE_RATIO_MIN=0.001
QC_CR_UNIQUE_RATIO_MIN=0.001
# CT/MR 3D 体数据改用绝对唯一值计数
# （比例随体数据像素数增大而缩小，会把大量正常检查误判为低质量）
QC_CT_UNIQUE_COUNT_MIN=32
QC_MR_UNIQUE_COUNT_MIN=32

# 曝光检测阈值（仅 2D 放射摄影模态；不适用于 CT/MR 体数据）
QC_DEFAULT_LOW_RATIO_THRESHOLD=0.6
QC_DEFAULT_HIGH_RATIO_THRESHOLD=0.6

# 系列低质量阈值（超过此比例的图像为低质量则标记整个系列为低质量）
QC_DEFAULT_SERIES_LOW_QUALITY_RATIO=0.3
```

**不同模态的默认阈值**：

| 模态 | 复杂度 | 对比度 (std) | 动态范围 | 曝光检测 |
|-----|--------|-------------|---------|---------|
| CT  | 唯一值计数 < 32 | std < 5 (HU) | DR < 20 (HU) | 否 |
| MR  | 唯一值计数 < 32 | std < 0.5% × mean | DR < 1% × p98 | 否 |
| DX  | 唯一值比例 < 0.001 | 3 | 10 | 是 |
| DR  | 唯一值比例 < 0.001 | 3 | 10 | 是 |
| MG  | 唯一值比例 < 0.001 | 3 | 10 | 是 |
| CR  | 唯一值比例 < 0.001 | 3 | 10 | 是 |

说明：MR 信号强度为任意单位，绝对阈值曾导致约 72% 的正常 MR 检查被误判为低质量。MR/CT 现采用相对（尺度不变）阈值与绝对唯一值计数；过曝/欠曝检测仅适用于 2D 放射摄影模态（曝光是 X 光摄影概念）。

## 使用方法

### Web 界面

1. 启动 Web 应用：
   ```bash
   python -m src.web.app
   ```
   Windows 下先激活已安装离线依赖的环境，再在该终端运行 `run_on_windows.bat`。
   脚本检查并使用当前 Python 环境；不创建虚拟环境、不联网安装依赖。
2. 打开浏览器访问 `http://localhost:5005`。
3. 使用界面查询患者并开始下载/处理任务。

**过滤选项（Web 界面）：**
- **模态过滤**：按模态筛选（如 `MR`、`CT`，或逗号分隔的 `MR,CT`）
- **最小序列文件数**：跳过文件数少于此阈值的序列（3D体积如CT/MR默认：10）
- **排除衍生序列**：自动过滤 MPR、MIP、VR 等重建序列（默认启用）

### 命令行工具 (CLI)

对于批量处理，请使用 CLI 工具：

```bash
# 基本用法（使用默认过滤器：排除衍生序列，最小文件数=10）
python src/cli/download.py M25053000056

# 指定输出格式
python src/cli/download.py M25053000056 --format npz

# 按模态过滤
python src/cli/download.py M25053000056 --modality MR

# 包含衍生序列（MPR、MIP、VR 等）
python src/cli/download.py M25053000056 --include_derived

# 调整最小文件阈值
python src/cli/download.py M25053000056 --min_files 20

# 完整示例（所有选项）
python src/cli/download.py M25053000056 \
    --output_dir ./downloads \
    --format nifti \
    --modality CT \
    --min_files 15
```

**CLI 参数说明：**
| 参数 | 说明 | 默认值 |
|------|------|--------|
| `accession` | 要下载的 AccessionNumber | （必填） |
| `--output_dir` | 下载结果存放目录 | `./downloads` |
| `--format` | 输出格式（`nifti` 或 `npz`） | `nifti` |
| `--modality` | 模态过滤（如 `MR`、`CT`，逗号分隔） | 无 |
| `--min_files` | 最小序列文件数阈值 | `10` |
| `--include_derived` | 包含衍生序列（MPR、MIP、VR 等） | 否 |

### 输出说明
- 元数据 Excel 至少包含 `DICOM_Metadata` 与 `Series_Summary` 两个工作表。
- 当存在 MR 记录时，会额外生成 `MR_Cleaned` 工作表。
- 大量任务建议使用 download.py 执行

## 项目结构

### 新的源码布局（已重构）

代码库已重新组织为 `src/` 目录结构，以提高可维护性：

```
src/
├── __init__.py              # 包初始化
├── models.py                # 数据模型 (ClientConfig, SeriesInfo, WorkflowResult)
├── core/                    # 核心 DICOM 处理模块
│   ├── organize.py          # DICOM 文件组织
│   ├── convert.py           # DICOM 转 NIfTI/NPZ 转换
│   ├── metadata.py          # 元数据提取
│   ├── qc.py                # 质量控制
│   ├── preview.py           # 预览图生成
│   └── mr_clean.py          # MR 数据清洗和分类
├── client/                  # DICOM 客户端模块
│   └── unified.py           # DICOMDownloadClient（主入口）
├── web/                     # Web 应用程序
│   └── app.py               # Flask Web 应用
├── cli/                     # 命令行工具
│   └── download.py          # CLI 下载客户端
└── utils/                   # 工具模块
    └── packaging.py         # 结果打包 (ZIP)
```

### 向后兼容性


**注意**：建议更新导入语句以使用新的 `src.*` 路径：

```python


from src.client.unified import DICOMDownloadClient
```

### 传统项目结构（根目录）

- `app.py`: Flask Web 应用的兼容性包装器。
- `dicom_client_unified.py`: 核心 DICOM 处理的兼容性包装器。
- `MR_clean.py`: MR 元数据治理的兼容性包装器。
- `test.py`: 上传工作流测试运行器。
- `dicom_tags/`: 元数据提取配置文件目录。
- `templates/`: Web 界面 HTML 模板。
- `static/`: 静态资源 (CSS, JS)。
- `uploads/`: 上传文件目录。
- `results/`: 处理结果目录。

## 输出格式（NIfTI / NPZ）

本项目现在支持将图像输出为 NIfTI（`.nii` / `.nii.gz`）或规范化的 NPZ（`.npz`）格式。

- 前端：在界面右侧的“处理选项”中新增了“输出格式”选项，可选择 `NIfTI`（默认）或 `NPZ`。
- 编程/脚本调用：在 Python 中调用处理流程时，可通过 `output_format` 参数控制输出：

```python
from src.client.unified import DICOMDownloadClient

client = DICOMDownloadClient()
client.process_complete_workflow(
      accession_number='M25053000056',
      base_output_dir='./dicom_processed',
      output_format='npz'  # 'nifti' 或 'npz'
)
```

- NPZ 格式说明：
   - 生成的 `.npz` 文件包含单个数组 `data`（dtype: float32）。
   - 保存数组的形状为 `[Z, Y, X]`，其中 Z=层数（切片），Y=高度（行），X=宽度（列）。该数据已根据 DICOM 的 `ImageOrientationPatient` / `ImagePositionPatient` 做过方向规范化：
      - Z 轴顺序为从头到脚（Superior → Inferior）。
      - 平面内方向已规范为临床常用的轴位（仰卧位），使得直接显示 `arr[z]` 时能得到期望的观察角度。
   - 若下游处理需要不同的布局（例如 `[Z, X, Y]`），可在加载后简单转置：

```python
import numpy as np

arr = np.load('series.npz')['data']  # arr.shape == (Z, Y, X)
arr_zxy = np.transpose(arr, (0, 2, 1))  # 现在 shape == (Z, X, Y)
```

注意：
   - NPZ 生成会先用 dcm2niix（若可用）或 Python 库生成 NIfTI 中间文件以获取可靠的方向信息。
   - `.npz` 使用 `np.savez_compressed` 压缩并以 float32 存储，以平衡精度与文件大小。

近期改进（2026-03-18）：

- **衍生序列过滤**：
   - 自动过滤 MPR、MIP、3D VR 等人工重建/衍生序列。
   - 同时检查 `ImageType`（DERIVED/SECONDARY）和 `SeriesDescription` 关键词。
   - 模态感知（2026-08-29）：对 2D X 光模态（DR/DX/CR/MG/RF/XA），仅凭 `ImageType=DERIVED` 不再过滤——DR 探测器的诊断用 for-presentation 图像常规即为 DERIVED（如 Mindray）。关键词匹配仍然生效（剂量报告、截屏等照旧过滤）。CT/MR 行为不变。
   - Web 界面和 CLI 默认启用（CLI 使用 `--include_derived` 可禁用）。
   - 可配置最小序列文件数（3D体积如 CT/MR 默认：10）。

近期改进（2026-02-08）：

- **基于模态的可配置质控阈值**：
   - 质控系统现在支持按模态（CT/MR/DX/DR/MG/CR）设置不同的阈值。
   - 阈值可通过 `.env` 文件自定义，无需修改代码。
   - X-ray 类图像（DX/DR/MG/CR）使用更宽松的复杂度阈值（unique_ratio_min=0.001），而 CT/MR 使用更严格的标准（CT: 0.01, MR: 0.008）。

- **质控原因说明**：
   - `metadata.xlsx` 新增 `Low_quality_reason` 列，以英文描述低质量原因。
   - 支持的原因包括：`Low dynamic range`、`Low contrast`、`Low complexity`、`Under-exposed`、`Over-exposed`、`Potential inverted border` 等。
   - 正常质量图像显示为 `Normal`。

- **文件名格式改进**：
   - `metadata.xlsx` 中的 `FileName` 列现在格式为 `AccessionNumber/filename`（例如：`M22042704067/SHWMS13A_0001.nii.gz`）。
   - 这便于将低质量标签与最终输出图像匹配。

早期改进（2026-01-17）：

- 转换过程中的质量检测：
   - 在 NPZ 转换流程中新增了轻量级图像 QC（`_assess_image_quality`），用于检测低动态范围、低对比度、灰度反转（MONOCHROME1）和曝光异常（过暗/过亮），并对异常图像标记。
   - 对于序列（CT/MR）新增序列级 QC 聚合函数（`_assess_series_quality`）：
      - 当切片数 <= 200 时，对每张切片做全量 QC。
      - 当切片数 > 200 时，采用中间 ±3 张（共 7 张）抽样做 QC。
   - NPZ 转换的返回值中会包含 QC 元数据：`low_quality`、`low_quality_ratio`、`qc_mode`、`qc_sample_indices`。

- Photometric 与 Rescale 处理：
   - 在保存前应用 DICOM 的 `RescaleSlope/RescaleIntercept`。
   - 对 `PhotometricInterpretation` 为 `MONOCHROME1` 的图像自动反转，使输出与常见显示（MONOCHROME2）一致。

上述改进提高了对下游流程的鲁棒性，并可在早期检测出可疑序列以便人工复查。

---

## Web 界面

系统提供友好的 Web 界面用于管理 DICOM 处理任务：

![Web Interface](web/static/images/fig.png)

**功能特点：**
- **单个处理**：通过检查号（Accession Number）处理单个检查
- **批量处理**：同时处理多个检查
- **文件上传**：上传并处理 DICOM ZIP 文件
- **任务列表**：查看历史任务并下载已完成的结果
- **实时进度**：实时跟踪处理进度，显示分步状态
- **处理选项**：可配置的提取、组织和输出格式设置
- **PACS 配置**：直接配置 DICOM 服务器设置
- **智能过滤**：
  - 模态过滤（如 `MR`、`CT` 或 `MR,CT`）
  - 最小序列文件数（3D体积默认：10）
  - 排除衍生序列（MPR、MIP、VR 等）- 默认启用

---

## 架构与工作流程

### 系统架构

```mermaid
graph TD
    A[用户] -->|Web 界面/API| B[Flask Web 服务器]
    B --> C[DICOMDownloadClient]
    C --> D[从 PACS 下载]
    C --> E[整理文件]
    C --> F[转换为 NIfTI/NPZ]
    C --> G[提取元数据]
    C --> H[生成预览图]
    D --> I[DICOM 文件]
    E --> J[整理后的序列]
    F --> K[.nii.gz / .npz]
    G --> L[metadata.xlsx]
    H --> M[preview.png]
    K --> N[结果包]
    L --> N
    M --> N
    N -->|ZIP 下载| A
```

### 预览图生成工作流程

预览图生成系统使用方向感知算法确保图像正确显示：

```mermaid
flowchart TD
    A[开始：生成预览图] --> B{文件格式}
    B -->.npz| C[加载 NPZ 数据]
    B -->.nii| D[加载 NIfTI 数据]
    
    C --> E[提取 X-Z 切片]
    D --> E
    
    E --> F[转置：X→水平方向，Z→垂直方向]
    
    F --> G[获取 DICOM 扫描方位]
    G --> H{方位类型}
    
    H -->|COR| I[计算纵横比：<br/>slice_spacing / pixel_spacing[X]]
    H -->|SAG| J[计算纵横比：<br/>slice_spacing / pixel_spacing[Y]]
    H -->|AX| K[计算纵横比：<br/>slice_spacing / pixel_spacing[Y]]
    
    I --> L[应用纵横比]
    J --> L
    K --> L
    
    L --> M[应用窗宽窗位]
    M --> N[保存预览图像]
    N --> O[结束]
```

### 方位检测逻辑

系统使用 DICOM 的 `ImageOrientationPatient` (IOP) 标签检测扫描方位：

```mermaid
flowchart TD
    A[读取 DICOM 的 IOP] --> B[计算法向量：<br/>cross(row_vec, col_vec)]
    B --> C{检查斜位}
    C -->|abs(max)² < 0.9 × sum²| D[返回：OBL]
    C -->|否| E[查找主轴]
    
    E -->|X 轴为主| F[返回：SAG 矢状位]
    E -->|Y 轴为主| G[返回：COR 冠状位]
    E -->|Z 轴为主| H[返回：AX 轴位]
    
    F --> I[应用方位特定的<br/>纵横比计算]
    G --> I
    H --> I
    D --> I
```

### 预览图生成的关键特性

1. **统一格式处理**：`.npz` 和 `.nii` 文件在加载后使用相同的处理流程
2. **方位感知纵横比**：
   - **COR（冠状位）**：X-Z 平面 → 纵横比 = slice_spacing / pixel_spacing[0]
   - **SAG（矢状位）**：Y-Z 平面 → 纵横比 = slice_spacing / pixel_spacing[1]
   - **AX（轴位）**：X-Y 平面 → 纵横比 = slice_spacing / pixel_spacing[1]
3. **自动行列校正**：根据 DICOM 元数据检测并校正行列颠倒
4. **窗宽窗位支持**：应用 DICOM 窗位/窗宽实现正确对比度

---

## 故障排查

### Windows 下运行一段时间后自动崩溃

如果 Web 应用运行一段时间后意外退出，请查看 `logs/app.log`，并关注以下标记：

- **`[RUNTIME]`** — 启动时记录的运行环境（Python 版本、平台、PID、工作目录）。
- **`[SYS_SNAPSHOT]`** — 每 5 分钟记录一次，包含 RSS/VMS 内存、线程数、打开文件数、CPU 占用、运行/等待/总任务数。若 `memory_rss_mb` 或 `threads` 持续快速增长，说明存在内存泄漏或线程泄漏。
- **`Unhandled exception:`**（CRITICAL 级别）— 全局未捕获异常钩子，在 Python 级别崩溃前记录完整 traceback。
- **`Fatal Python error:`** — 由 `faulthandler` 写入，用于段错误、访问违规等底层崩溃，包含所有线程的 C 级 traceback。
- **`[TASK_CRASH]`** / **`[WORKFLOW]`** — 任务级别崩溃及完整 Python traceback。
- **`[SUBPROCESS]`** — dcm2niix 外部进程失败/超时日志，Windows 下的 `taskkill` 信息也会出现在这里。

Windows 专属排查建议：

1. 打开 **Windows 事件查看器** → Windows 日志 → 应用程序，查看 `python.exe` 的崩溃记录。
2. 如果 `python.exe` 被直接终止且没有 traceback，大概率是 OOM。可降低 `.env` 中的 `MAX_PENDING_SERIES` / `NUM_CONVERTERS`，或减少批量任务数量。
3. 将项目目录加入杀毒软件白名单，排除文件锁定导致的崩溃。
4. 确保 `logs/` 目录可写，且不被 OneDrive / Dropbox 等云同步工具实时同步，否则会影响日志滚动。

### 已知问题

详见项目 `AGENTS.md` 中的已知问题与架构说明。
