# -*- coding: utf-8 -*-
"""
图像质量控制模块

提供 DICOM 和转换后图像（NIfTI/NPZ）的质量评估功能，
包括过曝、欠曝、对比度检查等。

支持基于模态（Modality）的可配置阈值，从环境变量读取配置。
"""

import json
import logging
import os
import zipfile
from collections import Counter
from dataclasses import dataclass, field
from typing import Dict, List, Any, Optional, Tuple

import numpy as np
import nibabel as nib
from src.core.constants import is_overlay_output
from src.core.mr_semantics import parse_multivalue
from src.core.fix_nifti import fix_nifti_file
from src.core.volume_io import seekable_nifti

logger = logging.getLogger('DICOMApp')

# Quality issue reasons (English)
class QualityReasons:
    """Low quality reason constants"""
    NO_PIXEL_DATA = "no_pixel_data"
    EMPTY_DATA = "empty_data"
    DYNAMIC_RANGE_INVALID = "dynamic_range_invalid"
    DYNAMIC_RANGE_LOW = "dynamic_range_low"
    CONTRAST_LOW = "contrast_low"
    COMPLEXITY_LOW = "complexity_low"
    UNDER_EXPOSED = "under_exposed"
    OVER_EXPOSED = "over_exposed"
    # 灰度反转检测（合并 INVERTED_BORDER 和 PHOTOMETRIC_MISMATCH）
    GRAYSCALE_INVERTED = "grayscale_inverted"
    # 分割图/掩码检测（PNG质量检测迁移）
    SEGMENTATION_MASK = "segmentation_mask"
    READ_ERROR = "read_error"
    FILE_NOT_FOUND = "file_not_found"
    UNSUPPORTED_FORMAT = "unsupported_format"
    NIFTI_ORIENTATION_ERROR = "nifti_orientation_error"
    # 转换时方向一致性校验（convert.py）：镜像处方已自动校正 / 无法自动校验
    ORIENTATION_MIRROR_CORRECTED = "orientation_mirror_corrected"
    ORIENTATION_NOT_VERIFIABLE = "orientation_not_verifiable"
    # 修复状态（用于标记已修复的问题）
    FIXED_ORIENTATION = "fixed_orientation"
    FIXED_GRAYSCALE = "fixed_grayscale"
    FIXED_BOTH = "fixed_both"


# Human readable descriptions for reasons
REASON_DESCRIPTIONS = {
    QualityReasons.NO_PIXEL_DATA: "No pixel data available",
    QualityReasons.EMPTY_DATA: "Empty pixel data",
    QualityReasons.DYNAMIC_RANGE_INVALID: "Invalid dynamic range",
    QualityReasons.DYNAMIC_RANGE_LOW: "Low dynamic range",
    QualityReasons.CONTRAST_LOW: "Low contrast",
    QualityReasons.COMPLEXITY_LOW: "Low complexity",
    QualityReasons.UNDER_EXPOSED: "Under-exposed",
    QualityReasons.OVER_EXPOSED: "Over-exposed",
    QualityReasons.GRAYSCALE_INVERTED: "Grayscale inverted (border brighter than center)",
    QualityReasons.SEGMENTATION_MASK: "Segmentation mask detected (binary-like image with continuous white regions)",
    QualityReasons.READ_ERROR: "Error reading image data",
    QualityReasons.FILE_NOT_FOUND: "File not found",
    QualityReasons.UNSUPPORTED_FORMAT: "Unsupported file format",
    QualityReasons.NIFTI_ORIENTATION_ERROR: "NIfTI orientation error (dcm2niix bug detected)",
    QualityReasons.ORIENTATION_MIRROR_CORRECTED: "Mirrored prescription corrected at conversion (content re-laid-out to match DICOM geometry)",
    QualityReasons.ORIENTATION_NOT_VERIFIABLE: "NIfTI orientation not auto-verifiable (non-permutation transform, resampled?)",
    # 修复状态描述
    QualityReasons.FIXED_ORIENTATION: "Fixed: NIfTI orientation corrected",
    QualityReasons.FIXED_GRAYSCALE: "Fixed: Grayscale inversion corrected",
    QualityReasons.FIXED_BOTH: "Fixed: Both orientation and grayscale corrected",
}


class QCConfig:
    """
    质量控制的阈值配置类
    
    从环境变量读取配置，支持按模态设置不同的阈值。
    配置格式：QC_{MODALITY}_{THRESHOLD_NAME}
    """
    
    # 默认阈值
    DEFAULT_THRESHOLDS = {
        'dynamic_range_min': 20.0,
        'std_min': 5.0,
        'unique_ratio_min': 0.01,
        'low_ratio_threshold': 0.6,
        'high_ratio_threshold': 0.6,
        'percentile_low': 2.0,
        'percentile_high': 98.0,
        'series_low_quality_ratio': 0.3,
        # 分割图检测阈值
        'seg_bright_threshold': 0.05,  # 高亮像素(>250)比例阈值
        'seg_max_components': 10,  # 255像素连通区域数阈值
    }
    
    # 各模态特定的默认值（在环境变量未设置时使用）
    MODALITY_DEFAULTS = {
        'DX': {
            'dynamic_range_min': 10.0,
            'std_min': 3.0,
            'unique_ratio_min': 0.001,
        },
        'DR': {
            'dynamic_range_min': 10.0,
            'std_min': 3.0,
            'unique_ratio_min': 0.001,
        },
        'MG': {
            'dynamic_range_min': 10.0,
            'std_min': 3.0,
            'unique_ratio_min': 0.001,
        },
        'CR': {
            'dynamic_range_min': 10.0,
            'std_min': 3.0,
            'unique_ratio_min': 0.001,
        },
        'CT': {
            'dynamic_range_min': 20.0,
            'std_min': 5.0,
            'unique_count_min': 32.0,  # 3D 体数据用绝对唯一值计数（ratio 随体积增大失真）
        },
        'MR': {
            # MR 信号为任意单位，绝对阈值不可靠，改用相对阈值（相对 p98/mean）
            'dynamic_range_rel_min': 0.01,   # DR < 1% * p98 判低动态范围
            'std_rel_min': 0.005,            # std < 0.5% * mean 判低对比度
            'unique_count_min': 32.0,        # 组织像素唯一值 < 32 判低复杂度
        },
    }
    
    def __init__(self):
        """初始化配置，从环境变量读取"""
        self._config = self._load_config()
    
    def _load_config(self) -> Dict[str, Dict[str, float]]:
        """从环境变量加载配置"""
        config = {'DEFAULT': self.DEFAULT_THRESHOLDS.copy()}
        
        # 为已知模态创建配置
        for modality in ['CT', 'MR', 'DX', 'DR', 'MG', 'CR', 'US', 'PT', 'NM', 'XA', 'RF']:
            config[modality] = {}
        
        # 从环境变量读取配置
        for key, value in os.environ.items():
            if key.startswith('QC_') and not key.startswith('QC_DEFAULT'):
                # 解析格式：QC_{MODALITY}_{THRESHOLD}
                parts = key.split('_')
                if len(parts) >= 3:
                    modality = parts[1]
                    threshold_name = '_'.join(parts[2:]).lower()
                    try:
                        if modality not in config:
                            config[modality] = {}
                        config[modality][threshold_name] = float(value)
                    except ValueError:
                        pass  # 忽略无效数值
            elif key.startswith('QC_DEFAULT_'):
                # 解析格式：QC_DEFAULT_{THRESHOLD}
                threshold_name = '_'.join(key.split('_')[2:]).lower()
                try:
                    config['DEFAULT'][threshold_name] = float(value)
                except ValueError:
                    pass
        
        return config
    
    def get_threshold(self, modality: str, threshold_name: str) -> float:
        """
        获取指定模态的阈值
        
        Args:
            modality: 模态代码 (CT, MR, DX, etc.)
            threshold_name: 阈值名称
            
        Returns:
            float: 阈值数值
        """
        modality = modality.upper() if modality else 'DEFAULT'
        
        # 1. 从环境变量配置查找
        if modality in self._config and threshold_name in self._config[modality]:
            return self._config[modality][threshold_name]
        
        # 2. 从硬编码的模态默认值查找
        if modality in self.MODALITY_DEFAULTS and threshold_name in self.MODALITY_DEFAULTS[modality]:
            return self.MODALITY_DEFAULTS[modality][threshold_name]
        
        # 3. 使用全局默认值
        return self._config['DEFAULT'].get(threshold_name, self.DEFAULT_THRESHOLDS.get(threshold_name, 0.0))
    
    def get_all_thresholds(self, modality: str) -> Dict[str, float]:
        """
        获取指定模态的所有阈值
        
        Args:
            modality: 模态代码
            
        Returns:
            Dict[str, float]: 所有阈值的字典
        """
        result = self._config['DEFAULT'].copy()
        modality = modality.upper() if modality else 'DEFAULT'
        
        # 应用硬编码的模态默认值
        if modality in self.MODALITY_DEFAULTS:
            result.update(self.MODALITY_DEFAULTS[modality])
        
        # 应用环境变量配置
        if modality in self._config:
            result.update(self._config[modality])
        
        return result


# Web imports this module before load_dotenv(). Read settings at first use.
_qc_config = None


def get_qc_config() -> QCConfig:
    """获取全局QC配置实例"""
    global _qc_config
    if _qc_config is None:
        _qc_config = QCConfig()
    return _qc_config


def reset_qc_config():
    """重置QC配置（主要用于测试）"""
    global _qc_config
    _qc_config = QCConfig()


def _count_runs_4_connected(mask):
    """Count four-connected components with one row of live interval labels."""
    finished = 0
    previous = ()
    for row in mask:
        edges = np.flatnonzero(np.diff(row, prepend=False, append=False))
        parents = list(range(len(previous) + len(edges) // 2))

        def root(i):
            while parents[i] != i:
                parents[i] = parents[parents[i]]
                i = parents[i]
            return i

        current = []
        left = 0
        for start, end in edges.reshape(-1, 2):
            label = len(previous) + len(current)
            while left < len(previous) and previous[left][1] <= start:
                left += 1
            k = left
            while k < len(previous) and previous[k][0] < end:
                parents[root(previous[k][2])] = label
                k += 1
            current.append((start, end, label))
        active = {}
        previous_labels = {root(i) for _, _, i in previous}
        previous = [(a, b, active.setdefault(root(i), index)) for index, (a, b, i) in enumerate(current)]
        finished += len(previous_labels.difference(active))
    return finished + len({label for _, _, label in previous})


def is_segmentation_mask(
    pixel_data: np.ndarray,
    bright_threshold: float = 0.05,
    max_components_threshold: int = 10
) -> Tuple[bool, Dict]:
    """
    检测图像是否为分割图/掩码（从PNG质量检测迁移）

    分割图特征（适用于任意灰度范围）：
    - 图像主要是二值的（背景 + 前景）
    - 前景区域是连续的（连通区域数很少）
    - 前景像素值接近最大值

    正常医学影像特征：
    - 灰度值分布连续，不是二值的
    - 高值像素分散为许多小区域
    - 即使曝光过度也不会形成单一大连续区域

    Args:
        pixel_data: 像素数据数组 (2D或3D)
        bright_threshold: 前景像素比例阈值，默认0.05(5%)
        max_components_threshold: 前景连通区域数阈值，默认10

    Returns:
        tuple: (是否为分割图, 详细信息字典)
    """
    try:
        # 处理3D数据（取中间切片）
        if pixel_data.ndim == 3:
            mid_idx = pixel_data.shape[2] // 2
            slice_data = pixel_data[:, :, mid_idx]
        else:
            slice_data = pixel_data

        # 确保是2D
        if slice_data.ndim != 2:
            return False, {'error': 'Unsupported data dimensions'}

        # 获取数据范围
        flat_data = slice_data[np.isfinite(slice_data)]
        if flat_data.size == 0:
            return False, {'error': 'No valid pixel data'}

        min_val = float(np.min(flat_data))
        max_val = float(np.max(flat_data))

        # 如果最大值=最小值，无法判断
        if max_val <= min_val:
            return False, {'reason': 'Uniform image'}

        total_pixels = flat_data.size

        # 计算高值像素的阈值（靠近最大值的5%范围内）
        # 对于分割图，前景像素应该非常接近最大值
        bright_threshold_val = max_val - 0.05 * (max_val - min_val)

        # 检查高值像素（靠近最大值）
        bright_mask = slice_data > bright_threshold_val
        bright_pixels = np.sum(bright_mask)
        bright_ratio = bright_pixels / total_pixels

        if bright_pixels == 0:
            return False, {
                'bright_ratio': bright_ratio,
                'num_components': 0,
                'reason': 'No bright pixels',
                'value_range': [round(min_val, 2), round(max_val, 2)]
            }

        # 计算最大值像素的连通区域数
        # 使用更严格的阈值：最顶部1%的像素
        top_threshold = max_val - 0.01 * (max_val - min_val)
        top_value_mask = slice_data > top_threshold

        # 判断是否为分割图
        # 分割掩码必为近二值图（极少唯一值）；真实 X 光片即使存在大片直接曝光区
        # （近最大值、单连通域），灰度分布也是连续的，用唯一值计数排除这类误报
        n_unique = len(np.unique(slice_data))
        has_bright_area = bright_ratio > bright_threshold
        is_near_binary = n_unique <= 64
        try:
            from scipy import ndimage
        except ImportError:
            # The A800 Web image omits SciPy. Avoid a Python pass for a
            # diagnostic grayscale image which cannot be a mask anyway.
            if not is_near_binary or not has_bright_area:
                return False, {'unique_count': n_unique, 'has_bright_area': has_bright_area}
            num_components = _count_runs_4_connected(top_value_mask)
        else:
            _, num_components = ndimage.label(top_value_mask)
        is_continuous = num_components <= max_components_threshold
        is_seg = has_bright_area and is_continuous and is_near_binary

        details = {
            'bright_ratio': round(bright_ratio, 4),
            'bright_threshold': bright_threshold,
            'num_components': int(num_components),
            'max_components_threshold': max_components_threshold,
            'unique_count': int(n_unique),
            'is_near_binary': is_near_binary,
            'has_bright_area': has_bright_area,
            'is_continuous': is_continuous,
            'value_range': [round(min_val, 2), round(max_val, 2)],
            'bright_threshold_val': round(bright_threshold_val, 2),
        }

        return is_seg, details

    except Exception as e:
        return False, {'error': str(e)}


@dataclass
class ImageQualityResult:
    """Single image quality assessment result"""
    is_low_quality: bool = False
    reasons: List[str] = field(default_factory=list)
    metrics: Dict[str, Any] = field(default_factory=dict)
    
    def __int__(self) -> int:
        """Backward compatibility: return 0/1"""
        return 1 if self.is_low_quality else 0
    
    def __bool__(self) -> bool:
        """Support direct boolean check"""
        return self.is_low_quality
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary"""
        return {
            'is_low_quality': self.is_low_quality,
            'quality_status': 'low_quality' if self.is_low_quality else 'normal',
            'low_quality_reason': '; '.join(self.reasons) if self.reasons else '',
            'metrics': self.metrics
        }
    
    def get_reason_description(self) -> str:
        """Get human readable reason description"""
        if not self.reasons:
            return "Normal"
        descriptions = [REASON_DESCRIPTIONS.get(r, r) for r in self.reasons]
        return "; ".join(descriptions)


def _apply_rescale(pixel_data: np.ndarray, dcm) -> np.ndarray:
    """
    应用像素值重缩放变换

    Args:
        pixel_data: 原始像素数据
        dcm: pydicom Dataset 对象

    Returns:
        np.ndarray: 重缩放后的像素数据
    """
    try:
        slope = float(getattr(dcm, 'RescaleSlope', 1.0))
        intercept = float(getattr(dcm, 'RescaleIntercept', 0.0))
        return pixel_data.astype(np.float32) * slope + intercept
    except Exception:
        return pixel_data.astype(np.float32)


def _apply_photometric(pixel_data: np.ndarray, dcm) -> np.ndarray:
    """
    应用光度学变换（处理 MONOCHROME1 反色）

    Args:
        pixel_data: 原始像素数据
        dcm: pydicom Dataset 对象

    Returns:
        np.ndarray: 变换后的像素数据
    """
    try:
        photometric = str(getattr(dcm, 'PhotometricInterpretation', '')).upper()
        if photometric == 'MONOCHROME1':
            max_val = np.nanmax(pixel_data)
            return max_val - pixel_data
    except Exception:
        pass
    return pixel_data


def assess_image_quality(dcm, modality: Optional[str] = None) -> ImageQualityResult:
    """
    评估 DICOM 图像质量

    Args:
        dcm: pydicom Dataset 对象
        modality: 模态代码 (CT, MR, DX, etc.)，可选，自动从 dcm 读取

    Returns:
        ImageQualityResult: 质量评估结果
    """
    try:
        if not hasattr(dcm, 'pixel_array'):
            return ImageQualityResult(
                is_low_quality=True,
                reasons=[QualityReasons.NO_PIXEL_DATA],
                metrics={}
            )

        # 自动获取模态
        if modality is None:
            modality = getattr(dcm, 'Modality', '')

        pixel_data = dcm.pixel_array.astype(np.float32)
        pixel_data = _apply_rescale(pixel_data, dcm)
        pixel_data = _apply_photometric(pixel_data, dcm)
        return assess_image_quality_from_array(pixel_data, modality, image_type=getattr(dcm, 'ImageType', None))
    except Exception as e:
        return ImageQualityResult(
            is_low_quality=True,
            reasons=[QualityReasons.READ_ERROR],
            metrics={'error': str(e)}
        )


def assess_image_quality_from_array(
    pixel_data: np.ndarray,
    modality: Optional[str] = None,
    rescale: Optional[Tuple[float, float]] = None,
    *, image_type=None
) -> ImageQualityResult:
    """
    从像素数组评估图像质量

    评估指标包括：
    - 动态范围：像素值的分布范围
    - 标准差：像素值的离散程度
    - 唯一值比例：图像复杂度
    - 过曝/欠曝检测
    - 边缘反转检测

    Args:
        pixel_data: 像素数据数组
        modality: 模态代码 (CT, MR, DX, etc.)，用于选择不同阈值
        rescale: 可选的 (slope, intercept)，仅对统计样本和中间层应用缩放
        image_type: DICOM ImageType 原始值。只对明确标识的定量图使用专用判据

    Returns:
        ImageQualityResult: 质量评估结果
    """
    reasons = []
    metrics = {}
    
    # 获取当前模态的阈值
    config = get_qc_config()
    modality = modality.upper() if modality else 'DEFAULT'
    thresholds = config.get_all_thresholds(modality)
    
    try:
        if pixel_data is None:
            return ImageQualityResult(
                is_low_quality=True,
                reasons=[QualityReasons.NO_PIXEL_DATA],
                metrics=metrics
            )

        # 保留原数组/懒读取包装供分割掩码检测。流式 NIfTI/NPZ 已按
        # 旧规则生成相同样本：先过滤非有限值，再等距抽样；普通数组沿用原路径。
        streamed_sample = getattr(pixel_data, 'qc_flat_sample', None)
        if streamed_sample is None:
            pixel_data = np.asarray(pixel_data)
            flat = pixel_data.ravel()
            if np.issubdtype(flat.dtype, np.inexact):
                flat = flat[np.isfinite(flat)]
            if flat.size > 200000:
                flat = flat[:: max(1, flat.size // 200000)]
        else:
            flat = streamed_sample

        # NIfTI 的 slope/intercept 只在样本上计算，避免非单位缩放生成
        # float64 整卷。直接输入的 DICOM/NPZ 已完成各自缩放，无需此步骤。
        if rescale is not None:
            slope, intercept = rescale
            flat = np.asarray(flat, dtype=np.float64) * slope + intercept
        flat = np.asarray(flat, dtype=np.float32)
        if rescale is not None:
            flat = flat[np.isfinite(flat)]

        if flat.size == 0:
            return ImageQualityResult(
                is_low_quality=True,
                reasons=[QualityReasons.EMPTY_DATA],
                metrics=metrics
            )

        # 获取百分位阈值
        p_low = thresholds.get('percentile_low', 2.0)
        p_high = thresholds.get('percentile_high', 98.0)

        # 对于MRI/CT等体积图像，排除背景像素（zeros）以获取准确的组织信号统计
        # 背景像素是正常存在的，不应计入质量缺陷
        tissue_flat = flat
        if modality in ['MR', 'CT']:
            # 排除零值和接近零的背景像素
            non_bg_mask = flat > (flat.max() * 0.001)  # 排除低于最大值0.1%的像素
            if np.sum(non_bg_mask) > flat.size * 0.05:  # 确保至少保留5%的像素
                tissue_flat = flat[non_bg_mask]

        p2, p98 = np.percentile(tissue_flat, [p_low, p_high])
        dynamic_range = p98 - p2
        std = float(np.std(tissue_flat))
        unique_count = len(np.unique(tissue_flat))
        unique_ratio = unique_count / max(1, tissue_flat.size)
        mean_val = float(np.mean(tissue_flat))
        range_eps = max(dynamic_range, 1e-6)

        metrics = {
            'dynamic_range': round(dynamic_range, 2),
            'std': round(std, 2),
            'unique_ratio': round(unique_ratio, 4),
            'unique_count': int(unique_count),
            'mean_val': round(mean_val, 2),
            'p2': round(p2, 2),
            'p98': round(p98, 2),
            'modality': modality,
            'background_excluded': modality in ['MR', 'CT'] and tissue_flat.size < flat.size,
            'original_pixel_count': int(flat.size),
            'tissue_pixel_count': int(tissue_flat.size),
        }

        if dynamic_range <= 0:
            reasons.append(QualityReasons.DYNAMIC_RANGE_INVALID)
            return ImageQualityResult(
                is_low_quality=True,
                reasons=reasons,
                metrics=metrics
            )

        # 质量判定规则（使用模态特定阈值）
        if modality == 'MR':
            # MR 信号为任意单位，绝对阈值会造成大量误报（实测正常 MR 72% 被误判），
            # 改用相对阈值：DR 相对 p98、std 相对 mean、唯一值用绝对计数。
            fields = set(parse_multivalue(image_type))
            is_volume = pixel_data.ndim >= 3 and min(pixel_data.shape[:3]) > 1
            # EADC is stored as either integer display values or fractions of 1.
            # Keep relative thresholds and the distinct-value check in both encodings.
            fractional = (is_volume and 'EADC' in fields and 'TTP' not in fields
                          and flat.min() >= -.01 and flat.max() <= 1.01)
            dr_floor, std_floor = (.002, .0005) if fractional else (2., .5)
            if fractional:
                metrics['mr_qc_profile'] = 'fractional_eadc'
            dr_threshold = max(dr_floor, thresholds.get('dynamic_range_rel_min', 0.01) * abs(p98))
            std_threshold = max(std_floor, thresholds.get('std_rel_min', 0.005) * abs(mean_val))
            if dynamic_range < dr_threshold:
                reasons.append(QualityReasons.DYNAMIC_RANGE_LOW)
                metrics['dynamic_range_threshold'] = round(dr_threshold, 2)
            if std < std_threshold:
                reasons.append(QualityReasons.CONTRAST_LOW)
                metrics['std_threshold'] = round(std_threshold, 2)
            unique_count_min = thresholds.get('unique_count_min', 32.0)
            # The audited 12-bit TTP maps encode discrete peaks and a dominant
            # 4095 background. Check the foreground separately. Sparse artifacts,
            # single-valued data and binary overlays must still trigger QC.
            if is_volume and 'TTP' in fields and 'EADC' not in fields and 5 <= unique_count < unique_count_min:
                foreground = flat[(flat > 0) & (flat < 4095)]
                if flat.max() == 4095 and flat.size * .5 < np.count_nonzero(flat == 4095):
                    _, counts = np.unique(foreground, return_counts=True)
                    populated = np.count_nonzero(counts >= foreground.size * .05)
                    if (foreground.size >= flat.size * .05 and populated >= 4
                            and np.partition(counts, -2)[-2] >= foreground.size * .10):
                        unique_count_min = 5
                        metrics['mr_qc_profile'] = 'discrete_ttp'
                        metrics['populated_peak_bins'] = int(populated)
            if unique_count < unique_count_min:
                reasons.append(QualityReasons.COMPLEXITY_LOW)
                metrics['unique_count_threshold'] = unique_count_min
        elif modality == 'CT':
            # CT 为 HU 校准单位，DR/std 保留绝对阈值；
            # unique_ratio 随体数据像素数增大而失真，改用绝对唯一值计数
            dynamic_range_min = thresholds.get('dynamic_range_min', 20.0)
            std_min = thresholds.get('std_min', 5.0)
            if dynamic_range < dynamic_range_min:
                reasons.append(QualityReasons.DYNAMIC_RANGE_LOW)
                metrics['dynamic_range_threshold'] = dynamic_range_min
            if std < std_min:
                reasons.append(QualityReasons.CONTRAST_LOW)
                metrics['std_threshold'] = std_min
            unique_count_min = thresholds.get('unique_count_min', 32.0)
            if unique_count < unique_count_min:
                reasons.append(QualityReasons.COMPLEXITY_LOW)
                metrics['unique_count_threshold'] = unique_count_min
        else:
            # 2D 模态（DX/DR/MG/CR 等）保持原有绝对阈值规则
            dynamic_range_min = thresholds.get('dynamic_range_min', 20.0)
            std_min = thresholds.get('std_min', 5.0)
            unique_ratio_min = thresholds.get('unique_ratio_min', 0.01)

            if dynamic_range < dynamic_range_min:
                reasons.append(QualityReasons.DYNAMIC_RANGE_LOW)
                metrics['dynamic_range_threshold'] = dynamic_range_min

            if std < std_min:
                reasons.append(QualityReasons.CONTRAST_LOW)
                metrics['std_threshold'] = std_min

            if unique_ratio < unique_ratio_min:
                reasons.append(QualityReasons.COMPLEXITY_LOW)
                metrics['unique_ratio_threshold'] = unique_ratio_min

        # 检测过曝和欠曝（基于组织像素，排除背景）
        # 仅对 2D 放射摄影模态（DX/DR/MG/CR/RF）启用：曝光是 X 光摄影概念。
        # MR 信号为任意单位且体数据包含空气/骨皮质/噪声本底等天然低信号像素，
        # CT 为 HU 单位且空气占大比例，low_ratio 对二者都会产生系统性误报。
        low_thresh = p2 + 0.01 * range_eps
        high_thresh = p98 - 0.01 * range_eps
        low_ratio = float(np.mean(tissue_flat <= low_thresh))
        high_ratio = float(np.mean(tissue_flat >= high_thresh))

        metrics['low_ratio'] = round(low_ratio, 4)
        metrics['high_ratio'] = round(high_ratio, 4)

        low_ratio_threshold = thresholds.get('low_ratio_threshold', 0.6)
        high_ratio_threshold = thresholds.get('high_ratio_threshold', 0.6)

        if modality not in ['MR', 'CT']:
            under_exposed = mean_val < (p2 + 0.1 * range_eps) or low_ratio > low_ratio_threshold
            over_exposed = mean_val > (p98 - 0.1 * range_eps) or high_ratio > high_ratio_threshold

            if under_exposed:
                reasons.append(QualityReasons.UNDER_EXPOSED)

            if over_exposed:
                reasons.append(QualityReasons.OVER_EXPOSED)

        # 灰度反转检测（border vs center 启发式）已退役。
        # 该判据（边框比中心亮 > 0.1×range，原为 2D X 光设计）对胸部 CT 在解剖学上
        # 天然成立（边框=胸壁软组织、中心=肺野空气），曾多次把正常 CT 误判为反转
        # 并被 fix_nifti 真的反转（生产事故：/mnt/h/dicom/flip 儿童胸部 CT 4 个
        # 诊断序列被"Fixed: grayscale"，好数据被静默反转）。
        # 真正的灰度反转（含 tag 不可信场景）现在在转换阶段由
        # convert.normalize_2d_nifti_display 以源 DICOM 像素为真值探针修正，
        # 可靠且只发生在转换时一次。

        # 分割图/掩码检测
        # 主要针对2D X-ray图像（DX/DR/CR/MG等）以及CT/MR分割掩码，检测是否为分割掩码
        if modality in ['DX', 'DR', 'CR', 'MG', 'RF', 'CT', 'MR', 'DEFAULT']:
            seg_thresholds = config.get_all_thresholds(modality)
            bright_thresh = seg_thresholds.get('seg_bright_threshold', 0.05)
            components_thresh = seg_thresholds.get('seg_max_components', 10)

            # 旧实现对完整体积转 float32 后只检查中间层；现在仅转换该层，
            # 数值与检测规则不变，非单位 NIfTI 缩放也只应用到这个 2D 切片。
            segmentation_data = pixel_data
            if pixel_data.ndim == 3:
                segmentation_data = pixel_data[:, :, pixel_data.shape[2] // 2]
            if pixel_data.ndim in (2, 3):
                if rescale is not None:
                    slope, intercept = rescale
                    segmentation_data = (
                        np.asarray(segmentation_data, dtype=np.float64) * slope + intercept
                    )
                segmentation_data = np.asarray(segmentation_data, dtype=np.float32)

            is_seg, seg_details = is_segmentation_mask(
                segmentation_data,
                bright_threshold=bright_thresh,
                max_components_threshold=components_thresh
            )

            if is_seg:
                reasons.append(QualityReasons.SEGMENTATION_MASK)
                metrics['segmentation_mask'] = seg_details

        return ImageQualityResult(
            is_low_quality=len(reasons) > 0,
            reasons=reasons,
            metrics=metrics
        )
        
    except MemoryError:
        raise
    except Exception as e:
        return ImageQualityResult(
            is_low_quality=True,
            reasons=[QualityReasons.READ_ERROR],
            metrics={'error': str(e), 'modality': modality}
        )


def detect_nifti_orientation_error(
    img: nib.Nifti1Image, 
    modality: Optional[str] = None,
    dicom_metadata: Optional[Dict[str, Any]] = None
) -> bool:
    """
    检测 NIfTI 文件是否存在方向错误（dcm2niix bug）——已停用。

    历史逻辑：2D X-ray 缺少 ImageOrientationPatient 时判定 dcm2niix 输出
    翻转并自动修复。但 dcm2niix 缺 IOP 时的输出布局随图像变化（多种家族），
    该启发式既误杀也漏杀。现在 2D 显示方向在转换阶段由
    convert.normalize_2d_nifti_display 用源 DICOM 像素探针实测保证，
    本函数保留签名（兼容既有调用），对所有输入返回 False。

    Returns:
        bool: 恒为 False
    """
    # 2D X-ray 的显示方向已在转换阶段保证正确：
    # convert.normalize_2d_nifti_display 用源 DICOM 像素探针实测归一化布局，
    # python-libs 路径原生即为 DICOM 布局。此处任何基于"缺 IOP"或仿射形状的
    # 启发式翻转都会二次翻转正确的数组（生产事故：M20112002685 全脊柱预览
    # 头脚颠倒；归一化仿射恰为轴交换形态，会被旧的 y_axis_x>y_axis_y 规则误杀）。
    # 因此本函数保留签名但不再判定方向，也绝不为此加载整卷像素。
    return False


def _sample_streamed_chunks(chunk_factory, total, dtype):
    """Reproduce the legacy finite-filter + flat-stride sample with bounded memory."""
    dtype = np.dtype(dtype)
    inexact = np.issubdtype(dtype, np.inexact)
    finite_total = total
    if inexact:
        finite_total = sum(
            int(np.isfinite(np.asarray(chunk)).sum()) for chunk in chunk_factory()
        )
    if finite_total <= 0:
        return np.empty(0, dtype=dtype)

    step = max(1, finite_total // 200000)
    samples = []
    seen = 0
    for chunk in chunk_factory():
        flat = np.asarray(chunk).ravel()
        if inexact:
            flat = flat[np.isfinite(flat)]
        first = ((seen + step - 1) // step) * step
        indices = np.arange(first, seen + flat.size, step, dtype=np.int64) - seen
        if indices.size:
            samples.append(flat[indices])
        seen += flat.size
    if not samples:
        return np.empty(0, dtype=dtype)
    return samples[0] if len(samples) == 1 else np.concatenate(samples)


class _StreamedQualityData:
    """Expose the legacy ravel/middle-slice interface without a full 3D array."""

    def __init__(self, shape, sample, slice_reader, full_reader):
        self.shape = tuple(shape)
        self.ndim = len(self.shape)
        self.qc_flat_sample = sample
        self._slice_reader = slice_reader
        self._full_reader = full_reader

    def ravel(self):
        return self.qc_flat_sample

    def __getitem__(self, key):
        return self._slice_reader(key)

    def __array__(self, dtype=None):
        if self.ndim > 2:
            raise ValueError('Full 3D materialization is forbidden in streamed QC')
        data = self._full_reader()
        return np.asarray(data, dtype=dtype) if dtype is not None else np.asarray(data)


class _NiftiUnscaledSlices:
    """ArrayProxy adapter that applies its file slicer without volume scaling."""

    def __init__(self, proxy):
        self._proxy = proxy
        self.dtype = np.dtype(proxy._dtype)

    def __getitem__(self, key):
        return self._proxy._get_unscaled(slicer=key)

    def __array__(self, dtype=None):
        data = self._proxy._get_unscaled(slicer=())
        return np.asarray(data, dtype=dtype) if dtype is not None else data


def _nifti_raw_dataobj(img):
    proxy = img.dataobj
    if callable(getattr(proxy, 'get_unscaled', None)):
        return _NiftiUnscaledSlices(proxy)
    return proxy


def _nifti_chunks(raw, shape, chunk_values=1_000_000):
    per_plane = max(1, int(np.prod(shape[1:])))
    plane_step = max(1, chunk_values // per_plane)
    for start in range(0, shape[0], plane_step):
        yield np.asanyarray(raw[start:start + plane_step])


def _nifti_data_and_rescale(img):
    """Stream unscaled NIfTI samples; rescale only samples and the middle slice."""
    dataobj = img.dataobj
    raw = _nifti_raw_dataobj(img)
    if callable(getattr(dataobj, 'get_unscaled', None)):
        slope = getattr(dataobj, 'slope', 1.0)
        intercept = getattr(dataobj, 'inter', 0.0)
    else:
        slope, intercept = img.header.get_slope_inter()

    try:
        slope = float(slope)
    except (TypeError, ValueError):
        slope = 1.0
    try:
        intercept = float(intercept)
    except (TypeError, ValueError):
        intercept = 0.0
    if not np.isfinite(slope):
        slope = 1.0
    if not np.isfinite(intercept):
        intercept = 0.0

    shape = tuple(img.shape)
    total = int(np.prod(shape))
    mapped = getattr(dataobj, 'raw', None)
    if isinstance(mapped, np.memmap) and np.issubdtype(raw.dtype, np.integer):
        # Integer pixels are all finite. flat preserves the original C-order
        # stride on a Fortran-order mapping without copying an entire volume.
        sample = mapped.flat[::max(1, total // 200000)]
    else:
        sample = _sample_streamed_chunks(lambda: _nifti_chunks(raw, shape), total, raw.dtype)
    data = _StreamedQualityData(
        shape, sample,
        lambda key: np.asanyarray(raw[key]),
        lambda: np.asanyarray(raw),
    )
    rescale = None if slope == 1.0 and intercept == 0.0 else (slope, intercept)
    return data, rescale


def _read_npz_header(filepath):
    with zipfile.ZipFile(filepath) as archive:
        names = archive.namelist()
        if not names:
            raise ValueError('NPZ contains no arrays')
        name = 'data.npy' if 'data.npy' in names else names[0]
        with archive.open(name) as array_file:
            version = np.lib.format.read_magic(array_file)
            if version == (1, 0):
                shape, fortran, dtype = np.lib.format.read_array_header_1_0(array_file)
            elif version == (2, 0):
                shape, fortran, dtype = np.lib.format.read_array_header_2_0(array_file)
            else:
                raise ValueError(f'Unsupported NPY version: {version}')
    return name, tuple(shape), bool(fortran), np.dtype(dtype)


def _npz_chunks(filepath, name, chunk_values=1_000_000):
    with zipfile.ZipFile(filepath) as archive:
        with archive.open(name) as array_file:
            version = np.lib.format.read_magic(array_file)
            if version == (1, 0):
                _, _, dtype = np.lib.format.read_array_header_1_0(array_file)
            else:
                _, _, dtype = np.lib.format.read_array_header_2_0(array_file)
            while True:
                payload = array_file.read(chunk_values * dtype.itemsize)
                if not payload:
                    break
                yield np.frombuffer(payload, dtype=dtype)


def _load_npz_array(filepath):
    with np.load(filepath) as archive:
        if 'data' in archive.files:
            return archive['data']
        if archive.files:
            return archive[archive.files[0]]
    raise ValueError('NPZ contains no arrays')


def _read_npz_middle_slice(filepath, name, shape, key):
    if len(shape) != 3 or key != (slice(None), slice(None), shape[2] // 2):
        raise ValueError('Streamed NPZ only supports the QC middle slice')
    targets = np.arange(shape[0] * shape[1], dtype=np.int64) * shape[2] + shape[2] // 2
    output = np.empty(targets.size, dtype=float).astype(np.float32)
    offset = 0
    for chunk in _npz_chunks(filepath, name):
        flat = np.asarray(chunk).ravel()
        end = offset + flat.size
        mask = (targets >= offset) & (targets < end)
        if mask.any():
            output[mask] = flat[targets[mask] - offset]
        offset = end
    return output.reshape(shape[:2])


def _npz_quality_data(filepath):
    name, shape, fortran, dtype = _read_npz_header(filepath)
    total = int(np.prod(shape))
    if total <= 200000:
        return _load_npz_array(filepath)
    if fortran:
        raise ValueError('Large Fortran-order NPZ is not supported by streamed QC')
    sample = _sample_streamed_chunks(
        lambda: _npz_chunks(filepath, name), total, dtype
    )
    return _StreamedQualityData(
        shape, sample,
        lambda key: _read_npz_middle_slice(filepath, name, shape, key),
        lambda: _load_npz_array(filepath),
    )


def assess_converted_file_quality(
    filepath: str, 
    modality: Optional[str] = None, 
    check_orientation: bool = True,
    dicom_metadata: Optional[Dict[str, Any]] = None,
    auto_fix: bool = True
) -> ImageQualityResult:
    """
    评估转换后文件（NIfTI/NPZ）的质量

    Args:
        filepath: 文件路径
        modality: 模态代码 (CT, MR, DX, etc.)，可选
        check_orientation: 是否检查NIfTI方向错误
        dicom_metadata: 可选的DICOM元数据字典，用于方向错误检测
        auto_fix: 是否自动修复检测到的问题（方向/灰度），默认True

    Returns:
        ImageQualityResult: 质量评估结果（包含修复信息）
    """
    try:
        if not os.path.exists(filepath):
            return ImageQualityResult(
                is_low_quality=True,
                reasons=[QualityReasons.FILE_NOT_FOUND],
                metrics={'filepath': filepath}
            )
        
        # 如果未提供 dicom_metadata，尝试从 cache 文件加载
        if dicom_metadata is None:
            file_dir = os.path.dirname(filepath)
            cache_path = os.path.join(file_dir, "dicom_metadata_cache.json")
            if os.path.exists(cache_path):
                try:
                    with open(cache_path, 'r', encoding='utf-8') as f:
                        cache = json.load(f)
                    dicom_metadata = cache.get('sample_tags', {})
                except Exception:
                    pass
        
        image_type = (dicom_metadata or {}).get('ImageType')
        rescale = None
        if filepath.endswith('.npz'):
            data = _npz_quality_data(filepath)
            result = assess_image_quality_from_array(data, modality, rescale=rescale, image_type=image_type)
            # NPZ 文件不受 dcm2niix bug 影响
            orientation_error = False

        elif filepath.endswith(('.nii', '.nii.gz')):
            img = nib.load(filepath)
            with seekable_nifti(img) as source:
                data, rescale = _nifti_data_and_rescale(source)
                result = assess_image_quality_from_array(data, modality, rescale=rescale, image_type=image_type)

            # 检测NIfTI方向错误（dcm2niix bug）
            orientation_error = False
            if check_orientation:
                orientation_error = detect_nifti_orientation_error(img, modality, dicom_metadata)
        else:
            return ImageQualityResult(
                is_low_quality=True,
                reasons=[QualityReasons.UNSUPPORTED_FORMAT],
                metrics={'filepath': filepath, 'extension': os.path.splitext(filepath)[1]}
            )

        # 检查assess_image_quality_from_array是否检测到灰度反转
        grayscale_inverted = QualityReasons.GRAYSCALE_INVERTED in result.reasons
        
        # 如果检测到方向错误，添加到结果中
        if orientation_error:
            result.is_low_quality = True
            if QualityReasons.NIFTI_ORIENTATION_ERROR not in result.reasons:
                result.reasons.append(QualityReasons.NIFTI_ORIENTATION_ERROR)
            result.metrics['nifti_orientation_error'] = True
            result.metrics['nifti_orientation_note'] = (
                "dcm2niix generated NIfTI with flipped Y-axis. "
                "Preview generator will auto-correct this."
            )
        
        # 自动修复检测到的问题
        if auto_fix and filepath.endswith(('.nii', '.nii.gz')):
            fix_orientation = orientation_error
            fix_grayscale = grayscale_inverted
            
            if fix_orientation or fix_grayscale:
                try:
                    # Reuse the original image after the sampling scratch file closes.
                    fix_result = fix_nifti_file(
                        filepath,
                        fix_orientation=fix_orientation,
                        fix_photometric=fix_grayscale,  # 灰度反转修复
                        backup=False,
                        img=img
                    )
                    
                    if fix_result.success:
                        # 更新原因列表：将错误替换为修复状态
                        new_reasons = []
                        for reason in result.reasons:
                            if reason == QualityReasons.NIFTI_ORIENTATION_ERROR:
                                continue  # 移除错误，稍后添加修复状态
                            elif reason == QualityReasons.GRAYSCALE_INVERTED:
                                continue  # 移除错误，稍后添加修复状态
                            else:
                                new_reasons.append(reason)
                        
                        # 添加修复状态
                        fixed_orientation = QualityReasons.NIFTI_ORIENTATION_ERROR in result.reasons
                        fixed_grayscale = QualityReasons.GRAYSCALE_INVERTED in result.reasons
                        
                        if fixed_orientation and fixed_grayscale:
                            new_reasons.append(QualityReasons.FIXED_BOTH)
                        elif fixed_orientation:
                            new_reasons.append(QualityReasons.FIXED_ORIENTATION)
                        elif fixed_grayscale:
                            new_reasons.append(QualityReasons.FIXED_GRAYSCALE)
                        
                        result.reasons = new_reasons
                        result.metrics['fixed'] = True
                        result.metrics['fixes_applied'] = fix_result.fixes_applied
                        
                        # 问题已修复，不再标记为低质量（如果只修复了方向/灰度问题）
                        if not new_reasons or all(r in [
                            QualityReasons.FIXED_ORIENTATION,
                            QualityReasons.FIXED_GRAYSCALE,
                            QualityReasons.FIXED_BOTH
                        ] for r in new_reasons):
                            result.is_low_quality = False
                        
                        logger.info(
                            "  [Auto-fix] Fixed %s: %s",
                            os.path.basename(filepath),
                            ', '.join(fix_result.fixes_applied)
                        )
                        
                except Exception as e:
                    logger.warning("  [Auto-fix] Failed to fix %s: %s", filepath, e)
        
        return result
        
    except MemoryError:
        raise
    except Exception as e:
        return ImageQualityResult(
            is_low_quality=True,
            reasons=[QualityReasons.READ_ERROR],
            metrics={'error': str(e), 'filepath': filepath}
        )


def _summarize_reasons(results: List[ImageQualityResult], total_files: int) -> str:
    """
    汇总多个文件的质量原因
    
    Args:
        results: 质量结果列表
        total_files: 总文件数
        
    Returns:
        str: 原因汇总字符串
    """
    all_reasons = []
    for r in results:
        all_reasons.extend(r.reasons)
    
    if not all_reasons:
        return "Normal"
    
    reason_counter = Counter(all_reasons)
    low_count = sum(1 for r in results if r.is_low_quality)
    ratio = low_count / max(1, len(results))
    
    # Report every triggered rule, including a fourth simultaneous finding.
    top_reasons = reason_counter.most_common()
    reason_parts = [f"{REASON_DESCRIPTIONS.get(r, r)}:{count}" for r, count in top_reasons]
    
    return f"{ratio*100:.0f}% files with issues - " + ", ".join(reason_parts)


def assess_series_quality_converted(
    converted_files: List[str],
    modality: Optional[str] = None,
    series_dir: Optional[str] = None
) -> Dict[str, Any]:
    """
    评估转换后序列的质量

    Args:
        converted_files: 转换后的文件路径列表
        modality: 模态代码 (CT, MR, DX, etc.)，可选
        series_dir: 序列目录路径，用于查找dicom_metadata_cache.json

    Returns:
        Dict: 包含以下字段的字典：
            - low_quality: 是否低质量 (0/1)
            - low_quality_reason: 低质量原因汇总描述
            - low_quality_details: 每个文件的详细质量结果
            - low_quality_ratio: 低质量文件比例
            - qc_mode: 质检模式 ('full'/'sample'/'none'/'error')
            - qc_sample_indices: 抽样检查的索引列表
    """
    try:
        converted_files = [f for f in converted_files if not is_overlay_output(f)]
        total = len(converted_files)
        if total == 0:
            return {
                'low_quality': 1,
                'low_quality_reason': REASON_DESCRIPTIONS[QualityReasons.NO_PIXEL_DATA],
                'low_quality_details': [],
                'low_quality_ratio': 1.0,
                'qc_mode': 'none',
                'qc_sample_indices': []
            }

        # 根据文件数量决定质检模式
        if total <= 200:
            sample_indices = list(range(total))
            qc_mode = 'full'
        else:
            mid = total // 2
            sample_indices = [i for i in range(mid - 3, mid + 4) if 0 <= i < total]
            qc_mode = 'sample'

        # 尝试加载DICOM元数据缓存（用于方向错误检测）
        dicom_metadata = None
        conversion_map = {}
        if series_dir:
            cache_path = os.path.join(series_dir, "dicom_metadata_cache.json")
            if os.path.exists(cache_path):
                try:
                    with open(cache_path, 'r', encoding='utf-8') as f:
                        cache = json.load(f)
                    dicom_metadata = cache.get('sample_tags', {})
                    conversion_map = cache.get('conversion_map', {})
                except Exception as e:
                    pass

        file_results = []
        for idx in sample_indices:
            try:
                # 对于2D图像，从 conversion_map 获取该文件独立的元数据
                file_metadata = dicom_metadata
                if modality and modality.upper() in ['DX', 'DR', 'CR', 'MG', 'RF']:
                    # 尝试从 conversion_map 获取该文件的特定标签
                    basename = os.path.basename(converted_files[idx])
                    conv_entry = conversion_map.get(basename)
                    if isinstance(conv_entry, dict):
                        # 合并 sample_tags 和 conversion_map 的条目
                        file_metadata = {**(dicom_metadata or {}), **conv_entry}
                
                # DEBUG: Check dicom_metadata
                # print(f"DEBUG assess_series_quality_converted: dicom_metadata is None = {dicom_metadata is None}")
                result = assess_converted_file_quality(
                    converted_files[idx], 
                    modality, 
                    check_orientation=True,
                    dicom_metadata=file_metadata
                )
                # DEBUG: Check result
                # print(f"DEBUG assess_series_quality_converted: result.is_low_quality = {result.is_low_quality}, reasons = {result.reasons}")
                file_results.append({
                    'file_index': idx,
                    'file_name': os.path.basename(converted_files[idx]),
                    'is_low_quality': result.is_low_quality,
                    'reasons': result.reasons.copy(),
                    'metrics': result.metrics
                })
            except MemoryError:
                raise
            except Exception as e:
                file_results.append({
                    'file_index': idx,
                    'file_name': os.path.basename(converted_files[idx]),
                    'is_low_quality': True,
                    'reasons': [QualityReasons.READ_ERROR],
                    'metrics': {'error': str(e)}
                })

        # 统计自动修复的信息（assess_converted_file_quality 已经处理了自动修复）
        fixed_count = 0
        fixed_orientation_count = 0
        fixed_grayscale_count = 0
        
        for r in file_results:
            if r['metrics'].get('fixed'):
                fixed_count += 1
                fixes = r['metrics'].get('fixes_applied', [])
                if 'orientation_flip_x' in fixes:
                    fixed_orientation_count += 1
                if 'photometric_inversion' in fixes:
                    fixed_grayscale_count += 1
        
        # 重新计算低质量数量（修复后的文件可能不再是低质量）
        low_count = sum(1 for r in file_results if r['is_low_quality'])
        ratio = low_count / max(1, len(sample_indices))
        
        # 获取模态特定的系列阈值
        config = get_qc_config()
        series_threshold = config.get_threshold(modality or 'DEFAULT', 'series_low_quality_ratio')
        is_low_quality = ratio > series_threshold
        
        # 收集所有原因（包括修复状态）
        all_reasons = []
        for r in file_results:
            if r['is_low_quality']:
                all_reasons.extend(r['reasons'])
            # 也收集修复状态用于报告（fixed 标志在 metrics 里，不在顶层）
            if r.get('metrics', {}).get('fixed'):
                all_reasons.extend([reason for reason in r['reasons'] 
                                   if reason.startswith('fixed_')])
        
        # Generate reason summary
        if is_low_quality or all_reasons:
            reason_summary = _summarize_reasons(
                [ImageQualityResult(r['is_low_quality'], r['reasons'], {}) for r in file_results],
                len(sample_indices)
            )
        else:
            reason_summary = "Normal"
        
        # 添加修复统计到报告
        if fixed_count > 0:
            fix_parts = []
            if fixed_orientation_count > 0:
                fix_parts.append(f"orientation x{fixed_orientation_count}")
            if fixed_grayscale_count > 0:
                fix_parts.append(f"grayscale x{fixed_grayscale_count}")
            
            if reason_summary == "Normal":
                reason_summary = f"Fixed: {', '.join(fix_parts)}"
            else:
                reason_summary += f"; Fixed: {', '.join(fix_parts)}"

        return {
            'low_quality': 1 if is_low_quality else 0,
            'low_quality_reason': reason_summary,
            'low_quality_details': file_results,
            'low_quality_ratio': ratio,
            'qc_mode': qc_mode,
            'qc_sample_indices': sample_indices,
            'fixed_count': fixed_count,
            'fixed_orientation_count': fixed_orientation_count,
            'fixed_grayscale_count': fixed_grayscale_count
        }
        
    except MemoryError:
        raise
    except Exception as e:
        return {
            'low_quality': 1,
            'low_quality_reason': f"{REASON_DESCRIPTIONS[QualityReasons.READ_ERROR]}: {str(e)}",
            'low_quality_details': [],
            'low_quality_ratio': 1.0,
            'qc_mode': 'error',
            'qc_sample_indices': []
        }


def assess_series_quality(
    dicom_files: List[str],
    dcmread,
    modality: Optional[str] = None
) -> Dict[str, Any]:
    """
    评估 DICOM 序列的质量

    Args:
        dicom_files: DICOM 文件路径列表
        dcmread: pydicom.dcmread 函数
        modality: 模态代码 (CT, MR, DX, etc.)，可选

    Returns:
        Dict: 质量评估结果字典
    """
    try:
        total = len(dicom_files)
        if total == 0:
            return {
                'low_quality': 1,
                'low_quality_reason': REASON_DESCRIPTIONS[QualityReasons.NO_PIXEL_DATA],
                'low_quality_details': [],
                'low_quality_ratio': 1.0,
                'qc_mode': 'none',
                'qc_sample_indices': []
            }

        if total <= 200:
            sample_indices = list(range(total))
            qc_mode = 'full'
        else:
            mid = total // 2
            sample_indices = [i for i in range(mid - 3, mid + 4) if 0 <= i < total]
            qc_mode = 'sample'

        file_results = []
        for idx in sample_indices:
            try:
                dcm = dcmread(dicom_files[idx], force=True)
                # 如果未提供模态，尝试从DICOM读取
                file_modality = modality
                if file_modality is None:
                    file_modality = getattr(dcm, 'Modality', None)
                result = assess_image_quality(dcm, file_modality)
                file_results.append({
                    'file_index': idx,
                    'file_name': os.path.basename(dicom_files[idx]),
                    'is_low_quality': result.is_low_quality,
                    'reasons': result.reasons.copy(),
                    'metrics': result.metrics
                })
            except Exception as e:
                file_results.append({
                    'file_index': idx,
                    'file_name': os.path.basename(dicom_files[idx]),
                    'is_low_quality': True,
                    'reasons': [QualityReasons.READ_ERROR],
                    'metrics': {'error': str(e)}
                })

        low_count = sum(1 for r in file_results if r['is_low_quality'])
        ratio = low_count / max(1, len(sample_indices))
        
        # 获取模态特定的系列阈值
        config = get_qc_config()
        series_threshold = config.get_threshold(modality or 'DEFAULT', 'series_low_quality_ratio')
        is_low_quality = ratio > series_threshold
        
        # Generate reason summary
        if is_low_quality:
            reason_summary = _summarize_reasons(
                [ImageQualityResult(r['is_low_quality'], r['reasons'], {}) for r in file_results],
                len(sample_indices)
            )
        else:
            reason_summary = "Normal"

        return {
            'low_quality': 1 if is_low_quality else 0,
            'low_quality_reason': reason_summary,
            'low_quality_details': file_results,
            'low_quality_ratio': ratio,
            'qc_mode': qc_mode,
            'qc_sample_indices': sample_indices
        }
        
    except Exception as e:
        return {
            'low_quality': 1,
            'low_quality_reason': f"{REASON_DESCRIPTIONS[QualityReasons.READ_ERROR]}: {str(e)}",
            'low_quality_details': [],
            'low_quality_ratio': 1.0,
            'qc_mode': 'error',
            'qc_sample_indices': []
        }
