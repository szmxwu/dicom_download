# -*- coding: utf-8 -*-
"""
DICOM 元数据提取模块。

该模块提供从 DICOM 医学影像文件中提取元数据并导出为 Excel 的功能。
主要功能包括：
- 遍历序列目录，提取 DICOM 标签信息
- 支持不同模态（CT、MR、DR、MG、DX 等）的特定关键字提取
- 处理缓存机制，避免重复读取 DICOM 文件
- 将提取的元数据导出为结构化的 Excel 文件（包含汇总表和详细表）
- 集成 MR 数据清洗结果到 Excel 报告

典型用法：
    from src.core.metadata import extract_dicom_metadata
    
    excel_path = extract_dicom_metadata(
        organized_dir="/path/to/organized",
        output_excel="/path/to/output.xlsx",
        get_keywords=lambda mod: ["PatientID", "StudyDate", ...],
        ...
    )
"""

from __future__ import annotations

import json
import logging
import os
import time
from typing import Callable, Dict, List, Optional, Tuple, Union

import pandas as pd
import pydicom
import re
from src.core.constants import is_overlay_output
from src.core.mr_index import representative_metadata, attach_mr_index
from src.utils.offload import run_cpu_bound

from src.core.qc import ImageQualityResult, assess_converted_file_quality as _default_assess_file_qc, assess_series_quality_converted as _default_assess_series_qc

# Create logger for metadata module - use DICOMApp to match Flask app logging
logger = logging.getLogger('DICOMApp')

# ==================== BPE 乱码检测与修复 ====================

_BPE_GARBAGE_PATTERNS = [
    r'^$',              # 空字符串
    r'^nan$',           # "nan"
    r'^n/a$',           # "N/A"
    r'^none$',          # "none"
    r'^null$',          # "null"
    r'^_+$',            # 纯下划线（任意长度）
    r'^\d+$',           # 纯数字
    r'^_(\d+_+)+$',    # _数字_下划线 变体（如 _3___, _5______）
    r'^__+.*$',         # 以下划线开头的填充码
]

_BPE_GARBAGE_REGEX = re.compile(
    '|'.join(f'({p})' for p in _BPE_GARBAGE_PATTERNS),
    re.IGNORECASE
)

# SeriesDescription → BodyPartExamined 推断规则（按优先级排序，先匹配具体部位）
_BPE_INFERENCE_RULES = [
    # 头颅
    ('SKULL', ['SKULL', 'CRANIUM']),
    ('HEAD', ['HEAD', 'CRANIAL']),

    # 颜面骨
    ('FACIAL BONES', ['FACIAL', 'ZYGOMATIC', 'MANDIBLE', 'MAXILLA', 'MALAR', 'ORBIT']),
    ('NOSE', ['NOSE', 'NASAL BONE']),
    ('SINUS', ['SINUS', 'PARANASAL']),

    # 脊柱（从上到下，先匹配具体节段）
    ('C-SPINE', ['C-SPINE', 'CERVICAL SPINE', 'C SPINE']),
    ('T-SPINE', ['T-SPINE', 'THORACIC SPINE', 'T SPINE']),
    ('L-SPINE', ['L-SPINE', 'LUMBAR SPINE', 'L SPINE', 'LUMBOSACRAL']),
    ('SPINE', ['SPINE', 'VERTEBRA', 'SACRUM', 'SACRAL']),

    # 胸部
    ('CHEST', ['CHEST', 'THORAX']),
    ('RIB', ['RIB']),
    ('LUNG', ['LUNG', 'PNEUMO', 'PNEUMOTHORAX']),

    # 腹部/盆腔
    ('ABDOMEN', ['ABDOMEN', 'ABDOMINAL', 'KUB']),
    ('PELVIS', ['PELVIS', 'PELVIC']),

    # 上肢（从肩到指）
    ('SHOULDER', ['SHOULDER', 'CLAVICLE', 'AC JOINT']),
    ('ARM', ['ARM', 'HUMERUS']),
    ('ELBOW', ['ELBOW']),
    ('FOREARM', ['FOREARM', 'RADIUS', 'ULNA']),
    ('WRIST', ['WRIST', 'CARPAL']),
    ('HAND', ['HAND']),
    ('FINGER', ['FINGER', 'PHALANX']),

    # 下肢（从髋到趾）
    # 注意：FULL LOWER LIMB 必须在 LEG 之前，否则 "LongLeg" 会被匹配为 LEG
    ('FULL LOWER LIMB', ['LONGLEG', 'LONG LEG', 'LOWER LIMB']),
    ('HIP', ['HIP']),
    ('FEMUR', ['FEMUR', 'THIGH']),
    ('KNEE', ['KNEE', 'PATELLA']),
    ('LEG', ['LEG', 'TIBIA', 'FIBULA']),
    ('ANKLE', ['ANKLE']),
    ('FOOT', ['FOOT', 'CALCANEUS', 'TARSAL', 'METATARSAL']),
    ('TOE', ['TOE']),
]


def _is_bpe_garbage(bpe_value: str) -> bool:
    """检测 BodyPartExamined 是否为乱码/填充值。"""
    if bpe_value is None:
        return True
    bpe = str(bpe_value).strip()
    if not bpe:
        return True
    return bool(_BPE_GARBAGE_REGEX.match(bpe))


def _infer_bodypart_from_sd(series_description: str) -> Optional[str]:
    """从 SeriesDescription 推断 BodyPartExamined。

    按优先级顺序匹配规则列表，第一个匹配到的规则胜出。
    匹配不区分大小写。
    """
    if not series_description:
        return None
    sd_upper = str(series_description).upper()
    for bpe_value, keywords in _BPE_INFERENCE_RULES:
        for kw in keywords:
            if kw.upper() in sd_upper:
                return bpe_value
    return None


def repair_bodypart_examined(record: Dict) -> bool:
    """修复 record 中的 BodyPartExamined 乱码。

    如果 BPE 是乱码/填充值，尝试从 SeriesDescription 推断真实部位。
    修复后会添加标记字段：
      - BodyPartExamined_Inferred = True
      - BodyPartExamined_Original = 原始乱码值

    Args:
        record: 包含 BodyPartExamined 和 SeriesDescription 的元数据字典

    Returns:
        bool: 是否执行了修复
    """
    bpe = str(record.get('BodyPartExamined', '')).strip()
    if not _is_bpe_garbage(bpe):
        return False

    sd = str(record.get('SeriesDescription', '')).strip()
    inferred = _infer_bodypart_from_sd(sd)
    if inferred:
        record['BodyPartExamined'] = inferred
        record['BodyPartExamined_Inferred'] = True
        record['BodyPartExamined_Original'] = bpe if bpe else ''
        logger.debug(
            f"[BPE_REPAIR] Repaired: '{bpe}' → '{inferred}' from SD='{sd}'"
        )
        return True
    return False


def _extract_quality_value(result: Union[ImageQualityResult, int]) -> Tuple[int, str]:
    """
    从质量结果中提取质量值和原因
    
    Args:
        result: ImageQualityResult 或 int (0/1)
        
    Returns:
        Tuple[int, str]: (质量值 0/1, 原因描述)
    """
    if isinstance(result, ImageQualityResult):
        reason_desc = result.get_reason_description()
        if result.is_low_quality:
            return 1, reason_desc
        else:
            # 如果不是低质量，但原因描述不是 "Normal"（例如包含修复状态），也返回原因
            if reason_desc and reason_desc != "Normal":
                return 0, reason_desc
            return 0, "Normal"
    else:
        # For backward compatibility with int results
        val = int(result)
        return val, "Normal" if val == 0 else ""


def _build_converted_filename(accession_number: str, converted_file_path: str) -> str:
    """
    构建转换后的文件名，格式为: AccessionNumber/filename
    
    Args:
        accession_number: AccessionNumber (访问号)
        converted_file_path: 转换后文件的完整路径
        
    Returns:
        str: 格式为 "AccessionNumber/filename" 的字符串
    """
    if not accession_number:
        accession_number = "Unknown"
    filename = os.path.basename(converted_file_path)
    return f"{accession_number}/{filename}"


def _merge_orientation_fixes(record: Dict, cache: Optional[Dict]) -> None:
    """把转换时方向校正（mirror_relayout/affine_mismatch）合并进记录的 Fixed/Fixes_applied。

    转换时的方向校正直接改写 NIfTI 文件，发生在 QC 之前，QC 不会再次检测到，
    因此需要从 cache 的 orientation_check 字段补录，避免 Excel 漏记。
    """
    if not cache:
        return
    oc = cache.get('orientation_check') or {}
    if oc:
        record['OrientationStatus']=oc.get('action','unknown')
        record['OrientationMessage']=oc.get('message','')
        record['OrientationProbeCorrelation']=oc.get('probe_corr')
        record['OrientationPolicyVersion']=oc.get('policy_version','legacy_unversioned')
        record['OrientationPixelGeometryVerified']=bool(
            oc.get('action') in ('ok','orientation_mirror_corrected') and
            oc.get('probe_corr') is not None and abs(oc['probe_corr'])>=.98)
    fixes = oc.get('fixes') or []
    if not fixes:
        return
    existing = record.get('Fixes_applied', '')
    parts = [p for p in existing.split(', ') if p] if existing else []
    for fx in fixes:
        if fx not in parts:
            parts.append(fx)
    record['Fixed'] = 'Yes'
    record['Fixes_applied'] = ', '.join(parts)


def extract_dicom_metadata(
    organized_dir: str,
    output_excel: Optional[str],
    get_keywords: Callable[[str], List[str]],
    get_converted_files: Callable[[str], Tuple[List[str], Optional[str]]],
    assess_converted_file_quality: Callable[[str, Optional[str]], Union[ImageQualityResult, int]],
    assess_series_quality_converted: Callable[[List[str], Optional[str], Optional[str]], Dict],
    append_mr_cleaned_sheet: Callable[[pd.DataFrame, str], None],
    *, include_series=None,
) -> Optional[str]:
    """
    从已整理的 DICOM 目录中提取元数据并生成 Excel 报告。

    遍历 organized_dir 下的所有序列文件夹，读取 DICOM 文件的元数据标签，
    根据不同模态提取相应关键字，评估转换后文件的质量，并将结果导出为
    Excel 文件（包含 DICOM_Metadata 和 Series_Summary 两个工作表）。

    参数:
        organized_dir: 已整理的 DICOM 目录路径，每个子文件夹代表一个序列
        output_excel: 输出 Excel 文件路径，若为 None 则自动生成带时间戳的文件名
        get_keywords: 回调函数，接收模态字符串（如 'CT', 'MR'），返回要提取的 DICOM 关键字列表
        get_converted_files: 回调函数，接收序列路径，返回 (转换文件列表, 附加信息) 元组
        assess_converted_file_quality: 回调函数，接收(文件路径, 模态)，返回质量评分（0=正常，1=低质量）或 ImageQualityResult
        assess_series_quality_converted: 回调函数，接收(文件路径列表, 模态, 序列目录)，返回质量汇总字典（包含 low_quality_reason）
        append_mr_cleaned_sheet: 回调函数，接收 DataFrame 和 Excel 路径，用于添加 MR 清洗结果

    返回:
        生成的 Excel 文件路径，提取失败则返回 None
    """
    if output_excel is None:
        timestamp = time.strftime('%Y%m%d_%H%M%S')
        output_excel = os.path.join(os.path.dirname(organized_dir), f"dicom_metadata_{timestamp}.xlsx")

    logger.info("📊 Extracting DICOM metadata...")
    logger.info(f"   Organized dir: {organized_dir}")

    all_metadata: List[Dict] = []

    # List all series folders (skip 'organized' subdirectory if exists - legacy compatibility)
    series_folders = [f for f in os.listdir(organized_dir)
                      if (include_series is None or f in include_series)
                      and os.path.isdir(os.path.join(organized_dir, f)) and f != 'organized']
    logger.info(f"   Found {len(series_folders)} series folders: {series_folders}")

    for series_folder in series_folders:
        series_path = os.path.join(organized_dir, series_folder)
        if not os.path.isdir(series_path):
            continue

        logger.info(f"📂 Processing series: {series_folder}")

        converted_files, _ = get_converted_files(series_path)
        converted_files = [f for f in converted_files if not is_overlay_output(f)]

        dicom_files: List[str] = []
        for file in os.listdir(series_path):
            if file.startswith('.'):
                continue
            filepath = os.path.join(series_path, file)
            if file.endswith('.dcm') and os.path.isfile(filepath):
                dicom_files.append(filepath)

        if not dicom_files:
            logger.info(f"[META] No DICOM files in {series_folder}, trying cache")
            cache_path = os.path.join(series_path, "dicom_metadata_cache.json")
            cache_loaded = False
            if os.path.exists(cache_path):
                cached_records = []
                try:
                    with open(cache_path, 'r', encoding='utf-8') as f:
                        cache = json.load(f)
                    cached_records = cache.get('records', [])
                    cached_modality = str(cache.get('modality', '')).upper()
                    sample_tags = cache.get('sample_tags') or {}
                    current_keywords = get_keywords(cached_modality) if cached_modality else []
                    read_all = cached_modality in ['DR', 'MG', 'DX', 'CR', 'RF']
                    logger.info(f"[META] Cache loaded for {series_folder}: modality={cached_modality}, records={len(cached_records)}, sample_tags_keys={list(sample_tags.keys()) if sample_tags else []}")

                    if cached_records:
                        for record in cached_records:
                            for keyword in current_keywords:
                                if keyword not in record:
                                    record[keyword] = str(sample_tags.get(keyword, "")) if sample_tags else ""
                    elif sample_tags:
                        cached_records = [{
                            'SeriesFolder': series_folder,
                            'TotalFilesInSeries': 0,
                            'FilesReadForMetadata': 0,
                            'Modality': cached_modality
                        }]
                        for keyword in current_keywords:
                            cached_records[0][keyword] = str(sample_tags.get(keyword, ""))

                    # Get AccessionNumber from cache or records
                    accession_number = ""
                    if cached_records and 'AccessionNumber' in cached_records[0]:
                        accession_number = cached_records[0]['AccessionNumber']
                    elif sample_tags and 'AccessionNumber' in sample_tags:
                        accession_number = sample_tags['AccessionNumber']
                    
                    # Add QC and fix information - wrap in try/except to not lose tags on QC failure
                    try:
                        if read_all:
                            converted_quality_results = [assess_converted_file_quality(p, cached_modality, dicom_metadata=sample_tags) for p in converted_files]
                            for idx, record in enumerate(cached_records):
                                quality_val, quality_reason = _extract_quality_value(
                                    converted_quality_results[idx] if idx < len(converted_quality_results) else 1
                                )
                                record['Low_quality'] = quality_val
                                record['Low_quality_reason'] = quality_reason
                                # Add fix information from detailed results
                                if idx < len(converted_quality_results):
                                    detail = converted_quality_results[idx]
                                    # Handle both ImageQualityResult and dict
                                    if hasattr(detail, 'metrics'):
                                        # ImageQualityResult object
                                        metrics = detail.metrics
                                        if metrics.get('fixed'):
                                            record['Fixed'] = 'Yes'
                                            fixes = metrics.get('fixes_applied', [])
                                            if isinstance(fixes, list):
                                                record['Fixes_applied'] = ', '.join(fixes)
                                            else:
                                                record['Fixes_applied'] = str(fixes)
                                    elif isinstance(detail, dict):
                                        # Dict result
                                        if detail.get('fixed'):
                                            record['Fixed'] = 'Yes'
                                            fixes = detail.get('fixes_applied', [])
                                            if isinstance(fixes, list):
                                                record['Fixes_applied'] = ', '.join(fixes)
                                            else:
                                                record['Fixes_applied'] = str(fixes)
                                # Update FileName to converted filename format
                                if idx < len(converted_files):
                                    record['FileName'] = _build_converted_filename(accession_number, converted_files[idx])
                                # 转换时方向校正（QC 之前发生，QC 不会再次检测到）从 cache 补录
                                _merge_orientation_fixes(record, cache)
                        else:
                            series_quality_result = assess_series_quality_converted(converted_files, cached_modality, series_path)
                            series_quality = series_quality_result.get('low_quality', 1)
                            series_quality_reason = series_quality_result.get('low_quality_reason', '')
                            if cached_records:
                                cached_records[0]['Low_quality'] = series_quality
                                cached_records[0]['Low_quality_reason'] = series_quality_reason
                                # Add fix information
                                fixed_count = series_quality_result.get('fixed_count', 0)
                                if fixed_count > 0:
                                    cached_records[0]['Fixed_count'] = fixed_count
                                    cached_records[0]['Fixed_orientation'] = series_quality_result.get('fixed_orientation_count', 0)
                                    cached_records[0]['Fixed_grayscale'] = series_quality_result.get('fixed_grayscale_count', 0)
                                # 转换时方向校正（QC 之前发生，QC 不会再次检测到）从 cache 补录
                                _merge_orientation_fixes(cached_records[0], cache)
                                # Update SampleFileName to first converted filename for 3D series
                                if converted_files:
                                    cached_records[0]['SampleFileName'] = _build_converted_filename(accession_number, converted_files[0])
                    except MemoryError:
                        raise
                    except Exception as e:
                        print(f"     ⚠️  QC failed for {series_folder}, but preserving cached tags: {e}")
                        # Still add the records without QC info
                        for idx, record in enumerate(cached_records):
                            if idx < len(converted_files):
                                record['FileName'] = _build_converted_filename(accession_number, converted_files[idx])
                    
                    # Add all cached records to metadata
                    for record in cached_records:
                        all_metadata.append(record)
                    cache_loaded = True
                    logger.info(f"[META] Added {len(cached_records)} cached records for {series_folder}")
                    continue
                    
                except MemoryError:
                    raise
                except Exception as e:
                    logger.error(f"[META] Failed to load cache for {series_folder}: {e}")
                    print(f"     ⚠️  Failed to load cache for {series_folder}: {e}")
                    # If we have cached_records, still use them even if QC failed
                    if cached_records:
                        for record in cached_records:
                            all_metadata.append(record)
                        cache_loaded = True
                        continue

            # Fallback: only if no cache or cache failed to load
            if not cache_loaded:
                logger.warning(f"     ⚠️  No DICOM files found in {series_folder}, trying NIfTI fallback")
                nifti_files = [f for f in os.listdir(series_path) if f.endswith(('.nii.gz', '.nii')) and not is_overlay_output(f)]
                if nifti_files:
                    metadata = {
                        'SeriesFolder': series_folder,
                        'ConvertedToNIfTI': 'Yes',
                        'NIfTIFile': nifti_files[0],
                        'TotalFilesInSeries': 1
                    }
                    all_metadata.append(metadata)
                    print(f"     ✅ Added NIfTI fallback for {series_folder}")
                else:
                    print(f"     ❌ No NIfTI files either in {series_folder}")
                continue

        try:
            sample_file = dicom_files[0]
            logger.info(f"[META] Reading DICOM for {series_folder}: {sample_file}, total_dicom_files={len(dicom_files)}")
            dcm = pydicom.dcmread(sample_file, force=True)
            modality = getattr(dcm, 'Modality', '')
            need_read_all = modality in ['DR', 'MG', 'DX', 'CR', 'RF']

            current_keywords = get_keywords(modality)
            logger.info(f"[META] DICOM read OK for {series_folder}: modality={modality}, keywords={len(current_keywords)}")

            # Get AccessionNumber from the sample DICOM
            accession_number = getattr(dcm, 'AccessionNumber', '')
            
            if need_read_all:
                # P2 优化：2D 模态（MG/DX/DR/CR）文件数量通常很大（如乳腺钼靶可达数百张）。
                # 如果转换后 DICOM 仍保留在目录中，优先检查缓存是否完整，避免逐张读取。
                cache_path = os.path.join(series_path, "dicom_metadata_cache.json")
                use_cache = False
                cached_records: List[Dict] = []
                if os.path.exists(cache_path):
                    try:
                        with open(cache_path, 'r', encoding='utf-8') as f:
                            cache = json.load(f)
                        cached_records = cache.get('records', [])
                        # 缓存记录数与实际 DICOM 文件数匹配即视为完整
                        if len(cached_records) == len(dicom_files):
                            use_cache = True
                            print(f"   ℹ️  Detected {modality} modality; using cached metadata for {len(dicom_files)} files")
                        else:
                            print(f"   ℹ️  Cache incomplete ({len(cached_records)}/{len(dicom_files)}), will re-read")
                    except Exception:
                        pass

                records: List[Dict] = []
                if use_cache:
                    # 复用缓存记录，补充/修正文件名和索引
                    for idx, dicom_file in enumerate(dicom_files):
                        if idx < len(cached_records):
                            record = dict(cached_records[idx])
                            record['FileName'] = os.path.basename(dicom_file)
                            record['FileIndex'] = idx + 1
                            record['TotalFilesInSeries'] = len(dicom_files)
                            records.append(record)
                        else:
                            # 缓存记录不足，fallback 读取单张
                            try:
                                dcm = pydicom.dcmread(dicom_file, force=True)
                                metadata = {
                                    'SeriesFolder': series_folder,
                                    'FileName': os.path.basename(dicom_file),
                                    'FileIndex': idx + 1,
                                    'TotalFilesInSeries': len(dicom_files)
                                }
                                for keyword in current_keywords:
                                    try:
                                        value = getattr(dcm, keyword, None)
                                        if value is not None:
                                            if hasattr(value, '__len__') and not isinstance(value, str):
                                                value = str(value) if len(value) > 1 else value[0]
                                            elif hasattr(value, 'value'):
                                                value = value.value
                                            metadata[keyword] = str(value)
                                        else:
                                            metadata[keyword] = ""
                                    except Exception:
                                        metadata[keyword] = ""
                                records.append(metadata)
                            except Exception:
                                continue
                else:
                    print(f"   ℹ️  Detected {modality} modality; will read all {len(dicom_files)} DICOM files")
                    for idx, dicom_file in enumerate(dicom_files):
                        try:
                            dcm = pydicom.dcmread(dicom_file, force=True)
                            metadata = {
                                'SeriesFolder': series_folder,
                                'FileName': os.path.basename(dicom_file),
                                'FileIndex': idx + 1,
                                'TotalFilesInSeries': len(dicom_files)
                            }
                            for keyword in current_keywords:
                                try:
                                    value = getattr(dcm, keyword, None)
                                    if value is not None:
                                        if hasattr(value, '__len__') and not isinstance(value, str):
                                            if len(value) == 1:
                                                value = value[0]
                                            else:
                                                value = str(value)
                                        elif hasattr(value, 'value'):
                                            value = value.value
                                        metadata[keyword] = str(value)
                                    else:
                                        metadata[keyword] = ""
                                except Exception:
                                    metadata[keyword] = ""
                            records.append(metadata)
                        except Exception:
                            continue

                # 复用已加载的 cache sample_tags，避免 assess_converted_file_quality 重新读取 JSON
                dicom_metadata_for_qc = cache.get('sample_tags', {}) if 'cache' in dir() and cache else None
                converted_quality_results = [assess_converted_file_quality(p, modality, dicom_metadata=dicom_metadata_for_qc) for p in converted_files]
                for idx, record in enumerate(records):
                    quality_val, quality_reason = _extract_quality_value(
                        converted_quality_results[idx] if idx < len(converted_quality_results) else 1
                    )
                    record['Low_quality'] = quality_val
                    record['Low_quality_reason'] = quality_reason
                    # Add fix information
                    if idx < len(converted_quality_results):
                        detail = converted_quality_results[idx]
                        # Handle both ImageQualityResult and dict
                        if hasattr(detail, 'metrics'):
                            # ImageQualityResult object
                            metrics = detail.metrics
                            if metrics.get('fixed'):
                                record['Fixed'] = 'Yes'
                                fixes = metrics.get('fixes_applied', [])
                                if isinstance(fixes, list):
                                    record['Fixes_applied'] = ', '.join(fixes)
                                else:
                                    record['Fixes_applied'] = str(fixes)
                        elif isinstance(detail, dict):
                            # Dict result
                            if detail.get('fixed'):
                                record['Fixed'] = 'Yes'
                                fixes = detail.get('fixes_applied', [])
                                if isinstance(fixes, list):
                                    record['Fixes_applied'] = ', '.join(fixes)
                                else:
                                    record['Fixes_applied'] = str(fixes)
                    # Update FileName to converted filename format: AccessionNumber/filename
                    if idx < len(converted_files):
                        record['FileName'] = _build_converted_filename(accession_number, converted_files[idx])
                    # 转换时方向校正（QC 之前发生）从 cache 补录
                    _merge_orientation_fixes(record, cache if 'cache' in dir() else None)
                    all_metadata.append(record)

                    if (idx + 1) % 10 == 0:
                        print(f"      Processed {idx + 1}/{len(records)} files...")
            else:
                print(f"   ℹ️  {modality} modality; reading representative file only")
                metadata = {
                    'SeriesFolder': series_folder,
                    'SampleFileName': os.path.basename(sample_file),
                    'TotalFilesInSeries': len(dicom_files),
                    'FilesReadForMetadata': 1
                }
                for keyword in current_keywords:
                    try:
                        value = getattr(dcm, keyword, None)
                        if value is not None:
                            if hasattr(value, '__len__') and not isinstance(value, str):
                                if len(value) == 1:
                                    value = value[0]
                                else:
                                    value = str(value)
                            elif hasattr(value, 'value'):
                                value = value.value
                            metadata[keyword] = str(value)
                        else:
                            metadata[keyword] = ""
                    except Exception:
                        metadata[keyword] = ""
                if str(modality).upper() == 'MR':
                    metadata.update(representative_metadata(dcm))
                    try:
                        run_cpu_bound(attach_mr_index, [metadata], dicom_files, series_path)
                    except Exception as exc:
                        metadata['mr_index_status'] = 'failed'
                        logger.warning('MR frame index failed: %s', type(exc).__name__)
                series_quality_result = assess_series_quality_converted(converted_files, modality, series_path)
                metadata['Low_quality'] = series_quality_result.get('low_quality', 1)
                metadata['Low_quality_reason'] = series_quality_result.get('low_quality_reason', '')
                # Add fix information
                fixed_count = series_quality_result.get('fixed_count', 0)
                if fixed_count > 0:
                    metadata['Fixed_count'] = fixed_count
                    metadata['Fixed_orientation'] = series_quality_result.get('fixed_orientation_count', 0)
                    metadata['Fixed_grayscale'] = series_quality_result.get('fixed_grayscale_count', 0)
                # Update SampleFileName to first converted filename for 3D series
                if converted_files:
                    metadata['SampleFileName'] = _build_converted_filename(accession_number, converted_files[0])
                # 转换时方向校正（QC 之前发生）从 cache 补录
                try:
                    _oc_cache = None
                    _oc_cache_path = os.path.join(series_path, "dicom_metadata_cache.json")
                    if os.path.exists(_oc_cache_path):
                        with open(_oc_cache_path, 'r', encoding='utf-8') as _oc_f:
                            _oc_cache = json.load(_oc_f)
                    _merge_orientation_fixes(metadata, _oc_cache)
                except Exception:
                    pass
                all_metadata.append(metadata)

        except MemoryError:
            raise
        except Exception as e:
            logger.error(f"     ❌ Failed processing series: {e}")
            continue

    if not all_metadata:
        logger.error(f"❌ No metadata extracted from {organized_dir}")
        logger.error(f"   Series folders found: {len(series_folders)}")
        return None

    # P0: 修复 BodyPartExamined 乱码（Carestream 设备填充值问题）
    repaired_count = 0
    for record in all_metadata:
        if repair_bodypart_examined(record):
            repaired_count += 1
    if repaired_count > 0:
        logger.info(f"[BPE_REPAIR] Repaired {repaired_count}/{len(all_metadata)} records with garbage BodyPartExamined")
        print(f"   🔧 Repaired BodyPartExamined for {repaired_count} records (inferred from SeriesDescription)")

    try:
        df = pd.DataFrame(all_metadata)

        column_order: List[str] = []
        priority_columns = ['SeriesFolder', 'FileName', 'SampleFileName', 'FileIndex',
                            'TotalFilesInSeries', 'FilesReadForMetadata', 'Low_quality', 'Low_quality_reason']
        for col in priority_columns:
            if col in df.columns:
                column_order.append(col)

        important_fields = ['PatientID', 'AccessionNumber', 'StudyDate', 'Modality',
                            'SeriesNumber', 'SeriesDescription', 'InstanceNumber', 'Rows', 'Columns']
        for field in important_fields:
            if field in df.columns and field not in column_order:
                column_order.append(field)

        for col in df.columns:
            if col not in column_order:
                column_order.append(col)

        df = df[column_order]

        with pd.ExcelWriter(output_excel, engine='openpyxl') as writer:
            df.to_excel(writer, sheet_name='DICOM_Metadata', index=False)

            summary_data: List[Dict] = []
            for series_folder in df['SeriesFolder'].unique():
                series_df = df[df['SeriesFolder'] == series_folder]
                summary_row = {
                    'SeriesFolder': series_folder,
                    'FileCount': len(series_df),
                    'Modality': series_df['Modality'].iloc[0] if 'Modality' in series_df.columns else '',
                    'SeriesDescription': series_df['SeriesDescription'].iloc[0] if 'SeriesDescription' in series_df.columns else '',
                    'PatientID': series_df['PatientID'].iloc[0] if 'PatientID' in series_df.columns else '',
                    'AccessionNumber': series_df['AccessionNumber'].iloc[0] if 'AccessionNumber' in series_df.columns else '',
                    'StudyDate': series_df['StudyDate'].iloc[0] if 'StudyDate' in series_df.columns else ''
                }
                summary_data.append(summary_row)

            if summary_data:
                summary_df = pd.DataFrame(summary_data)
                summary_df.to_excel(writer, sheet_name='Series_Summary', index=False)

            for sheet_name in writer.sheets:
                worksheet = writer.sheets[sheet_name]
                for column in worksheet.columns:
                    max_length = 0
                    column_letter = column[0].column_letter
                    for cell in column:
                        try:
                            if len(str(cell.value)) > max_length:
                                max_length = len(str(cell.value))
                        except Exception:
                            pass
                    adjusted_width = min(max_length + 2, 50)
                    worksheet.column_dimensions[column_letter].width = adjusted_width

        total_files_read = len(df)
        dr_mg_dx_series = df[df['Modality'].isin(['DR', 'MG', 'DX'])]['SeriesFolder'].nunique() if 'Modality' in df.columns else 0

        print("✅ Metadata extraction complete!")
        print(f"📄 Excel file: {output_excel}")
        print(f"📊 Total records: {total_files_read}")
        if dr_mg_dx_series > 0:
            print(f"📋 DR/MG/DX series count: {dr_mg_dx_series} (all files read)")

        append_mr_cleaned_sheet(df, output_excel)
        return output_excel

    except MemoryError:
        raise
    except Exception as e:
        logger.error(f"❌ Failed saving Excel file: {e}")
        import traceback
        logger.error(f"Traceback: {traceback.format_exc()}")
        return None

