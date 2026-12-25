# -*- coding: utf-8 -*-
"""
DICOM 文件组织模块

提供 DICOM 文件的整理、分类和组织功能，支持按序列（Series）组织文件。
"""

from contextlib import nullcontext

import logging
import os
import shutil
import time
import json
import hashlib
from typing import Dict, List, Any, Optional, Tuple

# Create logger for organize module - use DICOMApp to match Flask app logging
logger = logging.getLogger('DICOMApp')

from src.core.constants import is_derived_series
from src.core.series_filter import is_packed_volume, screen_upload
from src.utils.offload import run_cpu_bound


class IncompleteSeries(RuntimeError):
    """A previously verified PACS input vanished before conversion."""


def _verified_input(client, folder, files):
    """PACS inputs passed per-instance filters before conversion. Uploads still need screening."""
    expected = getattr(client, '_retrieved_folders', {}).get(folder)
    if expected is None:
        return False
    if len(files) != expected:
        raise IncompleteSeries('PACS retrieval incomplete before conversion')
    return True


def _is_derived_series(series_desc: str, image_type=None, modality=None) -> bool:
    """Compatibility entry point. PACS and uploads share the same role and whitelist checks."""
    return is_derived_series(series_desc, image_type, modality=modality)[0]


def _exclude_upload(client, files):
    reason = run_cpu_bound(screen_upload, files,
                           research=getattr(client, 'research_volumes', False),
                           exclude_derived=getattr(client, 'upload_exclude_derived', True),
                           keywords=getattr(client, 'upload_derived_keywords', None))
    if reason:
        logger.info('Excluded uploaded series (%s)', reason)
    return bool(reason)


def _below_minimum(files, minimum, cached_modality=''):
    """Check storage count only for volumes that actually use a file per slice."""
    if len(files) >= minimum:
        return False
    import pydicom
    header = pydicom.dcmread(files[0], force=True, stop_before_pixels=True)
    modality = (cached_modality or str(getattr(header, 'Modality', ''))).upper()
    return modality in {'', 'CT', 'MR', 'MRI', 'PT', 'NM', 'US'} and not is_packed_volume(header)


def compute_file_checksum(filepath: str, algorithm: str = 'md5') -> Optional[str]:
    """计算文件校验和"""
    try:
        hasher = hashlib.new(algorithm)
        with open(filepath, 'rb') as f:
            for chunk in iter(lambda: f.read(8192), b''):
                hasher.update(chunk)
        return hasher.hexdigest()
    except Exception:
        return None


def _convert_series(client, series_path, series_folder, output_format, **kwargs):
    """Return a nonempty error on failure; D23 cleanup stays in the converters.

    Both organizers must finish the other series after a conversion failure.
    Never infer conversion success from residual NIfTI/NPZ files.
    """
    if output_format is True:
        output_format = 'nifti'
    if output_format not in ('nifti', 'npz'):
        return None
    try:
        converter = (client.convert_dicom_to_nifti if output_format == 'nifti'
                     else client._convert_to_npz)
        result = converter(series_path, series_folder, **kwargs)
        if result and result.get('success'):
            return None
        error = (result or {}).get('error') or 'No successful conversion result'
    except MemoryError:
        raise
    except Exception as exc:
        error = str(exc) or type(exc).__name__
    error = str(error)
    logger.error("Series %s conversion failed: %s", series_folder, error)
    return error


def organize_dicom_files(
    client,
    extract_dir: str,
    organized_dir: Optional[str] = None,
    output_format: str = 'nifti',
    min_series_files: Optional[int] = None,
    *, memory_slot=None,
) -> Tuple[str, Dict[str, Any]]:
    """
    组织 DICOM 文件并按序列分类

    扫描源目录中的 DICOM 文件，按序列（Series）组织到目标目录，
    并可选地进行格式转换。

    Args:
        client: DICOMDownloadClient 实例，用于调用转换方法
        extract_dir: 源目录路径，包含未组织的 DICOM 文件
        organized_dir: 目标组织目录路径，默认为 extract_dir/organized
        output_format: 输出格式，可选 'nifti'、'npz' 或 None
        min_series_files: 可选，最小文件数验证，实际文件数少于此值则跳过

    Returns:
        Tuple[str, Dict]: (组织后的目录路径, 序列信息字典)。每项的 conversion_error
        为 None 或失败原因；任务级调用者必须汇总，全部转换失败不得报告成功。

    Example:
        >>> organized_dir, series_info = organize_dicom_files(
        ...     client, "/data/extracted", "/data/organized", "nifti"
        ... )
        >>> print(f"处理了 {len(series_info)} 个序列")
    """
    if organized_dir is None:
        organized_dir = os.path.join(extract_dir, "organized")

    if output_format is True:
        output_format = 'nifti'
    elif output_format is False:
        output_format = None

    os.makedirs(organized_dir, exist_ok=True)

    logger.info(f"📋 Organizing DICOM files (format: {output_format})...")
    logger.info(f"📂 Source directory: {extract_dir}")
    logger.info(f"📂 Organized directory: {organized_dir}")
    logger.info(f"📊 Min series files filter: {min_series_files}")

    # 等待文件系统稳定（Windows 下文件句柄释放可能有短暂延迟）
    logger.info("⏳ Waiting for file system to stabilize before organizing...")
    time.sleep(0.3)

    series_info: Dict[str, Any] = {}
    processed_files = 0

    for series_folder in os.listdir(extract_dir):
        # 跳过已组织的目录
        if series_folder == "organized":
            continue

        series_path = os.path.join(extract_dir, series_folder)
        if not os.path.isdir(series_path):
            continue

        # 收集当前序列的所有 DICOM 文件
        dicom_files: List[str] = []
        files_in_dir = os.listdir(series_path)
        logger.info(f"   📂 Series {series_folder}: found {len(files_in_dir)} files")
        for file in files_in_dir:
            if file.startswith('.'):
                continue
            filepath = os.path.join(series_path, file)
            if os.path.isfile(filepath) and client._is_dicom_file(filepath):
                normalized_path = filepath
                file_root, file_ext = os.path.splitext(filepath)
                if file_ext != '.dcm':
                    target_path = f"{file_root}.dcm"
                    if target_path != filepath:
                        try:
                            os.rename(filepath, target_path)
                            normalized_path = target_path
                        except Exception:
                            normalized_path = filepath
                dicom_files.append(normalized_path)

        verified = _verified_input(client, series_path, dicom_files)
        if dicom_files:
            if not verified and _exclude_upload(client, dicom_files):
                continue

            # 整理阶段验证：检查实际文件数是否满足最小要求
            # 注意：只对3D模态（CT/MR等）应用此验证，2D模态（DX/DR等）跳过
            if not verified and min_series_files and run_cpu_bound(_below_minimum, dicom_files, min_series_files):
                logger.info('Excluded uploaded series below file minimum')
                continue

            slot, disk_backed = (memory_slot(series_path, output_format)
                                 if memory_slot else (nullcontext(), False))
            with slot:
                processed_files += len(dicom_files)
                sample_dcm = None
                modality = ''
                try:
                    import pydicom
                    sample_dcm = pydicom.dcmread(dicom_files[0], force=True, stop_before_pixels=True)
                    modality = str(getattr(sample_dcm, 'Modality', ''))
                except Exception:
                    modality = ''

                # 缓存序列元数据
                client._cache_metadata_for_series(
                    series_path, series_folder, dicom_files, modality
                )
                client._write_minimal_cache(
                    series_path,
                    series_folder,
                    modality,
                    sample_dcm=sample_dcm,
                    file_count=len(dicom_files)
                )
                series_info[series_folder] = {
                    'path': series_path,
                    'file_count': len(dicom_files),
                    'files': dicom_files
                }

                # D24: failed series stay in series_info with their error so the
                # task-level decision sees them; their raw DICOM is NOT delivered
                # (privacy: _accept_series_results drops the files before packaging).
                series_info[series_folder]['conversion_error'] = _convert_series(
                    client, series_path, series_folder, output_format,
                    **({'disk_backed': True} if disk_backed else {}),
                )

    print(f"✅ DICOM organization complete! Processed {processed_files} files")

    # P0: 原地处理 - 不再移动到 organized 子目录
    # 文件已经在按序列组织的目录中，直接返回原目录
    return extract_dir, series_info


def process_single_series(
    client,
    series_path: str,
    series_folder: str,
    organized_dir: str,
    output_format: str = 'nifti',
    use_cached_metadata: bool = True,  # P3: 优先使用缓存的元数据
    min_series_files: Optional[int] = None,
    *, disk_backed=False,
) -> Optional[Dict[str, Any]]:
    """
    处理单个序列目录并移动到组织目录

    Args:
        client: DICOMDownloadClient 实例
        series_path: 序列源目录路径
        series_folder: 序列文件夹名称
        organized_dir: 目标组织目录
        output_format: 输出格式，可选 'nifti'、'npz'
        use_cached_metadata: 是否优先使用下载阶段缓存的元数据
        min_series_files: 可选，最小文件数验证，实际文件数少于此值则跳过

    Returns:
        Optional[Dict]: 序列信息字典，处理失败时返回 None
    """
    if not os.path.isdir(series_path):
        return None

    # 等待文件系统稳定（确保文件已完全写入磁盘）
    # Windows 下 C-STORE 回调返回后文件句柄可能仍有短暂延迟，但已有重试机制兜底
    # 仅在目录为空时短暂等待，否则直接处理
    if not any(os.path.isfile(os.path.join(series_path, f)) for f in os.listdir(series_path) if not f.startswith('.')):
        time.sleep(0.1)

    # 使用锁文件防止重复处理同一个series（应对多线程竞争条件）
    lock_file = os.path.join(series_path, '.processing_lock')
    try:
        # 如果锁文件已存在且创建时间不超过5分钟，说明可能正在处理或已处理完成
        if os.path.exists(lock_file):
            try:
                lock_mtime = os.path.getmtime(lock_file)
                if time.time() - lock_mtime < 300:  # 5分钟内
                    print(f"   ⚠️ Series {series_folder} is already being processed or was processed recently, skipping")
                    return None
            except Exception:
                pass
        # 创建锁文件
        with open(lock_file, 'w') as f:
            f.write(str(time.time()))
    except Exception:
        pass  # 如果无法创建锁文件，继续处理

    # 内部辅助函数：确保锁文件被清理
    def _cleanup_lock():
        try:
            if os.path.exists(lock_file):
                os.remove(lock_file)
        except Exception:
            pass

    try:
        # P3: 尝试从缓存加载元数据（如果 use_cached_metadata=True）
        cached_metadata = None
        if use_cached_metadata:
            cache_file = os.path.join(series_path, "dicom_metadata_cache.json")
            if os.path.exists(cache_file):
                try:
                    with open(cache_file, 'r', encoding='utf-8') as f:
                        cached_metadata = json.load(f)
                except Exception:
                    pass

        # P3: 如果有缓存的校验和文件，加载它
        checksum_cache = {}
        checksum_file = os.path.join(os.path.dirname(series_path), '.checksums.json')
        if os.path.exists(checksum_file) and use_cached_metadata:
            try:
                with open(checksum_file, 'r', encoding='utf-8') as f:
                    checksum_cache = json.load(f)
            except Exception:
                pass

        # 收集 DICOM 文件（最多重试3次，应对文件系统延迟）
        dicom_files: List[str] = []

        # P3: 如果有缓存的文件列表，直接使用
        if cached_metadata and cached_metadata.get('records') and use_cached_metadata:
            # 从缓存重建文件列表
            cached_files = set()
            for record in cached_metadata['records']:
                if 'FileName' in record:
                    filepath = os.path.join(series_path, record['FileName'])
                    if os.path.exists(filepath):
                        cached_files.add(filepath)

            # 如果缓存的文件都存在，直接使用
            if cached_files and len(cached_files) == len(cached_metadata['records']):
                dicom_files = sorted(list(cached_files))
                print(f"   ✅ Using {len(dicom_files)} files from cached metadata for {series_folder}")

        # 如果没有缓存或缓存不完整，扫描目录
        if not dicom_files:
            for attempt in range(3):
                dicom_files = []
                for file in os.listdir(series_path):
                    if file.startswith('.'):
                        continue
                    filepath = os.path.join(series_path, file)
                    if os.path.isfile(filepath) and client._is_dicom_file(filepath):
                        normalized_path = filepath
                        file_root, file_ext = os.path.splitext(filepath)
                        if file_ext != '.dcm':
                            target_path = f"{file_root}.dcm"
                            if target_path != filepath:
                                try:
                                    os.rename(filepath, target_path)
                                    normalized_path = target_path
                                except Exception:
                                    normalized_path = filepath
                        dicom_files.append(normalized_path)

                if dicom_files:
                    break

                if attempt < 2:
                    print(f"   ⚠️ No DICOM files found in {series_folder}, retrying in 0.5s... (attempt {attempt + 1}/3)")
                    time.sleep(0.5)

        verified = _verified_input(client, series_path, dicom_files)
        if not dicom_files:
            _cleanup_lock()
            return None

        if not verified and _exclude_upload(client, dicom_files):
            return None

        # 整理阶段验证：检查实际文件数是否满足最小要求
        # 注意：只对3D模态（CT/MR等）应用此验证，2D模态（DX/DR等）跳过
        if not verified and min_series_files:
            cached_modality = cached_metadata.get('modality', '') if cached_metadata and use_cached_metadata else ''
            if run_cpu_bound(_below_minimum, dicom_files, min_series_files, cached_modality):
                logger.info('Excluded uploaded series below file minimum')
                _cleanup_lock()
                return None

        # P3: 如果有缓存的模态信息，直接使用，避免重新读取DICOM
        # 注意：pydicom 必须无条件导入——下方 isinstance(sample_dcm, pydicom.Dataset)
        # 在缓存命中路径也会执行；原来 import 在 `if not modality:` 分支内，
        # 缓存提供模态时 import 被跳过，pydicom 成为未赋值局部变量直接崩溃
        # （2026-10-09 生产实证：M26052802565 全序列失败）
        import pydicom
        sample_dcm = None
        modality = ''
        if cached_metadata and use_cached_metadata:
            # 从缓存获取模态
            cached_modality = cached_metadata.get('modality', '')
            if cached_modality:
                modality = cached_modality
                print(f"   ✅ Using cached modality: {modality}")

            # 从缓存获取样本标签
            sample_tags = cached_metadata.get('sample_tags', {})
            if sample_tags:
                # 创建模拟的DICOM对象（SimpleNamespace）供后续使用
                from types import SimpleNamespace
                sample_dcm = SimpleNamespace(**sample_tags)

        # 如果没有缓存的模态信息，重新读取样本文件
        if not modality:
            try:
                sample_dcm = pydicom.dcmread(dicom_files[0], force=True, stop_before_pixels=True)
                modality = str(getattr(sample_dcm, 'Modality', ''))
            except Exception:
                modality = ''

        logger.info(f"[ORG] Ensuring metadata cache for {series_folder}: modality={modality}, files={len(dicom_files)}")
        client._ensure_metadata_cache(series_path, series_folder, dicom_files, modality)
        client._write_minimal_cache(
            series_path,
            series_folder,
            modality,
            sample_dcm=sample_dcm if isinstance(sample_dcm, pydicom.Dataset) else None,
            file_count=len(dicom_files)
        )

        # P3: 数据完整性校验（如果缓存中有校验和）
        if checksum_cache and use_cached_metadata:
            verified_count = 0
            corrupted_files = []
            for filepath in dicom_files:
                if filepath in checksum_cache:
                    current_checksum = compute_file_checksum(filepath)
                    if current_checksum == checksum_cache[filepath]:
                        verified_count += 1
                    else:
                        corrupted_files.append(os.path.basename(filepath))

            if corrupted_files:
                print(f"   ⚠️  {len(corrupted_files)} files may be corrupted: {corrupted_files[:5]}...")
            else:
                print(f"   ✅ All {verified_count} files verified with checksums")

        # 执行格式转换（传入已扫描的 dicom_files 和 sample_dcm/modality，避免重复 I/O）
        conversion_error = _convert_series(
            client, series_path, series_folder, output_format,
            dicom_files=dicom_files, sample_dcm=sample_dcm, modality=modality,
            **({'disk_backed': True} if disk_backed else {}),
        )
        # P0: 原地处理 - 不再移动到 organized 子目录
        # 文件已经在正确的位置，直接返回原路径

        return {
            'path': series_path,
            'file_count': len(dicom_files),
            'files': dicom_files,
            'conversion_error': conversion_error
        }
    finally:
        # 确保锁文件总是被清理，避免 WinError 5
        _cleanup_lock()
