# -*- coding: utf-8 -*-
"""
结果打包工具模块

提供将处理结果打包为 ZIP 文件的功能。
"""

import json
import os
import shutil
import tempfile
import zipfile
from contextlib import contextmanager
from typing import Iterable, Optional

from src.core.constants import is_overlay_output
from src.core.mr_stacks import validate_archive as validate_mr_archive


def _fail_walk(error):
    raise error


def apply_renames(result, rename_map):
    """Keep the verified series and conversion failures aligned with actual renames."""
    if not rename_map:
        return
    renamed = {}
    for old, info in result['series_info'].items():
        name = rename_map.get(old, old)
        if name in renamed:
            raise ValueError('Conflicting series names')
        renamed[name] = dict(info, path=os.path.join(result['organized_dir'], name))
    result['series_info'] = renamed
    if result.get('conversion_errors'):
        result['conversion_errors'] = {
            rename_map.get(name, name): detail for name, detail in result['conversion_errors'].items()
        }


@contextmanager
def _atomic_zip(path, *, validate=None):
    """Write beside the target. Never truncate a ZIP hard-linked to another result."""
    fd, pending = tempfile.mkstemp(dir=os.path.dirname(path), suffix='.partial')
    os.close(fd)
    try:
        with zipfile.ZipFile(pending, 'w', zipfile.ZIP_STORED) as archive:
            yield archive
        if validate is not None:
            # Reopen the finalized central directory. In Windows Python 3.11
            # the writer still holds backslashes in ZipInfo.orig_filename.
            with zipfile.ZipFile(pending, 'r') as archive:
                validate(archive)
        os.chmod(pending, 0o640)
        os.replace(pending, path)
    finally:
        if os.path.exists(pending):
            os.remove(pending)


def retrieval_counts(stats, errors):
    """Return verified and planned counts for a finished, incomplete plan."""
    if not isinstance(stats, dict) or not isinstance(errors, list):
        return None
    total, verified = stats.get('total_series'), stats.get('completed_series')
    if (type(total) is not int or type(verified) is not int or not 0 <= verified < total
            or stats.get('unattempted_series') != 0 or stats.get('failed_series') != total - verified
            or len(errors) != total - verified):
        return None
    positions = {item.get('position') for item in errors if isinstance(item, dict)
                 and type(item.get('position')) is int and 1 <= item['position'] <= total}
    return {'verified': verified, 'total': total} if len(positions) == len(errors) else None


def _validate_study(archive, allowed, summary, output_format, dropped, partial_errors):
    """Each planned, eligible and successfully converted series must have content."""
    partial = retrieval_counts(summary, partial_errors)
    complete = (summary['total_series'] == summary['completed_series']
                and not summary['failed_series'] and not summary['unattempted_series'])
    if (not (complete or partial) or not allowed
            or len(allowed) != summary['completed_series'] - summary['filtered_series']):
        raise ValueError('Incomplete retrieval before packaging')
    suffixes = {'nifti': ('.nii', '.nii.gz'), 'npz': ('.npz',), 'dicom': ('.dcm',)}[output_format]
    present = set()
    for item in archive.infolist():
        folder, _, name = item.filename.partition('/')
        if name.lower().endswith(suffixes) and item.file_size:
            present.add(folder)
        if output_format in ('nifti', 'npz') and name.lower().endswith('.dcm'):
            raise ValueError('Unconverted DICOM in converted study')
        if output_format == 'npz' and name.lower().endswith(('.nii.gz', '.nii')):
            raise ValueError('Intermediate NIfTI in NPZ study')
    if not present or present != allowed.difference(dropped):
        raise ValueError('Missing or unexpected series output before packaging')
    discrepancies = summary.get('ct_count_discrepancies')
    if partial or discrepancies:
        note = {
            'complete': False,
            **(partial or {'verified': summary['completed_series'], 'total': summary['total_series']}),
            'omitted_series_positions': sorted(item['position'] for item in partial_errors or ()),
        }
        if discrepancies:
            note['ct_count_discrepancies'] = discrepancies
        archive.writestr('retrieval-warning.json', json.dumps(note, indent=2))


def create_result_zip(
    source_dir: str,
    task_id: str,
    result_dir: str,
    extra_files: Optional[Iterable[str]] = None,
    include_subdirs: Optional[Iterable[str]] = None,
    *, retrieval=None, output_format='nifti', conversion_errors=None, partial_errors=None,
) -> str:
    """
    创建结果 ZIP 压缩包

    将源目录中的所有文件打包为 ZIP 文件，并可选择性地包含额外文件。

    Args:
        source_dir: 源目录路径，包含需要打包的文件
        task_id: 任务标识符，用于生成 ZIP 文件名
        result_dir: 结果目录路径，ZIP 文件将保存至此
        extra_files: 可选的额外文件列表，这些文件将被添加到 ZIP 根目录
        include_subdirs: 可选，仅打包指定的子目录名称集合；为 None 时打包整个源目录

    Returns:
        str: 生成的 ZIP 文件完整路径

    Example:
        >>> zip_path = create_result_zip(
        ...     "/data/organized",
        ...     "task_001",
        ...     "/data/results",
        ...     ["/data/metadata.xlsx"]
        ... )
        >>> print(zip_path)
        /data/results/result_task_001.zip
    """
    # 确保使用绝对路径，避免相对路径问题
    result_dir = os.path.abspath(result_dir)
    source_dir = os.path.abspath(source_dir)

    # 检查源目录是否存在
    if not os.path.exists(source_dir):
        raise FileNotFoundError(f"Source directory not found: {source_dir}")
    if not os.path.isdir(source_dir):
        raise NotADirectoryError(f"Source path is not a directory: {source_dir}")

    os.makedirs(result_dir, exist_ok=True)
    zip_path = os.path.join(result_dir, f"result_{task_id}.zip")

    # 使用 ZIP_STORED（仅存储，不压缩）而非 ZIP_DEFLATED。
    # 包内文件已经是压缩格式：.nii.gz = gzip 压缩，.npz = NumPy 压缩。
    # 再次 ZIP 压缩几乎无体积收益，但 CPU 开销巨大。存储模式大幅提升打包速度。
    with _atomic_zip(zip_path, validate=validate_mr_archive) as zipf:
        allowed = None
        if include_subdirs is not None:
            # 只打包指定的子目录，跳过未通过整理阶段的过滤目录
            allowed = set(include_subdirs)
            for subdir_name in sorted(allowed):
                if (not subdir_name or subdir_name in ('.', '..') or '/' in subdir_name
                        or '\\' in subdir_name or ':' in subdir_name):
                    raise ValueError('Invalid series directory')
                subdir_path = os.path.join(source_dir, subdir_name)
                if not os.path.isdir(subdir_path):
                    raise FileNotFoundError('Missing selected series directory')
                for root, _, files in os.walk(subdir_path, onerror=_fail_walk):
                    for file in files:
                        if file == '.processing_lock' or is_overlay_output(file):
                            continue
                        file_path = os.path.join(root, file)
                        arc_name = os.path.relpath(file_path, source_dir)
                        zipf.write(file_path, arc_name)
        else:
            # 打包源目录中的所有文件（原有行为）
            for root, _, files in os.walk(source_dir, onerror=_fail_walk):
                for file in files:
                    if file == '.processing_lock' or is_overlay_output(file):
                        continue
                    file_path = os.path.join(root, file)
                    arc_name = os.path.relpath(file_path, source_dir)
                    zipf.write(file_path, arc_name)

        # 添加额外文件到 ZIP 根目录
        if extra_files:
            for extra_path in extra_files:
                if not extra_path or is_overlay_output(extra_path) or not os.path.exists(extra_path):
                    continue
                # 安全检查：仅在全量打包时跳过已在源目录中的文件，避免重复。
                # 使用 include_subdirs 时只打包指定子目录，根目录文件不会被重复添加。
                if include_subdirs is None:
                    try:
                        base_dir = os.path.abspath(source_dir)
                        extra_abs = os.path.abspath(extra_path)
                        if os.path.commonpath([base_dir, extra_abs]) == base_dir:
                            continue
                    except Exception:
                        pass
                arc_name = os.path.basename(extra_path)
                zipf.write(extra_path, arc_name)

        if retrieval is not None:
            _validate_study(zipf, allowed, retrieval, output_format, conversion_errors or {}, partial_errors)
    return zip_path


def create_batch_zip(results, task_id, result_dir):
    """Preserve the study/series layout using only successful per-study ZIP members."""
    path = os.path.join(result_dir, f'result_batch_{task_id}.zip')
    with _atomic_zip(path) as output:
        for result in results:
            if not result.get('success'):
                continue
            prefix = result['accession_number'] + '/' + os.path.basename(result['organized_dir'])
            with zipfile.ZipFile(result['result_zip']) as source:
                for member in source.infolist():
                    if is_overlay_output(member.filename):
                        continue
                    name = prefix + '/' + member.filename
                    if ('\\' in name or ':' in name or any(part in ('', '.', '..') for part in name.split('/'))):
                        raise ValueError('Invalid batch archive member')
                    info = zipfile.ZipInfo(name, member.date_time)
                    info.file_size = member.file_size
                    with source.open(member) as src, output.open(info, 'w') as dst:
                        shutil.copyfileobj(src, dst, length=1024 * 1024)
        if not output.infolist():
            raise ValueError('Batch contains no results')
    return path
