# -*- coding: utf-8 -*-
"""
NIfTI 文件自动修复模块

当 QC 检测到以下问题时，自动修复 NIfTI 文件：
1. NIFTI_ORIENTATION_ERROR: Y轴翻转问题（dcm2niix bug）
2. PHOTOMETRIC_MISMATCH: 灰度反相问题（dcm2niix bug）

修复后的文件会覆盖原文件，并在 QC 报告中标记修复状态。
"""

import gzip
import os
import logging
import tempfile
import shutil
from typing import Optional, Dict, Any

import numpy as np
import nibabel as nib
from src.core.volume_io import seekable_nifti

logger = logging.getLogger('DICOMApp')


class NiftiFixResult:
    """NIfTI 修复结果"""
    def __init__(
        self,
        success: bool,
        fixes_applied: list,
        original_shape: tuple,
        fixed_shape: tuple,
        error_message: Optional[str] = None
    ):
        self.success = success
        self.fixes_applied = fixes_applied  # 应用的修复列表
        self.original_shape = original_shape
        self.fixed_shape = fixed_shape
        self.error_message = error_message
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'success': self.success,
            'fixes_applied': self.fixes_applied,
            'original_shape': self.original_shape,
            'fixed_shape': self.fixed_shape,
            'error_message': self.error_message
        }


def _fix_orientation_data(data: np.ndarray) -> np.ndarray:
    """对 numpy 数组执行方向修复（水平翻转第二维/列方向）。"""
    if data.ndim == 2:
        return data[:, ::-1]
    elif data.ndim >= 3:
        return data[:, ::-1, ...]
    return data


def fix_nifti_orientation_error(nifti_img: nib.Nifti1Image) -> nib.Nifti1Image:
    """
    修复 NIfTI 方向错误（X轴翻转/左右翻转）
    
    问题：dcm2niix 在缺少 ImageOrientationPatient 时会生成 X 轴翻转的 NIfTI
    修复：水平翻转数据（翻转第二维/列方向）
    
    参数:
        nifti_img: 输入的 NIfTI 图像
        
    返回:
        修复后的 NIfTI 图像
    """
    data = nifti_img.get_fdata()
    affine = nifti_img.affine.copy()
    header = nifti_img.header.copy()
    fixed_data = _fix_orientation_data(data)
    return nib.Nifti1Image(fixed_data.astype(np.float32), affine, header)


def fix_nifti_photometric_inversion(nifti_img: nib.Nifti1Image) -> nib.Nifti1Image:
    """
    修复 NIfTI 灰度反相问题
    
    问题：dcm2niix 有时不能正确处理 PhotometricInterpretation，
          导致 MONOCHROME1 图像灰度反相
    修复：对数据进行灰度反转（max - value）
    
    参数:
        nifti_img: 输入的 NIfTI 图像
        
    返回:
        修复后的 NIfTI 图像
    """
    data = nifti_img.get_fdata()
    affine = nifti_img.affine.copy()
    header = nifti_img.header.copy()
    fixed_data = _fix_photometric_data(data)
    return nib.Nifti1Image(fixed_data.astype(np.float32), affine, header)


def _fix_photometric_data(data: np.ndarray) -> np.ndarray:
    """对 numpy 数组执行灰度反相修复。"""
    data_min = data.min()
    data_max = data.max()
    return data_max - (data - data_min)


def _iter_nifti_blocks(img, chunk_values=1_000_000):
    shape = tuple(img.shape)
    per_plane = max(1, int(np.prod(shape[1:])))
    plane_step = max(1, chunk_values // per_plane)
    for start in range(0, shape[0], plane_step):
        yield start, start + plane_step, np.asanyarray(img.dataobj[start:start + plane_step])


def _nifti_scaled_range(img):
    minimum, maximum = np.inf, -np.inf
    for _, _, block in _iter_nifti_blocks(img):
        block_min, block_max = block.min(), block.max()
        if np.isnan(block_min) or np.isnan(block_max):
            return np.nan, np.nan
        minimum = min(minimum, block_min)
        maximum = max(maximum, block_max)
    return minimum, maximum


def _write_streamed_nifti(img, output_path, fix_orientation=False, fix_photometric=False):
    """Write float32 NIfTI through a disk memmap and streaming gzip."""
    with seekable_nifti(img) as source:
        _write_mapped_nifti(source, output_path, fix_orientation, fix_photometric)


def _write_mapped_nifti(img, output_path, fix_orientation, fix_photometric):
    temp_dir = os.path.dirname(os.path.abspath(output_path))
    raw_fd, raw_path = tempfile.mkstemp(suffix='.float32', dir=temp_dir)
    os.close(raw_fd)
    volume = None
    uncompressed_path = None
    try:
        volume = np.memmap(raw_path, mode='w+', dtype=np.float32, shape=img.shape, order='F')
        data_min = data_max = None
        if fix_photometric:
            data_min, data_max = _nifti_scaled_range(img)
        for start, stop, block in _iter_nifti_blocks(img):
            if fix_orientation:
                block = _fix_orientation_data(block)
            if fix_photometric:
                block = data_max - (block - data_min)
            volume[start:stop] = np.asarray(block, dtype=np.float32)
        volume.flush()

        fixed_img = nib.Nifti1Image(volume, img.affine.copy(), img.header.copy())
        if output_path.lower().endswith('.nii.gz'):
            fd, uncompressed_path = tempfile.mkstemp(suffix='.nii', dir=temp_dir)
            os.close(fd)
            nib.save(fixed_img, uncompressed_path)
            with open(uncompressed_path, 'rb') as source, gzip.open(output_path, 'wb') as target:
                shutil.copyfileobj(source, target, length=1024 * 1024)
        else:
            nib.save(fixed_img, output_path)
    finally:
        if volume is not None:
            volume._mmap.close()
        for path in (raw_path, uncompressed_path):
            if path and os.path.exists(path):
                os.unlink(path)


def fix_nifti_file(
    filepath: str,
    fix_orientation: bool = False,
    fix_photometric: bool = False,
    backup: bool = False,
    debug: bool = False,
    img: Optional[nib.Nifti1Image] = None
) -> NiftiFixResult:
    """修复单个 NIfTI 文件；像素按块处理，文件权限与结果字段保持不变。"""
    temp_path = None
    try:
        if img is None:
            img = nib.load(filepath)
        original_shape = tuple(img.shape)
        fixes_applied = []

        if debug and (fix_orientation or fix_photometric):
            original_save_path = filepath.replace('.nii.gz', '.original.nii.gz')
            if not os.path.exists(original_save_path):
                _write_streamed_nifti(img, original_save_path)
                print(f"  [Debug] Saved original file: {os.path.basename(original_save_path)}")

        if fix_orientation:
            logger.info("  [Fix NIfTI] Fixing orientation error for %s", os.path.basename(filepath))
            fixes_applied.append('orientation_flip_x')
        if fix_photometric:
            logger.info("  [Fix NIfTI] Fixing photometric inversion for %s", os.path.basename(filepath))
            fixes_applied.append('photometric_inversion')

        if debug and (fix_orientation or fix_photometric):
            fixed_save_path = filepath.replace('.nii.gz', '.fixed.nii.gz')
            _write_streamed_nifti(img, fixed_save_path, fix_orientation, fix_photometric)
            print(f"  [Debug] Saved fixed file: {os.path.basename(fixed_save_path)}")

        temp_dir = os.path.dirname(os.path.abspath(filepath))
        fd, temp_path = tempfile.mkstemp(suffix='.nii.gz', dir=temp_dir)
        os.close(fd)
        try:
            _write_streamed_nifti(img, temp_path, fix_orientation, fix_photometric)
            if not os.path.exists(temp_path):
                raise IOError(f"Temp file {temp_path} was not created")
            original_stat = os.stat(filepath)
            shutil.move(temp_path, filepath)
            os.chmod(filepath, original_stat.st_mode)
            logger.info(
                "  [Fix NIfTI] Fixed %s: %s",
                os.path.basename(filepath),
                ', '.join(fixes_applied) if fixes_applied else 'no changes'
            )
            print("✅ NIFTI file fixed:fix_orientation=%s, fix_photometric=%s" % (fix_orientation, fix_photometric))
        finally:
            if temp_path and os.path.exists(temp_path):
                os.unlink(temp_path)

        return NiftiFixResult(
            success=True,
            fixes_applied=fixes_applied,
            original_shape=original_shape,
            fixed_shape=original_shape
        )
    except Exception as e:
        logger.error("  [Fix NIfTI] Failed to fix %s: %s", filepath, e)
        if temp_path and os.path.exists(temp_path):
            try:
                os.unlink(temp_path)
            except OSError:
                pass
        return NiftiFixResult(
            success=False,
            fixes_applied=[],
            original_shape=(),
            fixed_shape=(),
            error_message=str(e)
        )



