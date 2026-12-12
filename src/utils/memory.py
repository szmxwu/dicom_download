# -*- coding: utf-8 -*-
"""跨任务重内存处理背压与基于文件头的内存估算。

只用于 eventlet green 工作流层或普通 OS 线程的调用边界；不得在
run_cpu_bound() 的真实线程内再次获取这里的 threading 原语。
"""

import logging
import math
import os
import threading
import time
import zipfile
from contextlib import contextmanager
from pathlib import Path

logger = logging.getLogger('DICOMApp')


def _positive_int_env(name, default):
    try:
        value = int(os.getenv(name, str(default)))
        return value if value > 0 else default
    except (TypeError, ValueError):
        return default


def _nonnegative_float_env(name, default):
    try:
        value = float(os.getenv(name, str(default)))
        return value if value >= 0 else default
    except (TypeError, ValueError):
        return default


_MAX_HEAVY_WORKERS = _positive_int_env('HEAVY_PROCESSING_MAX_WORKERS', 2)
_MIN_AVAILABLE_GB = _nonnegative_float_env('MEMORY_MIN_AVAILABLE_GB', 2.0)
_DEFAULT_ESTIMATE_GB = _nonnegative_float_env('MEMORY_DEFAULT_ESTIMATE_GB', 2.0)
_BYTES_PER_VOXEL = _nonnegative_float_env('MEMORY_BYTES_PER_VOXEL', 12.0)
_PRESSURE_RETRY_SEC = 1.0
_PRESSURE_LOG_INTERVAL_SEC = 60.0
_CGROUP_RESERVE_GIB = 2.0
_MAX_IDLE_PRESSURE_SEC = 300
_CGROUP_ROOT = Path('/sys/fs/cgroup')
_GIB = 1024 ** 3

_heavy_slots = threading.BoundedSemaphore(_MAX_HEAVY_WORKERS)
_heavy_state_lock = threading.Lock()
_heavy_active = 0
_heavy_reserved_gb = 0.0
_last_pressure_log = 0.0


def get_available_memory_gb():
    """返回系统可用内存（GiB）；无法判断时返回 None，不误报低内存。"""
    try:
        import psutil
        return psutil.virtual_memory().available / _GIB
    except ImportError:
        pass
    except Exception:
        return None

    if os.name == 'posix':
        try:
            with open('/proc/meminfo', 'r', encoding='ascii') as meminfo:
                for line in meminfo:
                    if line.startswith('MemAvailable:'):
                        return int(line.split()[1]) / (1024 ** 2)
        except (OSError, ValueError, IndexError):
            pass
    return None


def _cgroup_group():
    if os.name != 'posix':
        return None
    try:
        lines = Path('/proc/self/cgroup').read_text(encoding='ascii').splitlines()
        return next(line[3:] for line in lines if line.startswith('0::/'))
    except (OSError, StopIteration):
        return None


def get_cgroup_headroom_gb():
    """Minimum v2 soft/hard headroom across the process's cgroup ancestry."""
    group = _cgroup_group()
    return _cgroup_headroom_gb(_CGROUP_ROOT, group) if group is not None else None


def _cgroup_directories(root, group):
    relative = Path(group)
    if not relative.is_absolute() or '..' in relative.parts:
        return []
    directory = root / relative.relative_to('/')
    folders = []
    for folder in (directory, *directory.parents):
        if not folder.is_relative_to(root):
            break
        folders.append(folder)
    return folders


def _clean_file_credit(folder, usage):
    """Discount only cold, clean file pages under low reclaim pressure."""
    try:
        stats = {key: int(value) for key, value in (
            line.split() for line in (folder / 'memory.stat').read_text().splitlines()
        )}
        pressure = (folder / 'memory.pressure').read_text().splitlines()
        full = next(line for line in pressure if line.startswith('full '))
        avg10 = float(dict(pair.split('=') for pair in full.split()[1:])['avg10'])
        if not 0 <= avg10 < 1:
            return 0
        # Overlapping counters are intentionally subtracted conservatively.
        protected = sum(stats[key] for key in (
            'shmem', 'file_dirty', 'file_writeback', 'file_mapped'))
        # Linux 5.15 (A800) lacks the aggregate kernel counter. The file and
        # inactive_file bounds still exclude all non-file charges.
        cold = min(stats['file'], stats['inactive_file'], usage - stats['anon'] - stats.get('kernel', 0))
        return max(0, cold - protected)
    except (OSError, ValueError, KeyError, StopIteration):
        return 0


def _cgroup_headroom_gb(root, group):
    remaining = []
    for folder in _cgroup_directories(root, group):
        try:
            usage = int((folder / 'memory.current').read_text(encoding='ascii'))
        except (OSError, ValueError):
            continue
        limits = []
        for name in ('memory.high', 'memory.max'):
            try:
                limit = (folder / name).read_text(encoding='ascii').strip()
                if limit != 'max':
                    limits.append(int(limit))
            except (OSError, ValueError):
                continue
        if limits:
            # Keep the full 2 GiB safety reserve against the working set,
            # including anonymous, mapped, dirty and kernel allocations.
            remaining.append(min(limits) - usage + _clean_file_credit(folder, usage))
    return max(0, min(remaining)) / _GIB if remaining else None


def get_cgroup_limit_gb():
    """Return the tightest finite v2 memory limit, without current usage."""
    group = _cgroup_group()
    if group is None:
        return None
    limits = []
    for folder in _cgroup_directories(_CGROUP_ROOT, group):
        for name in ('memory.high', 'memory.max'):
            try:
                value = (folder / name).read_text(encoding='ascii').strip()
                if value != 'max':
                    limits.append(int(value))
            except (OSError, ValueError):
                continue
    return min(limits) / _GIB if limits else None


def estimate_volume_memory_gb(shape, dtype='float32', bytes_per_voxel=None):
    """Estimate one workflow's peak from metadata, never from pixel data."""
    try:
        voxels = math.prod(int(value) for value in shape)
        if voxels <= 0:
            return _DEFAULT_ESTIMATE_GB
        import numpy as np
        source_bytes = np.dtype(dtype).itemsize * 2
        factor = max(bytes_per_voxel or _BYTES_PER_VOXEL, source_bytes)
        return max(0.5, voxels * factor / _GIB + 0.5)
    except (TypeError, ValueError, OverflowError):
        return _DEFAULT_ESTIMATE_GB


def estimate_dicom_series_memory_gb(series_path, bytes_per_voxel=None):
    """Sum header sizes without retaining datasets or reading pixel data."""
    try:
        files = [
            os.path.join(series_path, name) for name in os.listdir(series_path)
            if not name.startswith('.') and os.path.isfile(os.path.join(series_path, name))
            and not name.lower().endswith(('.json', '.nii', '.nii.gz', '.npz', '.png', '.xlsx'))
        ]
        if not files:
            return _DEFAULT_ESTIMATE_GB
        import pydicom
        tags = ['Rows', 'Columns', 'NumberOfFrames', 'BitsAllocated', 'SamplesPerPixel']
        total = 0
        incomplete = False
        for path in files:
            try:
                header = pydicom.dcmread(path, force=True, stop_before_pixels=True, specific_tags=tags)
                rows, cols = int(header.Rows), int(header.Columns)
                frames = int(getattr(header, 'NumberOfFrames', 1) or 1)
                channels = int(getattr(header, 'SamplesPerPixel', 1) or 1)
                width = (int(header.BitsAllocated) + 7) // 8
                if min(rows, cols, frames, channels, width) <= 0:
                    raise ValueError('Invalid DICOM dimensions')
                total += rows * cols * frames * channels * max(
                    bytes_per_voxel or _BYTES_PER_VOXEL, width * 2)
            except Exception:
                incomplete = True
        if incomplete:
            logger.warning('[MEMORY] Incomplete DICOM sizing, reserving fallback in addition to known pixels')
        return total / _GIB + (_DEFAULT_ESTIMATE_GB if incomplete else 0.5)
    except (ImportError, OSError):
        return _DEFAULT_ESTIMATE_GB


def estimate_converted_file_memory_gb(filepath, bytes_per_voxel=None):
    """Read NIfTI or NPZ metadata without materializing the array."""
    try:
        lower = filepath.lower()
        if lower.endswith(('.nii', '.nii.gz')):
            import nibabel as nib
            image = nib.load(filepath)
            return estimate_volume_memory_gb(image.shape, image.get_data_dtype(), bytes_per_voxel)
        if lower.endswith('.npz'):
            import numpy as np
            with zipfile.ZipFile(filepath) as archive:
                name = 'data.npy' if 'data.npy' in archive.namelist() else archive.namelist()[0]
                with archive.open(name) as array_file:
                    version = np.lib.format.read_magic(array_file)
                    if version == (1, 0):
                        shape, _, dtype = np.lib.format.read_array_header_1_0(array_file)
                    elif version == (2, 0):
                        shape, _, dtype = np.lib.format.read_array_header_2_0(array_file)
                    else:
                        return _DEFAULT_ESTIMATE_GB
            return estimate_volume_memory_gb(shape, dtype, bytes_per_voxel)
    except Exception:
        return _DEFAULT_ESTIMATE_GB
    return _DEFAULT_ESTIMATE_GB


def estimate_series_memory_gb(series_path, bytes_per_voxel=None):
    """Estimate a series from converted output when present, otherwise DICOM."""
    try:
        names = sorted(os.listdir(series_path))
        converted = [
            os.path.join(series_path, name) for name in names
            if name.lower().endswith(('.nii', '.nii.gz', '.npz'))
        ]
        if converted:
            return estimate_converted_file_memory_gb(converted[0], bytes_per_voxel)
    except OSError:
        return _DEFAULT_ESTIMATE_GB
    return estimate_dicom_series_memory_gb(series_path, bytes_per_voxel)


def estimate_workflow_memory_gb(root_path, bytes_per_voxel=None):
    """Use the largest immediate series, since series are processed sequentially."""
    if os.path.isfile(root_path):
        return estimate_converted_file_memory_gb(root_path, bytes_per_voxel)
    try:
        series_dirs = [
            os.path.join(root_path, name) for name in os.listdir(root_path)
            if os.path.isdir(os.path.join(root_path, name)) and name != 'organized'
        ]
        if not series_dirs:
            return estimate_series_memory_gb(root_path, bytes_per_voxel)
        return max(
            estimate_series_memory_gb(path, bytes_per_voxel) for path in series_dirs
        )
    except OSError:
        return _DEFAULT_ESTIMATE_GB


def _pressure_log_due():
    global _last_pressure_log
    now = time.monotonic()
    if now - _last_pressure_log < _PRESSURE_LOG_INTERVAL_SEC:
        return False
    _last_pressure_log = now
    return True


def _check_cancelled(cancel_check):
    if cancel_check is not None and cancel_check():
        raise InterruptedError('Heavy processing wait cancelled')


@contextmanager
def heavy_processing_slot(estimated_gb=None, cancel_check=None):
    """Acquire a worker slot and reserve its estimated peak memory.

    Active work can release reservations. If even the first worker cannot
    start for a sustained interval, abort the workflow instead of dropping series.
    """
    global _heavy_active, _heavy_reserved_gb
    estimate = max(0.0, estimated_gb if estimated_gb is not None else _DEFAULT_ESTIMATE_GB)
    hard_limit = get_cgroup_limit_gb()
    if hard_limit is not None and estimate + _CGROUP_RESERVE_GIB > hard_limit:
        raise MemoryError(
            f'Estimated heavy-processing peak {estimate:.2f} GiB plus '
            f'{_CGROUP_RESERVE_GIB:.2f} GiB reserve exceeds service limit {hard_limit:.2f} GiB'
        )

    available_gb = None
    idle_since = None
    while True:
        _check_cancelled(cancel_check)
        acquired = _heavy_slots.acquire(timeout=_PRESSURE_RETRY_SEC)
        if not acquired:
            idle_since = None
            continue
        try:
            _check_cancelled(cancel_check)
        except BaseException:
            _heavy_slots.release()
            raise

        available_gb = get_available_memory_gb()
        group_gb = get_cgroup_headroom_gb()
        with _heavy_state_lock:
            reserved_before = _heavy_reserved_gb
            group_blocked = (
                group_gb is not None
                and group_gb - reserved_before - estimate < _CGROUP_RESERVE_GIB
            )
            host_blocked = (
                available_gb is not None
                and available_gb - reserved_before - estimate < _MIN_AVAILABLE_GB
            )
            should_wait = group_blocked or host_blocked
            if not should_wait:
                _heavy_active += 1
                _heavy_reserved_gb += estimate
            log_pressure = should_wait and _pressure_log_due()

        if not should_wait:
            break
        _heavy_slots.release()
        if reserved_before:
            idle_since = None
        elif idle_since is None:
            idle_since = time.monotonic()
        elif time.monotonic() - idle_since >= _MAX_IDLE_PRESSURE_SEC:
            raise MemoryError('No safe memory budget for the workflow after sustained pressure')
        if log_pressure:
            logger.warning(
                '[MEMORY] Deferring heavy work: estimated=%.2f GiB, reserved=%.2f GiB, '
                'service_working_set_headroom=%s, host_available=%s',
                estimate, reserved_before,
                f'{group_gb:.2f} GiB' if group_gb is not None else 'unknown',
                f'{available_gb:.2f} GiB' if available_gb is not None else 'unknown'
            )
        # acquire() 在有空闲 worker 时会立即返回；必须显式让出 eventlet hub，
        # 否则内存压力路径会 busy-spin，取消回调和 HTTP 都得不到执行。
        time.sleep(_PRESSURE_RETRY_SEC)

    try:
        yield available_gb
    finally:
        with _heavy_state_lock:
            _heavy_active = max(0, _heavy_active - 1)
            _heavy_reserved_gb = max(0.0, _heavy_reserved_gb - estimate)
        _heavy_slots.release()
