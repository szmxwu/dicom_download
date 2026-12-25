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
import uuid
import zipfile
from contextlib import contextmanager
from dataclasses import dataclass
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
_exclusive_active = False
_exclusive_waiters = 0


@dataclass(frozen=True)
class SeriesMemory:
    peak_gib: float
    files: int = 0
    frames: int = 0
    max_frame_pixels: int = 0
    ct_plane_gib: float | None = None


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
    return _dicom_series_memory(series_path, bytes_per_voxel).peak_gib


def _dicom_series_memory(series_path, bytes_per_voxel=None):
    try:
        files = [
            os.path.join(series_path, name) for name in os.listdir(series_path)
            if not name.startswith('.') and os.path.isfile(os.path.join(series_path, name))
            and not name.lower().endswith(('.json', '.nii', '.nii.gz', '.npz', '.png', '.xlsx'))
        ]
        if not files:
            return SeriesMemory(_DEFAULT_ESTIMATE_GB)
        import pydicom
        tags = ['Rows', 'Columns', 'NumberOfFrames', 'BitsAllocated', 'SamplesPerPixel', 'Modality']
        total = 0
        incomplete = False
        frame_count = max_pixels = 0
        ct_matrix = None
        plain_ct = len(files) > 1
        for path in files:
            try:
                header = pydicom.dcmread(path, force=True, stop_before_pixels=True, specific_tags=tags)
                rows, cols = int(header.Rows), int(header.Columns)
                frames = int(getattr(header, 'NumberOfFrames', 1) or 1)
                channels = int(getattr(header, 'SamplesPerPixel', 1) or 1)
                bits = int(header.BitsAllocated)
                width = (bits + 7) // 8
                if min(rows, cols, frames, channels, width) <= 0:
                    raise ValueError('Invalid DICOM dimensions')
                total += rows * cols * frames * channels * max(
                    bytes_per_voxel or _BYTES_PER_VOXEL, width * 2)
                frame_count += frames
                max_pixels = max(max_pixels, rows * cols * channels)
                ct_matrix = ct_matrix or (rows, cols)
                plain_ct = (plain_ct and header.get('Modality') == 'CT' and frames == channels == 1
                            and bits in (8, 16) and (rows, cols) == ct_matrix)
            except MemoryError:
                raise
            except Exception:
                incomplete = True
        if incomplete:
            logger.warning('[MEMORY] Incomplete DICOM sizing, reserving fallback in addition to known pixels')
        peak = total / _GIB + (_DEFAULT_ESTIMATE_GB if incomplete else 0.5)
        # Budget for one decoded plane, probe buffers, and the retained header set.
        # The full float32 volume is file-backed in this conversion path.
        plane_peak = 2 + (max_pixels * 64 + len(files) * 256 * 1024) / _GIB
        return SeriesMemory(peak, len(files), frame_count, max_pixels,
                            plane_peak if plain_ct and not incomplete else None)
    except (ImportError, OSError):
        return SeriesMemory(_DEFAULT_ESTIMATE_GB)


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
    return estimate_series_memory(series_path, bytes_per_voxel).peak_gib


def estimate_series_memory(series_path, bytes_per_voxel=None):
    try:
        names = sorted(os.listdir(series_path))
        converted = [
            os.path.join(series_path, name) for name in names
            if name.lower().endswith(('.nii', '.nii.gz', '.npz'))
        ]
        if converted:
            return SeriesMemory(max(estimate_converted_file_memory_gb(path, bytes_per_voxel)
                                    for path in converted), len(converted))
    except OSError:
        return SeriesMemory(_DEFAULT_ESTIMATE_GB)
    return _dicom_series_memory(series_path, bytes_per_voxel)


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


def large_workload(estimate, limit):
    return estimate >= (min(limit / 4, 16.0) if limit is not None else 8.0)


def cgroup_memory_events():
    group = _cgroup_group()
    if group is None:
        return {}
    try:
        folder = _CGROUP_ROOT / group.lstrip('/')
        fields = dict(line.split() for line in (folder / 'memory.events').read_text().splitlines())
        return {key: int(fields[key]) for key in ('high', 'max', 'oom', 'oom_kill') if key in fields}
    except (OSError, ValueError):
        return {}


def _check_cancelled(cancel_check):
    if cancel_check is not None and cancel_check():
        raise InterruptedError('Heavy processing wait cancelled')


@contextmanager
def heavy_processing_slot(estimated_gb=None, cancel_check=None, *, stage='heavy',
                          series=None, disk_backed=False):
    """Admit weighted work and drain existing workers before a large operation."""
    global _heavy_active, _heavy_reserved_gb, _exclusive_active, _exclusive_waiters
    _check_cancelled(cancel_check)
    estimate = max(0.0, estimated_gb if estimated_gb is not None else _DEFAULT_ESTIMATE_GB)
    limit = get_cgroup_limit_gb()
    exclusive = disk_backed or large_workload(estimate, limit)
    started = time.monotonic()
    next_log = started
    operation = uuid.uuid4().hex[:12]
    available = headroom = None
    active = reserved = 0

    def report(event, reason, level):
        logger.log(
            level, '[MEMORY] event=%s stage=%s operation=%s reason=%s mode=%s waited_s=%.1f '
            'estimate_gib=%.2f full_estimate_gib=%s host_available_gib=%s '
            'cgroup_headroom_gib=%s cgroup_limit_gib=%s reserved_gib=%.2f '
            'active=%d required_reserve_gib=%.2f host_reserve_gib=%.2f '
            'files=%d frames=%d max_frame_pixels=%d cgroup_events=%s',
            event, stage, operation, reason, 'disk_backed' if disk_backed else 'exclusive' if exclusive else 'shared',
            time.monotonic() - started, estimate,
            round(series.peak_gib, 2) if series else None, available, headroom, limit, reserved, active,
            _CGROUP_RESERVE_GIB, _MIN_AVAILABLE_GB, series.files if series else 0,
            series.frames if series else 0, series.max_frame_pixels if series else 0, cgroup_memory_events(),
        )

    if limit is not None and estimate + _CGROUP_RESERVE_GIB > limit:
        available = get_available_memory_gb()
        headroom = get_cgroup_headroom_gb()
        with _heavy_state_lock:
            active, reserved = _heavy_active, _heavy_reserved_gb
        report('rejected', 'service_limit', logging.ERROR)
        raise MemoryError(
            f'Estimated heavy-processing peak {estimate:.2f} GiB plus '
            f'{_CGROUP_RESERVE_GIB:.2f} GiB reserve exceeds service limit {limit:.2f} GiB'
        )

    waiting_exclusive = exclusive
    if waiting_exclusive:
        with _heavy_state_lock:
            _exclusive_waiters += 1
    idle_since = None
    admitted = False
    reason = ''
    try:
        while True:
            _check_cancelled(cancel_check)
            available = get_available_memory_gb()
            headroom = get_cgroup_headroom_gb()
            with _heavy_state_lock:
                active, reserved = _heavy_active, _heavy_reserved_gb
                group_blocked = headroom is not None and headroom - reserved - estimate < _CGROUP_RESERVE_GIB
                host_blocked = available is not None and available - reserved - estimate < _MIN_AVAILABLE_GB
                if _exclusive_active or (active if exclusive else _exclusive_waiters):
                    reason = 'exclusive_queue'
                elif group_blocked or host_blocked:
                    reason = 'host_and_cgroup_budget' if group_blocked and host_blocked else (
                        'cgroup_budget' if group_blocked else 'host_budget')
                elif not _heavy_slots.acquire(blocking=False):
                    reason = 'worker_limit'
                else:
                    _heavy_active += 1
                    _heavy_reserved_gb += estimate
                    _exclusive_active = exclusive
                    if waiting_exclusive:
                        _exclusive_waiters -= 1
                        waiting_exclusive = False
                    admitted = True
            if admitted:
                break

            now = time.monotonic()
            if active or reason in ('exclusive_queue', 'worker_limit'):
                idle_since = None
            elif idle_since is None:
                idle_since = now
            elif now - idle_since >= _MAX_IDLE_PRESSURE_SEC:
                report('rejected', reason, logging.ERROR)
                raise MemoryError('No safe memory budget for the workflow after sustained pressure')
            if now >= next_log:
                report('waiting', reason, logging.WARNING if reason.endswith('budget') else logging.INFO)
                next_log = now + _PRESSURE_LOG_INTERVAL_SEC
            # Yield even with an idle semaphore so HTTP and cancellation stay responsive.
            time.sleep(_PRESSURE_RETRY_SEC)

        if exclusive or reason:
            report('admitted', 'reservation_granted', logging.INFO)
        yield available
    except MemoryError:
        if admitted:
            available = get_available_memory_gb()
            headroom = get_cgroup_headroom_gb()
            with _heavy_state_lock:
                active, reserved = _heavy_active, _heavy_reserved_gb
            report('allocation_failed', 'runtime_memory_error', logging.ERROR)
        raise
    finally:
        if waiting_exclusive or admitted:
            with _heavy_state_lock:
                if waiting_exclusive:
                    _exclusive_waiters -= 1
                if admitted:
                    _heavy_active -= 1
                    _heavy_reserved_gb = max(0.0, _heavy_reserved_gb - estimate)
                    if exclusive:
                        _exclusive_active = False
                    _heavy_slots.release()
