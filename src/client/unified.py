# -*- coding: utf-8 -*-
#!/usr/bin/env python3
"""
DICOM 客户端统一模块

提供与 PACS 服务器通信、DICOM 下载、处理流程编排等功能。
支持 PACS 查询下载流程和本地上传处理流程。
"""

import os
import json
import time
import shutil
import threading
import zipfile
import tempfile
from queue import Queue, Empty, Full
import pandas as pd
import pydicom
import re
import sys
import logging
import hashlib
from dataclasses import dataclass, field
from typing import Dict, List, Optional
from types import SimpleNamespace
from src.client.retrieval import (
    MAX_REPAIR_PER_DOWNLOAD, MAX_REPAIR_PER_SERIES, EmptyCC00, PatientFind, PatientMove,
    Received, RepairableMoveError, RetrievalError, StoreReceiver, find_matches,
    instance_index, move_identifier, patient_key, repair_plan, uid as checked_uid,
)
from src.utils.packaging import retrieval_counts
from src.core.constants import is_overlay_output, get_derived_keywords, is_derived_series, is_non_image_modality
from src.core.metadata import extract_dicom_metadata as extract_dicom_metadata_impl
from src.core.mr_index import representative_metadata, attach_mr_index
from src.core.organize import IncompleteSeries, organize_dicom_files as organize_dicom_files_impl
from src.core.organize import process_single_series as process_single_series_impl
from src.core.convert import convert_dicom_to_nifti as convert_dicom_to_nifti_impl
from src.core.convert import convert_to_npz as convert_to_npz_impl
from src.core.convert import normalize_and_save_npz as normalize_and_save_npz_impl
from src.core.convert import convert_with_dcm2niix as convert_with_dcm2niix_impl
from src.core.convert import convert_with_python_libs as convert_with_python_libs_impl
from src.core.convert import apply_rescale as apply_rescale_impl
from src.core.convert import apply_photometric as apply_photometric_impl
from src.core.convert import build_affine_from_dicom as build_affine_from_dicom_impl
from src.core.preview import get_window_params as get_window_params_impl
from src.core.preview import apply_windowing as apply_windowing_impl
from src.core.preview import resize_with_aspect as resize_with_aspect_impl
from src.core.preview import normalize_2d_preview as normalize_2d_preview_impl
from src.core.preview import generate_series_preview as generate_series_preview_impl
from src.core.qc import assess_image_quality as assess_image_quality_impl
from src.core.qc import assess_image_quality_from_array as assess_image_quality_from_array_impl
from src.core.qc import assess_converted_file_quality as assess_converted_file_quality_impl
from src.core.qc import assess_series_quality_converted as assess_series_quality_converted_impl
from src.core.qc import assess_series_quality as assess_series_quality_impl
from src.utils.offload import run_cpu_bound
from src.utils.memory import (
    estimate_series_memory,
    estimate_workflow_memory_gb,
    get_cgroup_limit_gb,
    heavy_processing_slot,
    large_workload,
)
from pynetdicom import AE, evt, AllStoragePresentationContexts, build_context
from pynetdicom.sop_class import (
    StudyRootQueryRetrieveInformationModelFind,
    StudyRootQueryRetrieveInformationModelMove
)
from pydicom.dataset import Dataset

logger = logging.getLogger('DICOMApp')


def _drop_failed_series_files(series_info, conversion_errors):
    """转换失败的序列不随结果交付（隐私策略，2026-10-18 修订 D24）。

    原始 DICOM 含完整患者头信息，随 zip 交付给客户端有隐私泄露风险。
    删除失败序列目录中的全部数据文件（原始 DICOM + 转换残留的部分 nii/npz），
    仅保留 dicom_metadata_cache.json 和 mr_frame_index.json 供 Excel 记录失败信息及索引证据。
    失败清单仍记入 results['conversion_errors'] 供客户端审阅。
    """
    preserved_files = {'dicom_metadata_cache.json', 'mr_frame_index.json'}
    for name in conversion_errors:
        info = series_info.get(name) or {}
        series_dir = info.get('path')
        if not series_dir or not os.path.isdir(series_dir):
            continue
        removed = 0
        # 必须递归清理：单文件转换会在 temp_<idx>/ 中复制源 DICOM，
        # 打包器同样递归遍历子目录。删除失败必须 fail closed，不能继续打包。
        for root, dirs, files in os.walk(series_dir, topdown=False):
            for fname in files:
                if fname.lower() in preserved_files:
                    continue
                fpath = os.path.join(root, fname)
                try:
                    os.remove(fpath)
                    removed += 1
                except OSError as exc:
                    logger.error(f"❌  Failed to remove file from dropped series {name}: {fpath}: {exc}")
                    raise RuntimeError(f"Failed to purge dropped series {name}: {fpath}: {exc}") from exc
            for dname in dirs:
                try:
                    os.rmdir(os.path.join(root, dname))
                except OSError:
                    pass
        logger.info(f"🗑️  Dropped failed series {name}: removed {removed} file(s), "
                    f"raw DICOM not delivered (privacy policy)")


def _accept_series_results(results, series_info):
    """Apply D24 once for serial, parallel and uploaded studies."""
    conversion_errors = {
        name: info['conversion_error']
        for name, info in series_info.items() if info.get('conversion_error')
    }
    if conversion_errors:
        results['conversion_errors'] = conversion_errors
        _drop_failed_series_files(series_info, conversion_errors)
    if not series_info:
        results['error'] = 'File organization failed: no eligible series'
    elif len(conversion_errors) == len(series_info):
        results['error'] = f"Series conversion failed (all series): {conversion_errors}"
    else:
        if conversion_errors:
            logger.warning(
                "Partial success: %s series failed conversion (dropped, not delivered): %s; "
                "continuing with %s successfully converted series",
                len(conversion_errors), conversion_errors,
                len(series_info) - len(conversion_errors)
            )
        return True
    results['success'] = False
    logger.error(results['error'])
    return False


# ==================== P0/P1: 健壮性辅助类和函数 ====================

@dataclass
class DownloadStats:
    """下载统计信息"""
    total_series: int = 0
    completed_series: int = 0
    failed_series: int = 0
    filtered_series: int = 0
    volume_exclusions: Dict[str, int] = field(default_factory=dict)
    ct_count_discrepancies: List[Dict] = field(default_factory=list)
    stored_instances: int = 0
    filtered_instances: int = 0
    index_excluded_instances: int = 0
    index_excluded_series: int = 0
    patient_root_instances: int = 0
    retried_series: int = 0
    repaired_series: int = 0
    unattempted_series: int = 0
    total_bytes: int = 0
    start_time: float = field(default_factory=time.time)
    errors: List[Dict] = field(default_factory=list)

    def get_summary(self) -> Dict:
        elapsed = time.time() - self.start_time
        return {
            'total_series': self.total_series,
            'completed_series': self.completed_series,
            'failed_series': self.failed_series,
            'filtered_series': self.filtered_series,
            'volume_exclusions': dict(self.volume_exclusions),
            'ct_count_discrepancies': list(self.ct_count_discrepancies),
            'stored_instances': self.stored_instances,
            'filtered_instances': self.filtered_instances,
            'index_excluded_instances': self.index_excluded_instances,
            'index_excluded_series': self.index_excluded_series,
            'patient_root_instances': self.patient_root_instances,
            'retried_series': self.retried_series,
            'repaired_series': self.repaired_series,
            'unattempted_series': self.unattempted_series,
            'total_mb': self.total_bytes / (1024 * 1024),
            'elapsed_sec': elapsed,
            'speed_mbps': (self.total_bytes / (1024 * 1024)) / elapsed if elapsed > 0 else 0
        }


class AssociationManager:
    """P0: 关联管理器，支持重试和上下文管理"""

    def __init__(self, ae: AE, pacs_config: Dict):
        self.ae = ae
        self.pacs_config = pacs_config
        self.assoc = None
        self.retry_count = 0

    def connect(self, max_retries: int = 3, base_delay: float = 2.0, *, repair=False) -> bool:
        """P0: 带指数退避的连接重试"""
        for attempt in range(max_retries):
            try:
                # Keep the normal negotiation unchanged. Some archives reject
                # extra contexts, so the second connection attempt uses defaults.
                contexts = {}
                if repair and attempt == 0:
                    contexts['contexts'] = list(self.ae.requested_contexts) + [
                        build_context(PatientFind), build_context(PatientMove)]
                self.assoc = self.ae.associate(
                    self.pacs_config['PACS_IP'],
                    self.pacs_config['PACS_PORT'],
                    ae_title=self.pacs_config['CALLED_AET'], **contexts
                )
                if self.assoc.is_established:
                    self.retry_count = attempt + 1
                    if attempt > 0:
                        logger.info(f"PACS connection succeeded after {attempt + 1} attempts")
                    return True
                else:
                    logger.warning(f"Association attempt {attempt + 1}/{max_retries} failed: not established")
            except Exception as e:
                logger.error(f"Association attempt {attempt + 1}/{max_retries} error: {e}")

            if attempt < max_retries - 1:
                delay = base_delay * (2 ** attempt)
                logger.info(f"Waiting {delay:.1f}s before retry...")
                time.sleep(delay)

        return False

    def __enter__(self):
        if not self.connect():
            raise ConnectionError("Failed to establish PACS association after retries")
        return self.assoc

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.assoc and self.assoc.is_established:
            try:
                self.assoc.release()
            except Exception as e:
                logger.warning(f"Error releasing association: {e}")

    def reconnect(self, max_retries: int = 3, base_delay: float = 2.0, *, repair=False):
        """P0: 在关联断开时重新建立连接（用于 C-MOVE 过程中关联意外断开）"""
        if self.assoc and self.assoc.is_established:
            try:
                self.assoc.release()
            except Exception:
                pass
        self.assoc = None
        logger.info("🔄 Rebuilding PACS association for C-MOVE retry...")
        return self.connect(max_retries=max_retries, base_delay=base_delay, repair=repair)


def _safe_thread_join(thread, timeout=None):
    """带超时的线程 join，兼容 eventlet。

    eventlet monkey_patch 后，threading.Thread.join(timeout) 在超时时会抛出
    eventlet.timeout.Timeout（BaseException 子类），与标准库"超时静默返回"
    的语义不同。该异常会穿透 except Exception，导致调用线程静默死亡
    （任务状态永远停留在 running）。这里统一捕获，保持标准库语义：
    超时仅表示线程仍在运行，调用方需自行用 is_alive() 判断。
    """
    try:
        thread.join(timeout=timeout)
    except BaseException:
        pass


class QueueWatchdog:
    """P2: 队列看门狗，防止死锁"""

    def __init__(self, queue: Queue, timeout: float = 300.0, max_alerts: int = 3):
        self.queue = queue
        self.timeout = timeout
        self.last_activity = time.time()
        self._stop_event = threading.Event()
        self._thread = threading.Thread(target=self._monitor, daemon=True)
        self._alert_count = 0
        self._max_alerts = max_alerts

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop_event.set()
        _safe_thread_join(self._thread, timeout=1.0)

    def update_activity(self):
        self.last_activity = time.time()

    def _monitor(self):
        while not self._stop_event.is_set():
            time.sleep(5.0)
            if time.time() - self.last_activity > self.timeout:
                # 队列为空是正常空闲（workflow 结束或尚未开始），不是死锁
                if self.queue.empty():
                    self.last_activity = time.time()
                    continue
                self._alert_count += 1
                if self._alert_count > self._max_alerts:
                    logger.warning(f"Queue watchdog: Max alerts ({self._max_alerts}) reached, stopping monitor")
                    break
                logger.error(
                    f"Queue watchdog: No activity for {self.timeout}s, "
                    f"potential deadlock detected (alert {self._alert_count}/{self._max_alerts})"
                )
                # A slow consumer is not an end-of-stream signal. Only the
                # producer can decide that there are no more series.
                # 重置活动时间，避免同一死锁状态被无限重复报告
                self.last_activity = time.time()


def compute_file_checksum(filepath: str, algorithm: str = 'md5') -> Optional[str]:
    """P3: 计算文件校验和"""
    try:
        hasher = hashlib.new(algorithm)
        with open(filepath, 'rb') as f:
            for chunk in iter(lambda: f.read(8192), b''):
                hasher.update(chunk)
        return hasher.hexdigest()
    except Exception as e:
        logger.warning(f"Failed to compute checksum for {filepath}: {e}")
        return None


def get_base_path():
    """获取程序运行时的根目录路径，兼容 PyInstaller 打包"""
    if hasattr(sys, '_MEIPASS'):
        return sys._MEIPASS
    return os.path.abspath(".")

class DICOMDownloadClient:
    """统一版DICOM下载客户端，直接与PACS通信"""
    
    def __init__(self):
        """初始化客户端"""
        # PACS配置（从环境变量加载，提供默认值）
        self.pacs_config = {
            'PACS_IP': os.getenv('PACS_IP', '172.17.250.192'),
            'PACS_PORT': int(os.getenv('PACS_PORT', 2104)),
            'CALLING_AET': os.getenv('CALLING_AET', 'WMX01'),
            'CALLED_AET': os.getenv('CALLED_AET', 'pacsFIR'),
            'CALLING_PORT': int(os.getenv('CALLING_PORT', 1103))
        }
        
        # 初始化AE
        self.ae = AE(ae_title=self.pacs_config['CALLING_AET'])
        self.ae.add_requested_context(StudyRootQueryRetrieveInformationModelFind)
        self.ae.add_requested_context(StudyRootQueryRetrieveInformationModelMove)
        self.ae.network_timeout = 300
        self.ae.acse_timeout = 30
        self.ae.dimse_timeout = 300
        
        # 加载DICOM字段列表
        self.modality_keywords = self._load_keywords()
        
        # 兼容性属性
        self.session_id = "dummy_session"
        self.username = os.getenv('DICOM_USERNAME', '')
        self.role = os.getenv('DICOM_ROLE', 'admin')
        # optional progress callback to report MR_clean progress: function(message, stage)
        self.progress_callback = None
        # optional download progress callback: function(current_series, total_series, series_name)
        self.download_progress_callback = None
        # Web 任务取消回调；内存背压等待与重处理入口共用，非 Web 调用保持 None。
        self.memory_cancel_check = None
        # disk watermarks (GB) for download throttling
        try:
            self._download_high_watermark_gb = float(os.getenv('DOWNLOAD_HIGH_WATERMARK_GB', '45'))
            self._download_low_watermark_gb = float(os.getenv('DOWNLOAD_LOW_WATERMARK_GB', '40'))
        except Exception:
            self._download_high_watermark_gb = 45.0
            self._download_low_watermark_gb = 40.0
        # 磁盘剩余空间硬下限（GB）：C-STORE 写入时剩余低于该值直接拒收，
        # 避免磁盘写满后产生大量 ENOSPC 错误并拖垮 PACS 传输
        try:
            self._download_critical_free_gb = float(os.getenv('DOWNLOAD_CRITICAL_FREE_GB', '1'))
        except Exception:
            self._download_critical_free_gb = 1.0

        # P0: 下载统计信息
        self.download_stats = DownloadStats()
        self._retrieved_folders = {}
        self._retrieval_error = None
        # P3: 下载文件校验和缓存 {filepath: checksum}
        self._checksum_cache: Dict[str, str] = {}

    # 类级别的C-MOVE锁：防止多个实例同时启动C-STORE SCP导致端口冲突
    # C-MOVE协议要求客户端启动SCP服务器接收图像，固定端口无法支持并发
    _cmove_lock = threading.Lock()
    _cmove_waiter_count = 0
    _cmove_waiter_lock = threading.Lock()
    _cmove_base_timeouts = {
        'localizer': 60,      # 定位像/Scout 小文件快速超时
        'standard': 120,      # 常规序列（10-200 文件）
        'large': 240,         # 大序列（>200 文件或 3D）
        'maximum': 300,       # 网络层绝对上限
    }
    
    def _load_keywords(self, tags_dir="dicom_tags"):
        """加载不同模态的DICOM字段列表"""
        keywords_map = {}
        default_keywords = [
            "Modality", "StudyDate", "StudyInstanceUID", "SeriesInstanceUID",
            "PatientID", "AccessionNumber", "SeriesNumber", "SeriesDescription",
            "BodyPartExamined", "Manufacturer", "ManufacturerModelName"
        ]
        
        try:
            if not os.path.exists(tags_dir):
                # 尝试使用旧的keywords.json作为默认
                keywords_path = os.path.join(get_base_path(), "keywords.json")
                if os.path.exists(keywords_path):
                    with open(keywords_path, 'r', encoding='utf-8') as f:
                        keywords_map['DEFAULT'] = json.load(f)
                    print(f"⚠️  {tags_dir} not found, using keywords.json as default")
                else:
                    print(f"⚠️  {tags_dir} not found, using built-in default keywords")
                return {'default': default_keywords}

            # 加载所有JSON文件
            for filename in os.listdir(tags_dir):
                if filename.endswith('.json'):
                    modality = filename.replace('.json', '').upper()
                    try:
                        with open(os.path.join(tags_dir, filename), 'r', encoding='utf-8') as f:
                            keywords_map[modality] = json.load(f)
                        print(f"✅ Loaded {modality} modality keywords ({len(keywords_map[modality])} items)")
                    except Exception as e:
                        print(f"❌ Failed to load {filename}: {e}")
            
            # 确保有默认值
            if 'MR' in keywords_map:
                keywords_map['default'] = keywords_map['MR']
            elif 'DEFAULT' in keywords_map:
                keywords_map['default'] = keywords_map['DEFAULT']
            else:
                keywords_map['default'] = default_keywords
                
            return keywords_map
            
        except Exception as e:
            print(f"❌ Failed to load keywords files: {e}")
            return {'default': default_keywords}
    
    def get_keywords(self, modality):
        """根据模态获取字段列表"""
        # 归一化模态名称
        modality = modality.upper()
        if modality in ['DR', 'DX', 'CR']:
            key = 'DX'
        elif "MR" in modality:
            key = 'MR'
        elif modality in self.modality_keywords:
            key = modality
        else:
            key = 'default'
            
        return self.modality_keywords.get(key, self.modality_keywords.get('default', []))

    def login(self, username, password):
        """保持接口兼容性的虚拟登录"""
        self.username = username
        print(f"✅ Login successful: {username} (no actual authentication required)")
        return True

    def _wait_for_disk_low(self, directory, sleep_sec=15):
        """当磁盘剩余空间低于低水位时阻塞，直到恢复到高水位以上。

        该方法在下载循环中被调用以实现简单的回压，避免无限制拉取导致磁盘耗尽。

        水位线含义为"要求保留的最小磁盘剩余空间（GB）"：
        - 剩余 < DOWNLOAD_LOW_WATERMARK_GB 时暂停下载；
        - 剩余 >= DOWNLOAD_HIGH_WATERMARK_GB 时恢复下载。

        使用 shutil.disk_usage 检测整个文件系统的真实剩余空间，
        而不是某个子目录大小（子目录大小永远达不到水位线，旧实现从未生效）。
        """
        try:
            high = float(os.getenv('DOWNLOAD_HIGH_WATERMARK_GB', str(self._download_high_watermark_gb)))
            low = float(os.getenv('DOWNLOAD_LOW_WATERMARK_GB', str(self._download_low_watermark_gb)))
        except Exception:
            high = self._download_high_watermark_gb
            low = self._download_low_watermark_gb

        def _free_gb():
            return shutil.disk_usage(directory).free / (1024 ** 3)

        # 快速判断：剩余空间充足则立即返回
        try:
            free = _free_gb()
        except Exception:
            return

        # 首次立即告警，等待期间每 5 分钟更新一次剩余空间。
        # 旧实现只记录一次，水位配置错误时任务会静默等待数小时（K17）。
        last_wait_log = None
        while free < low:
            cancel = getattr(self, 'memory_cancel_check', None)
            if cancel and cancel():
                raise InterruptedError('Disk wait cancelled')
            now = time.monotonic()
            if last_wait_log is None or now - last_wait_log >= 300:
                try:
                    logger.warning(
                        f"Disk free space low ({free:.2f}GB < {low}GB). "
                        f"Pausing downloads until free >= {high}GB..."
                    )
                except Exception:
                    pass
                last_wait_log = now
            time.sleep(sleep_sec)
            try:
                free = _free_gb()
            except Exception:
                break
            if free >= high:
                try:
                    logger.info(f"Disk free space recovered to {free:.2f}GB >= {high}GB, resuming downloads")
                except Exception:
                    pass
                break
    
    def logout(self):
        """保持接口兼容性的虚拟登出"""
        print(f"✅ Logout successful: {self.username}")
        return True
    
    def check_status(self, retries=1, base_delay=2.0):
        """检查PACS连接状态，支持重试

        Args:
            retries: 重试次数（默认1，即不额外重试）
            base_delay: 基础退避延迟（秒），每次重试翻倍
        """
        last_error = None
        for attempt in range(retries):
            try:
                assoc = self.ae.associate(
                    self.pacs_config['PACS_IP'],
                    self.pacs_config['PACS_PORT'],
                    ae_title=self.pacs_config['CALLED_AET']
                )

                if assoc.is_established:
                    assoc.release()
                    if attempt > 0:
                        logger.info(f"PACS connection OK after {attempt + 1} attempts")
                    else:
                        logger.debug("PACS connection status: OK")
                    return True
                else:
                    logger.warning(f"PACS connection attempt {attempt + 1}/{retries} failed: not established")
            except Exception as e:
                last_error = e
                logger.warning(f"PACS connection attempt {attempt + 1}/{retries} error: {e}")

            if attempt < retries - 1:
                delay = base_delay * (2 ** attempt)
                logger.info(f"Waiting {delay:.1f}s before PACS retry...")
                time.sleep(delay)

        if last_error:
            logger.error(f"PACS connection failed after {retries} attempts: {last_error}")
        else:
            logger.error(f"PACS connection failed after {retries} attempts: association not established")
        return False
    
    def _query_series_metadata(self, accession_number, modality_filter=None, min_series_files=None, exclude_derived=True, derived_keywords=None):
        """查询PACS获取Series元数据

        Args:
            accession_number: 检查号
            modality_filter: 可选，模态过滤（如 'MR', 'CT'）
            min_series_files: 可选，最小序列文件数，少于该值的序列将被过滤
            exclude_derived: 是否排除衍生序列（MPR, MIP, VR等），默认True
            derived_keywords: 可选，本次任务生效的衍生序列关键词列表（覆盖全局配置）
        """
        series_metadata = []

        # P1: 使用上下文管理器确保连接释放，P0: 带重试机制
        try:
            with AssociationManager(self.ae, self.pacs_config) as assoc:
                # 查询Study
                study_ds = Dataset()
                study_ds.QueryRetrieveLevel = "STUDY"
                study_ds.AccessionNumber = accession_number
                study_ds.StudyInstanceUID = ""
                study_ds.PatientID = ""
                study_ds.PatientName = ""
                study_ds.StudyDate = ""
                study_ds.NumberOfStudyRelatedSeries = ""

                logger.info(f"🔍 Query AccessionNumber: {accession_number}")
                studies = {}
                reported_counts = {}
                for identifier in find_matches(assoc, study_ds, 'StudyInstanceUID'):
                    study_uid = checked_uid(identifier.StudyInstanceUID)
                    count = int(getattr(identifier, 'NumberOfStudyRelatedSeries', None) or 0)
                    if count > 0 and reported_counts.setdefault(study_uid, count) != count:
                        raise RetrievalError('C-FIND conflicting study series counts')
                    patient_id = str(getattr(identifier, 'PatientID', '') or '').strip()
                    if study_uid in studies and studies[study_uid]['PatientID'] != patient_id:
                        patient_id = ''  # Ambiguous Patient Root. Keep Study Root only.
                    studies[study_uid] = {
                        'PatientID': patient_id,
                        'PatientName': str(getattr(identifier, 'PatientName', '')),
                        'StudyDate': str(getattr(identifier, 'StudyDate', '')),
                        'AccessionNumber': accession_number
                    }

                if not studies:
                    logger.warning(f"⚠️  Can't Find AccessionNumber: {accession_number}")
                    return []

                # 查询每个Study的Series
                for study_uid, study_info in studies.items():
                    series_ds = Dataset()
                    series_ds.QueryRetrieveLevel = "SERIES"
                    series_ds.StudyInstanceUID = study_uid
                    series_ds.SeriesInstanceUID = ""
                    series_ds.SeriesNumber = ""
                    series_ds.SeriesDescription = ""
                    series_ds.Modality = ""
                    series_ds.ImageType = ""  # 用于区分原始/派生图像
                    series_ds.SliceThickness = ""  # 用于过滤定位像(层厚为NA的)
                    # SERIES 级属性，与上面的 C-FIND 同一次往返取回，
                    # 避免历史上为这两个字段再做 N 次逐序列 C-FIND（N+1 问题）
                    series_ds.NumberOfSeriesRelatedInstances = ""

                    raw_series = set()
                    for identifier in find_matches(assoc, series_ds, 'SeriesInstanceUID'):
                        series_uid = checked_uid(identifier.SeriesInstanceUID)
                        raw_series.add(series_uid)
                        series_modality = str(identifier.Modality) if hasattr(identifier, 'Modality') else ''
                        series_desc = str(identifier.SeriesDescription) if hasattr(identifier, 'SeriesDescription') else ''

                        # 非图像模态（PR/KO/SR 等）：无像素数据、无法转换，
                        # 无条件过滤，与 exclude_derived 开关无关
                        if is_non_image_modality(series_modality):
                            logger.info(f"   🚫 Filtered non-image series (modality={series_modality}): {series_desc}")
                            continue

                        # Modality 过滤
                        if modality_filter:
                            # 支持逗号分隔的多个模态，如 "MR,CT"
                            # 自动展开同义词组，解决 PACS 命名不规范问题
                            from src.core.constants import expand_modality_filter
                            allowed_modalities = expand_modality_filter(modality_filter)
                            if series_modality.upper() not in allowed_modalities:
                                continue

                        # 过滤衍生序列：ImageType DERIVED 或 SeriesDescription 命中关键词
                        # （统一判定逻辑见 constants.is_derived_series，接收端逐实例复核）
                        if exclude_derived:
                            is_derived, derived_reason = is_derived_series(
                                series_desc, getattr(identifier, 'ImageType', None),
                                keywords=derived_keywords,
                                modality=series_modality
                            )
                            # One SERIES response can describe a secondary capture
                            # or omit the private Siemens mosaic marker. Verify MR
                            # instance-only verdicts after C-STORE.
                            if is_derived and not (
                                derived_reason.startswith('ImageType=')
                                and series_modality.upper() in ('MR', 'MRI')
                                and (getattr(self, 'research_volumes', False)
                                     or str(getattr(identifier, 'NumberOfSeriesRelatedInstances', '')) != '1')
                            ):
                                logger.info(f"   🚫 Filtered derived series ({derived_reason}): {series_desc}")
                                continue

                        # 同一次 C-FIND 返回的 SERIES 级属性：实例数与层厚
                        instance_count = 0
                        slice_thickness = None
                        if hasattr(identifier, 'NumberOfSeriesRelatedInstances'):
                            try:
                                instance_count = int(identifier.NumberOfSeriesRelatedInstances)
                            except (ValueError, TypeError):
                                instance_count = 0
                        if hasattr(identifier, 'SliceThickness'):
                            try:
                                st = identifier.SliceThickness
                                if st is not None and str(st).strip():
                                    slice_thickness = float(st)
                            except (ValueError, TypeError):
                                slice_thickness = None

                        series_info = dict(study_info)
                        series_info.update({
                            'StudyInstanceUID': study_uid,
                            'SeriesInstanceUID': series_uid,
                            'SeriesNumber': str(identifier.SeriesNumber) if hasattr(identifier, 'SeriesNumber') else '0',
                            'SeriesDescription': series_desc if series_desc else 'Unknown',
                            'Modality': series_modality,
                            'NumberOfSeriesRelatedInstances': instance_count,
                            'SliceThickness': slice_thickness
                        })
                        series_metadata.append(series_info)

                    # Compare distinct identities before filtering out PR, scouts etc.
                    reported = reported_counts.get(study_uid)
                    if reported and len(raw_series) != reported:
                        raise RetrievalError(f'C-FIND SERIES incomplete (study={reported}, series={len(raw_series)})')

                # 应用最小文件数与层厚过滤（定位像）
                # 注意：只对3D模态（CT/MR等）应用此过滤，2D模态（DX/DR等）跳过
                # 实例数/层厚已在 SERIES 级 C-FIND 中取回；PACS 未返回时（0/None）保留，
                # 交由整理阶段按实际文件数验证
                if min_series_files and min_series_files > 0:
                    volume_modalities = {'CT', 'MR', 'MRI', 'PT', 'NM', 'US'}

                    filtered_metadata = []
                    for series_info in series_metadata:
                        series_modality = series_info.get('Modality', '').upper()

                        if series_modality not in volume_modalities:
                            filtered_metadata.append(series_info)
                            continue

                        instance_count = series_info.get('NumberOfSeriesRelatedInstances') or 0
                        slice_thickness = series_info.get('SliceThickness')

                        # 只有当SliceThickness明确存在且无效(<=0)时才过滤（通常是定位像/Scout/Topogram）
                        if (slice_thickness is not None and slice_thickness <= 0
                                and series_modality not in {'MR', 'MRI'}):
                            logger.info(f"   🚫 Filtered out Series {series_info.get('SeriesNumber')} ({series_info.get('SeriesDescription')}): "
                                  f"SliceThickness={slice_thickness} (likely a scout/localizer)")
                            continue

                        if instance_count and instance_count < min_series_files:
                            logger.debug(f"   ⚠️  Series {series_info.get('SeriesNumber')} ({series_info.get('SeriesDescription')}): "
                                  f"PACS reports {instance_count} files < {min_series_files}, will verify during organization")

                        filtered_metadata.append(series_info)

                    series_metadata = filtered_metadata

                # 按 SeriesInstanceUID 去重：同一 accession 下部分 PACS 会返回重复
                # 序列条目（多 study 合并或 PACS 自身重复）。重复条目会让同一序列被
                # C-MOVE 两次、on_series_downloaded 回调两次——第二次 organize 命中
                # 第一次写入的 metadata 缓存，曾触发 UnboundLocalError 并覆盖掉
                # 第一次的成功结果（2026-10-09 M26052802565：Series 401/402 各重复一次）。
                by_uid = {}
                for info in series_metadata:
                    key = info['SeriesInstanceUID']
                    previous = by_uid.get(key)
                    if previous is None:
                        by_uid[key] = info
                        continue
                    old = previous['NumberOfSeriesRelatedInstances']
                    new = info['NumberOfSeriesRelatedInstances']
                    if (previous['StudyInstanceUID'] != info['StudyInstanceUID']
                            or (old and new and old != new)):
                        raise RetrievalError('C-FIND conflicting duplicate series')
                    previous['NumberOfSeriesRelatedInstances'] = old or new
                    logger.warning('Duplicate C-FIND series entry dropped')
                series_metadata = list(by_uid.values())

                logger.info(f"📊 Find {len(series_metadata)} Series (after filtering)")
                if modality_filter:
                    from src.core.constants import expand_modality_filter
                    expanded = expand_modality_filter(modality_filter)
                    logger.debug(f"   (Modality filter: {modality_filter} → expanded: {expanded})")
                if min_series_files and min_series_files > 0:
                    logger.debug(f"   (Min files filter: {min_series_files})")
                if exclude_derived:
                    logger.debug(f"   (Derived series filtered by keywords: {derived_keywords if derived_keywords is not None else get_derived_keywords()})")

        except RetrievalError:
            raise
        except Exception as exc:
            raise RetrievalError(f'PACS query failed ({type(exc).__name__})') from exc

        return series_metadata
    
    def _retrieve_series(self, manager, receiver, series, output_path, folder, repair_budget):
        """At most two SERIES moves, then bounded, explicitly indexed IMAGE repair."""
        count = int(series.get('NumberOfSeriesRelatedInstances') or 0)
        index = None
        timeout = self._get_series_cmove_timeout(series)
        cancel = self.memory_cancel_check
        check_ct_grid = (count > 0 and str(series.get('Modality', '')).strip().upper() == 'CT'
                         and not getattr(self, 'research_ct_capture', None))

        def association(fresh=False, repair=False):
            if cancel and cancel():
                raise InterruptedError('Retrieval cancelled')
            if fresh or not manager.assoc or not manager.assoc.is_established:
                if not manager.reconnect(max_retries=2, repair=repair):
                    raise ConnectionError('PACS reconnect failed')
            assoc = manager.assoc
            assoc.dimse_timeout = timeout
            assoc.network_timeout = min(timeout + 30, self._cmove_base_timeouts['maximum'])
            return assoc

        def move(request, model=StudyRootQueryRetrieveInformationModelMove):
            receiver.move(association(), self.pacs_config['CALLING_AET'],
                          model, request, received)

        # Never delete or merge a previous attempt or a pre-existing study directory.
        # Each attempt owns its private staging area until verification has passed.
        empty_cc00 = True
        first_ct_sops = None
        for attempt in range(2):
            if attempt:
                self.download_stats.retried_series += 1
            stage = tempfile.mkdtemp(prefix='.receiving-', dir=output_path)
            received = Received(stage, check_ct_grid=check_ct_grid)
            try:
                try:
                    assoc = association(fresh=bool(attempt))
                    if count <= 0 and index is None:
                        index = instance_index(assoc, series)
                        count = len(index)
                    move(move_identifier(series))
                    actual = len(received.stored)
                    # StoreReceiver.move already requires a successful final
                    # response and reconciles sub-operation counters if supplied.
                    count_only_ct = (received.check_ct_grid and actual and actual != count
                                     and not received.filtered and not received.duplicates)
                    if count_only_ct and attempt == 0:
                        first_ct_sops = frozenset(received.stored)
                    if (attempt and count_only_ct and received.stored == first_ct_sops
                            and run_cpu_bound(received.evidence.is_continuous_ct_volume)):
                        received.ct_count_discrepancy = (count, actual)
                    else:
                        received.verify(count, index)
                except InterruptedError:
                    raise
                except Exception as exc:
                    empty_cc00 = (empty_cc00 and isinstance(exc, EmptyCC00) and not received.errors
                                  and not received.stored and not received.filtered)
                    failure = str(exc) if isinstance(exc, RetrievalError) else type(exc).__name__
                    logger.warning('Series %s attempt %d failed: %s (stored=%d filtered=%d)',
                                   series.get('SeriesNumber'), attempt + 1, failure,
                                   len(received.stored), len(received.filtered))
                    if received.filter_reasons:
                        logger.info('Rejected C-STORE objects during failed attempt %d: %s',
                                    attempt + 1, received.filter_reasons)
                    if receiver.disk_full:
                        raise OSError(28, 'Disk full') from exc
                    if not attempt:
                        continue
                    # A warning, failure or missing final cannot certify *any* SOP.
                    # Re-request each item independently, only for bounded small series.
                    if (not isinstance(exc, RepairableMoveError) or received.errors
                            or not 0 < count <= min(MAX_REPAIR_PER_SERIES, repair_budget)):
                        raise RetrievalError(failure) from exc
                    run_cpu_bound(shutil.rmtree, stage)
                    stage = None
                    stage = tempfile.mkdtemp(prefix='.receiving-', dir=output_path)
                    received = Received(stage)
                    try:
                        dual = bool(empty_cc00 and patient_key(series))
                        assoc = association(fresh=True, repair=dual)
                        if dual:
                            repair_index, excluded, patient_id = repair_plan(assoc, series, count, receiver)
                        else:
                            repair_index, excluded, patient_id = instance_index(assoc, series), set(), None
                        if index is not None and repair_index != index:
                            raise RetrievalError('C-FIND IMAGE index changed')
                        received.index_excluded.update(excluded)
                        required = repair_index - excluded
                        # Reserve every required SOP before trying an alternate model.
                        # An all-excluded plan still consumes one repair slot.
                        self._repair_requests += max(1, len(required))
                        extra = min(MAX_REPAIR_PER_SERIES, repair_budget) - len(required)
                        for sop in sorted(required):
                            try:
                                move(move_identifier(series, sop))
                            except EmptyCC00:
                                if (not patient_id or extra <= 0 or received.errors
                                        or sop in received.stored or sop in received.filtered
                                        or not assoc.is_established):
                                    raise
                                extra -= 1
                                self._repair_requests += 1
                                move(move_identifier(series, sop, patient_id), PatientMove)
                                received.patient_root_instances += 1
                        received.verify(count, repair_index)
                    except InterruptedError:
                        raise
                    except Exception as repair_error:
                        if receiver.disk_full:
                            raise OSError(28, 'Disk full') from repair_error
                        if received.filter_reasons:
                            logger.info('Rejected C-STORE objects during failed IMAGE repair: %s',
                                        received.filter_reasons)
                        detail = (str(repair_error) if isinstance(repair_error, RetrievalError)
                                  else type(repair_error).__name__)
                        raise RetrievalError(f'{failure}. IMAGE repair failed ({detail})') from repair_error
                    if received.stored or received.filtered:
                        self.download_stats.repaired_series += 1
                    logger.info('IMAGE plan verified: received=%d indexed exclusions=%d PatientRoot=%d',
                                len(received.stored) + len(received.filtered), len(excluded),
                                received.patient_root_instances)

                if receiver.research and received.stored:
                    # Assess eligibility after transport or the corroborated
                    # CT count exception has verified this attempt.
                    received.exclusion = run_cpu_bound(received.evidence.exclusion)
                    if received.exclusion:
                        received.filtered.update(received.stored)
                        received.stored.clear()
                        received.size = 0
                if received.stored:
                    run_cpu_bound(os.rename, stage, folder)
                    stage = None
                    received.folder = folder
                return received
            finally:
                if stage is not None:
                    run_cpu_bound(shutil.rmtree, stage)

    def download_study(self, accession_number, output_dir=".", custom_folder_name=None,
                       on_series_downloaded=None, modality_filter=None, min_series_files=None,
                       exclude_derived=True, derived_keywords=None, series_metadata=None, *,
                       allow_partial_retrieval=True):
        """Return verified series after the plan has finished."""
        self.download_stats = stats = DownloadStats()
        self._retrieval_error = None
        self._retrieved_folders = {}
        self._repair_requests = 0
        self._checksum_cache.clear()
        try:
            if series_metadata is None:
                series_metadata = self._query_series_metadata(
                    accession_number, modality_filter=modality_filter, min_series_files=min_series_files,
                    exclude_derived=exclude_derived, derived_keywords=derived_keywords)
        except RetrievalError as exc:
            self._retrieval_error = str(exc)
            logger.error('PACS query incomplete: %s', exc)
            return None
        if not series_metadata:
            self._retrieval_error = 'No series found in PACS'
            return None

        stats.total_series = len(series_metadata)
        stats.failed_series = stats.unattempted_series = stats.total_series
        name = custom_folder_name or f"{accession_number}_{time.strftime('%Y%m%d_%H%M%S')}"
        output_path = os.path.join(output_dir, name)
        os.makedirs(output_path, exist_ok=True)
        if os.listdir(output_path):
            self._retrieval_error = 'Retrieval output directory is not empty'
            return None

        receiver = StoreReceiver(self._download_critical_free_gb, exclude_derived, derived_keywords,
                                 research=getattr(self, 'research_volumes', False))
        cancel = self.memory_cancel_check
        wait_start = time.monotonic()
        with DICOMDownloadClient._cmove_waiter_lock:
            DICOMDownloadClient._cmove_waiter_count += 1
        try:
            while not DICOMDownloadClient._cmove_lock.acquire(timeout=1):
                if cancel and cancel():
                    self._retrieval_error = 'Retrieval cancelled'
                    return None
        finally:
            with DICOMDownloadClient._cmove_waiter_lock:
                DICOMDownloadClient._cmove_waiter_count -= 1

        server = None
        attempted = 0
        used_folders = set()
        try:
            logger.info('C-MOVE lock acquired for %s after waiting %.1fs, starting download...',
                        accession_number, time.monotonic() - wait_start)
            ae_scp = AE(ae_title=self.pacs_config['CALLING_AET'])
            ae_scp.supported_contexts = AllStoragePresentationContexts
            server = ae_scp.start_server(('', self.pacs_config['CALLING_PORT']), block=False,
                                         evt_handlers=[(evt.EVT_C_STORE, receiver.handle_store),
                                                       (evt.EVT_REQUESTED, receiver.requested),
                                                       (evt.EVT_ACCEPTED, receiver.accepted)])
            manager = AssociationManager(self.ae, self.pacs_config)
            with manager:
                for i, series in enumerate(series_metadata, 1):
                    if cancel and cancel():
                        raise InterruptedError('Retrieval cancelled')
                    self._wait_for_disk_low(output_path)
                    number = self._sanitize_folder_name(series.get('SeriesNumber', str(i)))
                    desc = series.get('SeriesDescription', 'Unknown')
                    base = f'{number:0>3}_{self._sanitize_folder_name(desc)}'
                    name = base
                    suffix = 1
                    while name.casefold() in used_folders:
                        suffix += 1
                        name = f'{base}_{suffix}'
                    used_folders.add(name.casefold())
                    folder = os.path.join(output_path, name)
                    logger.info('Downloading series %d/%d: %s - %s', i, stats.total_series, number, desc)
                    attempted += 1
                    try:
                        received = self._retrieve_series(
                            manager, receiver, series, output_path, folder,
                            MAX_REPAIR_PER_DOWNLOAD - self._repair_requests)
                    except RetrievalError as exc:
                        stats.errors.append({'position': i, 'error': str(exc)})
                        logger.error('PACS series %d/%d unresolved: %s', i, stats.total_series, exc)
                        continue

                    if received.exclusion:
                        reason = received.exclusion
                        stats.volume_exclusions[reason] = stats.volume_exclusions.get(reason, 0) + 1
                        logger.info('Research volume excluded at series %d (%s)', i, reason)
                    if received.filter_reasons:
                        logger.info('Rejected C-STORE objects at verified series %d: %s', i, received.filter_reasons)
                    if received.ct_count_discrepancy:
                        indexed, actual = received.ct_count_discrepancy
                        stats.ct_count_discrepancies.append({
                            'position': i, 'pacs_series_instances': indexed, 'received_instances': actual,
                        })
                        logger.warning('Verified continuous CT at series %d with PACS count discrepancy: '
                                       'SERIES index=%d stored after successful C-MOVE=%d', i, indexed, actual)
                    files = len(received.stored)
                    stats.index_excluded_instances += len(received.index_excluded)
                    if received.index_excluded and not received.stored and not received.filtered:
                        stats.index_excluded_series += 1
                    stats.patient_root_instances += received.patient_root_instances
                    stats.filtered_instances += len(received.filtered)
                    stats.stored_instances += files
                    stats.total_bytes += received.size
                    logger.info('Series %s verified: stored=%d filtered=%d duplicates=%d',
                                number, files, len(received.filtered), received.duplicates)
                    if (files and not received.packed_volume and min_series_files and files < min_series_files
                            and series.get('Modality', '').upper() in {'CT', 'MR', 'MRI', 'PT', 'NM', 'US'}):
                        logger.info('Series %s below minimum eligible files (%d)', number, files)
                        run_cpu_bound(shutil.rmtree, folder)
                        files = 0
                    if files:
                        self._retrieved_folders[folder] = files
                        if os.environ.get('ENABLE_CHECKSUM') == '1':
                            for sop in sorted(received.stored)[:100]:
                                path = os.path.join(folder, sop + '.dcm')
                                checksum = run_cpu_bound(compute_file_checksum, path)
                                if checksum:
                                    self._checksum_cache[path] = checksum
                        if callable(on_series_downloaded):
                            # Never retry a callback that might have enqueued the folder.
                            on_series_downloaded(folder, series)
                    else:
                        stats.filtered_series += 1

                    stats.completed_series += 1
                    if callable(self.download_progress_callback):
                        try:
                            done = stats.completed_series
                            self.download_progress_callback(done, stats.total_series, desc,
                                                            40 + int(done * 40 / stats.total_series))
                        except InterruptedError:
                            raise
                        except Exception as exc:
                            logger.warning('Progress callback failed: %s', type(exc).__name__)
        except Exception as exc:
            reason = 'Disk full' if receiver.disk_full else type(exc).__name__
            self._retrieval_error = f'PACS retrieval stopped ({reason})'
            logger.error('%s at series %d', self._retrieval_error, attempted, exc_info=True)
        finally:
            try:
                if server is not None:
                    server.shutdown()
            except Exception:
                self._retrieval_error = 'Storage SCP shutdown failed'
                logger.exception(self._retrieval_error)
            finally:
                DICOMDownloadClient._cmove_lock.release()

        stats.unattempted_series = stats.total_series - attempted
        stats.failed_series = stats.total_series - stats.completed_series
        if stats.failed_series or self._retrieval_error:
            allow_partial = ((allow_partial_retrieval or receiver.research) and not self._retrieval_error
                             and not receiver.disk_full and self._retrieved_folders
                             and not getattr(self, 'research_ct_capture', None)
                             and not (cancel and cancel())
                             and retrieval_counts(stats.get_summary(), stats.errors))
            detail = self._retrieval_error or stats.errors[0]['error']
            self._retrieval_error = (f'PACS retrieval incomplete ({stats.completed_series}/{stats.total_series} '
                                     f'verified, {stats.unattempted_series} unattempted): {detail}')
            logger.log(logging.WARNING if allow_partial else logging.ERROR, '%s. Stats: %s',
                       self._retrieval_error, stats.get_summary())
            with open(os.path.join(output_path, '.failed_series.json'), 'w', encoding='utf-8') as handle:
                json.dump(dict(stats.get_summary(), failures=stats.errors), handle, indent=2)
            if not allow_partial:
                return None
        else:
            logger.info('Download complete! Stats: %s', stats.get_summary())
        logger.info('Files saved to: %s', output_path)
        if not self._retrieved_folders:
            self._retrieval_error = 'No eligible files after receive filters'
            return None
        if self._checksum_cache:
            with open(os.path.join(output_path, '.checksums.json'), 'w', encoding='utf-8') as handle:
                json.dump(self._checksum_cache, handle, indent=2)
        return output_path

    def extract_zip(self, zip_filepath, extract_dir=None):
        """解压zip_filepath到指定目录。

        若 zip_filepath 已是目录，则直接返回该目录。
        """
        if not zip_filepath:
            return None
        if os.path.isdir(zip_filepath):
            return zip_filepath
        if not os.path.isfile(zip_filepath):
            return None

        if extract_dir is None:
            base_name = os.path.splitext(os.path.basename(zip_filepath))[0]
            extract_dir = os.path.join(os.path.dirname(zip_filepath), base_name)

        os.makedirs(extract_dir, exist_ok=True)

        try:
            with zipfile.ZipFile(zip_filepath, 'r') as zip_ref:
                zip_ref.extractall(extract_dir)
        except Exception:
            return None

        return extract_dir

    def _get_required_tag_names(self):
        """转换/预览所需的最小DICOM标签列表。"""
        return [
            'Modality',
            'WindowCenter',
            'WindowWidth',
            'Rows',
            'Columns',
            'PixelSpacing',
            'ImagerPixelSpacing',
            'PatientOrientation',
            'SpacingBetweenSlices',
            'SliceThickness',
            'PhotometricInterpretation',
            'RescaleSlope',
            'RescaleIntercept',
            'ImageOrientationPatient',
            'ImagePositionPatient'
        ]

    def _normalize_tag_value(self, value):
        if value is None:
            return None
        if hasattr(value, 'value'):
            value = value.value
        if hasattr(value, '__len__') and not isinstance(value, str):
            return [self._normalize_tag_value(v) for v in value]
        try:
            return float(value)
        except (TypeError, ValueError):
            return str(value)

    def _build_sample_tags(self, dcm):
        """从样本DICOM构建可序列化的tag信息。"""
        tags = {}
        required_tags = self._get_required_tag_names()
        logger.info(f"[TAGS] Building sample tags, required_tags_count={len(required_tags)}")
        for tag_name in required_tags:
            try:
                tags[tag_name] = self._normalize_tag_value(getattr(dcm, tag_name, None))
            except Exception as e:
                logger.warning(f"[TAGS] Failed to get tag {tag_name}: {e}")
                tags[tag_name] = None
        if str(getattr(dcm, 'Modality', '')).upper() == 'MR':
            tags.update(representative_metadata(dcm))
        logger.info(f"[TAGS] Built {len(tags)} tags")
        return tags

    def _load_sample_tags_from_cache(self, series_dir):
        cache_path = os.path.join(series_dir, "dicom_metadata_cache.json")
        if not os.path.exists(cache_path):
            return None
        try:
            with open(cache_path, 'r', encoding='utf-8') as f:
                cache = json.load(f)
            return cache.get('sample_tags')
        except Exception:
            return None

    def _ensure_metadata_cache(self, series_dir, series_name, dicom_files, modality):
        cache_path = os.path.join(series_dir, "dicom_metadata_cache.json")
        if os.path.exists(cache_path):
            return
        self._cache_metadata_for_series(series_dir, series_name, dicom_files, modality)
        if os.path.exists(cache_path):
            return

        sample_tags = None
        try:
            if dicom_files:
                sample_dcm = pydicom.dcmread(dicom_files[0], force=True, stop_before_pixels=True)
                sample_tags = self._build_sample_tags(sample_dcm)
                if not sample_tags.get('Modality'):
                    sample_tags['Modality'] = modality
        except Exception:
            sample_tags = None

        fallback_records = [
            {
                'SeriesFolder': series_name,
                'TotalFilesInSeries': len(dicom_files),
                'FilesReadForMetadata': 0,
                'Modality': modality
            }
        ]
        payload = {
            'modality': modality,
            'records': fallback_records,
            'sample_tags': sample_tags
        }
        try:
            with open(cache_path, 'w', encoding='utf-8') as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
        except Exception:
            return

    def _record_orientation_check(self, series_dir, orientation_check):
        """把转换时的方向校验结果合并进 metadata cache，供 Excel 记录 Fixed/Fixes_applied。

        转换时的镜像/仿射校正（verify_and_fix_orientation）直接改写了 NIfTI 文件，
        但结果此前只存在于转换返回值中，QC/Excel 看不到。这里写入 cache 的
        orientation_check 字段，由 metadata 提取阶段合并进记录。
        """
        if not orientation_check:
            return
        cache_path = os.path.join(series_dir, "dicom_metadata_cache.json")
        try:
            cache = {}
            if os.path.exists(cache_path):
                with open(cache_path, 'r', encoding='utf-8') as f:
                    cache = json.load(f)
            from src.core.constants import CONVERSION_GEOMETRY_VERSION
            cache['orientation_check'] = dict(orientation_check)
            cache['orientation_check']['policy_version']=CONVERSION_GEOMETRY_VERSION
            with open(cache_path, 'w', encoding='utf-8') as f:
                json.dump(cache, f, ensure_ascii=False, indent=2)
        except Exception as e:
            logger.warning(f"[META] Failed to record orientation_check into cache for {series_dir}: {e}")

    def _write_minimal_cache(self, series_dir, series_name, modality, sample_dcm=None, file_count=0):
        cache_path = os.path.join(series_dir, "dicom_metadata_cache.json")
        if os.path.exists(cache_path):
            logger.info(f"[MINIMAL_CACHE] Skipping minimal cache for {series_name}: cache already exists")
            return

        sample_tags = None
        try:
            if sample_dcm is not None:
                sample_tags = self._build_sample_tags(sample_dcm)
                if not sample_tags.get('Modality'):
                    sample_tags['Modality'] = modality
        except Exception as e:
            logger.warning(f"[MINIMAL_CACHE] Failed to build sample_tags for {series_name}: {e}")
            sample_tags = None

        payload = {
            'modality': modality,
            'records': [
                {
                    'SeriesFolder': series_name,
                    'TotalFilesInSeries': file_count,
                    'FilesReadForMetadata': 0,
                    'Modality': modality
                }
            ],
            'sample_tags': sample_tags
        }
        try:
            with open(cache_path, 'w', encoding='utf-8') as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
            logger.info(f"[MINIMAL_CACHE] Written minimal cache for {series_name}: file_count={file_count}, sample_tags={'present' if sample_tags else 'None'}")
        except Exception as e:
            logger.error(f"[MINIMAL_CACHE] Failed to write minimal cache for {series_name}: {e}")
            return
    
    def _is_dicom_file(self, filepath):
        """判断是否为DICOM文件"""
        lower_path = filepath.lower()
        if (
            lower_path.endswith(".json")
            or lower_path.endswith(".csv")
            or lower_path.endswith(".txt")
            or lower_path.endswith(".nii")
            or lower_path.endswith(".nii.gz")
            or lower_path.endswith(".npz")
            or lower_path.endswith(".png")
            or lower_path.endswith(".jpg")
            or lower_path.endswith(".jpeg")
            or lower_path.endswith(".bmp")
            or lower_path.endswith(".gif")
            or lower_path.endswith(".webp")
            or lower_path.endswith(".processing_lock")
            or lower_path.endswith(".processing_lock.dcm")
        ):
            return False
        try:
            with open(filepath, 'rb') as f:
                f.seek(128)
                dicm = f.read(4)
                if dicm == b'DICM':
                    return True
            
            pydicom.dcmread(filepath, force=True, stop_before_pixels=True)
            return True
        except:
            return False
    
    def _wait_for_files_stable(self, directory, timeout=10, interval=2.0):
        """等待目录中的文件大小稳定（不再增长）。

        P1 优化：C-STORE 回调是同步写入的，文件在回调返回时已落盘。
        将检查间隔从 0.5s/3次 放宽到 2.0s/1次，减少 os.walk 开销。
        对于大目录（数千个 DICOM），60 次 walk → 最多 5 次 walk。

        Args:
            directory: 要检查的目录
            timeout: 最大等待时间（秒）
            interval: 检查间隔（秒）
        """
        start_time = time.time()
        prev_sizes = {}
        stable_count = 0
        required_stable_checks = 1  # 只需要1次稳定即可（C-STORE 已同步写入）

        while time.time() - start_time < timeout:
            current_sizes = {}
            total_files = 0

            try:
                for root, dirs, files in os.walk(directory):
                    for file in files:
                        if file.endswith('.dcm'):
                            filepath = os.path.join(root, file)
                            try:
                                size = os.path.getsize(filepath)
                                current_sizes[filepath] = size
                                total_files += 1
                            except Exception:
                                pass
            except Exception as e:
                logger.warning(f"   ⚠️ Error checking file sizes: {e}")
                break

            if current_sizes == prev_sizes and total_files > 0:
                stable_count += 1
                if stable_count >= required_stable_checks:
                    logger.info(f"   ✅ File system stable: {total_files} files ready")
                    return
            else:
                stable_count = 0
                if total_files > 0:
                    logger.debug(f"   ⏳ File system changing: {total_files} files, waiting...")

            prev_sizes = current_sizes.copy()
            time.sleep(interval)

        logger.warning(f"   ⚠️ File system stability timeout after {timeout}s")

    def _sanitize_folder_name(self, name):
        """清理文件夹名称，移除或替换Windows和dcm2niix不兼容的字符"""
        if not name:
            return "Unknown"

        name = str(name)

        # 1. 替换Windows非法字符 (包括冒号:和方括号[])
        name = re.sub(r'[<>"/\\|?*:]', '_', name)
        name = re.sub(r'[\[\]]', '_', name)

        # 2. 替换可能导致dcm2niix问题的字符组合
        # 点+空格（如 "303. X Elbow" -> "303_X Elbow"）
        name = re.sub(r'\.\s+', '_', name)
        # 多个连续空格转为单个下划线
        name = re.sub(r'\s+', '_', name)
        # 多个连续点转为单个
        name = re.sub(r'\.+', '.', name)
        # 多个连续下划线转为单个
        name = re.sub(r'_+', '_', name)

        # 3. 移除首尾的特殊字符
        name = name.strip('. _')

        # 4. 长度限制
        if len(name) > 50:
            name = name[:50]

        # 5. 确保不以点开头或结尾（Windows问题）
        name = name.strip('.')

        return name if name else "Unknown"

    def _get_series_cmove_timeout(self, series: Dict) -> int:
        """根据 series 特征计算动态 C-MOVE 超时（秒）

        策略：
        - Localizer/Scout/Survey（<10 文件或关键词匹配）：60 秒
        - 标准序列（10-200 文件）：120 秒
        - 大序列（>200 文件或 3D/MRA/DWI 等）：240 秒
        - 绝对上限：300 秒（网络层硬限制）
        """
        desc = series.get('SeriesDescription', '').upper()
        instance_count = series.get('NumberOfSeriesRelatedInstances', 0)
        modality = series.get('Modality', '').upper()

        # 尝试解析文件数
        try:
            num_files = int(instance_count) if instance_count else 0
        except (ValueError, TypeError):
            num_files = 0

        # Localizer / Scout / Survey / Locator 快速超时
        localizer_keywords = ['LOCALIZER', 'SCOUT', 'SURVEY', 'LOC ', 'LOCATOR',
                              'TOPOGRAM', 'PLANNING', 'PLAN']
        if num_files > 0 and num_files < 10:
            return self._cmove_base_timeouts['localizer']
        if any(kw in desc for kw in localizer_keywords):
            return self._cmove_base_timeouts['localizer']

        # 大序列特征
        large_keywords = ['3D', 'MRA', 'CEMRA', 'DWI', 'DTI', 'DIFFUSION',
                          'WHOLE BODY', 'WHOLE-BODY', 'VIBE', 'LAVA', 'BRAVO',
                          'SPACE', 'CUBE', 'VOLUMETRIC', 'CINE']
        if num_files > 200 or any(kw in desc for kw in large_keywords):
            return self._cmove_base_timeouts['large']

        # 标准序列
        return self._cmove_base_timeouts['standard']

    def organize_dicom_files(self, extract_dir, organized_dir=None, output_format='nifti', min_series_files=None):
        """Serial organization acquires the same per-series budget as the pipeline."""
        return organize_dicom_files_impl(
            self, extract_dir, organized_dir, output_format, min_series_files=min_series_files,
            memory_slot=self._series_memory_slot,
        )

    def _series_memory_slot(self, series_path, output_format):
        try:
            sizing = run_cpu_bound(estimate_series_memory, series_path)
        except MemoryError:
            logger.error('[MEMORY] event=allocation_failed stage=series_sizing reason=runtime_memory_error')
            raise
        limit = get_cgroup_limit_gb()
        disk_backed = (output_format in ('nifti', 'npz') and sizing.ct_plane_gib is not None
                       and sizing.ct_plane_gib < sizing.peak_gib and large_workload(sizing.peak_gib, limit))
        return heavy_processing_slot(
            estimated_gb=sizing.ct_plane_gib if disk_backed else sizing.peak_gib,
            cancel_check=getattr(self, 'memory_cancel_check', None),
            stage='conversion_and_preview', series=sizing, disk_backed=disk_backed,
        ), disk_backed

    def _process_single_series(self, series_path, series_folder, output_format='nifti', min_series_files=None):
        """处理单个Series目录；转换和预览共享跨任务重内存槽位。"""
        slot, disk_backed = DICOMDownloadClient._series_memory_slot(self, series_path, output_format)
        with slot:
            return process_single_series_impl(
                self, series_path, series_folder, series_path,
                output_format=output_format, min_series_files=min_series_files,
                **({'disk_backed': True} if disk_backed else {}),
            )
    
    def convert_dicom_to_nifti(self, series_dir, series_name, dicom_files=None, sample_dcm=None, modality=None,
                              *, disk_backed=False):
        """将DICOM序列转换为NIfTI格式"""
        return convert_dicom_to_nifti_impl(self, series_dir, series_name, dicom_files=dicom_files,
                                         sample_dcm=sample_dcm, modality=modality, disk_backed=disk_backed)
    
    def _convert_to_npz(self, series_dir, series_name, dicom_files=None, sample_dcm=None, modality=None,
                        *, disk_backed=False):
        """将DICOM序列转换为NPZ格式，并按照要求规范化方向（CPU 密集，eventlet 下卸载到真实线程）"""
        return run_cpu_bound(convert_to_npz_impl, self, series_dir, series_name, dicom_files=dicom_files,
                             sample_dcm=sample_dcm, modality=modality, disk_backed=disk_backed)

    def _normalize_and_save_npz(self, nii_path, npz_path):
        """加载NIfTI，利用DICOM方向信息规范化并保存为NPZ（CPU 密集，eventlet 下卸载到真实线程）"""
        return run_cpu_bound(normalize_and_save_npz_impl, nii_path, npz_path)

    def _cache_metadata_for_series(self, series_dir, series_name, dicom_files, modality):
        """缓存DICOM元数据，避免删除后无法提取标签"""
        logger.info(f"[CACHE] _cache_metadata_for_series called: series={series_name}, modality={modality}, dicom_files_count={len(dicom_files) if dicom_files else 0}")
        try:
            if not dicom_files:
                logger.warning(f"[CACHE] Skipping cache for {series_name}: dicom_files is empty")
                return

            read_all = modality in ['DR', 'MG', 'DX', 'CR', 'RF']
            logger.info(f"[CACHE] Collecting metadata for {series_name}, read_all={read_all}")
            # CPU/IO 密集（read_all 时解析高分辨率像素），eventlet 下卸载到真实线程
            records = run_cpu_bound(
                self._collect_metadata_from_dicoms,
                dicom_files=dicom_files,
                series_folder=series_name,
                modality=modality,
                read_all=read_all
            )
            if str(modality).upper() == 'MR':
                try:
                    run_cpu_bound(attach_mr_index, records, dicom_files, series_dir)
                except Exception as exc:
                    for record in records:
                        record['mr_index_status'] = 'failed'
                    logger.warning('MR frame index failed: %s', type(exc).__name__)
            logger.info(f"[CACHE] _collect_metadata_from_dicoms returned {len(records)} records for {series_name}")
            if not records:
                logger.warning(f"[CACHE] records empty for {series_name}, creating fallback record")
                records = [
                    {
                        'SeriesFolder': series_name,
                        'TotalFilesInSeries': len(dicom_files),
                        'FilesReadForMetadata': 0,
                        'Modality': modality
                    }
                ]

            sample_tags = None
            try:
                logger.info(f"[CACHE] Reading sample DICOM for tags: {dicom_files[0]}")
                sample_dcm = pydicom.dcmread(dicom_files[0], force=True, stop_before_pixels=True)
                sample_tags = self._build_sample_tags(sample_dcm)
                if not sample_tags.get('Modality'):
                    sample_tags['Modality'] = modality
                logger.info(f"[CACHE] _build_sample_tags returned {len(sample_tags)} tags for {series_name}")
            except Exception as e:
                logger.warning(f"[CACHE] Failed to build sample_tags for {series_name}: {e}")
                sample_tags = None

            cache_path = os.path.join(series_dir, "dicom_metadata_cache.json")
            payload = {
                "modality": modality,
                "records": records,
                "sample_tags": sample_tags
            }
            with open(cache_path, 'w', encoding='utf-8') as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
            logger.info(f"[CACHE] Written cache for {series_name}: {len(records)} records, sample_tags={'present' if sample_tags else 'None'}")
        except Exception as e:
            logger.error(f"[CACHE] _cache_metadata_for_series failed for {series_name}: {e}")
            return

    def _collect_metadata_from_dicoms(self, dicom_files, series_folder, modality, read_all):
        """从DICOM文件提取元数据（不含质控字段）"""
        records = []
        try:
            if not dicom_files:
                logger.warning(f"[COLLECT] dicom_files empty for {series_folder}")
                return records

            current_keywords = self.get_keywords(modality)
            logger.info(f"[COLLECT] series={series_folder}, modality={modality}, keywords_count={len(current_keywords)}, read_all={read_all}")

            if read_all:
                for idx, dicom_file in enumerate(dicom_files):
                    try:
                        dcm = pydicom.dcmread(dicom_file, force=True, stop_before_pixels=True)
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
                        # 确保记录每张 2D 图像的 Rows/Columns 信息，供后续预览方向校正使用
                        try:
                            metadata['Rows'] = str(getattr(dcm, 'Rows', '') or '')
                            metadata['Columns'] = str(getattr(dcm, 'Columns', '') or '')
                        except Exception:
                            metadata['Rows'] = metadata.get('Rows', '')
                            metadata['Columns'] = metadata.get('Columns', '')
                        # P0: 修复 Carestream BPE 乱码
                        from src.core.metadata import repair_bodypart_examined
                        repair_bodypart_examined(metadata)
                        records.append(metadata)
                    except Exception:
                        continue
            else:
                sample_file = dicom_files[0]
                logger.info(f"[COLLECT] Reading sample file for {series_folder}: {sample_file}")
                dcm = pydicom.dcmread(sample_file, force=True)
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
                try:
                    metadata['Rows'] = str(getattr(dcm, 'Rows', '') or '')
                    metadata['Columns'] = str(getattr(dcm, 'Columns', '') or '')
                except Exception:
                    metadata['Rows'] = metadata.get('Rows', '')
                    metadata['Columns'] = metadata.get('Columns', '')
                if str(modality).upper() == 'MR':
                    metadata.update(representative_metadata(dcm))
                # P0: 修复 Carestream BPE 乱码
                from src.core.metadata import repair_bodypart_examined
                repair_bodypart_examined(metadata)
                records.append(metadata)
                logger.info(f"[COLLECT] Appended metadata record for {series_folder} with {len(metadata)} fields")
        except Exception as e:
            logger.error(f"[COLLECT] Exception in _collect_metadata_from_dicoms for {series_folder}: {e}")
            return []
        return records

    def _build_metadata_record_from_sample(self, series_folder, sample_dcm, total_files, modality):
        """用样本DICOM构建单条元数据记录。"""
        metadata = {
            'SeriesFolder': series_folder,
            'SampleFileName': getattr(sample_dcm, 'filename', '') or '',
            'TotalFilesInSeries': total_files,
            'FilesReadForMetadata': 1,
            'Modality': modality
        }
        current_keywords = self.get_keywords(modality)
        for keyword in current_keywords:
            try:
                value = getattr(sample_dcm, keyword, None)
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
        # P0: 修复 Carestream BPE 乱码
        from src.core.metadata import repair_bodypart_examined
        repair_bodypart_examined(metadata)
        return metadata

    def _get_series_sample_dicom(self, series_dir):
        """读取序列中的样本DICOM用于标签信息"""
        try:
            sample_tags = self._load_sample_tags_from_cache(series_dir)
            if isinstance(sample_tags, dict):
                modality = str(sample_tags.get('Modality') or '')
                sample_dcm = SimpleNamespace(**sample_tags)
                return sample_dcm, modality

            dicom_files = []
            for file in os.listdir(series_dir):
                if file.startswith('.'):
                    continue
                filepath = os.path.join(series_dir, file)
                if os.path.isfile(filepath) and self._is_dicom_file(filepath):
                    dicom_files.append(filepath)
            if not dicom_files:
                return None, ''
            dicom_files.sort()
            dcm = pydicom.dcmread(dicom_files[0], force=True)
            modality = getattr(dcm, 'Modality', '')
            return dcm, modality
        except Exception:
            return None, ''

    def _get_window_params(self, dcm):
        """获取窗宽窗位"""
        return get_window_params_impl(dcm)

    def _apply_windowing(self, image_2d, dcm):
        """应用窗宽窗位并归一化到0-255"""
        return apply_windowing_impl(image_2d, dcm)

    def _resize_with_aspect(self, img, aspect_ratio):
        """根据像素间距调整纵横比"""
        return resize_with_aspect_impl(img, aspect_ratio)

    def _normalize_2d_preview(self, img, target_size=896):
        """2D图像标准化到固定大小的方形画布"""
        return normalize_2d_preview_impl(img, target_size=target_size)

    def _generate_series_preview(self, series_dir, series_name, conversion_result, sample_dcm, modality):
        """为序列生成PNG预览图（CPU 密集，eventlet 下卸载到真实线程）"""
        options = {}
        if getattr(self, 'research_ct_capture', None) and (modality or '').upper() == 'CT':
            from src.research_export.ct_capture_bridge import record_preview

            options['on_ct_preview'] = lambda volume, preview: record_preview(self, volume, preview)
        return run_cpu_bound(
            generate_series_preview_impl,
            series_dir,
            series_name,
            conversion_result,
            sample_dcm,
            modality,
            self._sanitize_folder_name,
            **options,
        )
    
    def _convert_with_dcm2niix(self, series_dir, series_name):
        """使用dcm2niix工具转换"""
        return convert_with_dcm2niix_impl(self, series_dir, series_name)

    def _apply_rescale(self, pixel_data, dcm):
        """应用Rescale Slope/Intercept"""
        return apply_rescale_impl(pixel_data, dcm)

    def _apply_photometric(self, pixel_data, dcm):
        """处理Photometric Interpretation (MONOCHROME1/2)"""
        return apply_photometric_impl(pixel_data, dcm)

    def _build_affine_from_dicom(self, dcm, slice_spacing=1.0, slice_cosines=None):
        """基于DICOM方向信息构建NIfTI仿射矩阵 (RAS)"""
        return build_affine_from_dicom_impl(dcm, slice_spacing=slice_spacing, slice_cosines=slice_cosines)

    def _assess_image_quality(self, dcm):
        """基于直方图/对比度的简单质检，返回0/1"""
        return assess_image_quality_impl(dcm)

    def _assess_image_quality_from_array(self, pixel_data):
        """基于直方图/对比度的简单质检，返回0/1（输入为数组）"""
        return assess_image_quality_from_array_impl(pixel_data)

    def _assess_converted_file_quality(self, filepath, modality=None, dicom_metadata=None):
        """基于转换后的NPZ/NIfTI文件做质检，返回0/1

        Args:
            filepath: 文件路径
            modality: 模态代码 (CT, MR, DX, etc.)，可选
            dicom_metadata: 可选的 DICOM 元数据字典，用于方向错误检测
        """
        # CPU 密集（体数据加载），eventlet 下卸载到真实线程
        return run_cpu_bound(assess_converted_file_quality_impl, filepath, modality, dicom_metadata=dicom_metadata)

    def _assess_series_quality_converted(self, converted_files, modality=None, series_dir=None):
        """对转换后的序列做QC，<=200全量，>200中间±3抽样

        Args:
            converted_files: 转换后的文件路径列表
            modality: 模态代码 (CT, MR, DX, etc.)，可选
            series_dir: 序列目录路径，用于检测NIfTI方向错误
        """
        # CPU 密集（体数据加载），eventlet 下卸载到真实线程
        return run_cpu_bound(assess_series_quality_converted_impl, converted_files, modality, series_dir)

    def _get_converted_files(self, series_path):
        """获取转换后的NPZ/NIfTI文件列表，优先NPZ"""
        try:
            files = [f for f in os.listdir(series_path) if not is_overlay_output(f)]
            npz_files = sorted(f for f in files if f.endswith('.npz'))
            if npz_files:
                return [os.path.join(series_path, f) for f in npz_files], 'npz'

            nifti_files = sorted(f for f in files if f.endswith(('.nii.gz', '.nii')))
            if nifti_files:
                return [os.path.join(series_path, f) for f in nifti_files], 'nifti'

            return [], None
        except Exception:
            return [], None

    def _assess_series_quality(self, dicom_files):
        """对序列做QC，<=200全量，>200中间±3抽样"""
        return assess_series_quality_impl(dicom_files, pydicom.dcmread)


    def _convert_with_python_libs(self, series_dir, series_name):
        """使用Python库转换DICOM到NIfTI（CPU 密集，eventlet 下卸载到真实线程）"""
        return run_cpu_bound(convert_with_python_libs_impl, self, series_dir, series_name)
    
    def extract_dicom_metadata(self, organized_dir, output_excel=None):
        # 元数据阶段包含转换后 QC；与转换/预览共用跨任务重内存槽位。
        with heavy_processing_slot(
            estimated_gb=run_cpu_bound(estimate_workflow_memory_gb, organized_dir, bytes_per_voxel=4.0),
            cancel_check=getattr(self, 'memory_cancel_check', None),
            stage='metadata_and_qc',
        ):
            return extract_dicom_metadata_impl(
                organized_dir=organized_dir,
                output_excel=output_excel,
                get_keywords=self.get_keywords,
                get_converted_files=self._get_converted_files,
                assess_converted_file_quality=self._assess_converted_file_quality,
                assess_series_quality_converted=self._assess_series_quality_converted,
                include_series=getattr(self, '_upload_metadata_series', None),
                append_mr_cleaned_sheet=self._append_mr_cleaned_sheet
            )

    def _append_mr_cleaned_sheet(self, df: pd.DataFrame, output_excel: str) -> None:
        """对 MR 记录做治理/规范化，并写回到同一个 Excel 的 MR_Cleaned sheet。"""
        try:
            if df is None or df.empty or 'Modality' not in df.columns:
                return

            mr_df = df[df['Modality'].astype(str).str.upper() == 'MR'].copy()
            if mr_df.empty:
                return

            print(f"\n🔬 MR_clean: processing {len(mr_df)} MR records...")

            from src.core.mr_clean import process_mri_dataframe, build_v2_dataframe

            # forward optional progress callback
            try:
                cleaned_df = process_mri_dataframe(mr_df, progress_callback=self.progress_callback)
            except TypeError:
                # fallback for older MR_clean signature
                cleaned_df = process_mri_dataframe(mr_df)

            with pd.ExcelWriter(
                output_excel,
                engine='openpyxl',
                mode='a',
                if_sheet_exists='replace',
            ) as writer:
                cleaned_df.drop(columns=['mr_semantics_v2'], errors='ignore').to_excel(writer, sheet_name='MR_Cleaned', index=False)
                build_v2_dataframe(cleaned_df).to_excel(writer, sheet_name='MR_Cleaned_v2', index=False)

            print("✅ MR_clean: MR_Cleaned sheet written.")
        except Exception as e:
            print(f"⚠️  MR_clean skipped/failed: {e}")

    def rename_mr_series_folders(self, organized_dir, excel_path):
        """
        对 MR 序列目录进行重命名，使用 MR_clean 生成的标准化名称。
        新名称格式: {SeriesNumber:03d}_{StandardizedName}

        Args:
            organized_dir: organized 目录路径
            excel_path: metadata Excel 路径

        Returns:
            dict: 旧名称到新名称的映射字典，失败时返回空 dict
        """
        import pandas as pd
        from src.core.mr_clean import process_mri_dataframe, generate_standardized_name, build_v2_dataframe

        applied = {}
        try:
            if not os.path.isfile(excel_path):
                logger.warning("[MR_RENAME] Excel not found, skipping rename")
                return {}

            # 读取 metadata
            df = run_cpu_bound(pd.read_excel, excel_path, sheet_name='DICOM_Metadata')
            if df.empty or 'Modality' not in df.columns:
                return {}

            mr_df = df[df['Modality'].astype(str).str.upper() == 'MR'].copy()
            if mr_df.empty:
                logger.info("[MR_RENAME] No MR series found, skipping rename")
                return {}

            logger.info(f"[MR_RENAME] Processing {len(mr_df)} MR series for rename...")

            # 运行 MR_clean 获取分类结果
            try:
                cleaned_df = process_mri_dataframe(mr_df, progress_callback=self.progress_callback)
            except TypeError:
                cleaned_df = process_mri_dataframe(mr_df)

            # 生成标准化名称
            cleaned_df['standardizedName'] = cleaned_df.apply(generate_standardized_name, axis=1)

            # 建立旧名称到新名称的映射
            rename_map = {}
            reserved = {name.casefold() for name in os.listdir(organized_dir)}
            for _, row in cleaned_df.iterrows():
                old_folder = str(row.get('SeriesFolder', '')).strip()
                series_num = row.get('SeriesNumber', '')
                std_name = str(row.get('standardizedName', 'UNKNOWN')).strip()

                if not old_folder or old_folder in rename_map:
                    continue

                # SeriesNumber 格式化
                try:
                    num_str = f"{int(float(series_num)):03d}"
                except (ValueError, TypeError):
                    num_str = str(series_num).zfill(3) if series_num else '000'

                new_folder = f"{num_str}_{std_name}"
                if new_folder == old_folder:
                    continue
                # 避免重复名称
                base_new = new_folder
                counter = 1
                while new_folder.casefold() in reserved:
                    new_folder = f"{base_new}_{counter}"
                    counter += 1
                reserved.add(new_folder.casefold())
                rename_map[old_folder] = new_folder

            if not rename_map:
                logger.info("[MR_RENAME] No folders need renaming")
                return {}

            # 执行重命名
            for old_name, new_name in rename_map.items():
                old_path = os.path.join(organized_dir, old_name)
                new_path = os.path.join(organized_dir, new_name)

                if not os.path.isdir(old_path):
                    logger.warning(f"[MR_RENAME] Source folder not found: {old_path}")
                    continue

                if os.path.exists(new_path):
                    logger.warning(f"[MR_RENAME] Target already exists, skipping: {new_path}")
                    continue

                try:
                    os.rename(old_path, new_path)
                    applied[old_name] = new_name
                    logger.info(f"[MR_RENAME] Renamed: {old_name} -> {new_name}")
                except Exception as e:
                    logger.error(f"[MR_RENAME] Failed to rename {old_name}: {e}")

            # 原始表和两个清洗表都同步新目录，避免证据/索引指向旧路径。
            if applied:
                df['SeriesFolder'] = df['SeriesFolder'].astype(str).replace(applied)
                cleaned_df['SeriesFolder'] = cleaned_df['SeriesFolder'].astype(str).replace(applied)

                def write_index():
                    with pd.ExcelWriter(excel_path, engine='openpyxl', mode='a', if_sheet_exists='replace') as writer:
                        df.to_excel(writer, sheet_name='DICOM_Metadata', index=False)
                        cleaned_df.drop(columns=['mr_semantics_v2'], errors='ignore').to_excel(
                            writer, sheet_name='MR_Cleaned', index=False)
                        build_v2_dataframe(cleaned_df).to_excel(
                            writer, sheet_name='MR_Cleaned_v2', index=False)

                run_cpu_bound(write_index)
                logger.info(f"[MR_RENAME] Updated Excel with {len(applied)} renamed folders")
        except Exception as e:
            logger.error(f"[MR_RENAME] MR series rename failed: {e}")
        return applied

    def process_upload_workflow(self, zip_path, base_output_dir, options=None):
        """上传ZIP流程：extract -> organize -> convert -> metadata。"""
        options = options or {}
        if options.get('research_volumes') is True and (not options.get('auto_organize', True)
                or options.get('output_format', 'nifti') not in ('nifti', 'npz')):
            return {'success': False, 'error': 'Research uploads require organized NIfTI or NPZ volumes'}

        os.makedirs(base_output_dir, exist_ok=True)

        extract_target = os.path.join(base_output_dir, 'extracted')
        fresh_upload = os.path.isfile(zip_path) and not os.path.lexists(extract_target)
        extract_dir = self.extract_zip(zip_path, extract_target)
        if not extract_dir:
            return {
                'success': False,
                'error': 'Failed to extract zip',
                'extract_dir': None
            }

        organized_dir = extract_dir
        series_info = {}
        excel_file = None

        self.research_volumes = options.get('research_volumes') is True
        self.upload_exclude_derived = options.get('exclude_derived', True)
        keywords = options.get('derived_keywords')
        self.upload_derived_keywords = keywords if isinstance(keywords, list) and keywords else None
        if options.get('auto_organize', True):
            organized_dir, series_info = self.organize_dicom_files(
                extract_dir,
                output_format=options.get('output_format', 'nifti')
            )
            if self.research_volumes and fresh_upload and extract_dir == extract_target:
                # The uploaded ZIP has its own extraction directory. Excluded
                # folders must not remain available to later metadata scans.
                def purge_excluded():
                    with os.scandir(extract_dir) as folders:
                        for entry in folders:
                            if entry.is_dir(follow_symlinks=False) and entry.name not in series_info:
                                shutil.rmtree(entry.path)
                run_cpu_bound(purge_excluded)

        results = {
            'success': False,
            'extract_dir': extract_dir,
            'organized_dir': organized_dir,
            'excel_file': excel_file,
            'series_info': series_info,
            'series_count': len(series_info)
        }
        if options.get('auto_organize', True) and not _accept_series_results(results, series_info):
            return results

        if options.get('auto_metadata', True):
            try:
                self._upload_metadata_series = set(series_info) if options.get('auto_organize', True) else None
                results['excel_file'] = self.extract_dicom_metadata(organized_dir)
            except Exception as exc:
                logger.warning("Optional upload metadata extraction failed: %s", exc)
            finally:
                self._upload_metadata_series = None
            if not results['excel_file']:
                results['metadata_warning'] = 'metadata extraction failed or timed out'
        results['success'] = True
        return results

    def process_complete_workflow(self, accession_number, base_output_dir="./downloads",
                                auto_extract=True, auto_organize=True, auto_metadata=True,
                                keep_zip=True, keep_extracted=False, output_format='nifti',
                                parallel_pipeline=True, modality_filter=None, min_series_files=None,
                                exclude_derived=True, derived_keywords=None, series_metadata=None, *,
                                allow_partial_retrieval=True):
        """完整的工作流程：下载 -> 整理 -> 转换 -> 提取元数据

        Args:
            accession_number: 检查号
            base_output_dir: 基础输出目录
            auto_extract: 自动解压（兼容性参数）
            auto_organize: 自动整理文件
            auto_metadata: 自动提取元数据
            keep_zip: 保留ZIP文件（兼容性参数）
            keep_extracted: 保留解压后的原始文件
            output_format: 输出格式（'nifti' 或 'npz'）
            parallel_pipeline: 是否使用并行流水线
            modality_filter: 可选，模态过滤（如 'MR', 'CT'，支持逗号分隔多个）
            min_series_files: 可选，最小序列文件数，少于该值的序列将被跳过
            exclude_derived: 是否排除衍生序列，默认True

            series_metadata: Web 预查询已成功完成的本次取图清单
        """
        logger.info(f"\n{'='*80}")
        logger.info(f"🚀 Starting full DICOM processing workflow")
        logger.info(f"📋 AccessionNumber: {accession_number}")
        if modality_filter:
            logger.info(f"🔍 Modality filter: {modality_filter}")
        if min_series_files:
            logger.info(f"📊 Min series files: {min_series_files}")
        if exclude_derived:
            logger.info(f"🚫 Exclude derived series: enabled")
        logger.info(f"{'='*80}")

        # 确保输出目录存在
        os.makedirs(base_output_dir, exist_ok=True)

        # 步骤1: 下载DICOM文件
        logger.info(f"\n📥 Step 1: Download DICOM files")

        download_dir_holder = {'path': None}
        # allow configuring pending-series limit to apply backpressure when conversion is slow
        try:
            max_pending = int(os.getenv('MAX_PENDING_SERIES', '4'))
            if max_pending <= 0:
                max_pending = 4
        except Exception:
            max_pending = 4
        series_queue = Queue(maxsize=max_pending)
        series_info = {}
        series_lock = threading.Lock()
        download_done = threading.Event()
        stopped = threading.Event()
        cancel = getattr(self, 'memory_cancel_check', None)
        pipeline_errors = []

        def _failure(reason):
            # Workers have joined. Purge only directories created by this retrieval.
            folders = getattr(self, '_retrieved_folders', {})
            for folder in folders:
                if os.path.isdir(folder):
                    run_cpu_bound(shutil.rmtree, folder)
            failure = {'success': False, 'error': reason, 'accession_number': accession_number}
            if hasattr(self, 'download_stats'):
                failure['retrieval'] = self.download_stats.get_summary()
                if self.download_stats.errors:
                    failure['retrieval_errors'] = self.download_stats.errors
            return failure

        def _stopping():
            return stopped.is_set() or bool(cancel and cancel())

        # P2: 队列看门狗，防止死锁
        watchdog = QueueWatchdog(series_queue, timeout=300.0)

        def _on_series_downloaded(series_dir, series_meta):
            series_folder = os.path.basename(series_dir)
            while not _stopping():
                try:
                    series_queue.put((series_dir, series_folder), timeout=0.5)
                    watchdog.update_activity()
                    return
                except Full:
                    continue
            raise InterruptedError('Series pipeline stopped')

        def _download_worker():
            try:
                download_path = self.download_study(
                    accession_number,
                    base_output_dir,
                    on_series_downloaded=_on_series_downloaded,
                    modality_filter=modality_filter,
                    min_series_files=min_series_files,
                    exclude_derived=exclude_derived,
                    derived_keywords=derived_keywords, series_metadata=series_metadata,
                    allow_partial_retrieval=allow_partial_retrieval,
                )
                download_dir_holder['path'] = download_path
            except Exception as e:
                # 必须记录：线程内未捕获异常默认只写 stderr（Windows 服务下不可见），
                # 历史上曾因此出现"任务秒败、无任何错误日志"的隐形崩溃
                logger.error(f"❌ Download worker crashed: {e}", exc_info=True)
                download_dir_holder['path'] = None
            finally:
                download_done.set()

        # organize worker: multiple workers supported to convert concurrently
        try:
            num_converters = int(os.getenv('NUM_CONVERTERS', '2'))
            if num_converters <= 0:
                num_converters = 2
        except Exception:
            num_converters = 2

        def _organize_worker(fmt):
            watchdog.update_activity()  # P2: 更新看门狗活动
            while not _stopping():
                try:
                    item = series_queue.get(timeout=0.25)
                except Empty:
                    if download_done.is_set() and series_queue.empty():
                        break
                    continue
                series_dir, series_folder = item

                # 直接处理单个 series。
                # 不再使用"超时线程"包装：Thread.join(timeout) 无法杀死超时线程，
                # 被抛弃的线程会永久滞留在后台，是线程泄漏的主要来源。
                # dcm2niix 子进程自身已有超时+强杀机制（_run_subprocess_with_timeout），
                # 无需再叠加一层线程级超时。
                info = None
                err = None
                try:
                    info = self._process_single_series(
                        series_dir, series_folder, fmt,
                        min_series_files=min_series_files
                    )
                except (IncompleteSeries, MemoryError, InterruptedError) as e:
                    pipeline_errors.append(str(e) or type(e).__name__)
                    stopped.set()
                    series_queue.task_done()
                    return
                except Exception as e:
                    err = e

                # A partial NIfTI can exist after failed verification. Its mere
                # existence must never clear an error or approve the series.
                if err:
                    info = {'path': series_dir, 'conversion_error': str(err) or type(err).__name__}

                if info:
                    with series_lock:
                        series_info[series_folder] = info
                if err:
                    logger.warning(f"⚠️  Series organize failed: {series_folder}: {err}")

                watchdog.update_activity()  # P2: 更新看门狗活动
                series_queue.task_done()

        if parallel_pipeline and auto_organize:
            # P0: 原地处理 - 不再创建 organized 子目录
            # P2: 启动看门狗
            watchdog.start()
            try:
                # Each workflow owns its task client. Propagate local failures
                # to both C-MOVE and other workers waiting at the memory gate.
                self.memory_cancel_check = _stopping
                download_thread = threading.Thread(target=_download_worker, daemon=True)
                # spawn multiple organizers
                organizer_threads = []
                for _ in range(num_converters):
                    t = threading.Thread(target=_organize_worker, args=(output_format,), daemon=True)
                    t.start()
                    organizer_threads.append(t)

                download_thread.start()

                # 等待下载完成
                download_thread.join()
                # download_done and an empty queue jointly mark end of input.
                # Never publish a partial snapshot while a worker is still writing.
                for t in organizer_threads:
                    t.join()
                if _stopping() or series_queue.unfinished_tasks:
                    reason = pipeline_errors[0] if pipeline_errors else 'Series pipeline cancelled or incomplete'
                    logger.error('Workflow stopped before delivery: %s', reason)
                    return _failure(reason)
            finally:
                # P2: 停止看门狗（确保异常时也能停止，避免线程泄漏）
                self.memory_cancel_check = cancel
                watchdog.stop()

            download_dir = download_dir_holder['path']
        else:
            download_dir = self.download_study(
                accession_number,
                base_output_dir,
                modality_filter=modality_filter,
                min_series_files=min_series_files,
                exclude_derived=exclude_derived,
                derived_keywords=derived_keywords, series_metadata=series_metadata,
                allow_partial_retrieval=allow_partial_retrieval,
            )

        if not download_dir or _stopping():
            return _failure(getattr(self, '_retrieval_error', None) or 'PACS retrieval incomplete')

        results = {
            'accession_number': accession_number,
            'zip_file': download_dir,  # 保持接口兼容性
            'extract_dir': download_dir,  # 保持接口兼容性
            'success': False
        }

        if hasattr(self, 'download_stats'):
            results['retrieval'] = self.download_stats.get_summary()
            if self.download_stats.errors:
                results['retrieval_errors'] = self.download_stats.errors

        if auto_organize:
            # 步骤2: 整理DICOM文件
            logger.info(f"\n📁 Step 2: Organize DICOM files by series (format: {output_format})")
            # P0: 原地处理 - organized_dir 就是 download_dir
            organized_dir = download_dir
            if parallel_pipeline:
                # 使用流水线整理结果 - 原地处理，文件已经在正确的位置
                results['organized_dir'] = organized_dir
                results['series_info'] = series_info
            else:
                # 等待文件系统稳定（确保所有下载的文件已完全写入磁盘）
                logger.info("   ⏳ Waiting for file system to stabilize...")
                time.sleep(0.5)
                # 检查下载目录中的文件状态
                self._wait_for_files_stable(download_dir)
                try:
                    _, series_info = self.organize_dicom_files(
                        download_dir, output_format=output_format, min_series_files=min_series_files)
                except IncompleteSeries as exc:
                    return _failure(str(exc))
                results['organized_dir'] = organized_dir
                results['series_info'] = series_info

            # D24 allows named conversion errors. Missing callbacks, vanished
            # directories or fewer inputs than verified are retrieval failures.
            retrieved = getattr(self, '_retrieved_folders', {})
            expected = {os.path.basename(folder): n for folder, n in retrieved.items()}
            if expected and (set(series_info) != set(expected) or any(
                    not series_info[key].get('conversion_error') and series_info[key].get('file_count') != n
                    for key, n in expected.items())):
                return _failure('PACS retrieval incomplete during organization')
            if not _accept_series_results(results, series_info):
                return results

            if auto_metadata:
                # 步骤3: 提取元数据 (独立线程)
                logger.info(f"\n📊 Step 3: Extract DICOM metadata")
                excel_name = f"dicom_metadata_{accession_number}.xlsx"
                excel_path = os.path.join(organized_dir, excel_name)

                excel_holder = {'path': None}

                def _metadata_worker():
                    try:
                        excel_holder['path'] = self.extract_dicom_metadata(organized_dir, output_excel=excel_path)
                    except MemoryError:
                        excel_holder['memory_error'] = True
                    except Exception as e:
                        logger.error(f"❌ Metadata extraction error: {e}")
                        import traceback
                        logger.error(f"Traceback: {traceback.format_exc()}")
                        excel_holder['path'] = None

                metadata_thread = threading.Thread(target=_metadata_worker, daemon=True)
                metadata_thread.start()
                # 带超时等待：元数据提取卡死时不能永久占用任务 worker。
                # 超大老序列（数千层）在慢盘上 QC 单序列可达数分钟，600s 不够，
                # 可通过 METADATA_TIMEOUT_SEC 调整
                try:
                    metadata_timeout = int(os.getenv('METADATA_TIMEOUT_SEC', '1800'))
                except ValueError:
                    metadata_timeout = 1800
                _safe_thread_join(metadata_thread, timeout=metadata_timeout)
                if metadata_thread.is_alive():
                    logger.error(
                        f"❌ Metadata extraction timed out after {metadata_timeout}s, "
                        "continuing without metadata (background thread will be abandoned)"
                    )
                    excel_holder['path'] = None

                excel_file = excel_holder['path']
                if excel_file:
                    results['excel_file'] = excel_file
                else:
                    logger.warning("⚠️  Metadata extraction failed, previous steps completed")

                # 元数据（Excel）是可选产物：下载/整理/转换已全部成功即视为任务成功。
                # 历史上此处 success 依赖 excel_file，metadata 超时会把一个完全
                # 下载成功的任务误判为 "Unknown error during process"（2026-09-17，
                # 193 上多个 2019 年老 CT 因此失败）
                results['success'] = True
                if not excel_file:
                    results['metadata_warning'] = ('metadata/QC memory budget or allocation failed'
                                                   if excel_holder.get('memory_error')
                                                   else 'metadata extraction failed or timed out')

        elif getattr(self, '_retrieved_folders', None):
            # Explicit raw mode still needs an allowlist for Web packaging.
            results['organized_dir'] = download_dir
            results['series_info'] = {
                os.path.basename(folder): {'path': folder, 'file_count': count}
                for folder, count in self._retrieved_folders.items()
            }

        # Reaching here means download and any requested conversion succeeded.
        # Optional metadata, or disabled organizing for raw-DICOM retrieval,
        # must not leave a fully downloaded study in the default failed state.
        results['success'] = True

        # 打印最终结果
        logger.info(f"\n{'='*80}")
        if results['success']:
            logger.info(f"🎉 Workflow completed!")
            logger.info(f"📁 Organized directory: {results.get('organized_dir', 'N/A')}")
            logger.info(f"📄 Excel file: {results.get('excel_file', 'N/A')}")
            logger.info(f"📊 Series count: {len(results.get('series_info', {}))}")
        else:
            logger.warning(f"⚠️  Workflow partially completed")
        logger.info(f"{'='*80}")

        return results


def main():
    """主函数 - 演示完整工作流程"""
    print("🏥 Unified DICOM download and processing system")
    print("📡 Direct PACS server connection")
    
    # 创建客户端
    client = DICOMDownloadClient()
    
    # 检查PACS状态
    if not client.check_status():
        print("❌ PACS unavailable, exiting")
        return
    
    # 虚拟登录（保持接口兼容性）
    client.login("admin", "admin123")
    
    try:
        # 执行完整工作流程
        accession_number = "Z25043000836"  # 示例AccessionNumber
        
        results = client.process_complete_workflow(
            accession_number=accession_number,
            base_output_dir="./dicom_processed",
            auto_extract=True,  # 保持兼容性参数
            auto_organize=True,
            auto_metadata=True,
            keep_zip=False,     # 保持兼容性参数
            keep_extracted=False,
            output_format='nifti'  # 可选 'nifti' 或 'npz'
        )
        
        if results and results['success']:
            print(f"\n🎊 Processing complete! See the following files:")
            if 'excel_file' in results:
                print(f"   📄 Metadata Excel: {results['excel_file']}")
            if 'organized_dir' in results:
                print(f"   📁 Organized directory: {results['organized_dir']}")
        else:
            print(f"\n❌ Processing not fully successful")
    
    finally:
        # 虚拟登出
        client.logout()


if __name__ == "__main__":
    main()

