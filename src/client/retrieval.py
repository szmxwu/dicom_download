"""DICOM retrieval checks. Only one C-MOVE may own the Storage SCP at a time."""
import logging
import os
import re
import shutil
import threading
from dataclasses import dataclass, field

from pydicom.dataset import Dataset
from pydicom.uid import MRImageStorage, SecondaryCaptureImageStorage
from pynetdicom.sop_class import (
    PatientRootQueryRetrieveInformationModelFind as PatientFind,
    PatientRootQueryRetrieveInformationModelMove as PatientMove,
    StudyRootQueryRetrieveInformationModelFind as StudyFind,
)

from src.core.constants import is_derived_series
from src.core.series_filter import VolumeEvidence, instance_exclusion, is_packed_volume
from src.utils.offload import run_cpu_bound

logger = logging.getLogger('DICOMApp')

# Avoid turning a broken server or a long CT into thousands of IMAGE requests.
MAX_REPAIR_PER_SERIES = 16
MAX_REPAIR_PER_DOWNLOAD = 64


class RetrievalError(RuntimeError):
    """Safe to include in task diagnostics. Never include identifiers or free text from PACS."""


class RepairableMoveError(RetrievalError):
    """Only transfer failures and incomplete counts can justify an IMAGE retry."""


class EmptyCC00(RepairableMoveError):
    """An explicit vendor failure without a reported successful sub-operation."""


class _UnsupportedIndex(RetrievalError):
    """An archive did not supply the optional attributes needed for cross-checking."""


def uid(value):
    value = str(value or '').strip()
    if len(value) > 64 or not re.fullmatch(r'[0-9]+(?:\.[0-9]+)*', value):
        raise RetrievalError('missing or malformed UID')
    return value


def find_matches(assoc, query, required, model=StudyFind):
    """Consume through terminal success. A truncated list is never a plan."""
    level = query.QueryRetrieveLevel
    complete = False
    for status, match in assoc.send_c_find(query, model):
        code = getattr(status, 'Status', None)
        if complete or code is None:
            raise RetrievalError(f'C-FIND {level} invalid response')
        if code == 0:
            complete = True
        elif code in (0xFF00, 0xFF01):
            uid(getattr(match, required, None))
            for key in ('StudyInstanceUID', 'SeriesInstanceUID'):
                parent = getattr(query, key, None)
                if parent and hasattr(match, key) and uid(getattr(match, key)) != parent:
                    raise RetrievalError(f'C-FIND {level} parent mismatch')
            yield match
        else:
            raise RetrievalError(f'C-FIND {level} 0x{code:04X}')
    if not complete:
        raise RetrievalError(f'C-FIND {level} missing final response')


def move_identifier(series, sop=None, patient_id=None):
    ds = Dataset()
    ds.QueryRetrieveLevel = 'IMAGE' if sop else 'SERIES'
    ds.StudyInstanceUID = uid(series['StudyInstanceUID'])
    ds.SeriesInstanceUID = uid(series['SeriesInstanceUID'])
    if sop:
        ds.SOPInstanceUID = uid(sop)
    if patient_id:
        ds.PatientID = patient_id
    return ds


def instance_index(assoc, series):
    query = move_identifier(series)
    query.QueryRetrieveLevel = 'IMAGE'
    query.SOPInstanceUID = ''
    expected = {uid(match.SOPInstanceUID) for match in find_matches(assoc, query, 'SOPInstanceUID')}
    count = series.get('NumberOfSeriesRelatedInstances') or 0
    if not expected or (count > 0 and len(expected) != count):
        raise RetrievalError(f'C-FIND IMAGE index inconsistent (series={count}, image={len(expected)})')
    return expected


def patient_key(series):
    """Only an unambiguous, single default-repertoire key from this study."""
    value = series.get('PatientID')
    return value if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_.-]{1,64}', value) else None


def _repair_index(assoc, series, patient_id=None):
    query = move_identifier(series, patient_id=patient_id)
    query.QueryRetrieveLevel = 'IMAGE'
    query.SOPInstanceUID = query.SOPClassUID = query.ImageType = ''
    query.SeriesDescription = query.Modality = ''
    model = PatientFind if patient_id else StudyFind
    records = {}
    for match in find_matches(assoc, query, 'SOPInstanceUID', model):
        sop = uid(match.SOPInstanceUID)
        if sop in records or len(records) >= MAX_REPAIR_PER_SERIES:
            raise RetrievalError('C-FIND ambiguous IMAGE index')
        if (not all(name in match for name in ('StudyInstanceUID', 'SeriesInstanceUID'))
                or (patient_id and 'PatientID' not in match)):
            # Consume the final response before considering a simpler query.
            records[sop] = None
            continue
        if patient_id and match.PatientID != patient_id:
            raise RetrievalError('C-FIND conflicting IMAGE identity')
        image_type = getattr(match, 'ImageType', None)
        fields = () if isinstance(image_type, str) else tuple(str(x).strip().upper() for x in image_type or ())
        records[sop] = (str(getattr(match, 'SOPClassUID', '')), str(getattr(match, 'Modality', '')),
                        str(getattr(match, 'SeriesDescription', '')), fields)
    if any(record is None for record in records.values()):
        raise _UnsupportedIndex('C-FIND incomplete IMAGE identity')
    return records


def repair_plan(assoc, series, count, receiver):
    """Cross-check the same small SOP set under both negotiated hierarchies.

    Optional metadata can only narrow requests for unambiguous policy exclusions.
    No inference from status code, series order, SOP class or file count alone.
    """
    patient_id = patient_key(series)
    accepted = {cx.abstract_syntax for cx in getattr(assoc, 'accepted_contexts', ()) if cx.as_scu}
    if not patient_id or PatientFind not in accepted:
        return instance_index(assoc, series), set(), None
    try:
        study = _repair_index(assoc, series)
        patient = _repair_index(assoc, series, patient_id)
    except _UnsupportedIndex:
        return instance_index(assoc, series), set(), None
    if len(study) != count or study.keys() != patient.keys():
        raise RetrievalError('C-FIND IMAGE index disagreement')
    excluded = set()
    if (receiver.exclude_derived and series.get('Modality') == 'MR'
            and series.get('SeriesDescription') not in (None, '', 'Unknown')):
        for sop, (kind, modality, desc, fields) in study.items():
            if (study[sop] == patient[sop] and kind in (MRImageStorage, SecondaryCaptureImageStorage)
                    and modality == 'MR' and desc == series['SeriesDescription']
                    and len(fields) >= 4 and fields[:2] == ('DERIVED', 'SECONDARY')
                    and fields[-1]
                    and is_derived_series(desc, fields, keywords=receiver.keywords,
                                          modality=modality) == (True, 'ImageType=DERIVED')):
                excluded.add(sop)
    # A complete indexed exclusion remains valid (e.g. an inaccessible reformat).
    # Never bypass a required MR plane in a partially eligible research series.
    if receiver.research and excluded != set(study):
        excluded = {sop for sop in excluded if study[sop][0] == SecondaryCaptureImageStorage}
    return set(study), excluded, patient_id if PatientMove in accepted else None


def move_final(responses):
    """Return completed sub-operations if reported. Older PACS sometimes omit counters."""
    final = None
    for status, identifier in responses:
        code = getattr(status, 'Status', None)
        if code is None or final is not None:
            raise RetrievalError('C-MOVE invalid response')
        if code == 0xFF00:
            continue
        final = status
        # Failure responses can omit counters. Preserve "not reported" in
        # diagnostics, without treating absent counters as proof of zero.
        completed, failed, warning, remaining = (
            int(value) if (value := getattr(status, f'NumberOf{kind}Suboperations', None)) is not None else None
            for kind in ('Completed', 'Failed', 'Warning', 'Remaining')
        )
        failed_list = getattr(identifier, 'FailedSOPInstanceUIDList', None)
        if code or failed or warning or remaining or failed_list:
            error = RepairableMoveError if code in (0, 0xB000) or 0xC000 <= code <= 0xCFFF else RetrievalError
            if code == 0xCC00 and not completed and not warning and not remaining:
                error = EmptyCC00
            # A single UID is str-like. Never log the list or vendor free text.
            count = (1 if isinstance(failed_list, str) else len(failed_list)) if failed_list else 0
            raise error(
                f'C-MOVE 0x{code:04X} completed={completed} failed={failed} warning={warning} remaining={remaining} '
                f'failed_list={bool(failed_list)} failed_sops={count} '
                f'error_comment={bool(getattr(status, "ErrorComment", None))} '
                f'offending_element={bool(getattr(status, "OffendingElement", None))}')
    if final is None:
        raise RetrievalError('C-MOVE missing final response')
    return getattr(final, 'NumberOfCompletedSuboperations', None)


def _save(dataset, path, check_space, critical_gb):
    if check_space and shutil.disk_usage(os.path.dirname(path)).free < critical_gb * 1024**3:
        raise OSError(28, 'Disk nearly full')
    if getattr(dataset, 'preamble', None) is None:
        dataset.preamble = bytes(128)
    dataset.save_as(path)
    size = os.path.getsize(path)
    if size <= 132:
        raise RetrievalError('invalid DICOM file size')
    return size


@dataclass
class Received:
    """One attempt only. Policy exclusions count toward transport, never conversion."""
    folder: str
    stored: set = field(default_factory=set)
    filtered: set = field(default_factory=set)
    filter_reasons: dict = field(default_factory=dict)
    index_excluded: set = field(default_factory=set)
    patient_root_instances: int = 0
    duplicates: int = 0
    errors: int = 0
    size: int = 0
    evidence: VolumeEvidence = field(default_factory=VolumeEvidence)
    exclusion: str = ''
    packed_volume: bool = False
    check_ct_grid: bool = False
    ct_count_discrepancy: tuple | None = None

    def verify(self, expected, index=None):
        seen = self.stored | self.filtered | self.index_excluded
        if self.index_excluded.intersection(self.stored | self.filtered):
            raise RetrievalError('conflicting indexed exclusion')
        if self.errors or not seen or len(seen) != expected or (index is not None and seen != index):
            error = RetrievalError if self.errors else RepairableMoveError
            raise error(f'instance mismatch expected={expected} stored={len(self.stored)} '
                        f'filtered={len(self.filtered)} duplicates={self.duplicates} errors={self.errors}')


class StoreReceiver:
    """Accept only the active Study/Series and, for repair, the requested SOP."""
    def __init__(self, critical_gb, exclude_derived, keywords, *, research=False):
        self.critical_gb = critical_gb
        self.research = research
        self.exclude_derived = exclude_derived or research
        self.keywords = keywords
        self.disk_full = False
        self._active = None
        self._lock = threading.Lock()
        self._requests = self._accepted = 0

    def requested(self, event):
        with self._lock:
            if self._active is not None:
                self._requests += 1

    def accepted(self, event):
        with self._lock:
            if self._active is not None:
                self._accepted += 1

    def move(self, assoc, dest, model, request, received):
        # The lock also waits for a save already in flight before sealing the attempt.
        with self._lock:
            self._active = request, received
            self._requests = self._accepted = 0
            before = len(received.stored) + len(received.filtered)
        try:
            completed = move_final(assoc.send_c_move(request, dest, query_model=model))
        except EmptyCC00:
            logger.warning('0xCC00 %s %s during move: storage associations requested=%d accepted=%d '
                           'new_instances=%d errors=%d',
                           'PatientRoot' if model == PatientMove else 'StudyRoot',
                           request.QueryRetrieveLevel, self._requests, self._accepted,
                           len(received.stored) + len(received.filtered) - before, received.errors)
            raise
        finally:
            with self._lock:
                self._active = None
        count = len(received.stored) + len(received.filtered) - before
        if self.disk_full:
            raise OSError(28, 'Disk nearly full')
        if received.errors or not count or (completed is not None and count != int(completed)):
            error = RetrievalError if received.errors else RepairableMoveError
            raise error(f'C-MOVE count mismatch completed={completed} unique={count} '
                        f'store_errors={received.errors}')

    def _process_instance(self, ds, sop, received):
        """The caller serializes access. Do all header work and disk I/O in one offload."""
        reason = instance_exclusion(ds, self.keywords, exclude_derived=self.exclude_derived,
                                    research=self.research)
        reject = bool(reason) or 'PixelData' not in ds
        if sop in received.stored or sop in received.filtered:
            if reject != (sop in received.filtered):
                raise RetrievalError('conflicting duplicate SOP')
            received.duplicates += 1
        elif reject:
            # A rejected MR frame can punch a hole in an otherwise regular grid.
            # Independent SC, segmentation and document objects are not MR planes.
            if (self.research and str(getattr(ds, 'Modality', '')).upper() in ('MR', 'MRI', 'CT')
                    and reason not in ('secondary_capture', 'segmentation_or_dose', 'non_image')):
                received.evidence.reason = 'mixed_or_filtered_frames'
            received.filtered.add(sop)
            if reason.startswith("keyword '"):
                reason = 'derived_keyword'
            reason = reason or 'missing_pixel_data'
            received.filter_reasons[reason] = received.filter_reasons.get(reason, 0) + 1
        else:
            path = os.path.join(received.folder, sop + '.dcm')
            received.size += _save(ds, path, len(received.stored) % 10 == 0, self.critical_gb)
            if (received.check_ct_grid and not self.exclude_derived
                    and instance_exclusion(ds, self.keywords, research=True)):
                received.check_ct_grid = False
            if self.research or received.check_ct_grid:
                received.evidence.add(ds)
            received.packed_volume |= is_packed_volume(ds)
            received.stored.add(sop)

    def handle_store(self, event):
        with self._lock:
            if self._active is None:
                return 0xA900
            request, received = self._active
            if self.disk_full:
                return 0xA702
            try:
                ds = event.dataset
                ds.file_meta = event.file_meta
                sop = uid(getattr(ds, 'SOPInstanceUID', None))
                if (uid(getattr(ds, 'StudyInstanceUID', None)) != request.StudyInstanceUID
                        or uid(getattr(ds, 'SeriesInstanceUID', None)) != request.SeriesInstanceUID
                        or ('PatientID' in request and getattr(ds, 'PatientID', None) != request.PatientID)
                        or sop != getattr(request, 'SOPInstanceUID', sop)
                        or sop != getattr(ds.file_meta, 'MediaStorageSOPInstanceUID', sop)):
                    raise RetrievalError('unexpected C-STORE identity')
                run_cpu_bound(self._process_instance, ds, sop, received)
                # D2: a policy exclusion must not abort subsequent C-STOREs.
                return 0x0000
            except Exception as exc:
                received.errors += 1
                if isinstance(exc, OSError) and exc.errno == 28:
                    self.disk_full = True
                logger.error('C-STORE rejected: %s', str(exc) if isinstance(exc, RetrievalError) else type(exc).__name__)
                return 0xA702 if self.disk_full else 0xA700
