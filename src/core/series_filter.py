"""Instance and spatial eligibility checks. No pixel reads, no persistent patient data."""
from __future__ import annotations

import logging
import math
import struct
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from statistics import median

import pydicom
from pydicom.uid import CTImageStorage, SecondaryCaptureImageStorage

from src.core.constants import (
    MR_PLANE_TOLERANCE_DEG, XRAY_DERIVED_TOLERANT_MODALITIES, auxiliary_role,
    is_derived_series, is_new_series, is_non_image_modality,
)
from src.core.mr_index import _functional_value
from src.core.mr_semantics import ge_separate_phase, parse_multivalue

_MR = {'MR', 'MRI'}
_VOLUME = _MR | {'CT'}
_SC = str(SecondaryCaptureImageStorage)
_SEG = {'1.2.840.10008.5.1.4.1.1.66.' + str(n) for n in (4, 5, 7, 8)}
_MOSAIC_COUNT = (0x0019, 0x100A)
_MOSAIC_CREATOR = (0x0019, 0x0010)
_CSA_IMAGE = (0x0029, 0x1010)
_QUANTITATIVE_MAPS = frozenset({'ADC', 'EADC', 'CBF', 'RCBF', 'CBV', 'RCBV',
                                'MTT', 'TTP', 'TMAX', 'T1MAP', 'T2MAP'})
_MIN_DOT = math.cos(math.radians(MR_PLANE_TOLERANCE_DEG))
_POSITION_TOL_MM = 0.05
logger = logging.getLogger('DICOMApp')


def _positive_int(value):
    try:
        n = int(value)
        return n if n > 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _private_mosaic_count(ds):
    # A different vendor can use the same private tag for a different purpose.
    item = ds.get(_MOSAIC_COUNT)
    if item is None:
        return None
    creator = ds.get(_MOSAIC_CREATOR)
    if not creator or str(creator.value).strip().upper() != 'SIEMENS MR HEADER':
        return None
    value = item.value
    if isinstance(value, bytes) and len(value) == 2:
        value = int.from_bytes(value, 'little')
    return _positive_int(value)


def is_mosaic(ds):
    """CSA can be the only remaining record of a Siemens mosaic."""
    return ('MOSAIC' in parse_multivalue(getattr(ds, 'ImageType', None))
            or (mosaic_count(ds) or 0) > 1)


def is_packed_volume(ds):
    """A single MR storage object may encode all slices of a volume."""
    return str(getattr(ds, 'Modality', '')).upper().strip() in _MR and (
        is_mosaic(ds) or (_positive_int(getattr(ds, 'NumberOfFrames', 1)) or 0) > 1)


def _csa_mosaic_count(ds):
    """Parse only a Siemens image header that actually contains the count field."""
    item = ds.get(_CSA_IMAGE)
    if not item or not isinstance(item.value, bytes) or b'NumberOfImagesInMosaic' not in item.value:
        return None
    import warnings
    with warnings.catch_warnings():
        warnings.filterwarnings('ignore', message='The DICOM readers are highly experimental.*')
        from nibabel.nicom import csareader
    try:
        header = csareader.get_csa_header(ds)
        return _positive_int(csareader.get_n_mosaic(header)) if header else None
    except (ValueError, TypeError, KeyError, IndexError, AssertionError, OverflowError,
            struct.error, csareader.CSAReadError):
        return None


def mosaic_count(ds):
    """The number of acquired slices, excluding unused tile padding."""
    return _private_mosaic_count(ds) or _csa_mosaic_count(ds)


def _groups(ds):
    shared = getattr(ds, 'SharedFunctionalGroupsSequence', None)
    return (shared[0] if shared else None), getattr(ds, 'PerFrameFunctionalGroupsSequence', None) or ()


def instance_exclusion(ds, keywords=None, *, exclude_derived=True, research=False):
    """Keep secondary MR acquisitions distinct from Secondary Capture Storage."""
    mod = str(getattr(ds, 'Modality', '')).upper().strip()
    if is_non_image_modality(mod):
        return 'non_image'
    if not (exclude_derived or research):
        return ''
    sop = str(getattr(ds, 'SOPClassUID', '') or getattr(getattr(ds, 'file_meta', None),
                                                       'MediaStorageSOPClassUID', ''))
    if mod in {'SEG', 'RTSTRUCT', 'RTDOSE'} or sop in _SEG:
        return 'segmentation_or_dose'
    if mod == 'SC' or ((sop == _SC or sop.startswith(_SC + '.'))
                       and (research or mod not in XRAY_DERIVED_TOLERANT_MODALITIES)):
        return 'secondary_capture'
    desc = getattr(ds, 'SeriesDescription', None)
    it = getattr(ds, 'ImageType', None)
    _, reason = is_derived_series(desc, it, keywords=keywords, modality=mod)
    if reason and not (mod in _MR and reason == 'ImageType=DERIVED' and is_mosaic(ds)):
        return reason
    if mod in _VOLUME:
        role = auxiliary_role(getattr(ds, 'ProtocolName', ''))
        if role:
            return 'protocol_' + role
        shared, frames = _groups(ds)
        for group in (shared, *frames):
            if group is None:
                continue
            items = getattr(group, 'MRImageFrameTypeSequence' if mod in _MR
                            else 'CTImageFrameTypeSequence', None)
            if items and any(auxiliary_role(v) for v in parse_multivalue(getattr(items[0], 'FrameType', None))):
                return 'auxiliary_frame'
    return ''


def _vector(value, length):
    try:
        numbers = tuple(float(v) for v in value)
    except (TypeError, ValueError, OverflowError):
        return None
    return numbers if len(numbers) == length and all(map(math.isfinite, numbers)) else None


def _dot(a, b):
    return sum(x * y for x, y in zip(a, b))


def _normal(orientation):
    axis = _vector(orientation, 6)
    if axis is None:
        return None
    x, y, z, u, v, w = axis
    a, b = axis[:3], axis[3:]
    if abs(_dot(a, a) - 1) > .01 or abs(_dot(b, b) - 1) > .01 or abs(_dot(a, b)) > .01:
        return None
    n = (y*w - z*v, z*u - x*w, x*v - y*u)
    norm = math.sqrt(_dot(n, n))
    return tuple(x / norm for x in n)


def _frame_value(ds, frame, shared, key):
    for group in (frame, shared):
        if group is not None:
            if key in ('PixelSpacing', 'SpacingBetweenSlices'):
                measures = getattr(group, 'PixelMeasuresSequence', None)
                if measures and getattr(measures[0], key, None) is not None:
                    return getattr(measures[0], key)
            value = _functional_value(group, key)
            if value is not None:
                return value
    return getattr(ds, key, None)


def _group_exclusion(group, depth):
    """Equal layer counts alone cannot establish which layers belong together."""
    counts = Counter(level for level, _, _ in group)
    if len(counts) != depth or len(set(counts.values())) != 1:
        return 'mixed_or_partial_volume'
    by_acquisition = defaultdict(list)
    for level, acquisition, order in group:
        by_acquisition[acquisition].append((order, level))
    # A unique per-slice counter carries no phase information.
    if len(by_acquisition) == len(group):
        by_acquisition = {None: [(order, level) for level, _, order in group]}
    for entries in by_acquisition.values():
        if len(entries) % depth or len({level for _, level in entries}) != depth:
            return 'mixed_acquisition_groups'
        if len(entries) == depth:
            continue
        # Absent an explicit phase key, require recurring whole permutations
        # in DICOM instance/frame order. Never rely on file or C-STORE order.
        if any(order is None for order, _ in entries) or len({o for o, _ in entries}) != len(entries):
            return 'unverified_repeated_positions'
        levels = [level for _, level in sorted(entries)]
        pattern = levels[:depth]
        if len(set(pattern)) != depth or levels != pattern * (len(entries) // depth):
            return 'unverified_repeated_positions'
    return ''


@dataclass
class VolumeEvidence:
    """One retrieval attempt, not one C-STORE. Keep scalar geometry only."""
    reason: str = ''
    modality: str = ''
    matrix: tuple = ()
    normal: tuple = ()
    spacing: tuple = ()
    origin: tuple = ()
    reference: str = ''
    series: str = ''
    declared_times: int | None = None
    time_counts: Counter = field(default_factory=Counter)
    separate_phase_ids: set = field(default_factory=set)
    map_types: frozenset | None = None
    declared_step: float | None = None
    mosaic: bool | None = None
    tiles: int | None = None
    mosaic_axes: tuple = ()
    mosaic_order: list = field(default_factory=list)
    depth: int = 0
    planes: list = field(default_factory=list)
    ct_grid: tuple = ()
    ct_grid_compatible: bool = True
    ct_positions: list = field(default_factory=list)
    ct_declared_step: float | None = None
    annotated: bool = False
    generic: bool = False

    def add(self, ds):
        mod = str(getattr(ds, 'Modality', '')).strip().upper()
        if self.reason:
            return
        if mod == 'MRI':
            mod = 'MR'
        if self.modality and self.modality != mod:
            self.reason = 'mixed_modalities'
            return
        self.modality = mod
        if mod not in _VOLUME:
            return
        series = str(getattr(ds, 'SeriesInstanceUID', '') or '')
        if self.series and series and self.series != series:
            self.reason = 'mixed_series'
            return
        self.series = series or self.series
        reference = str(getattr(ds, 'FrameOfReferenceUID', '') or '')
        if reference and self.reference and self.reference != reference:
            self.reason = 'mixed_frame_of_reference'
            return
        self.reference = reference or self.reference
        matrix = (_positive_int(getattr(ds, 'Rows', None)), _positive_int(getattr(ds, 'Columns', None)))
        if None in matrix or self.matrix and matrix != self.matrix:
            self.reason = 'invalid_or_mixed_matrix'
            return
        self.matrix = matrix
        if (str(getattr(ds, 'PhotometricInterpretation', '')).upper() in ('RGB', 'PALETTE COLOR')
                or int(getattr(ds, 'SamplesPerPixel', 1) or 1) != 1):
            self.reason = 'non_scalar_volume'
            return
        private = _private_mosaic_count(ds) if mod == 'MR' else None
        csa = _csa_mosaic_count(ds) if mod == 'MR' else None
        tiles = private or csa
        mosaic = mod == 'MR' and ((tiles or 0) > 1
                                  or 'MOSAIC' in parse_multivalue(getattr(ds, 'ImageType', None)))
        if self.mosaic is not None and self.mosaic != mosaic:
            self.reason = 'mixed_mosaic_and_slices'
            return
        self.mosaic = mosaic
        shared, frames = _groups(ds)
        nframes = _positive_int(getattr(ds, 'NumberOfFrames', 1))
        if nframes != (len(frames) or 1):
            self.reason = 'unverified_frame_count'
            return
        times = _positive_int(getattr(ds, 'NumberOfTemporalPositions', None))
        if times and self.declared_times and times != self.declared_times:
            self.reason = 'mixed_temporal_counts'
            return
        self.declared_times = times or self.declared_times
        if mod == 'MR':
            self.separate_phase_ids.add(ge_separate_phase(ds) if nframes == 1 and not mosaic else None)
        if mosaic:
            # Without either count dcm2niix can turn the empty last tile
            # of a 15-slice 4x4 mosaic into a spurious sixteenth slice.
            if not tiles:
                self.reason = 'unverified_mosaic_depth'
                return
            if (nframes != 1 or tiles < 2 or (private and csa and private != csa)
                    or (self.tiles and tiles != self.tiles)):
                self.reason = 'mixed_mosaic_grid'
                return
            self.tiles = tiles
        else:
            self.generic |= is_new_series(getattr(ds, 'SeriesDescription', ''))
            self.annotated |= any((group, 0x3000) in ds for group in range(0x6000, 0x6020, 2))
        instance = _positive_int(getattr(ds, 'InstanceNumber', None))
        acquisition = str(getattr(ds, 'AcquisitionNumber', '') or '')
        for index, frame in enumerate(frames or (None,)):
            pixel_spacing = _frame_value(ds, frame, shared, 'PixelSpacing')
            if pixel_spacing is not None:
                spacing = _vector(pixel_spacing, 2)
                if (not spacing or min(spacing) <= 0 or self.spacing and
                        any(not math.isclose(a, b, rel_tol=.001) for a, b in zip(spacing, self.spacing))):
                    self.reason = 'invalid_or_mixed_pixel_spacing'
                    return
                self.spacing = spacing
            orientation = _frame_value(ds, frame, shared, 'ImageOrientationPatient')
            normal = _normal(orientation)
            if normal is None:
                self.reason = 'unverified_orientation'
                return
            if self.normal and abs(_dot(normal, self.normal)) < _MIN_DOT:
                self.reason = 'mixed_plane_orientations'
                return
            self.normal = self.normal or normal
            temporal = _frame_value(ds, frame, shared, 'TemporalPositionIndex')
            if temporal is None:
                temporal = getattr(ds, 'TemporalPositionIdentifier', None)
            time_id = str(temporal).strip() if temporal is not None else ''
            if time_id and (not time_id.isdecimal() or len(time_id) > 12):
                self.reason = 'unverified_temporal_position'
                return
            self.time_counts[time_id] += 1
            image_type = parse_multivalue(_frame_value(ds, frame, shared, 'ImageType'))
            # Distinct maps can each have a complete grid while being
            # incompatible as phases of one signal (e.g. ADC and rCBF).
            maps = _QUANTITATIVE_MAPS.intersection(v.replace(' ', '').replace('_', '') for v in image_type[2:])
            if self.map_types is not None and maps != self.map_types:
                self.reason = 'mixed_quantitative_maps'
                return
            self.map_types = maps
            if mod == 'MR':
                step = _vector([_frame_value(ds, frame, shared, 'SpacingBetweenSlices')], 1)
                if step and step[0]:
                    if self.declared_step and not math.isclose(abs(step[0]), self.declared_step,
                                                               rel_tol=.05, abs_tol=_POSITION_TOL_MM):
                        self.reason = 'mixed_slice_spacing'
                        return
                    self.declared_step = self.declared_step or abs(step[0])
            if mosaic:
                # The origin of the tiled sheet is not an individual slice
                # position. Siemens may change it between complete mosaics.
                axes = _vector(orientation, 6)
                if self.mosaic_axes and any(abs(a - b) > .001 for a, b in zip(self.mosaic_axes, axes)):
                    self.reason = 'mixed_mosaic_axes'
                    return
                self.mosaic_axes = axes
                self.mosaic_order.append((instance, time_id))
                continue
            position = _vector(_frame_value(ds, frame, shared, 'ImagePositionPatient'), 3)
            if position is None:
                self.reason = 'unverified_position'
                return
            if mod == 'MR':
                # Project out the slice axis. Parallel stacks can still have
                # different fields of view (e.g. a multi-station survey).
                offset = _dot(position, self.normal)
                origin = tuple(p - offset * n for p, n in zip(position, self.normal))
                if self.origin and math.dist(origin, self.origin) > _POSITION_TOL_MM:
                    self.reason = 'mixed_in_plane_positions'
                    return
                self.origin = origin
            elif self.ct_grid_compatible:
                self._add_ct_plane(ds, position, orientation, pixel_spacing, reference, shared, frames)
            echo = _frame_value(ds, frame, shared, 'EchoTime')
            component = _frame_value(ds, frame, shared, 'ComplexImageComponent')
            # Use actual grouping fields when supplied. AcquisitionNumber is
            # often a per-slice counter, so it cannot alone establish a phase.
            gradient = _frame_value(ds, frame, shared, 'DiffusionGradientOrientation')
            key = (time_id, str(echo or ''), str(component or ''),
                   str(_frame_value(ds, frame, shared, 'DiffusionBValue') or 0),
                   str(gradient or ''), str(getattr(ds, 'EchoNumbers', '') or ''), tuple(image_type[2:]))
            order = (instance or 0, index) if instance is not None or frames else None
            self.planes.append((_dot(position, self.normal), key, acquisition, order))

    def _add_ct_plane(self, ds, position, orientation, pixel_spacing, reference, shared, frames):
        # Conventional CT can change AcquisitionNumber within one helical stack.
        # Require the same signed pixel axes and reconstruction before allowing it.
        photometric = str(getattr(ds, 'PhotometricInterpretation', '')).strip().upper()
        if (str(getattr(ds, 'SOPClassUID', '')) != CTImageStorage or shared is not None or frames
                or pixel_spacing is None or not reference or photometric not in {'MONOCHROME1', 'MONOCHROME2'}
                or str(getattr(ds, 'MultienergyCTAcquisition', '')).strip().upper() not in {'', 'NO'}):
            self.ct_grid_compatible = False
            return
        axes = _vector(orientation, 6)
        reconstruction = (photometric,
                          *(parse_multivalue(getattr(ds, name, None)) for name in (
                              'ConvolutionKernel', 'ReconstructionAlgorithm', 'ContrastBolusAgent', 'RescaleType')),
                          getattr(ds, 'SliceThickness', None), getattr(ds, 'KVP', None))
        if self.ct_grid:
            first_axes, first_spacing, first_reconstruction = self.ct_grid
            if (any(abs(a - b) > .001 for a, b in zip(axes, first_axes))
                    or any(not math.isclose(a, b, rel_tol=.001)
                           for a, b in zip(self.spacing, first_spacing))
                    or reconstruction != first_reconstruction):
                self.ct_grid_compatible = False
                return
        else:
            self.ct_grid = (axes, self.spacing, reconstruction)
        spacing = _vector([getattr(ds, 'SpacingBetweenSlices', None)], 1)
        if spacing and spacing[0]:
            spacing = abs(spacing[0])
            if self.ct_declared_step and not math.isclose(
                    self.ct_declared_step, spacing, rel_tol=.05, abs_tol=_POSITION_TOL_MM):
                self.ct_grid_compatible = False
                return
            self.ct_declared_step = self.ct_declared_step or spacing
        self.ct_positions.append(position)

    def _continuous_ct_grid(self, depth):
        if not self.ct_grid_compatible or len(self.ct_positions) != depth:
            return False
        positions = sorted(self.ct_positions, key=lambda position: _dot(position, self.normal))
        start, end = positions[0], positions[-1]
        delta = tuple((b - a) / (depth - 1) for a, b in zip(start, end))
        step = _dot(delta, self.normal)
        if self.ct_declared_step and not math.isclose(
                step, self.ct_declared_step, rel_tol=.05, abs_tol=_POSITION_TOL_MM):
            return False
        # An affine grid can have a linear in-plane shift (gantry tilt). A
        # jump between parallel stacks or a change in tilt breaks that grid.
        tolerance = max(_POSITION_TOL_MM, step * .05)
        return all(math.dist(position, tuple(a + i * d for a, d in zip(start, delta))) <= tolerance
                   for i, position in enumerate(positions))

    def is_continuous_ct_volume(self):
        """Require one conventional CT grid when only the archive count disagrees."""
        depth = len(self.planes)
        if self.reason or self.modality != 'CT' or depth < 3 or self.generic and self.annotated:
            return False
        signature = self.planes[0][1]
        coords = sorted(plane[0] for plane in self.planes)
        steps = [b - a for a, b in zip(coords, coords[1:])]
        nominal = median(steps)
        tolerance = min(max(_POSITION_TOL_MM, nominal * .05), nominal / 4)
        return (nominal > _POSITION_TOL_MM
                and all(abs(step - nominal) <= tolerance for step in steps)
                and all(plane[1] == signature for plane in self.planes)
                and not self._temporal_exclusion(depth)
                and self._continuous_ct_grid(depth))

    def _temporal_exclusion(self, depth):
        """A mosaic contributes one volume, a classic image contributes one plane."""
        counts = self.time_counts
        if len(counts) > 1 and '' in counts:
            return 'unverified_temporal_position'
        if self.declared_times and self.declared_times > 1:
            # GE stores each labeled dynamic phase in its own SeriesInstanceUID,
            # but repeats the entire acquisition's phase count on every slice.
            # Only a single explicitly corroborated phase with one plane per
            # physical position qualifies. The normal spatial checks still run.
            if (not self.mosaic and len(self.separate_phase_ids) == 1
                    and None not in self.separate_phase_ids and len(counts) == 1
                    and str(next(iter(self.separate_phase_ids))) in counts
                    and sum(counts.values()) == depth
                    and 1 <= next(iter(self.separate_phase_ids)) <= self.declared_times):
                return ''
            if (sum(counts.values()) % (depth * self.declared_times)
                    or ('' not in counts and len(counts) != self.declared_times)):
                return 'missing_temporal_positions'
        if len(counts) > 1:
            times = set(map(int, counts))
            if max(times) - min(times) + 1 != len(counts) or len(set(counts.values())) != 1:
                return 'missing_temporal_positions'
        return ''

    def exclusion(self):
        """Only evaluate after the transport has accounted for every required instance."""
        if self.reason or self.modality not in _VOLUME:
            return self.reason
        if self.mosaic:
            reason = self._temporal_exclusion(1)
            if reason or len(self.mosaic_order) < 2:
                return reason
            # dcm2niix orders Siemens sheets by InstanceNumber. Without a
            # unique key it can silently emit an arbitrary time permutation.
            numbers = {n for n, _ in self.mosaic_order}
            if None in numbers or len(numbers) != len(self.mosaic_order):
                return 'unverified_mosaic_order'
            if len(self.time_counts) > 1:
                times = [int(t) for _, t in sorted(self.mosaic_order)]
                if times != sorted(times):
                    return 'unverified_mosaic_order'
            return ''
        if not self.planes:
            return 'unverified_position'
        coords = []
        groups = defaultdict(list)
        for position, key, acquisition, order in sorted(self.planes, key=lambda row: row[0]):
            if not coords or position - coords[-1] > _POSITION_TOL_MM:
                coords.append(position)
            groups[key].append((len(coords) - 1, acquisition, order))
        self.depth = len(coords)
        if len(coords) < 2:
            return 'single_spatial_position'
        temporal_reason = self._temporal_exclusion(self.depth)
        if temporal_reason:
            return temporal_reason
        ct_split = False
        for group in groups.values():
            reason = _group_exclusion(group, self.depth)
            if (reason == 'mixed_acquisition_groups' and self.modality == 'CT'
                    and len(groups) == 1 and len(group) == self.depth
                    and self._continuous_ct_grid(self.depth)):
                ct_split = True
                continue
            if reason:
                return reason
        if self.generic and self.annotated and len(coords) <= 4:
            return 'annotated_new_series_fragment'
        steps = [b - a for a, b in zip(coords, coords[1:])]
        step = median(steps)
        if self.declared_step and step > 1.5 * self.declared_step:
            return 'missing_spatial_positions'
        if any(abs(s - step) > max(_POSITION_TOL_MM, step * .05) for s in steps):
            return 'nonuniform_spacing'
        if ct_split:
            logger.info('Research CT single grid accepted across acquisition numbers: %d planes', self.depth)
        return ''


def screen_upload(paths, *, research=False, exclude_derived=True, keywords=None):
    """Inspect unverified uploads before conversion. Never mix a capture into a volume."""
    evidence = VolumeEvidence()
    seen = set()
    study = None
    for path in paths:
        ds = pydicom.dcmread(path, force=True, stop_before_pixels=True)
        reason = instance_exclusion(ds, keywords, exclude_derived=exclude_derived, research=research)
        if reason:
            return reason
        if research:
            sop = str(getattr(ds, 'SOPInstanceUID', '') or '')
            if str(getattr(ds, 'Modality', '')).upper().strip() in _VOLUME:
                current = getattr(ds, 'StudyInstanceUID', None)
                if not sop or not current or not getattr(ds, 'SeriesInstanceUID', None):
                    return 'missing_volume_identity'
                if study and study != current:
                    return 'mixed_studies'
                study = current
            if sop and sop in seen:
                return 'duplicate_sop_instance'
            seen.add(sop)
            evidence.add(ds)
    return evidence.exclusion()
