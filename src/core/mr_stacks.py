"""Reconstruct irregular, repeated planes in classic single-frame MR.

Keep the observed grid, separate the acquisition contrasts, and account for
every source instance exactly once without assigning time points.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
import math
import os
import re
import shutil
import tempfile
import zipfile
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

import nibabel as nib
import numpy as np
import pydicom
from pydicom.uid import MRImageStorage, UID

from src.core.series_filter import VolumeEvidence, is_mosaic, mosaic_count

logger = logging.getLogger('DICOMApp')

POLICY_VERSION = 1
_TOL_MM = .05
_GROUP_FIELDS = (
    'TemporalPositionIdentifier', 'TemporalPositionIndex', 'AcquisitionNumber',
    'EchoNumbers', 'EchoTime', 'ComplexImageComponent', 'AcquisitionContrast',
    'DiffusionBValue', 'DiffusionGradientOrientation', 'InversionTime',
    'RepetitionTime', 'FlipAngle', 'TriggerTime',
)


@dataclass
class Grid:
    # Per-source index into the physically ordered set of observed IPPs.
    levels: list[int]
    positions: np.ndarray
    normal: np.ndarray

    @property
    def regular(self):
        return len(set(Counter(self.levels).values())) == 1


@dataclass
class Stack:
    indices: list[int]
    basis: str
    # A group of repeats at ONE position, with no correspondence across Z.
    by_position: bool = False


def _image_type(ds):
    values = getattr(ds, 'ImageType', ()) or ()
    if isinstance(values, str):
        values = values.split('\\')
    return tuple(str(value).strip().upper() for value in values)


def repeated_grid(headers):
    """Detect coincident planes, including oblique scans. Never use SliceLocation."""
    if len(headers) < 2 or any(int(getattr(ds, 'NumberOfFrames', 1) or 1) != 1
                               or is_mosaic(ds) for ds in headers):
        return None
    positions = [getattr(ds, 'ImagePositionPatient', None) for ds in headers]
    axis = getattr(headers[0], 'ImageOrientationPatient', None)
    if axis is None or all(ipp is None for ipp in positions):
        return None
    axis = np.asarray(axis, dtype=float)
    if axis.shape != (6,) or not np.isfinite(axis).all():
        raise ValueError('Invalid MR orientation')
    normal = np.cross(axis[:3], axis[3:])
    length = np.linalg.norm(normal)
    if not np.isclose(length, 1, atol=.01):
        raise ValueError('Invalid MR plane normal')
    normal /= length
    valid = [i for i, ipp in enumerate(positions) if ipp is not None]
    coords = np.asarray([positions[i] for i in valid], dtype=float)
    if coords.shape != (len(valid), 3) or not np.isfinite(coords).all():
        raise ValueError('Invalid MR coordinates')
    projected = coords @ normal
    levels = [0] * len(headers)
    representatives = []
    for i in np.argsort(projected, kind='stable'):
        if not representatives or projected[i] - projected[representatives[-1]] > _TOL_MM:
            representatives.append(i)
        levels[valid[i]] = len(representatives) - 1
    if len(representatives) == len(valid):
        return None
    if len(valid) != len(headers):
        raise ValueError('Incomplete repeated MR geometry')
    return Grid(levels, coords[representatives], normal)


def _validate(headers, grid):
    for field in ('StudyInstanceUID', 'SeriesInstanceUID', 'FrameOfReferenceUID'):
        values = {str(getattr(ds, field, '')) for ds in headers}
        if len(values) != 1 or not UID(next(iter(values))).is_valid:
            raise ValueError('Missing or inconsistent repeated MR identity')
    sops = {str(getattr(ds, 'SOPInstanceUID', '')) for ds in headers}
    if len(sops) != len(headers) or not all(UID(uid).is_valid for uid in sops):
        raise ValueError('Missing or duplicate repeated MR SOP')
    first = headers[0]
    axes = np.asarray(first.ImageOrientationPatient, dtype=float).reshape(2, 3)
    spacing = np.asarray(first.PixelSpacing, dtype=float)
    if (not np.allclose(axes @ axes.T, np.eye(2), atol=1e-4)
            or spacing.shape != (2,) or not np.isfinite(spacing).all() or min(spacing) <= 0
            or min(first.Rows, first.Columns) <= 0):
        raise ValueError('Invalid repeated MR geometry')
    for i, ds in enumerate(headers):
        if (ds.Modality != 'MR' or ds.SOPClassUID != MRImageStorage
                or ds.PhotometricInterpretation != 'MONOCHROME2' or ds.SamplesPerPixel != 1
                or (ds.Rows, ds.Columns) != (first.Rows, first.Columns)
                or not np.allclose(ds.ImageOrientationPatient, first.ImageOrientationPatient, atol=1e-5)
                or not np.allclose(ds.PixelSpacing, spacing, atol=1e-5)
                or np.linalg.norm(ds.ImagePositionPatient - grid.positions[grid.levels[i]]) > _TOL_MM):
            raise ValueError('Incompatible repeated MR source planes')
    if len(grid.positions) > 1:
        step = (grid.positions[-1] - grid.positions[0]) / (len(grid.positions) - 1)
        expected = grid.positions[0] + np.arange(len(grid.positions))[:, None] * step
        if (np.max(np.linalg.norm(expected - grid.positions, axis=1)) > _TOL_MM
                or np.linalg.norm(np.cross(grid.normal, step)) > _TOL_MM):
            raise ValueError('Irregular repeated MR spatial grid')


def _contrast(ds):
    # PRIMARY/SECONDARY describes acquisition context; neither is a phase.
    kind = _image_type(ds)
    return (kind[:1] + kind[2:], *(str(getattr(ds, key, '')) for key in _GROUP_FIELDS))


def _instance(ds):
    value = getattr(ds, 'InstanceNumber', None)
    return int(value) if value is not None and str(value).strip() else None


def _spatial_parts(indices, grid, basis):
    ordered = sorted(indices, key=grid.levels.__getitem__)
    start = 0
    for j in range(1, len(ordered)):
        if grid.levels[ordered[j]] != grid.levels[ordered[j - 1]] + 1:
            yield Stack(ordered[start:j], basis)
            start = j
    yield Stack(ordered[start:], basis)


def _partition(indices, headers, grid):
    levels = grid.levels
    distinct = {levels[i] for i in indices}
    if len(distinct) == len(indices):
        yield from _spatial_parts(indices, grid, 'dicom_attributes')
        return
    n = len(grid.positions)
    numbers = {_instance(headers[i]) for i in indices}
    ordered = sorted(indices, key=lambda i: (_instance(headers[i]) or 0, str(headers[i].SOPInstanceUID)))
    if n > 1 and len(ordered) >= 2*n and None not in numbers and len(numbers) == len(indices):
        # Only recurring *whole* spatial permutations support an order-based
        # reconstruction. Do not assume monotonic scans, or infer a fourth phase.
        runs = [ordered[k:k+n] for k in range(0, len(ordered), n)]
        pattern = [levels[i] for i in runs[0]]
        if (len(set(pattern)) == n
                and all([levels[i] for i in run] == pattern for run in runs if len(run) == n)
                and len({levels[i] for i in runs[-1]}) == len(runs[-1])):
            for run in runs:
                if len(run) == n:
                    yield from _spatial_parts(run, grid, 'repeated_instance_order')
                else:
                    # No common time key for the residual planes. Even a
                    # contiguous subset need not belong to one acquisition.
                    for i in run:
                        yield Stack([i], 'unassigned_plane')
            return
    by_level = defaultdict(list)
    for i in ordered:
        by_level[levels[i]].append(i)
    for level in sorted(by_level):
        yield Stack(by_level[level], 'same_position', by_position=True)


def plan_stacks(headers, grid):
    _validate(headers, grid)
    groups = defaultdict(list)
    for i, ds in enumerate(headers):
        groups[_contrast(ds)].append(i)
    stacks = [stack for key in sorted(groups)
              for stack in _partition(groups[key], headers, grid)]
    if sorted(i for stack in stacks for i in stack.indices) != list(range(len(headers))):
        raise ValueError('Repeated MR source coverage mismatch')
    stacks.sort(key=lambda stack: -len(stack.indices) if not stack.by_position else 0)
    return stacks


def _complete_payload(path, image):
    """A valid header alone cannot certify the last volume in a gzip stream."""
    proxy = image.dataobj
    remaining = math.prod(image.shape) * proxy.dtype.itemsize
    if not str(path).lower().endswith('.gz'):
        return os.path.getsize(path) == proxy.offset + remaining
    try:
        with gzip.open(path, 'rb') as stream:
            stream.seek(proxy.offset)
            while remaining:
                chunk = stream.read(min(remaining, 1024**2))
                if not chunk:
                    return False
                remaining -= len(chunk)
            return not stream.read(1)  # consume trailer and validate CRC
    except (OSError, EOFError):
        return False


def _mosaic_mismatch(matrix, count, volumes, outputs):
    """A Siemens file represents a volume. Do not count unused tile padding."""
    if not outputs:
        return True
    images = [nib.load(path) for path in outputs]
    shapes = [image.shape for image in images]
    if any(len(s) < 3 or min(s[:3]) < 2 for s in shapes):
        return True
    if len({s[:3] for s in shapes}) != 1 or sum(math.prod(s[3:]) for s in shapes) != volumes:
        return True
    rows, cols = matrix
    depth = count or shapes[0][2]
    tiles = math.isqrt(depth - 1) + 1
    # The bundled converter uses integer division for a padded mosaic matrix.
    # Siemens mosaic is a 2-D acquisition, so dcm2niix leaves the slice axis last.
    if depth < 2 or shapes[0][:3] != (cols // tiles, rows // tiles, depth):
        return True
    return not all(_complete_payload(p, image) for p, image in zip(outputs, images))


def native_mismatch(paths, outputs, *, research=False):
    """Reject flattened repeats, incomplete grids, and still-tiled mosaics."""
    fields = ['ImagePositionPatient', 'ImageOrientationPatient', 'ImageType', 'NumberOfFrames',
              'Rows', 'Columns', 'SOPClassUID', (0x0019, 0x0010), (0x0019, 0x100A),
              (0x0029, 0x0010), (0x0029, 0x1010)]
    if research:
        fields += ['Modality', 'TemporalPositionIdentifier', 'EchoTime', 'ComplexImageComponent',
                   'DiffusionBValue', 'PerFrameFunctionalGroupsSequence', 'SharedFunctionalGroupsSequence',
                   'AcquisitionNumber', 'InstanceNumber', 'EchoNumbers', 'DiffusionGradientOrientation',
                   'FrameOfReferenceUID', 'PixelSpacing', 'PhotometricInterpretation', 'SamplesPerPixel',
                   'SeriesDescription', 'SeriesInstanceUID', 'NumberOfTemporalPositions', 'SpacingBetweenSlices',
                   'Manufacturer', 'MRAcquisitionType',
                   *((group, 0x3000) for group in range(0x6000, 0x6020, 2))]
    # Discard the CSA, overlay and Enhanced functional groups after each
    # object. A long perfusion run must not keep thousands of headers.
    stream = (pydicom.dcmread(path, force=True, stop_before_pixels=True, specific_tags=fields)
              for path in paths)
    if research:
        evidence = VolumeEvidence()
        for ds in stream:
            evidence.add(ds)
            if evidence.reason:
                return True
        if evidence.exclusion() or not outputs:
            return True
        if evidence.mosaic:
            return _mosaic_mismatch(evidence.matrix, evidence.tiles, len(paths), outputs)
        depth = evidence.depth
        shape = sorted((*evidence.matrix, depth))
        images = [nib.load(path) for path in outputs]
        shapes = [image.shape for image in images]
        return (any(sorted(s[:3]) != shape for s in shapes)
                or sum(math.prod(s[3:]) * depth for s in shapes) != len(evidence.planes)
                or not all(_complete_payload(p, image) for p, image in zip(outputs, images)))
    headers = []
    mosaics = set()
    for ds in stream:
        if is_mosaic(ds):
            mosaics.add((int(ds.Rows), int(ds.Columns), mosaic_count(ds)))
        else:
            if (0x0029, 0x1010) in ds:
                del ds[0x0029, 0x1010]
            headers.append(ds)
    if mosaics:
        if headers or len(mosaics) > 1:
            return True
        rows, cols, tiles = mosaics.pop()
        return _mosaic_mismatch((rows, cols), tiles, len(paths), outputs)
    if len(paths) < 2 or any(getattr(ds, 'SOPClassUID', None) != MRImageStorage
                             or int(getattr(ds, 'NumberOfFrames', 1) or 1) != 1 for ds in headers):
        return False
    grid = repeated_grid(headers)
    if grid and not grid.regular:
        return True
    if not outputs:
        return grid is not None
    shapes = [nib.load(path).shape for path in outputs]
    if sum(math.prod(s) for s in shapes) != sum(ds.Rows * ds.Columns for ds in headers):
        return True
    if grid:
        spatial = sorted((headers[0].Rows, headers[0].Columns, len(grid.positions)))
        return any(sorted(s[:3]) != spatial for s in shapes)
    return False


def _read_plane(path, header):
    ds = pydicom.dcmread(path, force=True)
    for field in ('SOPInstanceUID', 'StudyInstanceUID', 'SeriesInstanceUID', 'FrameOfReferenceUID',
                  'ImagePositionPatient', 'ImageOrientationPatient', 'PixelSpacing', 'InstanceNumber'):
        if getattr(ds, field, None) != getattr(header, field, None):
            raise ValueError('MR source changed during conversion')
    if _contrast(ds) != _contrast(header):
        raise ValueError('MR source contrast changed during conversion')
    slope = float(getattr(ds, 'RescaleSlope', 1))
    intercept = float(getattr(ds, 'RescaleIntercept', 0))
    pixels = ds.pixel_array
    if pixels.shape != (header.Rows, header.Columns) or not slope or 'ModalityLUTSequence' in ds:
        raise ValueError('Unsupported repeated MR matrix or intensity transformation')
    values = pixels.astype(np.float32) * slope + intercept
    if not np.isfinite(values).all():
        raise ValueError('Invalid repeated MR intensities')
    return values


def _verify_nifti(path, image, fingerprints, flip):
    """Read written bytes sequentially, including the gzip checksum on EOF."""
    output = nib.load(path)
    proxy = output.dataobj
    if (output.shape != image.shape or proxy.slope != 1 or proxy.inter != 0
            or not np.allclose(output.affine, image.affine, atol=1e-3, rtol=0)):
        raise ValueError('Repeated MR output geometry mismatch')
    shape = image.shape[:2]
    with gzip.open(path, 'rb') as stream:
        stream.seek(proxy.offset)
        for fingerprint in fingerprints:
            plane = np.frombuffer(stream.read(math.prod(shape) * proxy.dtype.itemsize),
                                  dtype=proxy.dtype).reshape(shape, order='F')
            if flip is not None:
                plane = np.flip(plane, axis=flip)
            if hashlib.sha256(plane.tobytes()).digest() != fingerprint:
                raise ValueError('Repeated MR pixel verification failed')
        if stream.read(1):
            raise ValueError('Unexpected trailing MR image data')


def _verify_npz(path, image):
    """Map NPZ [Z,Y,X,...] indices to RAS and verify the archive in bounded strips."""
    orientation = nib.io_orientation(image.affine)
    canonical = nib.orientations.apply_orientation(image.dataobj, orientation)
    # Basic views only. The normalization reverses all canonical spatial
    # dimensions before transposing the three spatial indices.
    expected = canonical[::-1, ::-1, ::-1].swapaxes(0, 2)
    to_canonical = np.eye(4)
    to_canonical[:3, :3] = -np.eye(3)[:, ::-1]
    to_canonical[:3, 3] = np.asarray(canonical.shape[:3]) - 1
    transform = nib.orientations.inv_ornt_aff(orientation, image.shape[:3]) @ to_canonical
    with zipfile.ZipFile(path) as archive, archive.open('data.npy') as stream:
        if np.lib.format.read_magic(stream) != (1, 0):
            raise ValueError('Unexpected MR NPZ array header')
        shape, fortran, dtype = np.lib.format.read_array_header_1_0(stream)
        if shape != expected.shape or fortran or dtype != np.float32:
            raise ValueError('Repeated MR NPZ shape mismatch')
        for plane in expected:
            step = max(1, (1024**2) // max(1, plane[0].nbytes))
            for start in range(0, len(plane), step):
                block = plane[start:start + step]
                if stream.read(block.nbytes) != block.tobytes():
                    raise ValueError('Repeated MR NPZ pixel mismatch')
        if stream.read(1):
            raise ValueError('Unexpected trailing MR NPZ data')
    axis = int(np.argmax(np.abs(transform[2, :3])))
    return image.affine @ transform, shape, axis, transform[2, axis] < 0


def _write_stack(stack, grid, files, headers, path, scratch):
    # Imported after module initialization to share the converter's geometry
    # and probe routines without initializing the native backend twice.
    from src.core import convert
    indices = stack.indices
    if not stack.by_position:
        positions = [headers[i].ImagePositionPatient for i in indices]
        order, _ = convert._canonical_slice_order(np.asarray(positions))
        indices = [indices[i] for i in order]
    spatial = indices[:1] if stack.by_position else indices
    truth = convert.build_dicom_truth_affine([headers[i] for i in spatial])
    if truth is None:
        raise ValueError('Repeated MR stack has no valid source affine')
    affine, datasets = truth
    if not np.isfinite(affine).all() or abs(np.linalg.det(affine[:3, :3])) < 1e-8:
        raise ValueError('Singular repeated MR stack geometry')
    first = datasets[0]
    shape = (first.Rows, first.Columns, len(indices))
    data = np.memmap(scratch, mode='w+', dtype=np.float32, order='F', shape=shape)
    try:
        digests = []
        for z, i in enumerate(indices):
            plane = _read_plane(files[i], headers[i])
            origin = affine[:3, 3] + (0 if stack.by_position else z) * affine[:3, 2]
            if np.linalg.norm(origin * [-1, -1, 1] - headers[i].ImagePositionPatient) > _TOL_MM:
                raise ValueError('MR source plane exceeds geometry tolerance')
            data[:, :, z] = plane
            if path.suffix != '.npz':
                digests.append(hashlib.sha256(plane.tobytes()).digest())
        data.flush()
        if len(spatial) == 1 and any(not convert._has_diagnostic_2d_pixels(data[:, :, i])
                                     for i in range(len(indices))):
            raise ValueError('Blank isolated MR plane')
        img = nib.Nifti1Image(data[:, :, :len(spatial)], affine)
        img.header.set_xyzt_units('mm')
        checked, check = convert._orientation_plan(
            img, datasets, 'MR stack', lambda z: pydicom.dcmread(files[spatial[z]], force=True))
        # The buffer has the exact source layout. Only a verified mirror
        # relayout can change it. Ambiguous probes never justify a flip.
        flip = check['flip_axis']
        if set(check['fixes']) - {'mirror_relayout'} or flip not in (None, 1):
            # Equally correlated permutations can occur on symmetric planes.
            # The full-plane byte comparison below verifies the direct layout.
            check['action'] = convert.ORIENTATION_CHECK_NOT_VERIFIABLE
        if check['action'] not in (convert.ORIENTATION_CHECK_OK, convert.ORIENTATION_CHECK_MIRROR_CORRECTED):
            checked, flip = affine, None
        view = data if flip is None else np.flip(data, axis=flip)
        if stack.by_position and len(indices) > 1:
            view = view[:, :, None, :]
        image = convert._rebuild_nifti(img, view, checked)
        image.header['descrip'] = b'MR spatial reconstruction; temporal mapping unverified'
        output_affine, output_shape, axis = image.affine, image.shape, 2
        if path.suffix == '.npz':
            convert.normalize_and_save_npz(image, str(path))
            output_affine, output_shape, axis, reverse = _verify_npz(path, image)
            if reverse and not stack.by_position:
                indices = indices[::-1]
        else:
            nib.save(image, str(path))
            _verify_nifti(path, image, digests, flip)
        return {
            'output_file': path.name,
            'output_bytes': path.stat().st_size,
            'basis': stack.basis,
            'coverage': 'full_grid' if len(spatial) == len(grid.positions) and not stack.by_position else 'partial_grid',
            'levels': [grid.levels[i] for i in indices],
            'instance_numbers': [_instance(headers[i]) for i in indices],
            'spatial_shape': list(map(int, output_shape[:3])),
            'instance_axis': 3 if len(output_shape) == 4 else axis,
            'affine_ras_mm': output_affine.tolist(),
            'orientation': check['action'],
            'probe_corr': check.get('probe_corr'),
            'flip_axis': flip,
        }
    finally:
        # Release the mapping before closing the temporary file on Windows.
        data._mmap.close()


def write_stacks(client, series_dir, series_name, files, headers, grid, *, npz):
    """Stage all outputs and their mapping before releasing the original DICOM."""
    from src.core import convert
    stacks = plan_stacks(headers, grid)
    root = Path(series_dir)
    if any(p.name.lower().endswith(('.nii', '.nii.gz', '.npz')) for p in root.iterdir()):
        raise ValueError('Pre-existing MR volumes prevent safe reconstruction')
    floor = max(0, getattr(client, '_download_low_watermark_gb', 0)) * 1024**3
    plane_size = int(headers[0].Rows) * int(headers[0].Columns) * 4
    if shutil.disk_usage(root).free < floor + 3 * len(files) * plane_size + 2 * 1024**2:
        raise OSError('Insufficient scratch space for repeated MR reconstruction')
    suffix = '.npz' if npz else '.nii.gz'
    outputs = []
    with tempfile.TemporaryDirectory(prefix='.mr-stacks-', dir=root) as folder:
        stage = Path(folder)
        for j, stack in enumerate(stacks, 1):
            role = 'stack' if len(stack.indices) == len(grid.positions) and not stack.by_position else 'part'
            path = stage / f'mr_{j:04d}_{role}{suffix}'
            with tempfile.TemporaryFile(dir=stage) as scratch:
                outputs.append(_write_stack(stack, grid, files, headers, path, scratch))

        metadata = {
            'version': POLICY_VERSION, 'source_instances': len(files),
            'position_count': len(grid.positions), 'temporal_mapping': 'UNVERIFIED',
            'full_grid_outputs': sum(entry['coverage'] == 'full_grid' for entry in outputs),
            'outputs': outputs,
        }
        fixes = ['mirror_relayout'] if any(entry['flip_axis'] is not None for entry in outputs) else []
        action = convert.ORIENTATION_CHECK_MIRROR_CORRECTED if fixes else convert.ORIENTATION_CHECK_OK
        if any(entry['orientation'] not in (convert.ORIENTATION_CHECK_OK,
                                            convert.ORIENTATION_CHECK_MIRROR_CORRECTED) for entry in outputs):
            action = convert.ORIENTATION_CHECK_NOT_VERIFIABLE
        check = {'action': action, 'fixes': fixes, 'message': 'MR spatial stacks, see mr_reconstruction',
                 'probe_corr': min((e['probe_corr'] for e in outputs), default=None)
                 if action != convert.ORIENTATION_CHECK_NOT_VERIFIABLE else None}
        client._ensure_metadata_cache(series_dir, series_name, files, 'MR')
        cache_path = root / 'dicom_metadata_cache.json'
        cache = json.loads(cache_path.read_text(encoding='utf-8')) if cache_path.exists() else {}
        cache['mr_reconstruction'] = metadata
        cache['modality'] = 'MR'
        if not cache.get('records'):
            cache['records'] = [{'SeriesFolder': series_name, 'Modality': 'MR', 'TotalFilesInSeries': len(files)}]
        for record in cache['records']:
            record.update(mr_heterogeneous=True, mr_frame_count=len(files),
                          mr_output_volume_mapping_status='UNVERIFIED',
                          mr_spatial_positions=len(grid.positions),
                          mr_spatial_stacks=metadata['full_grid_outputs'],
                          mr_spatial_parts=len(outputs) - metadata['full_grid_outputs'])
        from src.core.constants import CONVERSION_GEOMETRY_VERSION
        cache['orientation_check'] = dict(check, policy_version=CONVERSION_GEOMETRY_VERSION)
        mapping = stage / cache_path.name
        mapping.write_text(json.dumps(cache, ensure_ascii=False, allow_nan=False), encoding='utf-8')
        names = [entry['output_file'] for entry in outputs]
        published = []
        try:
            for name in names:
                os.replace(stage / name, root / name)
                published.append(root / name)
            os.replace(mapping, cache_path)
            if not npz:
                convert._remove_source_dicoms(series_dir, files)
        except Exception:
            for path in published:
                path.unlink(missing_ok=True)
            raise
    logger.info('MR spatial reconstruction: positions=%d sources=%d full_grid=%d outputs=%d temporal=UNVERIFIED',
                len(grid.positions), len(files), metadata['full_grid_outputs'], len(outputs))
    return dict(success=True, method='python_mr_stacks', conversion_mode='mr_stacks',
                modality='MR', output_files=names, slice_count=len(files), orientation_check=check)


def validate_archive(archive):
    """A surviving part cannot stand in for a whole reconstructed series."""
    folders = defaultdict(dict)
    for item in archive.infolist():
        folder, _, name = item.filename.partition('/')
        if re.fullmatch(r'mr_\d{4,}_(stack|part)\.(nii\.gz|npz)', name):
            if name in folders[folder] or not item.file_size:
                raise ValueError('Duplicate or empty reconstructed MR output')
            folders[folder][name] = item.file_size
    for folder, actual in folders.items():
        try:
            info = archive.getinfo(folder + '/dicom_metadata_cache.json')
            if info.file_size > 8 * 1024**2:
                raise ValueError('Oversized MR reconstruction metadata')
            mapping = json.loads(archive.read(info))['mr_reconstruction']
            entries = mapping['outputs']
            expected = {row['output_file']: row['output_bytes'] for row in entries}
            if (mapping['version'] != POLICY_VERSION or actual != expected or len(entries) != len(actual)
                    or sum(len(row['levels']) for row in entries) != mapping['source_instances']):
                raise ValueError('Incomplete reconstructed MR archive')
        except (KeyError, TypeError, AttributeError, zipfile.BadZipFile) as exc:
            raise ValueError('Missing or corrupt MR output mapping') from exc
