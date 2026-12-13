"""Offline K25 fixtures. Generated DICOM files only, no PACS or shared data."""
import gzip
import json
from pathlib import Path
from types import SimpleNamespace

import nibabel as nib
import numpy as np
import pydicom
import pytest
from pydicom.dataset import FileDataset, FileMetaDataset
from pydicom.uid import ExplicitVRLittleEndian, MRImageStorage, generate_uid

from src.core import convert, mr_stacks


def _pixels(index, shape=(24, 28)):
    plane = np.random.default_rng(index).integers(1, 4096, shape, dtype=np.uint16)
    plane[0, 0] = index + 1
    return plane


def _series(root, levels, *, labels=None, direction=1, oblique=False, shape=(24, 28)):
    root.mkdir(exist_ok=True)
    study, series, frame = (generate_uid() for _ in range(3))
    files = []
    for i, z in enumerate(levels):
        meta = FileMetaDataset()
        meta.TransferSyntaxUID = ExplicitVRLittleEndian
        meta.MediaStorageSOPClassUID = MRImageStorage
        meta.MediaStorageSOPInstanceUID = generate_uid()
        ds = FileDataset(None, {}, file_meta=meta, preamble=bytes(128))
        ds.Modality, ds.SOPClassUID = 'MR', MRImageStorage
        ds.StudyInstanceUID, ds.SeriesInstanceUID, ds.FrameOfReferenceUID = study, series, frame
        ds.SOPInstanceUID = meta.MediaStorageSOPInstanceUID
        ds.InstanceNumber = i + 1
        ds.SeriesNumber, ds.SeriesDescription = 102, 'SYNTHETIC_MR'
        ds.ImageType = ['ORIGINAL', 'SECONDARY' if i in (1, 9) else 'PRIMARY', 'M', 'ND']
        ds.MRAcquisitionType = '3D'
        ds.Manufacturer = 'SIEMENS'
        ds.EchoTime, ds.RepetitionTime, ds.EchoNumbers = 2.39, 5.16, 1
        ds.PatientName = 'OFFLINE^PRIVATE'
        ds.PatientID = 'SYNTHETIC_PRIVATE_KEY'
        if labels is not None:
            ds.TemporalPositionIdentifier = labels[i]
        ds.ContentTime = f'100000.{i:06d}'
        ds.ImageOrientationPatient = [direction, 0, 0, 0, 1, 0]
        ds.ImagePositionPatient = [12.5, 8, round(-120 + z * 1.1, 4)]
        if oblique:
            # All slices share the same scanner Z. SliceLocation is deliberately wrong.
            ds.ImageOrientationPatient = [0, 0, direction, .6, .8, 0]
            ds.ImagePositionPatient = [round(.88 * z, 4), round(-.66 * z, 4), 12.5]
        ds.SliceLocation = 77
        ds.SliceThickness, ds.PixelSpacing = 1.1, [.88542, .81]
        ds.Rows, ds.Columns = shape
        ds.PhotometricInterpretation = 'MONOCHROME2'
        ds.SamplesPerPixel, ds.PixelRepresentation = 1, 0
        ds.BitsAllocated, ds.BitsStored, ds.HighBit = 16, 12, 11
        ds.RescaleSlope, ds.RescaleIntercept = .5, -20
        ds.PixelData = _pixels(i, shape).tobytes()
        path = root / f'image_{len(levels)-i:04d}.dcm'
        ds.save_as(path)
        files.append(str(path))
    return files


@pytest.fixture
def client():
    noop = lambda *a, **kw: None
    return SimpleNamespace(
        _is_dicom_file=lambda f: str(f).endswith('.dcm'),
        _sanitize_folder_name=lambda s: s, _generate_series_preview=noop,
        _write_minimal_cache=noop, _ensure_metadata_cache=noop,
        _cache_metadata_for_series=noop, _record_orientation_check=noop,
        _assess_series_quality_converted=lambda *a, **kw:
            dict(qc_mode='all', low_quality=0, low_quality_ratio=0),
    )


def _native(monkeypatch, exit_code, shape=(28, 24, 13)):
    calls = []

    def run(cmd, **kw):
        if '-h' in cmd:
            return SimpleNamespace(returncode=0)
        parent = Path(cmd[cmd.index('-o')+1])
        calls.append(parent)
        vol = np.arange(np.prod(shape), dtype=np.float32).reshape(shape)
        nib.save(nib.Nifti1Image(vol, np.eye(4)), parent / 'partial.nii.gz')
        (parent / 'partial.bval').write_text('0')
        return SimpleNamespace(returncode=exit_code, stdout='repeated', stderr='')

    monkeypatch.setattr(convert, '_run_subprocess_with_timeout', run)
    monkeypatch.setattr(convert.time, 'sleep', lambda _: None)
    return calls


def _convert(client, root, files, fmt='nifti', discover=False):
    entry = convert.convert_to_npz if fmt == 'npz' else convert.convert_dicom_to_nifti
    shuffled = files[1::2] + files[::2]
    return entry(client, str(root), 'MR', None if discover else shuffled,
                 pydicom.dcmread(files[0]), 'MR')


def _mapping(root):
    record = json.loads((root / 'dicom_metadata_cache.json').read_text(encoding='utf8'))
    evidence = record['mr_reconstruction']
    assert record['records'][0]['mr_heterogeneous'] is True
    assert record['records'][0]['mr_output_volume_mapping_status'] == 'UNVERIFIED'
    assert evidence['temporal_mapping'] == 'UNVERIFIED'
    assert 'PRIVATE' not in json.dumps(evidence)
    return evidence


def _check_outputs(root, mapping, originals, shape=(24, 28)):
    seen = []
    for entry in mapping['outputs']:
        path = root / entry['output_file']
        img = nib.load(path)
        assert img.header.get_xyzt_units() == ('mm', 'unknown')
        assert np.linalg.det(img.affine[:3, :3]) != 0
        assert np.isfinite(img.affine).all()
        assert np.allclose(img.affine, entry['affine_ras_mm'], atol=.001)
        data = np.asanyarray(img.dataobj)
        assert data.dtype == np.float32
        for z, instance in enumerate(entry['instance_numbers']):
            seen.append(instance)
            plane = data[:, :, 0, z] if data.ndim == 4 else data[:, :, z]
            if entry['flip_axis'] is not None:
                plane = np.flip(plane, axis=entry['flip_axis'])
            assert np.array_equal(plane, _pixels(instance - 1, shape) * np.float32(.5) - 20)
            ds = originals[instance - 1]
            axes = np.array(ds.ImageOrientationPatient).reshape(2, 3)
            for r, c in ((0, 0), (shape[0]-1, shape[1]-1)):
                output_col = shape[1]-1-c if entry['flip_axis'] == 1 else c
                world = img.affine @ [r, output_col, z if data.ndim == 3 else 0, 1]
                expected = (ds.ImagePositionPatient + axes[0] * ds.PixelSpacing[1] * c
                            + axes[1] * ds.PixelSpacing[0] * r)
                assert np.allclose(world[:3] * [-1, -1, 1], expected, atol=.001)
    assert sorted(seen) == list(range(1, len(originals) + 1))
    assert not list(root.rglob('*.dcm')) and not list(root.glob('.mr-*'))


@pytest.mark.parametrize('count', [481, 486, 501, 483])
def test_production_distributions(count, client, tmp_path):
    # Three complete nonmonotonic or monotonic spatial sweeps plus a scattered subset.
    step = 5 if count in (486, 483) else 1
    levels = [(i * step) % 144 for i in range(432)] + [(i * 11) % 144 for i in range(count-432)]
    files = _series(tmp_path, levels)
    headers = [pydicom.dcmread(p, stop_before_pixels=True) for p in files]
    result = _convert(client, tmp_path, files)
    assert result['success'], result
    evidence = _mapping(tmp_path)
    assert (evidence['source_instances'], evidence['position_count'], evidence['full_grid_outputs']) == (count, 144, 3)
    assert [e['basis'] for e in evidence['outputs'][:3]] == ['repeated_instance_order'] * 3
    assert all(len(e['levels']) == 1 for e in evidence['outputs'][3:])
    assert sorted(result['output_files']) == sorted(p.name for p in tmp_path.glob('*.nii*'))
    _check_outputs(tmp_path, evidence, headers)


@pytest.mark.parametrize('exit_code', [0, 1])
@pytest.mark.parametrize('oblique,direction', [(False, -1), (True, 1)])
def test_native_flat_or_leftover_never_delivered(tmp_path, monkeypatch, client, exit_code, oblique, direction):
    calls = _native(monkeypatch, exit_code)
    files = _series(tmp_path, [1, 3, 0, 2] * 3 + [2], direction=direction, oblique=oblique)
    original = [pydicom.dcmread(p) for p in files]
    assert _convert(client, tmp_path, files)['success']
    assert len(calls) == 1 and not calls[0].exists()
    assert not list(tmp_path.rglob('partial*'))
    evidence = _mapping(tmp_path)
    assert evidence['full_grid_outputs'] == 3
    if direction == -1:
        assert all(o['flip_axis'] == 1 for o in evidence['outputs'][:3])
    _check_outputs(tmp_path, evidence, original)


def test_explicit_mr_labels_outrank_instance_number_and_split_gaps(tmp_path, monkeypatch, client):
    _native(monkeypatch, 0)
    levels = [3, 2, 0, 0, 1, 1, 2, 3, 0, 2, 3]
    labels = [1, 2, 1, 2, 2, 1, 1, 2, 3, 3, 3]
    files = _series(tmp_path, levels, labels=labels)
    original = [pydicom.dcmread(p) for p in files]
    assert _convert(client, tmp_path, files)['success']
    evidence = _mapping(tmp_path)
    assert [o['instance_numbers'] for o in evidence['outputs']] == [[3, 6, 7, 1], [4, 5, 2, 8], [10, 11], [9]]
    assert {e['basis'] for e in evidence['outputs']} == {'dicom_attributes'}
    _check_outputs(tmp_path, evidence, original)


def test_unrelated_orders_kept_by_location_without_invented_volumes(tmp_path, monkeypatch, client):
    _native(monkeypatch, 1)
    files = _series(tmp_path, [0, 1, 2, 3, 0, 3, 2, 1, 0])
    original = [pydicom.dcmread(p) for p in files]
    assert _convert(client, tmp_path, files)['success']
    evidence = _mapping(tmp_path)
    assert evidence['full_grid_outputs'] == 0
    assert [o['instance_numbers'] for o in evidence['outputs']] == [[1, 5, 9], [2, 8], [3, 7], [4, 6]]
    assert {e['basis'] for e in evidence['outputs']} == {'same_position'}
    _check_outputs(tmp_path, evidence, original)


@pytest.mark.parametrize('discover', [False, True])
def test_npz_mr_spatial_outputs_and_cleanup(tmp_path, monkeypatch, client, discover):
    _native(monkeypatch, 1)
    files = _series(tmp_path, [2, 0, 1] * 2 + [1])
    result = _convert(client, tmp_path, files, 'npz', discover=discover)
    assert result['success'], result
    mapping = _mapping(tmp_path)
    assert mapping['full_grid_outputs'] == 2
    assert {p.name for p in tmp_path.iterdir()} == {'dicom_metadata_cache.json', *result['output_files']}
    for output in mapping['outputs']:
        with np.load(tmp_path / output['output_file'], allow_pickle=False) as arr:
            values = arr['data']
            assert values.shape == (len(output['instance_numbers']), 24, 28)
            assert output['instance_axis'] == 0
            assert list(values.shape) == output['spatial_shape']
            for z, instance in enumerate(output['instance_numbers']):
                assert np.array_equal(values[z], _pixels(instance - 1) * np.float32(.5) - 20)
                world = np.array(output['affine_ras_mm']) @ [z, 0, 0, 1]
                assert np.allclose(world[:3], [-12.5, -8, -120 + output['levels'][z] * 1.1])


@pytest.mark.parametrize('fault', [
    'FrameOfReferenceUID', 'SeriesInstanceUID', 'StudyInstanceUID', 'SOPInstanceUID',
    'PixelSpacing', 'ImagePositionPatient', 'ImageOrientationPatient', 'PixelData', 'blank',
    'nonuniform', 'invalid_scale', 'no_frame', 'stale_volume', 'low_disk', 'truncated', 'wrong_pixel',
])
def test_invalid_geometry_or_failed_write_never_promoted(tmp_path, monkeypatch, client, fault):
    _native(monkeypatch, 1)
    files = _series(tmp_path, [0, 1, 2, 3] * 3 + [2])
    ds = pydicom.dcmread(files[-1])
    if fault == 'SOPInstanceUID':
        ds.SOPInstanceUID = pydicom.dcmread(files[0]).SOPInstanceUID
    elif fault.endswith('UID'):
        setattr(ds, fault, generate_uid())
    elif fault == 'no_frame':
        del ds.FrameOfReferenceUID
    elif fault == 'PixelSpacing':
        ds.PixelSpacing = [.7, .9]
    elif fault == 'PixelData':
        del ds.PixelData
    elif fault == 'blank':
        ds.PixelData = bytes(len(ds.PixelData))
    elif fault == 'ImagePositionPatient':
        ds.ImagePositionPatient[1] += 4
    elif fault == 'ImageOrientationPatient':
        ds.ImageOrientationPatient = [0, 1, 0, 1, 0, 0]
    elif fault == 'nonuniform':
        ds.ImagePositionPatient[2] += .3
    elif fault == 'invalid_scale':
        ds.RescaleSlope = '0'
    elif fault == 'low_disk':
        client._download_low_watermark_gb = 10**9
    elif fault == 'stale_volume':
        (tmp_path / 'stale.nii.gz').write_bytes(b'unrelated')
    else:
        save = nib.save

        def corrupt(img, path):
            save(img, path)
            if Path(path).name.startswith('mr_0002_'):
                data = Path(path).read_bytes()
                if fault == 'truncated':
                    data = data[:-5]
                else:
                    raw = bytearray(gzip.decompress(data))
                    raw[-1] ^= 1
                    data = gzip.compress(raw)
                Path(path).write_bytes(data)

        monkeypatch.setattr(nib, 'save', corrupt)
    ds.save_as(files[-1])
    before = sorted(p.name for p in tmp_path.iterdir())
    with np.errstate(invalid='raise', divide='raise'):
        result = _convert(client, tmp_path, files)
    assert not result['success'], result
    assert sorted(p.name for p in tmp_path.iterdir()) == before


def test_regular_native_four_dimensional_reference_stays_native(tmp_path, client):
    (tmp_path / 'dicom_metadata_cache.json').write_text('{}')
    files = _series(tmp_path, list(range(12)) * 3)
    result = _convert(client, tmp_path, files)
    assert result['success'], result
    assert result['method'] == 'dcm2niix'
    img = nib.load(tmp_path / result['output_file'])
    assert img.shape == (28, 24, 12, 3)
    assert not list(tmp_path.glob('*.dcm'))
    assert not list(tmp_path.glob('.mr-*'))


def test_native_multiple_valid_outputs_survive_npz(tmp_path, monkeypatch, client):
    files = _series(tmp_path, list(range(4)) * 2)

    def native(cmd, **kw):
        if '-o' in cmd:
            parent = Path(cmd[cmd.index('-o')+1])
            for j in (1, 2):
                vol = np.full((28, 24, 4), j, dtype=np.float32)
                nib.save(nib.Nifti1Image(vol, np.eye(4)), parent / f'image{j}.nii.gz')
        return SimpleNamespace(returncode=0, stdout='', stderr='')

    monkeypatch.setattr(convert, '_run_subprocess_with_timeout', native)
    result = _convert(client, tmp_path, files, 'npz')
    assert result['success'] and result['output_files'] == ['image1.npz', 'image2.npz']
    for j, name in enumerate(result['output_files'], 1):
        with np.load(tmp_path / name) as arr:
            assert np.all(arr['data'] == j)
    assert not list(tmp_path.rglob('*.dcm')) and not list(tmp_path.rglob('*.nii*'))


def test_native_retry_gets_fresh_directory(tmp_path, monkeypatch, client):
    files = _series(tmp_path, list(range(4)))
    calls = []

    def native(cmd, **kw):
        if '-o' in cmd:
            parent = Path(cmd[cmd.index('-o')+1])
            assert not list(parent.iterdir())
            calls.append(parent)
            vol = np.arange(24 * 28 * 4, dtype=np.float32).reshape(28, 24, 4)
            nib.save(nib.Nifti1Image(vol, np.eye(4)), parent / f'image{len(calls)}.nii.gz')
            if len(calls) == 1:
                return SimpleNamespace(returncode=1, stderr='temporary file lock')
        return SimpleNamespace(returncode=0, stdout='', stderr='')

    monkeypatch.setattr(convert, '_run_subprocess_with_timeout', native)
    monkeypatch.setattr(convert.time, 'sleep', lambda _: None)
    (tmp_path / 'dicom_metadata_cache.json').write_text('{}')
    result = _convert(client, tmp_path, files)
    assert result['success'], result
    assert result['output_file'] == 'image2.nii.gz' and len(set(calls)) == 2
    assert {p.name for p in tmp_path.iterdir()} == {'image2.nii.gz', 'dicom_metadata_cache.json'}


@pytest.mark.parametrize('fault', ['lost', 'short', 'extra', 'mapping'])
def test_zip_validates_every_mr_output(tmp_path, monkeypatch, client, fault):
    import zipfile
    from src.utils.packaging import create_result_zip
    _native(monkeypatch, 1)
    source = tmp_path / 'organized'
    source.mkdir()
    folder = source / '102_example'
    files = _series(folder, [0, 1, 2, 3] * 3 + [1])
    result = _convert(client, folder, files)
    assert result['success']
    retrieval = dict(total_series=1, completed_series=1, filtered_series=0, failed_series=0, unattempted_series=0)

    def pack():
        return create_result_zip(str(source), 'syn', str(tmp_path), include_subdirs=[folder.name], retrieval=retrieval)

    path = Path(pack())
    good = path.read_bytes()
    with zipfile.ZipFile(path) as z:
        assert z.testzip() is None
        assert len([s for s in z.namelist() if s.endswith('.nii.gz')]) == 4
    if fault == 'lost':
        (folder / result['output_files'][2]).unlink()
    elif fault == 'short':
        (folder / result['output_files'][-1]).write_bytes(b'broken')
    elif fault == 'mapping':
        (folder / 'dicom_metadata_cache.json').unlink()
    else:
        (folder / 'mr_0099_part.nii.gz').write_bytes(b'unknown')
    with pytest.raises(ValueError, match='MR'):
        pack()
    assert path.read_bytes() == good and not list(tmp_path.glob('*.partial'))


@pytest.mark.parametrize('oblique', [True, False])
def test_npz_repeats_at_one_position_preserve_physical_coordinates(tmp_path, monkeypatch, client, oblique):
    _native(monkeypatch, 1)
    files = _series(tmp_path, [0, 1, 2, 1, 2, 0, 2], oblique=oblique, direction=-1)
    original = [pydicom.dcmread(p) for p in files]
    result = _convert(client, tmp_path, files, 'npz')
    assert result['success'], result
    for entry in _mapping(tmp_path)['outputs']:
        with np.load(tmp_path / entry['output_file']) as arr:
            values = arr['data']
            assert list(values.shape[:3]) == entry['spatial_shape']
            assert entry['instance_axis'] == 3
            for j, instance in enumerate(entry['instance_numbers']):
                source = original[instance-1]
                for row, col in ((0, 0), (23, 27), (7, 19)):
                    axes = np.array(source.ImageOrientationPatient).reshape(2, 3)
                    world = (source.ImagePositionPatient + axes[0] * source.PixelSpacing[1] * col
                             + axes[1] * source.PixelSpacing[0] * row)
                    voxel = np.linalg.inv(entry['affine_ras_mm']) @ [*(-world[:2]), world[2], 1]
                    assert np.allclose(voxel, np.round(voxel), atol=1e-4, rtol=0)
                    idx = tuple(np.round(voxel[:3]).astype(int))
                    assert values[(*idx, j)] == float(source.pixel_array[row, col]) * .5 - 20


@pytest.mark.parametrize('fixture', ['MR_small.dcm', 'MR_small_RLE.dcm'])
def test_real_pydicom_mr_pixel_payload_roundtrip(tmp_path, monkeypatch, client, fixture):
    _native(monkeypatch, 1)
    path = Path(pydicom.__file__).parent / 'data' / 'test_files' / fixture
    if not path.exists():
        pytest.skip('pydicom distribution omits packaged reference images')
    original = pydicom.dcmread(path)
    files = _series(tmp_path, [0, 1, 2] * 2 + [0], shape=(64, 64))
    for name in files:
        ds = pydicom.dcmread(name)
        ds.file_meta.TransferSyntaxUID = original.file_meta.TransferSyntaxUID
        for tag in ('PixelData', 'BitsStored', 'BitsAllocated', 'HighBit', 'PixelRepresentation'):
            ds[tag] = original[tag]
        ds.RescaleSlope, ds.RescaleIntercept = 1, 0
        ds.save_as(name)
    result = _convert(client, tmp_path, files)
    assert result['success'], result
    for entry in _mapping(tmp_path)['outputs']:
        data = np.asanyarray(nib.load(tmp_path / entry['output_file']).dataobj)
        for z in range(data.shape[2]):
            assert np.array_equal(data[:, :, z], original.pixel_array)
