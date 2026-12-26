"""Research volume policy and ordinary-download controls, all offline."""
import gzip
import json
import math
import shutil
import struct
import zipfile
from pathlib import Path
from types import SimpleNamespace

import nibabel as nib
import numpy as np
import pydicom
import pytest
from pydicom.dataset import Dataset
from pydicom.uid import (CTImageStorage, EnhancedMRImageStorage, MRImageStorage, SecondaryCaptureImageStorage,
                         SegmentationStorage, MultiFrameTrueColorSecondaryCaptureImageStorage)

from src.client.unified import DICOMDownloadClient
from src.core import constants, convert, mr_stacks, organize, qc
from src.core.series_filter import VolumeEvidence, instance_exclusion, is_mosaic, mosaic_count, screen_upload
from src.utils import cache, packaging
from test_mr_stacks import _convert, _series, client

AX = [1, 0, 0, 0, 1, 0]
COR = [1, 0, 0, 0, 0, 1]
SAG = [0, 1, 0, 0, 0, 1]


def item(**values):
    ds = Dataset()
    for name, value in values.items():
        setattr(ds, name, value)
    return ds


def mr(index=0, **changes):
    return item(**dict(dict(
        Modality='MR', SOPClassUID=MRImageStorage, Rows=32, Columns=48, PixelSpacing=[1, 1],
        ImageType=['ORIGINAL', 'PRIMARY'], ImageOrientationPatient=AX,
        ImagePositionPatient=[0, 0, index], InstanceNumber=index + 1, SeriesDescription='T1WI',
    ), **changes))


def check(headers):
    evidence = VolumeEvidence()
    for ds in headers:
        evidence.add(ds)
    return evidence.exclusion()


@pytest.mark.parametrize('description', [
    'localiser', 'sUrVeY', 'AAHScout', '3-Plane', '3pl', 'three plane localizer',
    'DWI_定位', 'T1WI 三平面', 'T2_MAP loc', 'POSDISP', 'DWI KEY_IMAGES', 'keyframe',
    'ADC_ROI', 'ADC_ROI16', 'rCBF - mask', 'eADC screen capture', 'Dose report ADC',
    'Dose Record', 'RDSR', 'Dixon AI Result', 'uAI_nodule_feature', 'ADC CAD',
    'ADC_Segmentation', 'T1WI_SCREEN_SAVE', 'TTP SNAPSHOT', 'DWI HEATMAP', 'CSA BLACK IMAGE',
    'ADC 报告截图', 'T1WI_MIP', 'ADC 关键帧', 'TTP LABEL_MAP', 'DWI fusion',
])
@pytest.mark.parametrize('origin', ['ORIGINAL', 'DERIVED'])
def test_explicit_auxiliary_wins_over_clinical_name_and_origin(description, origin):
    ds = mr(SeriesDescription=description, ImageType=[origin, 'PRIMARY', 'ADC'])
    assert instance_exclusion(ds)
    assert organize._is_derived_series(description, ds.ImageType, 'MR')
    assert not instance_exclusion(ds, exclude_derived=False)


@pytest.mark.parametrize('desc,mod,it', [
    ('T1WI', 'MR', 'ORIGINAL\\SECONDARY'), ('T1_MPRAGE', 'MR', 'ORIGINAL\\PRIMARY'),
    ('MRCP THICK SLAB', 'MR', 'ORIGINAL'), ('SPAIR', 'MR', 'ORIGINAL'),
    ('4D-TRAK KEYHOLE', 'MR', 'ORIGINAL'), ('VELOCITY', 'MR', 'ORIGINAL'),
    ('THYROID', 'CT', 'ORIGINAL'), ('chest iDose', 'CT', 'ORIGINAL'),
    ('Lung Nodule FU Low Dose', 'CT', 'ORIGINAL'), ('AI_RECON T1WI', 'MR', 'ORIGINAL'),
    ('AI_Denoise T2WI', 'MR', 'ORIGINAL'), ('T1WI', 'MR', 'DERIVED\\PRIMARY'),
    ('Sag T1', 'MR', 'ORIGINAL\\SECONDARY\\PROJECTION IMAGE'),
    ('MRA', 'MR', 'DERIVED\\SECONDARY\\SUBTRACT'),
    ('Spine', 'DX', 'DERIVED\\SECONDARY\\SPINE'), ('Chest', 'DR', 'DERIVED\\PRIMARY'),
    ('Processed', 'MG', 'DERIVED\\PRIMARY'), ('AX', 'MR', 'DERIVED\\PRIMARY\\EADC'),
    ('DIFFUSION', 'MR', 'DERIVED'), ('T2 MAP', 'MR', 'DERIVED'),
    ('T1 MAP', 'MR', 'DERIVED'), ('ADC', 'MR', 'DERIVED'),
    ('rCBF', 'MR', 'DERIVED'), ('rCBV map', 'MR', 'DERIVED'),
    ('ASL CBF', 'MR', 'DERIVED'), ('MTT', 'MR', 'DERIVED'),
    ('Tmax', 'CT', 'DERIVED'), ('TTP', 'MR', 'DERIVED'),
    ('EPI', 'MR', 'DERIVED\\PRIMARY\\MOSAIC'),
])
def test_preserve_diagnostic_and_quantitative_volumes(desc, mod, it):
    assert not constants.is_derived_series(desc, it, modality=mod)[0]
    assert not organize._is_derived_series(desc, it, mod)


@pytest.mark.parametrize('field,content', [
    ('ProtocolName', 'Localizer'), ('ProtocolName', '3_plane'), ('ProtocolName', 'survey'),
    ('ImageType', ['ORIGINAL', 'PRIMARY', 'LOCALIZER']),
    ('SOPClassUID', MultiFrameTrueColorSecondaryCaptureImageStorage),
    ('SOPClassUID', SecondaryCaptureImageStorage), ('SOPClassUID', SegmentationStorage),
    ('Modality', 'SEG'), ('Modality', 'SC'), ('Modality', 'RTDOSE'),
])
def test_object_role_outranks_misleading_adc(field, content):
    ds = mr(SeriesDescription='ADC', **{field: content})
    assert instance_exclusion(ds, research=True)


def test_explicit_modality_and_custom_keywords():
    assert instance_exclusion(mr(Modality='KO'), keywords=[], exclude_derived=False)
    assert not instance_exclusion(mr(Modality='DX', SOPClassUID=SecondaryCaptureImageStorage))
    assert not constants.is_derived_series('SYNTH', 'original', keywords=['zzz'])[0]
    assert constants.is_derived_series('sYnTh', 'original', keywords=['Synth'])[0]
    assert not constants.is_derived_series('THICK', 'ORIGINAL', keywords=['other'])[0]


@pytest.mark.parametrize('n', [481, 486, 501, 483])
def test_research_excludes_entire_historical_grid_regardless_of_order(n):
    headers = [mr(i % 144, SeriesDescription='(1) New Series') for i in range(n)]
    assert check(headers[1::2] + headers[::2]) == 'mixed_or_partial_volume'
    # The independent, complete 119 x 4 control has the same generic label.
    if n == 481:
        assert not check(mr(i % 119, InstanceNumber=i+1, SeriesDescription='New Series') for i in range(476))


def test_explicit_groups_complementary_holes_are_not_one_volume():
    assert check([mr(i, TemporalPositionIdentifier=i % 2 + 1) for i in range(12)]) == 'mixed_or_partial_volume'
    assert not check(mr(i % 6, TemporalPositionIdentifier=i // 6 + 1) for i in range(12))
    assert check(mr(i, EchoTime=5 if i == 2 else 15) for i in range(6)) == 'mixed_or_partial_volume'
    assert check(mr(i) for i in [0, 1, 3, 4]) == 'nonuniform_spacing'
    assert check(mr(0) for _ in range(15)) == 'single_spatial_position'


def ct_grid(positions):
    return [mr(i, Modality='CT', SOPClassUID=CTImageStorage, SeriesDescription='Chest iDose',
               FrameOfReferenceUID='1.2.3', SliceThickness=1, ConvolutionKernel='B',
               PhotometricInterpretation='MONOCHROME2',
               ImagePositionPatient=[0.2 * z, 0, z], AcquisitionNumber=1 + (i >= len(positions) // 2))
            for i, z in enumerate(positions)]


@pytest.mark.parametrize('depth', [71, 472])
def test_ct_split_acquisition_is_one_physical_grid(depth):
    headers = ct_grid(list(range(depth)))
    assert not check(headers[1::2] + headers[::2])
    for ds in headers:
        ds.Modality, ds.SOPClassUID = 'MR', MRImageStorage
        ds.ImagePositionPatient[0] = 0
    assert check(headers) == 'mixed_acquisition_groups'


@pytest.mark.parametrize('change', ['offset', 'reversed_axes', 'kernel', 'energy', 'missing_spacing',
                                    'missing_reference', 'missing_level', 'coarse_grid', 'overlap',
                                    'different_temporal_positions'])
def test_ct_acquisition_relaxation_requires_one_corroborated_grid(change):
    positions = {'missing_level': [0, 1, 2, 4, 5, 6], 'coarse_grid': [0, 2, 4, 6, 8, 10],
                 'overlap': [0, 1, 2, 2, 3, 4]}.get(change, list(range(6)))
    headers = ct_grid(positions)
    if change == 'coarse_grid':
        for ds in headers:
            ds.SpacingBetweenSlices = 1
    for ds in headers[3:]:
        if change == 'offset':
            ds.ImagePositionPatient[0] += 1
        elif change == 'reversed_axes':
            ds.ImageOrientationPatient = [-1, 0, 0, 0, -1, 0]
        elif change == 'kernel':
            ds.ConvolutionKernel = 'C'
        elif change == 'energy':
            ds.MultienergyCTAcquisition = 'YES'
        elif change == 'missing_spacing':
            del ds.PixelSpacing
        elif change == 'missing_reference':
            del ds.FrameOfReferenceUID
    if change == 'different_temporal_positions':
        for ds in headers:
            ds.TemporalPositionIdentifier = ds.AcquisitionNumber
    assert check(headers)


def test_complex_localizer_not_identifiable_by_first_image_or_count():
    for orientations in ((AX, COR, SAG), (SAG, AX), (AX, SAG, AX)):
        headers = [mr(i, ImageOrientationPatient=axis,
                      ImagePositionPatient=([0, 0, i] if axis == AX else [0, i, 0] if axis == COR else [i, 0, 0]))
                   for axis in orientations for i in range(17)]
        assert check(headers) == 'mixed_plane_orientations'
        assert check(reversed(headers)) == 'mixed_plane_orientations'
    assert check([mr(i) for i in range(35)] + [mr(35, ImageOrientationPatient=COR)]) == 'mixed_plane_orientations'


def test_parallel_orthogonal_in_plane_rotation_and_oblique_are_not_localizers():
    assert not check([mr(0), mr(1, ImageOrientationPatient=[0, 1, 0, 1, 0, 0]), mr(2)])
    a = math.radians(37)
    normal = [0, -math.sin(a), math.cos(a)]
    axis = [1, 0, 0, 0, math.cos(a), math.sin(a)]
    assert not check(mr(i, ImageOrientationPatient=axis, ImagePositionPatient=[i*n for n in normal])
                     for i in range(37))
    assert not check(mr(i, ImageOrientationPatient=[1, 0, 0, 0, 1, i*.000001]) for i in range(8))


@pytest.mark.parametrize('issue', ['matrix', 'rgb', 'absent', 'degenerate', 'position'])
def test_unverified_geometry_cannot_become_research_volume(issue):
    v = {'matrix': dict(Rows=111), 'rgb': dict(SamplesPerPixel=3), 'absent': dict(ImageOrientationPatient=None),
         'degenerate': dict(ImageOrientationPatient=[1, 0, 0, 1, 0, 0]), 'position':dict(ImagePositionPatient=None)}
    assert check([mr(0), mr(1, **v[issue])])


def enhanced():
    shared = item(PlaneOrientationSequence=[item(ImageOrientationPatient=AX)])
    per = [item(PlanePositionSequence=[item(ImagePositionPatient=[0, 0, i])]) for i in range(21)]
    return mr(SOPClassUID=EnhancedMRImageStorage, NumberOfFrames=21, ImageOrientationPatient=COR,
              SharedFunctionalGroupsSequence=[shared], PerFrameFunctionalGroupsSequence=per)


def test_enhanced_mr_uses_every_frame_and_shared_orientation():
    ds = enhanced()
    assert not check([ds])
    ds.PerFrameFunctionalGroupsSequence[18].PlaneOrientationSequence = [item(ImageOrientationPatient=SAG)]
    assert check([ds]) == 'mixed_plane_orientations'
    ds = enhanced()
    ds.PerFrameFunctionalGroupsSequence[-1].MRImageFrameTypeSequence = [
        item(FrameType=['ORIGINAL', 'PRIMARY', 'LOCALIZER', 'NONE'])]
    assert instance_exclusion(ds) == 'auxiliary_frame'
    ds = enhanced()
    ds.NumberOfFrames = 22
    assert check([ds]) == 'unverified_frame_count'


def test_research_annotated_new_series_needs_more_than_an_ambiguous_name():
    def annotated(i, name):
        ds = mr(i % 119, InstanceNumber=i+1, SeriesDescription=name)
        ds.add_new((0x6000, 0x3000), 'OW', b'\0\0')
        return ds
    assert check(annotated(i, 'New Series') for i in range(4)) == 'annotated_new_series_fragment'
    assert not check(annotated(i, 'T1 MAP') for i in range(16))
    assert not check(annotated(i, 'New Series') for i in range(476))
    assert not check(mr(i, SeriesDescription='New Series') for i in range(4))


@pytest.mark.parametrize('name', [
    'scan_ROI.nii', 'adc_roi1.nii.gz', 'a/b/vol_ROI16.npz', r'folder\file_rOi2.NII.GZ',
    'adc_roi_preview.png', 'adc_ROI2.png', 'roi.nii.gz',
])
def test_overlay_suffix_only(name):
    assert constants.is_overlay_output(name)
    for main in ('THYROID.nii.gz', 'roi/test.nii.gz', 'x_ROI1_extra.nii.gz', 'vol_ROI1.dcm', 'ROI_field.npz'):
        assert not constants.is_overlay_output(main)


def test_equalized_copy_requires_matching_original():
    v = list(map(Path, ['adhoc_Eq.nii.gz', 't1.nii.gz', 't1_Eq_1.nii.gz', 't1_ROI2.nii.gz', 't1_Eq.nii.gz']))
    assert constants.native_primary_volumes(v) == v[:2]
    assert constants.primary_output_name('x_ROI1') == 'x_ROI1_image'


def test_metadata_qc_preview_zip_and_cache_exclude_overlay(tmp_path, monkeypatch):
    from src.core import preview
    root = tmp_path / 'study'
    folder = root / 'volume'
    folder.mkdir(parents=True)
    main = folder / 'mr.nii.gz'
    nib.save(nib.Nifti1Image(np.arange(12*15*9, dtype=np.int16).reshape(12, 15, 9), np.eye(4)), main)
    mask = folder / 'mr_ROI1.nii.gz'
    nib.save(nib.Nifti1Image(np.zeros((12, 15, 9), dtype='uint8'), np.eye(4)), mask)
    (folder/'mr_ROI2.npz').write_bytes(b'not a volume')
    (folder/'mr_ROI_preview.png').write_bytes(b'not a preview')
    files, kind = DICOMDownloadClient._get_converted_files(None, str(folder))
    assert files == [str(main)] and kind == 'nifti'
    scored = qc.assess_series_quality_converted([str(mask), str(main)], 'MR')
    assert scored['low_quality'] == 0 and len(scored['low_quality_details']) == 1
    assert qc.assess_series_quality_converted([str(mask)], 'MR')['qc_mode'] == 'none'
    selected = []
    monkeypatch.setattr(preview, '_generate_3d_triplane_preview',
                        lambda **kw: selected.append(kw['preview_file']) or 'ok')
    preview.generate_series_preview(str(folder), 'mr', dict(success=True, output_file=mask.name,
                                  output_files=[mask.name, main.name]), None, 'MR', lambda s:s)
    assert selected == [str(main)]
    for n, allowed in enumerate([None, ['volume']]):
        z = packaging.create_result_zip(str(root), str(n), str(tmp_path), extra_files=[str(mask)],
                                        include_subdirs=allowed)
        with zipfile.ZipFile(z) as arc:
            assert arc.namelist() == ['volume/mr.nii.gz']
    with zipfile.ZipFile(z, 'a') as out:
        out.writestr('volume/mr_ROI1.nii.gz', b'bad')
    batch = packaging.create_batch_zip([dict(success=True, accession_number='QA', organized_dir=str(root),
                                       result_zip=z)], 'batch', str(tmp_path))
    with zipfile.ZipFile(batch) as arc:
        assert arc.namelist() == ['QA/study/volume/mr.nii.gz']
    assert cache._compute_param_hash('X', {}) != cache._compute_param_hash('X', {'research_volumes': True})
    before = constants.get_filter_rules_fingerprint()
    monkeypatch.setattr(constants, 'RESEARCH_VOLUME_VERSION', 99)
    assert before != constants.get_filter_rules_fingerprint()


def test_qc_env_applies_after_import_and_specific_overrides(monkeypatch):
    monkeypatch.setattr(qc, '_qc_config', None)
    monkeypatch.setenv('QC_DEFAULT_PERCENTILE_LOW', '6.25')
    monkeypatch.setenv('QC_DEFAULT_UNIQUE_COUNT_MIN', '18')
    monkeypatch.setenv('QC_MR_STD_REL_MIN', '0.025')
    config = qc.get_qc_config()
    for mod in ('MR', 'CT', 'DX', 'DEFAULT'):
        for key in ('percentile_low', 'std_rel_min', 'unique_count_min'):
            assert config.get_all_thresholds(mod).get(key, 0) == config.get_threshold(mod, key)
    assert config.get_all_thresholds('MR')['percentile_low'] == 6.25
    assert config.get_all_thresholds('MR')['unique_count_min'] == 32
    assert config.get_all_thresholds('MR')['std_rel_min'] == .025


def _add_overlays(ds):
    for group in (0x6000, 0x6002):
        for key, vr, val in [(0x10, 'US', ds.Rows), (0x11, 'US', ds.Columns), (0x40, 'CS', 'G'),
                             (0x50, 'SS', [1, 1]), (0x100, 'US', 1), (0x102, 'US', 0)]:
            ds.add_new((group, key), vr, val)
        bits = np.zeros([ds.Rows, ds.Columns], dtype=np.uint8)
        if group == 0x6000:
            bits[:6, :6] = 1
        ds.add_new((group, 0x3000), 'OW', np.packbits(bits.ravel(), bitorder='little').tobytes())


@pytest.mark.parametrize('fmt', ['nifti', 'npz'])
@pytest.mark.parametrize('repeat', [1, 2])
def test_bundled_dcm2niix_two_overlays_are_not_source_volumes(client, tmp_path, fmt, repeat):
    files = _series(tmp_path, list(range(6)) * repeat)
    for path in files:
        ds = pydicom.dcmread(path)
        _add_overlays(ds)
        ds.save_as(path)
    (tmp_path/'dicom_metadata_cache.json').write_text('{}')
    client.research_volumes = True
    result = _convert(client, tmp_path, files, fmt)
    assert result['success'], result
    assert not any(constants.is_overlay_output(p) for p in tmp_path.iterdir())
    assert not list(tmp_path.rglob('*.dcm'))
    if fmt == 'nifti':
        assert result['method'] == 'dcm2niix'
        shape = nib.load(next(tmp_path.glob('*.nii.gz'))).shape
        assert shape == (28, 24, 6) + ((2,) if repeat == 2 else ())
    else:
        assert not list(tmp_path.glob('*.nii*'))
        with np.load(next(tmp_path.glob('*.npz'))) as arr:
            assert arr['data'].shape == (6, 24, 28) + ((2,) if repeat == 2 else ())


def _real_mosaic(tmp_path, number=2):
    fixtures = Path(nib.__file__).parent / 'nicom' / 'tests' / 'data'
    files = []
    for n, key in enumerate(['0', '1000'][:number]):
        source = fixtures / ('siemens_dwi_' + key + '.dcm.gz')
        if not source.is_file():
            pytest.skip('NiBabel installation omits its Siemens test data')
        dst = tmp_path / f'MR{n}.dcm'
        dst.write_bytes(gzip.decompress(source.read_bytes()))
        files.append(str(dst))
    return files


@pytest.mark.parametrize('fmt', ['nifti', 'npz'])
@pytest.mark.parametrize('count', [1, 2])
def test_actual_siemens_mosaic_kept_as_full_volumes(client, tmp_path, fmt, count):
    files = _real_mosaic(tmp_path, count)
    ds = pydicom.dcmread(files[0], stop_before_pixels=True)
    assert is_mosaic(ds) and mosaic_count(ds) == 48
    del ds[0x0019, 0x100A]
    assert mosaic_count(ds) == 48   # Siemens CSA image header
    assert not screen_upload(files, research=True)
    client.research_volumes = True
    (tmp_path/'dicom_metadata_cache.json').write_text('{}')
    result = _convert(client, tmp_path, files, fmt)
    assert result['success'], result
    trailing = (2,) if count == 2 else ()
    if fmt == 'nifti':
        assert result['method'] == 'dcm2niix'
        assert nib.load(next(tmp_path.glob('*.nii.gz'))).shape == (128, 128, 48) + trailing
    else:
        with np.load(next(tmp_path.glob('*.npz'))) as arr:
            assert arr['data'].shape == (48, 128, 128) + trailing
        assert not list(tmp_path.glob('*.nii*'))


def test_mosaic_must_not_be_flattened_or_accepted_as_one_slice(tmp_path, client, monkeypatch):
    files = _real_mosaic(tmp_path)
    client.research_volumes = True
    path = tmp_path / 'bad.nii.gz'
    for shape in [(896, 896, 2), (128,128,47,2), (128,128,48), (128,128,48,3)]:
        nib.save(nib.Nifti1Image(np.zeros(shape, dtype=np.uint8), np.eye(4)), path)
        assert mr_stacks.native_mismatch(files, [path], research=True)
    path.unlink()
    monkeypatch.setattr(convert, '_run_subprocess_with_timeout',
                        lambda *a, **k: SimpleNamespace(returncode=1, stdout='', stderr='failed'))
    assert not _convert(client, tmp_path, files)['success']
    assert not list(tmp_path.glob('*.nii*'))
    assert not convert.convert_with_python_libs(client, str(tmp_path), 'MR', files[:1], modality='MR')['success']


@pytest.mark.parametrize('desc', ['BOLD fMRI', 'PWI perfusion', 'DWI', 'EPI', 'New Series'])
def test_mosaic_is_not_a_stack_of_duplicate_positions(desc):
    def tiled(tiles, number=1):
        ds = mr(0, InstanceNumber=number, SeriesDescription=desc, ImageType=['ORIGINAL', 'PRIMARY', 'MOSAIC'])
        ds.add_new((0x0019, 0x0010), 'LO', 'SIEMENS MR HEADER')
        ds.add_new((0x0019, 0x100A), 'US', tiles)
        return ds
    assert not check([tiled(36, i+1) for i in reversed(range(80))])
    assert check([tiled(36), tiled(36)]) == 'unverified_mosaic_order'
    assert check([tiled(36), tiled(36, None)]) == 'unverified_mosaic_order'
    a, b = tiled(36), tiled(36, 2)
    a.TemporalPositionIdentifier, b.TemporalPositionIdentifier = 2, 1
    assert check([a, b]) == 'unverified_mosaic_order'
    b.ImageOrientationPatient = [0, 1, 0, 1, 0, 0]
    assert check([a, b]) == 'mixed_mosaic_axes'
    assert check([tiled(36), tiled(35)]) == 'mixed_mosaic_grid'
    assert check([tiled(36), mr(1)]) == 'mixed_mosaic_and_slices'
    ds = tiled(36)
    ds.ProtocolName = 'SCOUT'
    assert instance_exclusion(ds)


def test_upload_and_direct_conversion_cannot_leak_partial_stacks(client, tmp_path):
    files = _series(tmp_path / 'mixed', list(range(7))*3+[0, 3, 5])
    assert not screen_upload(files)
    assert screen_upload(files, research=True) == 'mixed_or_partial_volume'
    client.research_volumes = True
    assert not _convert(client, tmp_path / 'mixed', files)['success']
    assert not list(tmp_path.rglob('*.nii*'))
    assert not list(tmp_path.rglob('*.npz'))
    assert organize.process_single_series(client, str(tmp_path/'mixed'), 'mixed', str(tmp_path)) is None
    _, info = organize.organize_dicom_files(client, str(tmp_path))
    assert not info


def test_off_axis_finding_at_end_of_an_upload_is_not_skipped(tmp_path):
    files = _series(tmp_path, list(range(24)))
    ds = pydicom.dcmread(files[-1])
    ds.ImageOrientationPatient = COR
    ds.save_as(files[-1])
    assert screen_upload(files, research=True) == 'mixed_plane_orientations'
    ds.ProtocolName = 'survey'
    ds.save_as(files[-1])
    assert screen_upload(files) == 'protocol_localizer'


@pytest.mark.parametrize('profile,tag', [('fractional_eadc', 'EADC'), ('discrete_ttp', 'TTP')])
@pytest.mark.parametrize('ext', ['.nii.gz', '.npz'])
def test_mr_qc_uses_only_verified_map_type(tmp_path, tag, profile, ext):
    data = (np.linspace(0, 1, 32000, dtype=np.float32) if tag == 'EADC' else
            np.resize(np.array([4095]*16 + [100, 200, 300, 400], dtype='int16'), 32000)).reshape(40, 40, 20)
    path = tmp_path / (tag + ext)
    if ext == '.npz':
        np.savez_compressed(path, data=data)
    else:
        nib.save(nib.Nifti1Image(data, np.eye(4)), path)

    def scored(image_type):
        (tmp_path / 'dicom_metadata_cache.json').write_text(json.dumps(
            {'sample_tags': {'ImageType': image_type, 'SeriesDescription': tag}}))
        result = qc.assess_series_quality_converted([str(path)], 'MR', str(tmp_path))
        return result['low_quality_details'][0]

    for fields in ('DERIVED\\PRIMARY\\' + tag, ['DERIVED', 'PRIMARY', tag.lower()]):
        valid = scored(fields)
        assert not valid['is_low_quality'], valid
        assert valid['metrics']['mr_qc_profile'] == profile
    for fields in (None, 'ADC', ['TTP', 'EADC'], 'prefix' + tag):
        assert scored(fields)['is_low_quality']
    assert qc.assess_image_quality_from_array(data.reshape(80, 400), 'MR', image_type=tag).is_low_quality


@pytest.mark.parametrize('data', [
    np.full(10000, 4095), np.zeros(10000), np.arange(10000) % 2, np.linspace(0, .0001, 10000),
    np.resize([4095]*96 + [100, 200, 300, 400], 10000), np.resize([4095]*84 + [100]*13 + [200, 300, 400], 10000),
])
def test_map_profile_never_waives_empty_mask_or_sparse_noise(data):
    for tag in ('EADC', 'TTP'):
        assert qc.assess_image_quality_from_array(data.reshape(20, 25, 20), 'MR', image_type=tag).is_low_quality


def test_report_includes_all_simultaneous_flags():
    result = qc.ImageQualityResult(is_low_quality=True, reasons=['one', 'two', 'three', 'four'])
    assert 'four:1' in qc._summarize_reasons([result], 1)


@pytest.mark.parametrize('changes,reason', [
    ({'PixelSpacing': [1, 2]}, 'invalid_or_mixed_pixel_spacing'),
    ({'ImagePositionPatient': [8, 0, 1]}, 'mixed_in_plane_positions'),
    ({'SeriesInstanceUID': '1.2.6'}, 'mixed_series'),
    ({'FrameOfReferenceUID': '1.2.99'}, 'mixed_frame_of_reference'),
    ({'ImageType': ['DERIVED', 'PRIMARY', 'ADC']}, 'mixed_quantitative_maps'),
    ({'EchoNumbers': 2}, 'mixed_or_partial_volume'),
    ({'DiffusionGradientOrientation': [1, 0, 0]}, 'mixed_or_partial_volume'),
])
def test_incompatible_spatial_or_acquisition_fields(changes, reason):
    defaults = dict(SeriesInstanceUID='1.2.5', FrameOfReferenceUID='1.2.8')
    assert check([mr(i, **dict(defaults, **(changes if i == 1 else {}))) for i in range(6)]) == reason


def test_complementary_acquisitions_and_missing_entire_phases():
    assert check(mr(i, AcquisitionNumber=i % 2 + 1) for i in range(12)) == 'mixed_acquisition_groups'
    assert not check(mr(i, AcquisitionNumber=i + 1) for i in range(12))
    assert not check(mr(i % 8, AcquisitionNumber=i // 8 + 1) for i in range(16))
    assert check(mr(i % 8, TemporalPositionIdentifier=i // 8 + 1, NumberOfTemporalPositions=3)
                 for i in range(16)) == 'missing_temporal_positions'
    assert check(mr(i * 2, SpacingBetweenSlices=1) for i in range(8)) == 'missing_spatial_positions'
    assert not check(mr(i * 2, SliceThickness=1) for i in range(8))  # prescribed gap


def test_repeated_mr_requires_a_consistent_full_permutation_or_phase_labels():
    pattern = [0, 2, 4, 1, 3, 5]
    assert not check(reversed([mr(z, InstanceNumber=i + 1) for i, z in enumerate(pattern * 4)]))
    mixed = pattern + pattern[::-1]
    assert check(mr(z, InstanceNumber=i + 1) for i, z in enumerate(mixed)) == 'unverified_repeated_positions'
    assert not check(mr(z, TemporalPositionIdentifier=i//6 + 1) for i, z in enumerate(mixed))
    assert check(mr(z, InstanceNumber=None) for z in pattern*2) == 'unverified_repeated_positions'


def test_private_siemens_marker_only_is_creator_bound():
    ds = mr(ImageType=['DERIVED', 'PRIMARY'], SeriesDescription='BOLD')
    ds.add_new((0x0019, 0x0010), 'LO', 'OTHER')
    ds.add_new((0x0019, 0x100A), 'US', 36)
    assert not is_mosaic(ds) and instance_exclusion(ds, research=True)
    ds[0x0019, 0x0010].value = 'SIEMENS MR HEADER'
    assert is_mosaic(ds) and not instance_exclusion(ds, research=True)
    ds.SeriesDescription = 'BOLD_ROI'
    assert instance_exclusion(ds, research=True)


def _csa_image(depth):
    """Synthetic Siemens CSA2 fields only. The last mosaic tile is unused."""
    fields = [('NumberOfImagesInMosaic', 'US', 10, [depth]),
              ('SliceNormalVector', 'FD', 4, [0, 0, 1])]
    result = b'SV10\x04\x03\x02\x01' + struct.pack('<ii', len(fields), 77)
    for name, vr, kind, values in fields:
        result += struct.pack('<64si4siii', name.encode(), len(values), vr.encode(), kind, 6, 77)
        for i in range(6):
            data = str(values[i]).encode() + b'\0' if i < len(values) else b''
            result += struct.pack('<iiii', len(data), len(data), 77, len(data))
            result += data + bytes(-len(data) % 4)
    return result


@pytest.mark.parametrize('count,csa_only', [(1, True), (5, False), (5, True)])
def test_siemens_mosaic_exact_voxel_and_time_order(tmp_path, client, count, csa_only):
    files = _series(tmp_path, [0] * count, shape=(128, 128))
    expected = np.zeros((32, 32, 15, count), dtype=np.uint16)
    for time, path in enumerate(files):
        ds = pydicom.dcmread(path)
        ds.SeriesDescription = 'BOLD fMRI' if count == 1 else 'PWI PERFUSION'
        ds.TemporalPositionIdentifier = ds.AcquisitionNumber = time + 1
        ds.NumberOfTemporalPositions = count
        ds.AcquisitionTime = f'1000{time * 2:02d}'
        ds.ImageType = ['ORIGINAL', 'PRIMARY', 'M', 'ND']
        if not csa_only:
            ds.ImageType.append('MOSAIC')
            ds.add_new((0x0019, 0x0010), 'LO', 'SIEMENS MR HEADER')
            ds.add_new((0x0019, 0x100A), 'US', 15)
        ds.add_new((0x0029, 0x0010), 'LO', 'SIEMENS CSA HEADER')
        ds.add_new((0x0029, 0x1010), 'OB', _csa_image(15))
        ds.ScanningSequence, ds.MRAcquisitionType = 'EP', '2D'
        ds.RepetitionTime, ds.EchoTime = 1600, 24
        ds.AcquisitionMatrix = [32, 0, 0, 32]
        ds.PixelSpacing = [2, 2]
        ds.SpacingBetweenSlices = ds.SliceThickness = 2
        ds.RescaleSlope, ds.RescaleIntercept = 1, 0
        pixels = np.zeros((128, 128), dtype=np.uint16)
        for layer in range(15):
            i, j = divmod(layer, 4)
            plane = (np.arange(1024, dtype=np.uint16).reshape(32, 32) + layer * 30 + time * 500)
            pixels[32*i:32*(i+1), 32*j:32*(j+1)] = plane
            expected[:, :, layer, time] = plane.T[:, ::-1]
        ds.PixelData = pixels.tobytes()
        ds.save_as(path)
    assert is_mosaic(ds) and mosaic_count(ds) == 15
    assert not organize._below_minimum(files, 10)
    assert not screen_upload(files, research=True)
    client.research_volumes = True
    (tmp_path/'dicom_metadata_cache.json').write_text('{}')
    result = _convert(client, tmp_path, files)
    assert result['success'], result
    paths = list(tmp_path.glob('*.nii.gz'))
    assert len(paths) == 1
    actual = np.asarray(nib.load(paths[0]).dataobj)
    np.testing.assert_array_equal(actual, expected if count > 1 else expected[..., 0])


def test_mosaic_depth_requires_evidence_and_consistent_counts():
    ds = mr(ImageType=['ORIGINAL', 'PRIMARY', 'MOSAIC'])
    assert check([ds]) == 'unverified_mosaic_depth'
    ds.add_new((0x0029, 0x0010), 'LO', 'SIEMENS CSA HEADER')
    ds.add_new((0x0029, 0x1010), 'OB', _csa_image(15))
    assert not check([ds])
    ds.add_new((0x0019, 0x0010), 'LO', 'SIEMENS MR HEADER')
    ds.add_new((0x0019, 0x100A), 'US', 16)
    assert check([ds]) == 'mixed_mosaic_grid'


@pytest.mark.parametrize('packed', [False, True])
def test_temporal_coverage_with_classic_and_tiled_volumes(packed):
    def make(times, expected=None):
        for i, t in enumerate(times):
            for level in range(1 if packed else 8):
                ds = mr(level, InstanceNumber=i*8+level+1, TemporalPositionIdentifier=t,
                        NumberOfTemporalPositions=expected)
                if packed:
                    ds.add_new((0x0019, 0x0010), 'LO', 'SIEMENS MR HEADER')
                    ds.add_new((0x0019, 0x100A), 'US', 8)
                yield ds
    assert not check(reversed(list(make([1, 2, 3], 3))))
    assert not check(make([None, None, None], 3))
    assert check(make([1, None, 3], 3)) == 'unverified_temporal_position'
    for ids, total in [([1, 2, 4, 5], 5), ([1, 2, 2], 3), ([1, 3], None), ([None, None], 3)]:
        assert check(make(ids, total)) == 'missing_temporal_positions'
    rows = list(make([1, 2]))
    rows[-1].SpacingBetweenSlices = 3
    rows[0].SpacingBetweenSlices = 2
    assert check(rows) == 'mixed_slice_spacing'
    rows = list(make([1, 2]))
    for i, ds in enumerate(rows):
        ds.ImageType = ['DERIVED', 'PRIMARY', 'ADC' if i < len(rows)//2 else 'RCBF']
    assert check(rows) == 'mixed_quantitative_maps'


@pytest.mark.parametrize('fmt', ['nifti', 'npz'])
def test_real_siemens_sheet_position_can_change_between_mosaics(client, tmp_path, fmt):
    fixtures = Path(nib.__file__).parent / 'nicom' / 'tests' / 'data'
    files = []
    for n in range(2):
        source = fixtures / f'{n}.dcm'
        if not source.is_file():
            pytest.skip('NiBabel installation omits its Siemens test data')
        dst = tmp_path / f'MR{n}.dcm'
        shutil.copyfile(source, dst)
        files.append(str(dst))
    a, b = [pydicom.dcmread(p, force=True, stop_before_pixels=True) for p in files]
    assert a.ImagePositionPatient != b.ImagePositionPatient
    assert is_mosaic(a) and mosaic_count(a) == mosaic_count(b) == 48
    assert not organize._below_minimum(files[:1], 10)
    assert not screen_upload(files, research=True)
    client.research_volumes = True
    (tmp_path/'dicom_metadata_cache.json').write_text('{}')
    assert _convert(client, tmp_path, files, fmt)['success']
    if fmt == 'nifti':
        data = np.asarray(nib.load(next(tmp_path.glob('*.nii.gz'))).dataobj)
        assert data.shape == (36, 36, 48, 2)
    else:
        with np.load(next(tmp_path.glob('*.npz'))) as arr:
            data = arr['data']
        assert data.shape == (48, 36, 36, 2)
    assert all(np.ptp(data[..., i]) > 0 for i in range(2))


def test_cache_overlay_rejected_even_without_pacs_plan(tmp_path):
    archive = tmp_path / 'result.zip'
    with zipfile.ZipFile(archive, 'w') as z:
        z.writestr('folder/data.nii.gz', 'main')
        z.writestr('folder/data_ROI2.nii.gz', 'overlay')
    result = cache.copy_from_cache(str(tmp_path), str(tmp_path/'out'), 'synthetic')
    assert not result['success'] and 'overlay' in result['error']


@pytest.mark.parametrize('suffix', ['.nii', '.nii.gz'])
def test_truncated_mosaic_last_volume_rejected_even_with_valid_header(tmp_path, suffix):
    files = _real_mosaic(tmp_path)
    target = tmp_path / ('result' + suffix)
    data = np.arange(128 * 128 * 48 * 2, dtype='int16').reshape(128, 128, 48, 2)
    nib.save(nib.Nifti1Image(data, np.eye(4)), target)
    assert not mr_stacks.native_mismatch(files, [target], research=True)
    with target.open('r+b') as f:
        f.truncate(target.stat().st_size - 1024)
    assert mr_stacks.native_mismatch(files, [target], research=True)


def test_upload_deduplicates_no_mosaic_by_accident(tmp_path):
    files = _real_mosaic(tmp_path)
    assert screen_upload(files + [files[0]], research=True) == 'duplicate_sop_instance'


def test_upload_never_combines_different_studies_or_missing_identities(tmp_path):
    files = _series(tmp_path, [0, 1, 2])
    ds = pydicom.dcmread(files[-1])
    ds.StudyInstanceUID = '1.2.999.700'
    ds.save_as(files[-1])
    assert screen_upload(files, research=True) == 'mixed_studies'
    del ds.SOPInstanceUID
    ds.save_as(files[-1])
    assert screen_upload(files, research=True) == 'missing_volume_identity'


def test_research_rejects_truncated_classic_volume(tmp_path):
    paths = _series(tmp_path, list(range(8)))
    out = tmp_path/'result.nii.gz'
    nib.save(nib.Nifti1Image(np.ones((28, 24, 8), dtype='uint16'), np.eye(4)), out)
    assert not mr_stacks.native_mismatch(paths, [out], research=True)
    with out.open('r+b') as stream:
        stream.truncate(out.stat().st_size - 4)
    assert mr_stacks.native_mismatch(paths, [out], research=True)


def test_research_upload_keeps_only_verified_data_and_rejects_raw_mode(tmp_path):
    from dotenv import load_dotenv
    load_dotenv()
    source = tmp_path / 'synthetic.zip'
    with zipfile.ZipFile(source, 'w') as z:
        for name, levels in [('complete', list(range(16))), ('mixed', list(range(16)) * 3 + [0, 5, 15])]:
            for p in _series(tmp_path / name, levels):
                z.write(p, f'{name}/{Path(p).name}')
    c = DICOMDownloadClient()
    assert not c.process_upload_workflow(str(source), str(tmp_path/'raw'),
                                         dict(research_volumes=True, output_format='dicom'))['success']
    assert not c.process_upload_workflow(str(source), str(tmp_path/'raw'),
                                         dict(research_volumes=True, auto_organize=False))['success']
    r = c.process_upload_workflow(str(source), str(tmp_path/'out'),
                                  dict(research_volumes=True, auto_metadata=False))
    assert r['success'], r
    assert list(r['series_info']) == ['complete']
    out = Path(r['organized_dir'])
    assert not (out / 'mixed').exists() and not list(out.rglob('*.dcm'))
    assert len(list(out.rglob('*.nii.gz'))) == 1
    assert len(list((tmp_path/'mixed').glob('*.dcm'))) == 51


def test_fallback_connectivity_matches_reference_labeling():
    from collections import deque
    # Independent pixel flood fill covers splits, bridges and diagonal contacts.
    def reference(mask):
        pixels = set(zip(*np.nonzero(mask)))
        result = 0
        while pixels:
            result += 1
            queue = deque([pixels.pop()])
            while queue:
                i, j = queue.pop()
                for neighbor in ((i - 1, j), (i + 1, j), (i, j - 1), (i, j + 1)):
                    if neighbor in pixels:
                        pixels.remove(neighbor)
                        queue.append(neighbor)
        return result
    rng = np.random.default_rng(36)
    for rows, cols in ((1, 23), (31, 1), (13, 15), (36, 21)):
        for p in (0., .06, .1, .4, .5, .65, .88, 1.):
            mask = rng.random((rows, cols)) < p
            assert qc._count_runs_4_connected(mask) == reference(mask)


def test_no_scipy_does_not_silently_disable_mask_detection(monkeypatch):
    import sys
    monkeypatch.setitem(sys.modules, 'scipy', None)
    image = np.zeros((64, 64), dtype='int16')
    image[5:48, 5:48] = 4095
    image[6:32, 6:32] = 10
    assert qc.is_segmentation_mask(image)[0]
    mask, details = qc.is_segmentation_mask(np.indices((64, 64)).sum(axis=0) % 2)
    assert not mask and details['num_components'] == 2048
    assert not qc.is_segmentation_mask(np.arange(1024).reshape(32, 32))[0]
    data = np.resize([4095]*84 + [100]*13 + [200, 300, 400], 10000).reshape(20, 25, 20)
    assert qc.QualityReasons.COMPLEXITY_LOW in qc.assess_image_quality_from_array(
        data, 'MR', image_type='TTP').reasons


def test_ge_split_dynamic_phase_retains_declared_total_without_accepting_partial_repeats():
    def phase(index, **changes):
        return mr(index, **dict(dict(Manufacturer='GE MEDICAL SYSTEMS', MRAcquisitionType='3D',
            SeriesDescription='Ph3/Ax 3D VIBRANT Mph+C', TemporalPositionIdentifier=3,
            NumberOfTemporalPositions=7, SpacingBetweenSlices=1), **changes))
    assert not check(phase(i) for i in range(8))
    assert not check(phase(i, SeriesDescription='(123/703/1)-(123/700/1)',
                           ImageType=['DERIVED','SECONDARY','SUBTRACT']) for i in range(8))
    assert check(phase(i, SeriesDescription='Ph4/Ax 3D VIBRANT Mph+C') for i in range(8)) == 'missing_temporal_positions'
    assert check(phase(i, Manufacturer='SIEMENS') for i in range(8)) == 'missing_temporal_positions'
    assert check(phase(i) for i in [0,1,3,4,5]) == 'nonuniform_spacing'
    assert check(phase(i) for i in list(range(8))*2) == 'missing_temporal_positions'
