"""Memory regressions for QC, triplane previews, and heavy-work backpressure.

All fixtures are synthetic; no PACS or patient data is involved.
"""
import logging
import os
import threading
import time
from pathlib import PurePosixPath
from types import SimpleNamespace

import nibabel as nib
import numpy as np
import pytest

from src.core import convert, preview, qc
from src.utils import memory


def test_qc_samples_before_full_float32_conversion(monkeypatch):
    data = np.arange(600_000, dtype=np.int16).reshape(100, 100, 60)
    original_asarray = np.asarray

    def no_full_float32(array, *args, **kwargs):
        if kwargs.get('dtype') == np.float32 and getattr(array, 'size', 0) > 200_000:
            raise AssertionError('QC converted the full volume to float32 before sampling')
        return original_asarray(array, *args, **kwargs)

    monkeypatch.setattr(qc.np, 'asarray', no_full_float32)
    result = qc.assess_image_quality_from_array(data, 'DX')
    expected = data.ravel()[::3].astype(np.float32)
    p2, p98 = np.percentile(expected, [2.0, 98.0])

    assert not result.metrics.get('error')
    assert result.metrics['original_pixel_count'] == 200_000
    assert result.metrics['p2'] == pytest.approx(round(float(p2), 2))
    assert result.metrics['p98'] == pytest.approx(round(float(p98), 2))


def test_qc_nonfinite_filter_precedes_sampling_exactly_like_legacy_qc():
    data = np.full(400_001, np.nan, dtype=np.float32)
    data[1::2] = np.arange(200_000, dtype=np.float32)
    data[3] = np.inf

    result = qc.assess_image_quality_from_array(data, 'DX')
    legacy = data[np.isfinite(data)].ravel()
    legacy = legacy[::max(1, legacy.size // 200_000)]
    p2, p98 = np.percentile(legacy, [2.0, 98.0])

    assert not result.metrics.get('error')
    assert result.metrics['original_pixel_count'] == legacy.size
    assert result.metrics['p2'] == pytest.approx(round(float(p2), 2))
    assert result.metrics['p98'] == pytest.approx(round(float(p98), 2))


@pytest.mark.parametrize('modality', ['CT', 'DX'])
def test_nifti_qc_does_not_call_get_fdata(tmp_path, monkeypatch, modality):
    path = tmp_path / 'synthetic.nii.gz'
    data = np.arange(8 * 8 * 3, dtype=np.int16).reshape(8, 8, 3)
    nib.save(nib.Nifti1Image(data, np.eye(4)), path)
    image = nib.load(path)

    def forbidden():
        raise AssertionError('get_fdata allocated a float64 volume')

    image.get_fdata = forbidden
    monkeypatch.setattr(qc.nib, 'load', lambda _: image)

    result = qc.assess_converted_file_quality(str(path), modality)

    assert not result.metrics.get('error')
    assert result.metrics['modality'] == modality


def test_nifti_qc_defers_nonunit_scaling_to_the_sample(tmp_path, monkeypatch):
    path = tmp_path / 'scaled.nii.gz'
    data = np.arange(600_000, dtype=np.int16).reshape(600, 1000)
    image = nib.Nifti1Image(data, np.eye(4))
    image.header.set_slope_inter(2.0, -1024.0)
    nib.save(image, path)

    def forbidden_scaled_volume(*args, **kwargs):
        raise AssertionError('QC materialized the scaled float64 volume')

    monkeypatch.setattr(nib.arrayproxy.ArrayProxy, '__array__', forbidden_scaled_volume)
    result = qc.assess_converted_file_quality(str(path), 'DX')

    legacy = (data.astype(np.float64) * 2.0 - 1024.0).astype(np.float32).ravel()[::3]
    p2, p98 = np.percentile(legacy, [2.0, 98.0])
    assert not result.metrics.get('error')
    assert result.metrics['p2'] == pytest.approx(round(float(p2), 2))
    assert result.metrics['p98'] == pytest.approx(round(float(p98), 2))


class SliceOnlyData:
    def __init__(self, data):
        self.data = data
        self.shape = data.shape
        self.ndim = data.ndim
        self.dtype = data.dtype
        self.keys = []

    def __getitem__(self, key):
        self.keys.append(key)
        if all(index == slice(None) for index in key[:3]):
            raise AssertionError('preview requested the complete spatial volume')
        return self.data[key]


@pytest.mark.parametrize('shape', [(5, 6, 7), (5, 6, 7, 2)])
@pytest.mark.parametrize('affine', [
    np.diag([-1.0, 1.0, 1.0, 1.0]),
    np.array([[0., 1., 0., 0.], [1., 0., 0., 0.],
              [0., 0., 2., 0.], [0., 0., 0., 1.]]),
])
def test_canonical_triplane_reads_only_three_slices_with_real_reorientation(shape, affine):
    data = np.arange(np.prod(shape), dtype=np.int16).reshape(shape)
    dataobj = SliceOnlyData(data)
    image = nib.Nifti1Image(data, affine)
    image._dataobj = dataobj
    image.get_fdata = lambda: (_ for _ in ()).throw(
        AssertionError('preview called get_fdata'))

    canonical, axial, sagittal, coronal = preview._canonical_triplane_slices(image)

    reference = nib.as_closest_canonical(nib.Nifti1Image(data, affine))
    first = np.asanyarray(reference.dataobj)
    first = first[..., 0] if len(shape) == 4 else first
    mid_x, mid_y, mid_z = (size // 2 for size in reference.shape[:3])
    assert len(dataobj.keys) == 3
    np.testing.assert_allclose(canonical.affine, reference.affine)
    assert canonical.shape == reference.shape
    assert canonical.header.get_zooms() == reference.header.get_zooms()
    np.testing.assert_array_equal(axial, np.transpose(first[:, :, mid_z], (1, 0))[::-1, ::-1])
    np.testing.assert_array_equal(sagittal, np.transpose(first[mid_x, :, :], (1, 0))[::-1, ::-1])
    np.testing.assert_array_equal(coronal, np.transpose(first[:, mid_y, :], (1, 0))[::-1, ::-1])
    assert all(item.dtype == np.float32 for item in (axial, sagittal, coronal))


def test_lazy_reorientation_matches_nibabel_for_all_48_orientations():
    import itertools

    shape = (5, 6, 7)
    data = np.arange(np.prod(shape), dtype=np.int16).reshape(shape)
    for permutation in itertools.permutations(range(3)):
        for flips in itertools.product([1, -1], repeat=3):
            orientation = np.array([
                [permutation[axis], flips[axis]] for axis in range(3)
            ])
            affine = np.eye(4)
            for axis in range(3):
                affine[:, axis] = 0
                affine[int(orientation[axis, 0]), axis] = (
                    orientation[axis, 1] * (axis + 1)
                )
            dataobj = SliceOnlyData(data)
            image = nib.Nifti1Image(data, affine)
            image.header.set_zooms((1.1, 1.2, 1.3))
            image._dataobj = dataobj
            reference_image = nib.Nifti1Image(data, affine, image.header)
            reference = nib.as_closest_canonical(reference_image)

            canonical, axial, sagittal, coronal = preview._canonical_triplane_slices(image)
            volume = np.asanyarray(reference.dataobj)
            mid_x, mid_y, mid_z = (size // 2 for size in reference.shape[:3])
            message = f'orientation={orientation.tolist()}'

            assert len(dataobj.keys) == 3, message
            np.testing.assert_allclose(canonical.affine, reference.affine, err_msg=message)
            assert canonical.shape == reference.shape, message
            assert canonical.header.get_zooms() == reference.header.get_zooms(), message
            np.testing.assert_array_equal(
                axial, np.transpose(volume[:, :, mid_z], (1, 0))[::-1, ::-1], err_msg=message)
            np.testing.assert_array_equal(
                sagittal, np.transpose(volume[mid_x, :, :], (1, 0))[::-1, ::-1], err_msg=message)
            np.testing.assert_array_equal(
                coronal, np.transpose(volume[:, mid_y, :], (1, 0))[::-1, ::-1], err_msg=message)


def test_triplane_preview_still_writes_png(tmp_path):
    path = tmp_path / 'synthetic.nii.gz'
    data = np.arange(5 * 6 * 7, dtype=np.int16).reshape(5, 6, 7)
    nib.save(nib.Nifti1Image(data, np.eye(4)), path)
    sample = SimpleNamespace(
        WindowWidth=400, WindowCenter=40, RescaleSlope=1, RescaleIntercept=0,
        PhotometricInterpretation='MONOCHROME2', SliceThickness=2.5,
        ImageOrientationPatient=[1, 0, 0, 0, 1, 0],
    )

    output = preview._generate_3d_triplane_preview(
        str(path), str(tmp_path), 'synthetic', sample, 'CT', lambda value: value)

    assert output and (tmp_path / 'synthetic_preview.png').is_file()


def test_large_npz_qc_streams_same_sample_and_middle_slice(tmp_path, monkeypatch):
    path = tmp_path / 'large.npz'
    data = np.arange(80 * 90 * 60, dtype=np.int16).reshape(80, 90, 60)
    np.savez_compressed(path, data=data)

    def forbidden_full_volume():
        raise AssertionError('streamed NPZ QC loaded the full volume')

    monkeypatch.setattr(qc, '_load_npz_array', forbidden_full_volume)
    streamed = qc.assess_converted_file_quality(str(path), 'CT', auto_fix=False)
    legacy = qc.assess_image_quality_from_array(data, 'CT')

    assert not streamed.metrics.get('error')
    assert streamed.reasons == legacy.reasons
    assert streamed.metrics == legacy.metrics


def test_large_nifti_qc_streams_nonfinite_values_exactly(tmp_path):
    path = tmp_path / 'nonfinite.nii.gz'
    data = np.arange(80 * 90 * 60, dtype=np.float32).reshape(80, 90, 60)
    data[::3] = np.nan
    data[1::7] = np.inf
    nib.save(nib.Nifti1Image(data, np.eye(4)), path)

    streamed = qc.assess_converted_file_quality(str(path), 'MR', auto_fix=False)
    legacy = qc.assess_image_quality_from_array(data, 'MR')

    assert not streamed.metrics.get('error')
    assert streamed.reasons == legacy.reasons
    assert streamed.metrics == legacy.metrics


@pytest.fixture
def reset_memory_gate(monkeypatch):
    monkeypatch.setattr(memory, '_heavy_slots', threading.BoundedSemaphore(2))
    monkeypatch.setattr(memory, '_heavy_active', 0)
    monkeypatch.setattr(memory, '_heavy_reserved_gb', 0.0)
    monkeypatch.setattr(memory, '_exclusive_active', False)
    monkeypatch.setattr(memory, '_exclusive_waiters', 0)
    monkeypatch.setattr(memory, '_PRESSURE_RETRY_SEC', 0.01)
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: None)
    monkeypatch.setattr(memory, 'get_cgroup_limit_gb', lambda: None)


def test_memory_gate_releases_slot_after_exception(reset_memory_gate, monkeypatch):
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 100.0)
    with pytest.raises(RuntimeError):
        with memory.heavy_processing_slot():
            assert memory._heavy_active == 1
            raise RuntimeError('synthetic')
    assert memory._heavy_active == 0
    with memory.heavy_processing_slot():
        assert memory._heavy_active == 1


def test_memory_gate_enforces_configured_worker_limit(reset_memory_gate, monkeypatch):
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 100.0)
    entered = threading.Event()

    def third_worker():
        with memory.heavy_processing_slot():
            entered.set()

    with memory.heavy_processing_slot():
        with memory.heavy_processing_slot():
            worker = threading.Thread(target=third_worker)
            worker.start()
            time.sleep(0.05)
            assert memory._heavy_active == 2
            assert not entered.is_set()
        worker.join(2)

    assert entered.is_set()
    assert memory._heavy_active == 0


def test_low_memory_defers_second_and_recovers(reset_memory_gate, monkeypatch):
    available = {'value': 100.0}
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: available['value'])
    entered = threading.Event()

    def second_worker():
        with memory.heavy_processing_slot(estimated_gb=1.0):
            entered.set()

    with memory.heavy_processing_slot(estimated_gb=1.0):
        available['value'] = 2.5
        worker = threading.Thread(target=second_worker, daemon=True)
        worker.start()
        time.sleep(0.05)
        assert not entered.is_set()
        available['value'] = 100.0
        worker.join(2)

    assert entered.is_set() and not worker.is_alive()
    assert memory._heavy_active == 0
    assert memory._heavy_reserved_gb == 0


@pytest.fixture
def cgroup_root(tmp_path, monkeypatch):
    # The group name comes from Linux /proc. Keep the backing files on the host.
    if os.name == 'nt':
        monkeypatch.setattr(memory, 'Path', PurePosixPath)
    return tmp_path


def test_cgroup_uses_tightest_ancestor_headroom(cgroup_root):
    group = cgroup_root / 'parent' / 'web.service'
    group.mkdir(parents=True)
    gib = 1024**3
    for folder, used, high, maximum in (
        (group, 3, 10, 12),
        (group.parent, 9, 'max', 10),
    ):
        for key, value in {'memory.current': used, 'memory.high': high, 'memory.max': maximum}.items():
            (folder / key).write_text(str(value if value == 'max' else value*gib))
    assert memory._cgroup_headroom_gb(cgroup_root, '/parent/web.service') == 1
    assert memory._cgroup_headroom_gb(cgroup_root, '/parent/../../escape') is None


def test_group_pressure_waits_for_recovery_instead_of_failing_series(reset_memory_gate, monkeypatch):
    headroom = {'value': 0.25}
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 12.0)
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: headroom['value'])
    entered = threading.Event()

    def worker():
        with memory.heavy_processing_slot():
            entered.set()

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    time.sleep(0.05)
    assert not entered.is_set()
    headroom['value'] = 4.0
    thread.join(2)
    assert entered.is_set() and not thread.is_alive()
    assert memory._heavy_reserved_gb == 0


def test_memory_wait_is_cancellable_and_releases_worker(reset_memory_gate, monkeypatch):
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 12.0)
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: 0.25)
    cancelled = threading.Event()
    raised = threading.Event()

    def worker():
        try:
            with memory.heavy_processing_slot(cancel_check=cancelled.is_set):
                pass
        except InterruptedError:
            raised.set()

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    time.sleep(0.05)
    cancelled.set()
    thread.join(2)
    assert raised.is_set() and not thread.is_alive()
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: 4.0)
    with memory.heavy_processing_slot():
        assert memory._heavy_active == 1
    assert memory._heavy_reserved_gb == 0


def test_memory_wait_yields_eventlet_hub_and_cancels(reset_memory_gate, monkeypatch):
    eventlet = pytest.importorskip('eventlet')
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 12.0)
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: 0.25)
    cancelled = threading.Event()
    beats = []

    def heartbeat():
        while True:
            beats.append(1)
            eventlet.sleep(0.005)

    def waiting():
        with memory.heavy_processing_slot(cancel_check=cancelled.is_set):
            pass

    heart = eventlet.spawn(heartbeat)
    worker = eventlet.spawn(waiting)
    try:
        with eventlet.Timeout(2):
            eventlet.sleep(0.05)
            cancelled.set()
            with pytest.raises(InterruptedError):
                worker.wait()
        assert len(beats) >= 3
    finally:
        heart.kill()


def test_weighted_reservation_blocks_second_large_operation(reset_memory_gate, monkeypatch):
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 100.0)
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: 10.0)
    entered = threading.Event()

    def second_worker():
        with memory.heavy_processing_slot(estimated_gb=3.0):
            entered.set()

    with memory.heavy_processing_slot(estimated_gb=6.0):
        assert memory._heavy_reserved_gb == 6.0
        thread = threading.Thread(target=second_worker, daemon=True)
        thread.start()
        time.sleep(0.05)
        assert not entered.is_set()
    thread.join(2)
    assert entered.is_set() and not thread.is_alive()
    assert memory._heavy_reserved_gb == 0


def test_impossible_single_estimate_fails_before_wait(reset_memory_gate, monkeypatch):
    monkeypatch.setattr(memory, 'get_cgroup_limit_gb', lambda: 4.0)
    with pytest.raises(MemoryError, match='exceeds service limit'):
        with memory.heavy_processing_slot(estimated_gb=3.0):
            pytest.fail('impossible memory reservation was admitted')


@pytest.mark.parametrize('kernel', [True, False])
def test_cached_file_pages_do_not_starve_idle_worker(cgroup_root, kernel):
    gib = 1024**3
    (cgroup_root / 'memory.max').write_text(str(12 * gib))
    (cgroup_root / 'memory.high').write_text(str(10 * gib))
    (cgroup_root / 'memory.current').write_text(str(9 * gib))
    pressure = cgroup_root / 'memory.pressure'
    pressure.write_text('full avg10=0.00 avg60=0.0 total=10')
    stats = dict(anon=gib // 2, file=8*gib, inactive_file=7*gib,
                 file_dirty=gib, file_writeback=gib, file_mapped=gib, shmem=gib)
    if kernel:
        stats['kernel'] = gib // 2
    def headroom():
        (cgroup_root / 'memory.stat').write_text('\n'.join(f'{k} {v}' for k, v in stats.items()))
        return memory._cgroup_headroom_gb(cgroup_root, '/')
    assert headroom() == 4
    pressure.write_text('full avg10=90.0')
    assert headroom() == 1
    pressure.write_text('full avg10=0.00')
    stats['anon'] = 9*gib
    assert headroom() == 1
    stats.pop('file_dirty')
    assert headroom() == 1


def test_dicom_estimate_uses_real_headers_and_frame_counts(tmp_path):
    import pydicom
    for i, frames in enumerate((128, 896)):
        ds = pydicom.Dataset()
        ds.file_meta = pydicom.dataset.FileMetaDataset()
        ds.file_meta.TransferSyntaxUID = pydicom.uid.ExplicitVRLittleEndian
        ds.Rows = ds.Columns = 512
        ds.NumberOfFrames = frames
        ds.BitsAllocated = 16
        ds.SamplesPerPixel = 1
        ds.save_as(tmp_path / f'{i}.dcm')
    assert memory.estimate_series_memory_gb(tmp_path) == 3.5
    assert memory.estimate_series_memory_gb(tmp_path, 4) == 1.5
    (tmp_path / 'bad.dcm').write_bytes(b'bad')
    assert memory.estimate_series_memory_gb(tmp_path) >= 3.5


def test_persistent_idle_pressure_stops_workflow_without_leaking_slot(reset_memory_gate, monkeypatch):
    monkeypatch.setattr(memory, '_MAX_IDLE_PRESSURE_SEC', 0)
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: 0.1)
    with pytest.raises(MemoryError, match='sustained pressure'):
        with memory.heavy_processing_slot():
            pytest.fail('unsafe admission')
    assert memory._heavy_active == memory._heavy_reserved_gb == 0
    assert memory._heavy_slots.acquire(blocking=False)
    assert memory._heavy_slots.acquire(blocking=False)


@pytest.mark.parametrize('fortran', [True, False])
@pytest.mark.parametrize('shape', [(15, 17, 19), (6, 7, 8, 2), (1, 7, 8)])
def test_npz_triplane_reads_only_planes(tmp_path, monkeypatch, shape, fortran):
    path = tmp_path / 'planes.npz'
    volume = np.arange(np.prod(shape), dtype=np.float32).reshape(shape)
    np.savez_compressed(path, data=np.asfortranarray(volume) if fortran else volume)
    monkeypatch.setattr(np, 'load', lambda *a, **kw: pytest.fail('full volume read'))
    actual, axial, sagittal, coronal = preview._npz_triplane_slices(path)
    assert actual == shape[:3]
    if volume.ndim > 3:
        volume = volume[..., 0]
    np.testing.assert_array_equal(axial, volume[shape[0]//2])
    np.testing.assert_array_equal(sagittal, volume[:, :, shape[2]//2])
    np.testing.assert_array_equal(coronal, volume[:, shape[1]//2])


def test_large_compressed_volume_scratch_preserves_scaling_and_qc(tmp_path):
    from src.core import convert
    data = np.arange(256 * 256 * 64, dtype=np.int16).reshape(256, 256, 64)
    path = tmp_path / 'large.nii.gz'
    img = nib.Nifti1Image(data, np.diag([-1., 1., 1., 1.]))
    img.header.set_slope_inter(0.5, -17)
    nib.save(img, path)
    img = nib.load(path)
    with qc.seekable_nifti(img) as source:
        assert source is not img
        samples, scale = qc._nifti_data_and_rescale(source)
        assert scale == (0.5, -17)
        np.testing.assert_array_equal(samples.ravel(), data.ravel()[::data.size//200000])
        np.testing.assert_array_equal(samples[:, :, 32], data[:, :, 32])
    assert source.dataobj.file_like.closed
    convert.normalize_and_save_npz(path, tmp_path / 'out.npz')
    with np.load(tmp_path / 'out.npz') as archive:
        np.testing.assert_array_equal(archive['data'], (data[:, ::-1, ::-1].T * 0.5 - 17))


def test_pipeline_budget_failure_never_returns_partial_success(tmp_path, monkeypatch):
    from src.client import unified
    monkeypatch.setenv('MAX_PENDING_SERIES', '1')
    monkeypatch.setenv('NUM_CONVERTERS', '1')
    monkeypatch.setattr(unified, 'QueueWatchdog', lambda *a, **kw: SimpleNamespace(
        start=lambda: None, stop=lambda: None, update_activity=lambda: None))
    def download(*args, on_series_downloaded, **kwargs):
        for i in range(8):
            on_series_downloaded(str(tmp_path / str(i)), {})
        return str(tmp_path)
    def convert(path, name, *args, **kwargs):
        if name == '0':
            return {'path': path}
        raise MemoryError('insufficient budget')
    client = SimpleNamespace(download_study=download, _process_single_series=convert)
    result = unified.DICOMDownloadClient.process_complete_workflow(
        client, 'synthetic', str(tmp_path), auto_metadata=False)
    assert not result['success'] and 'budget' in result['error']
    assert client.memory_cancel_check is None


def test_large_reservation_drains_workers_and_blocks_new_small_work(reset_memory_gate, monkeypatch, caplog):
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 40.0)
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: 22.0)
    monkeypatch.setattr(memory, 'get_cgroup_limit_gb', lambda: 24.0)
    observed = []
    release = threading.Event()
    holding = threading.Event()
    waiting = threading.Event()
    original = memory.time.sleep

    def sleep(seconds):
        if memory._exclusive_waiters:
            waiting.set()
        original(seconds)

    monkeypatch.setattr(memory.time, 'sleep', sleep)

    def large():
        with memory.heavy_processing_slot(8, stage='conversion'):
            observed.append(('large', memory._heavy_active))
            holding.set()
            release.wait(2)

    def small():
        with memory.heavy_processing_slot(1):
            observed.append(('small', memory._heavy_active))

    with caplog.at_level(logging.INFO, logger='DICOMApp'):
        with memory.heavy_processing_slot(1):
            big = threading.Thread(target=large, daemon=True)
            big.start()
            assert waiting.wait(2)
            little = threading.Thread(target=small, daemon=True)
            little.start()
            assert observed == []
        assert holding.wait(2)
        assert observed == [('large', 1)]
        release.set()
        big.join(2)
        little.join(2)
    assert observed == [('large', 1), ('small', 1)]
    assert memory._exclusive_waiters == 0
    assert 'event=admitted stage=conversion' in caplog.text


def test_runtime_memory_error_has_stage_and_dimensions(reset_memory_gate, monkeypatch, caplog):
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 40.0)
    sizing = memory.SeriesMemory(10, files=50, frames=100, max_frame_pixels=262144)
    with pytest.raises(MemoryError):
        with memory.heavy_processing_slot(4, stage='conversion_and_preview', series=sizing, disk_backed=True):
            raise MemoryError('sensitive input path')
    assert 'event=allocation_failed stage=conversion_and_preview' in caplog.text
    assert 'mode=disk_backed' in caplog.text
    assert 'files=50 frames=100 max_frame_pixels=262144' in caplog.text
    assert 'sensitive input path' not in caplog.text
    assert not memory._exclusive_active


@pytest.mark.parametrize('fmt', ['nifti', 'npz'])
def test_large_ct_uses_disk_backed_writer_and_keeps_geometry(tmp_path, monkeypatch, fmt):
    from dotenv import load_dotenv
    from src.client import unified
    from test_cta_geometry_regression import datasets
    from pydicom.uid import generate_uid

    source = tmp_path / '001_synthetic_ct'
    source.mkdir()
    records = datasets(12)
    study, series, frame = generate_uid(), generate_uid(), generate_uid()
    for i, ds in enumerate(records):
        ds.StudyInstanceUID, ds.SeriesInstanceUID, ds.FrameOfReferenceUID = study, series, frame
        ds.SOPInstanceUID = generate_uid()
        ds.save_as(source / f'{i:03}.dcm')
    sizes = memory.estimate_series_memory(source)
    assert sizes.files == sizes.frames == len(records)
    assert sizes.ct_plane_gib is not None
    monkeypatch.setattr(unified, 'estimate_series_memory',
                        lambda path: memory.SeriesMemory(26, sizes.files, sizes.frames,
                                                        sizes.max_frame_pixels, sizes.ct_plane_gib))
    monkeypatch.setattr(memory, 'get_cgroup_limit_gb', lambda: 24.0)
    monkeypatch.setattr(unified, 'get_cgroup_limit_gb', lambda: 24.0)
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: 7.0)
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 24.0)
    monkeypatch.setattr(convert, 'convert_with_dcm2niix', lambda *a, **k: pytest.fail('native whole volume'))
    load_dotenv()
    client = unified.DICOMDownloadClient()
    client._download_low_watermark_gb = 0
    result = client._process_single_series(str(source), source.name, output_format=fmt)
    assert not result['conversion_error']
    assert not list(source.glob('*.dcm'))
    affine, ordered = convert.build_dicom_truth_affine(records)
    expected = np.stack([ds.pixel_array for ds in ordered], axis=2)
    canonical = nib.as_closest_canonical(nib.Nifti1Image(expected, affine))
    nii = list(source.glob('*.nii.gz'))
    if fmt == 'nifti':
        img = nib.load(nii[0])
        np.testing.assert_allclose(img.affine, canonical.affine, atol=1e-4)
        np.testing.assert_array_equal(np.asanyarray(img.dataobj), np.asanyarray(canonical.dataobj))
    else:
        assert not nii
        expected_npz = np.transpose(np.flip(np.asanyarray(canonical.dataobj), axis=(0, 1, 2)), (2, 1, 0))
        with np.load(next(source.glob('*.npz'))) as archive:
            np.testing.assert_array_equal(archive['data'], expected_npz)


def test_cancelled_large_waiter_releases_priority(reset_memory_gate, monkeypatch):
    monkeypatch.setattr(memory, 'get_available_memory_gb', lambda: 40.0)
    monkeypatch.setattr(memory, 'get_cgroup_headroom_gb', lambda: 22.0)
    monkeypatch.setattr(memory, 'get_cgroup_limit_gb', lambda: 24.0)
    cancelled = threading.Event()
    waiting = threading.Event()
    finished = threading.Event()
    original = memory.time.sleep

    def sleep(seconds):
        waiting.set()
        original(seconds)

    monkeypatch.setattr(memory.time, 'sleep', sleep)

    def worker():
        try:
            with memory.heavy_processing_slot(8, cancel_check=cancelled.is_set):
                pytest.fail('cancelled worker entered')
        except InterruptedError:
            finished.set()

    with memory.heavy_processing_slot(1):
        thread = threading.Thread(target=worker, daemon=True)
        thread.start()
        assert waiting.wait(2)
        cancelled.set()
        assert finished.wait(2)
        thread.join(2)
        with memory.heavy_processing_slot(1):
            assert memory._heavy_active == 2
    assert memory._exclusive_waiters == 0


@pytest.mark.parametrize('oom_delta', [0, 1])
def test_dcm2niix_sigkill_reports_cgroup_oom_counters(tmp_path, monkeypatch, caplog, oom_delta):
    counts = iter(({'oom_kill': 2}, {'oom_kill': 2 + oom_delta}))
    monkeypatch.setattr(convert, 'cgroup_memory_events', lambda: next(counts))
    monkeypatch.setattr(convert, '_run_subprocess_with_timeout',
                        lambda *a, **k: SimpleNamespace(returncode=-9, stderr=''))
    if oom_delta:
        with pytest.raises(MemoryError, match='recorded an OOM kill'):
            convert._native_attempt(['dcm2niix', '-o', str(tmp_path)], tmp_path)
    else:
        result, files = convert._native_attempt(['dcm2niix', '-o', str(tmp_path)], tmp_path)
        assert result.returncode == -9 and not files
    assert f'cgroup_oom_kill_before=2 cgroup_oom_kill_after={2 + oom_delta}' in caplog.text
