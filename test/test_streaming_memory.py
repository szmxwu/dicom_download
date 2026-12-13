"""Streaming NPZ/NIfTI regressions; all fixtures are synthetic."""
import itertools
import os

import nibabel as nib
import numpy as np

from src.core.convert import normalize_and_save_npz
from src.core.fix_nifti import fix_nifti_file
from src.utils.memory import estimate_converted_file_memory_gb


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
            raise AssertionError('NPZ normalization requested the complete spatial volume')
        return self.data[key]


def legacy_normalized(image):
    data = nib.as_closest_canonical(image).get_fdata()
    data = np.flip(data, axis=(0, 1, 2))
    data = np.transpose(data, [2, 1, 0] + list(range(3, data.ndim)))
    return data.astype(np.float32)


def test_streamed_npz_matches_legacy_for_all_48_orientations(tmp_path):
    shape = (5, 6, 7)
    data = np.arange(np.prod(shape), dtype=np.int16).reshape(shape)
    for index, (permutation, flips) in enumerate(itertools.product(
        itertools.permutations(range(3)), itertools.product([1, -1], repeat=3)
    )):
        affine = np.eye(4)
        for axis in range(3):
            affine[:, axis] = 0
            affine[permutation[axis], axis] = flips[axis] * (axis + 1)
        dataobj = SliceOnlyData(data)
        image = nib.Nifti1Image(data, affine)
        image._dataobj = dataobj
        image.get_fdata = lambda: (_ for _ in ()).throw(
            AssertionError('NPZ normalization called get_fdata'))
        output = tmp_path / f'{index}.npz'

        normalize_and_save_npz(image, str(output))

        with np.load(output) as archive:
            actual = archive['data']
        expected = legacy_normalized(nib.Nifti1Image(data, affine))
        np.testing.assert_array_equal(actual, expected)
        assert actual.dtype == np.float32
        assert len(dataobj.keys) == actual.shape[0]
        assert estimate_converted_file_memory_gb(str(output)) > 0


def test_streamed_npz_preserves_all_four_dimensional_volumes(tmp_path):
    shape = (5, 6, 7, 2)
    data = np.arange(np.prod(shape), dtype=np.float32).reshape(shape)
    affine = np.diag([-1.0, 1.0, 1.0, 1.0])
    dataobj = SliceOnlyData(data)
    image = nib.Nifti1Image(data, affine)
    image._dataobj = dataobj
    output = tmp_path / '4d.npz'

    normalize_and_save_npz(image, str(output))

    with np.load(output) as archive:
        actual = archive['data']
    np.testing.assert_array_equal(actual, legacy_normalized(nib.Nifti1Image(data, affine)))
    assert actual.shape == (7, 6, 5, 2)
    assert len(dataobj.keys) == shape[2]


def test_streamed_nifti_fix_matches_legacy_pixels_affine_and_permissions(tmp_path):
    shape = (7, 6, 5)
    data = np.arange(np.prod(shape), dtype=np.int16).reshape(shape)
    image = nib.Nifti1Image(data, np.diag([1.2, 1.3, 1.4, 1.0]))
    image.header.set_slope_inter(2.0, -10.0)
    streamed_path = tmp_path / 'streamed.nii.gz'
    legacy_path = tmp_path / 'legacy.nii.gz'
    nib.save(image, streamed_path)
    os.chmod(streamed_path, 0o640)
    # NTFS exposes a synthesized mode. Verify the mode actually set on this host.
    original_mode = streamed_path.stat().st_mode & 0o777
    if os.name == 'posix':
        assert original_mode == 0o640

    source = nib.load(streamed_path)
    original = source.get_fdata()
    fixed = original.max() - (original[:, ::-1, :] - original.min())
    nib.save(nib.Nifti1Image(
        fixed.astype(np.float32), source.affine, source.header.copy()), legacy_path)
    source.get_fdata = lambda: (_ for _ in ()).throw(
        AssertionError('streamed fix called get_fdata'))

    result = fix_nifti_file(
        str(streamed_path), fix_orientation=True, fix_photometric=True, img=source)

    assert result.success
    streamed = nib.load(streamed_path)
    legacy = nib.load(legacy_path)
    np.testing.assert_array_equal(streamed.get_fdata(), legacy.get_fdata())
    np.testing.assert_array_equal(streamed.affine, legacy.affine)
    assert streamed_path.stat().st_mode & 0o777 == original_mode
