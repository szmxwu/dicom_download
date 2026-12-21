"""Two converter routes share one display polarity, regardless of window fallback."""
from types import SimpleNamespace

import nibabel as nib
import numpy as np
from PIL import Image
import pytest

from src.core import convert, preview


@pytest.mark.parametrize("photo,center", [("MONOCHROME1", 3500), ("MONOCHROME1", 9000),
                                          ("MONOCHROME1", None), ("MONOCHROME2", 3500)])
@pytest.mark.parametrize("route", ["native", "python"])
def test_single_xray(tmp_path, photo, center, route):
    data = np.arange(3000, 4000, dtype=np.float32).reshape(25, 40)
    ds = SimpleNamespace(Modality="DX", PhotometricInterpretation=photo, pixel_array=data)
    if center:
        ds.WindowCenter, ds.WindowWidth = center, 1000
    path = str(tmp_path/"source.nii.gz")
    if route == "native":
        nib.save(nib.Nifti1Image(data.T[..., None], np.eye(4)), path)
        result = convert.normalize_2d_nifti_display(path, ds, "synthetic")
        assert result["action"] == ("inverted_normalized" if photo == "MONOCHROME1" else "normalized")
    else:
        values = convert.apply_photometric(data, ds)
        nib.save(nib.Nifti1Image(values[..., None], np.eye(4)), path)
    output = preview._generate_single_preview(path, 0, False, str(tmp_path), "test", ds, "DX", str)
    rendered = np.asarray(Image.open(output))
    assert rendered.shape == data.shape
    assert np.corrcoef(rendered.ravel(), nib.load(path).get_fdata().ravel())[0, 1] > .98
    assert (rendered[0, 0] > rendered[-1, -1]) == (photo == "MONOCHROME1")


def test_bad_window_transform_not_saved(tmp_path, monkeypatch):
    ds = SimpleNamespace(Modality="DX", PhotometricInterpretation="MONOCHROME1")
    data = np.arange(400, dtype=np.float32).reshape(20, 20)
    monkeypatch.setattr(preview, "_load_image_2d", lambda *a, **kw: data)
    monkeypatch.setattr(preview, "apply_windowing", lambda a, *args, **kw: -a)
    assert preview._generate_single_preview("test.nii", 0, False, str(tmp_path), "test", ds, "DX", str) is None
    assert not list(tmp_path.glob("*.png"))
