"""Bounded random access to a compressed NIfTI without repeated inflation."""

import copy
import gzip
import logging
import math
import os
import shutil
import tempfile
from contextlib import contextmanager

import nibabel as nib
import numpy as np

logger = logging.getLogger('DICOMApp')


class _MappedProxy(nib.arrayproxy.ArrayProxy):
    """Keep nibabel scaling semantics, bypass repeated strided file reads."""

    def __init__(self, scratch, proxy):
        spec = (proxy.shape, proxy.dtype, 0, proxy.slope, proxy.inter)
        super().__init__(scratch, spec, order=proxy.order)
        self.raw = np.memmap(scratch, dtype=proxy.dtype, mode='r',
                             shape=proxy.shape, order=proxy.order)

    def _get_unscaled(self, slicer):
        return self.raw[slicer]


@contextmanager
def seekable_nifti(image):
    """Scope an unlinked scratch file to the caller's non-sequential reads."""
    proxy = image.dataobj
    path = getattr(proxy, 'file_like', None)
    if not isinstance(path, (str, os.PathLike)) or not str(path).lower().endswith('.nii.gz'):
        yield image
        return
    size = math.prod(proxy.shape) * proxy.dtype.itemsize
    directory = os.path.dirname(os.path.abspath(path))
    # Avoid scratch I/O for tiny files. With insufficient space, retain the
    # original bounded-memory reader, even though it will be slower.
    if size < 8 * 1024**2 or shutil.disk_usage(directory).free < size + 2 * 1024**3:
        yield image
        return
    try:
        scratch = tempfile.TemporaryFile(dir=directory)
    except OSError:
        logger.warning('NIfTI scratch unavailable, using compressed reader')
        yield image
        return
    with scratch:
        with gzip.open(path, 'rb') as source:
            source.seek(proxy.offset)
            remaining = size
            while remaining:
                chunk = source.read(min(remaining, 1024**2))
                if not chunk:
                    raise EOFError('Truncated NIfTI voxel data')
                scratch.write(chunk)
                remaining -= len(chunk)
        scratch.seek(0)
        view = copy.copy(image)
        view._dataobj = _MappedProxy(scratch, proxy)
        try:
            yield view
        finally:
            # NumPy releases the map once the last slice view is gone.
            del view.dataobj.raw
