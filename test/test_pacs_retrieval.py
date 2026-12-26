"""Offline PACS fault injection against the real C-STORE handler and workflow."""
from pathlib import Path
from types import SimpleNamespace

import pytest
from dotenv import load_dotenv
from pydicom.dataset import Dataset, FileMetaDataset
from pydicom.uid import CTImageStorage, ExplicitVRLittleEndian, MRImageStorage, SecondaryCaptureImageStorage

from src.client import unified

STUDY = '1.2.999.1'


def row(**fields):
    ds = Dataset()
    for key, value in fields.items():
        setattr(ds, key, value)
    return ds


def status(code=0, **fields):
    return row(Status=code, **fields), None


class Server:
    """Fake only the network. The client still saves and counts real DICOM files."""
    def __init__(self):
        self.plan = [dict(StudyInstanceUID=STUDY, SeriesInstanceUID=f'{STUDY}.{i}',
                          SeriesNumber=str(i), SeriesDescription='Test', Modality='MR',
                          NumberOfSeriesRelatedInstances=1) for i in range(1, 5)]
        self.moves = []
        self.connections = []
        self.queries = []
        self.stores = []
        self.behavior = self.normal
        self.image_status = 0
        self.query_status = 0
        self.models = []
        self.repair_contexts = []
        self.closed = False

    def start_server(self, address, *, block, evt_handlers):
        self.receive = evt_handlers[0][1]
        return self

    def shutdown(self):
        self.closed = True

    def associate(self, *args, **kwargs):
        assoc = SimpleNamespace(is_established=True, send_c_find=self.find)
        assoc.accepted_contexts = [SimpleNamespace(abstract_syntax=cx.abstract_syntax, as_scu=True)
                                   for cx in kwargs.get('contexts', [])
                                   if cx.abstract_syntax in self.repair_contexts]
        assoc.send_c_move = lambda request, *a, **kw: self.move(assoc, request, **kw)
        assoc.release = lambda: setattr(assoc, 'is_established', False)
        self.connections.append(assoc)
        return assoc

    def find(self, request, *args):
        level = request.QueryRetrieveLevel
        self.queries.append(level)
        if level == 'STUDY':
            yield row(Status=0xFF00), row(StudyInstanceUID=STUDY)
        elif level == 'SERIES':
            for series in self.plan:
                yield row(Status=0xFF01), row(**series)
        else:
            assert level == 'IMAGE'
            count = self.plan[int(request.SeriesInstanceUID.split('.')[-1])-1]['NumberOfSeriesRelatedInstances']
            for i in range(1, (count or 1) + 1):
                yield row(Status=0xFF00), row(SOPInstanceUID=f'{request.SeriesInstanceUID}.{i}')
        code = {'STUDY': 0, 'SERIES': self.query_status, 'IMAGE': self.image_status}[level]
        if code is not None:
            yield status(code)

    def store(self, request, i=1, derived=False, **changes):
        sop = getattr(request, 'SOPInstanceUID', f'{request.SeriesInstanceUID}.{i}')
        ds = row(StudyInstanceUID=request.StudyInstanceUID, SeriesInstanceUID=request.SeriesInstanceUID,
                 SOPInstanceUID=sop, SOPClassUID=SecondaryCaptureImageStorage if derived else MRImageStorage,
                 Modality='MR', SeriesDescription='Test', ImageType=['DERIVED' if derived else 'ORIGINAL', 'PRIMARY'],
                 PixelData=b'\x03\x00' * 16, BitsAllocated=16, Rows=4, Columns=4)
        for key, value in changes.items():
            if key == 'mosaic_slices':
                ds.add_new((0x0019, 0x0010), 'LO', 'SIEMENS MR HEADER')
                ds.add_new((0x0019, 0x100A), 'US', value)
            else:
                setattr(ds, key, value)
        meta = FileMetaDataset()
        meta.TransferSyntaxUID = ExplicitVRLittleEndian
        meta.MediaStorageSOPInstanceUID = ds.SOPInstanceUID
        meta.MediaStorageSOPClassUID = ds.SOPClassUID
        code = self.receive(SimpleNamespace(dataset=ds, file_meta=meta))
        self.stores.append(code)
        return code

    def normal(self, assoc, request, number):
        self.store(request)
        yield status(NumberOfCompletedSuboperations=1)

    def move(self, assoc, request, **kwargs):
        self.models.append((kwargs['query_model'], request))
        n = int(request.SeriesInstanceUID.split('.')[-1])
        self.moves.append((n, request.QueryRetrieveLevel))
        yield from self.behavior(assoc, request, n)


@pytest.fixture
def pacs(monkeypatch, tmp_path):
    load_dotenv()
    remote = Server()
    monkeypatch.setattr(unified.AE, 'associate', remote.associate)
    monkeypatch.setattr(unified.AE, 'start_server', remote.start_server)
    monkeypatch.setattr(unified, 'QueueWatchdog', lambda *a, **k: SimpleNamespace(
        start=lambda: None, stop=lambda: None, update_activity=lambda: None))
    client = unified.DICOMDownloadClient()
    client.pacs_config.update(PACS_IP='127.0.0.1', PACS_PORT=1, CALLING_PORT=0)
    client._download_critical_free_gb = 0
    client._wait_for_disk_low = lambda *a: None
    remote.client = client
    remote.accepted = []
    remote.fetch = lambda **kw: client.download_study(
        'SYNTHETIC', str(tmp_path), on_series_downloaded=lambda p, s: remote.accepted.append(Path(p)), **kw)
    return remote


def test_disconnect_after_queue_wait_resumes_entire_plan(pacs):
    def move(assoc, request, n):
        yield from pacs.normal(assoc, request, n)
        if n == 1:
            assoc.is_established = False
    pacs.behavior = move
    assert pacs.fetch()
    assert pacs.moves == [(i, 'SERIES') for i in range(1, 5)]
    assert len(set(pacs.accepted)) == 4
    assert pacs.client.download_stats.completed_series == 4
    assert pacs.closed


@pytest.mark.parametrize('failure', ['cc00', 'pending', 'duplicate', 'empty', 'warning', 'failed_count'])
def test_partial_move_never_passes_or_enters_conversion(pacs, failure, tmp_path):
    def move(assoc, request, n):
        if n != 2:
            yield from pacs.normal(assoc, request, n)
        elif failure == 'cc00':
            yield status(0xCC00)
        elif failure == 'pending':
            pacs.store(request)
            yield status(0xFF00)
        elif failure == 'duplicate':
            pacs.store(request)
            pacs.store(request)
            yield status(NumberOfCompletedSuboperations=2)
        elif failure == 'empty':
            yield status()
        else:
            pacs.store(request)
            yield status(0xB000 if failure == 'warning' else 0, NumberOfFailedSuboperations=1)
    pacs.image_status = 0xC000
    if failure == 'duplicate':
        pacs.plan[1]['NumberOfSeriesRelatedInstances'] = 2
    pacs.behavior = move
    assert not pacs.fetch(allow_partial_retrieval=False)
    stats = pacs.client.download_stats
    assert (stats.total_series, stats.completed_series, stats.failed_series) == (4, 3, 1)
    assert pacs.moves.count((2, 'SERIES')) == 2
    assert len(pacs.accepted) == 3
    assert not any(path.name.startswith('002') for path in pacs.accepted)
    assert len(list(tmp_path.rglob('.failed_series.json'))) == 1
    assert pacs.closed


@pytest.mark.parametrize('code', [None, 0xFE00, 0xC000])
def test_partial_query_never_starts_move(pacs, code):
    pacs.query_status = code
    assert not pacs.fetch()
    assert not pacs.moves


@pytest.mark.parametrize('order', [(True, False), (False, True)])
def test_mixed_series_uses_each_instance(pacs, order):
    def move(assoc, request, n):
        for i, derived in enumerate(order, 1):
            assert pacs.store(request, i, derived=derived) == 0
        yield status(NumberOfCompletedSuboperations=2)
    pacs.behavior = move
    pacs.plan = pacs.plan[:1]
    pacs.plan[0]['NumberOfSeriesRelatedInstances'] = 2
    assert pacs.fetch()
    files = list(pacs.accepted[0].glob('*.dcm'))
    assert len(files) == 1 and files[0].read_bytes()[128:132] == b'DICM'
    assert unified.pydicom.dcmread(files[0]).SOPClassUID == MRImageStorage
    assert pacs.stores == [0, 0]


def test_reconnect_after_mid_series_timeout_discards_previous_attempt(pacs, tmp_path):
    def move(assoc, request, n):
        if n == 2 and pacs.moves.count((2, 'SERIES')) == 1:
            pacs.store(request, 9)
            raise TimeoutError('interrupted in transit')
        yield from pacs.normal(assoc, request, n)
    pacs.behavior = move
    assert pacs.fetch()
    assert [n for n, _ in pacs.moves] == [1, 2, 2, 3, 4]
    assert len(pacs.accepted) == 4
    assert not list(tmp_path.rglob('*.9.dcm'))
    assert pacs.client.download_stats.stored_instances == 4
    assert pacs.client.download_stats.retried_series == 1
    assert not list(tmp_path.rglob('.receiving-*'))


def test_image_repair_after_repeated_failure(pacs):
    def move(assoc, request, n):
        if request.QueryRetrieveLevel == 'SERIES':
            yield status(0xCC00)
        else:
            yield from pacs.normal(assoc, request, n)
    pacs.behavior = move
    pacs.plan = pacs.plan[:1]
    pacs.plan[0]['NumberOfSeriesRelatedInstances'] = 9
    assert pacs.fetch()
    assert pacs.moves == [(1, 'SERIES')] * 2 + [(1, 'IMAGE')] * 9
    assert pacs.queries == ['STUDY', 'SERIES', 'IMAGE']
    assert pacs.client.download_stats.repaired_series == 1
    assert len(pacs.accepted) == 1
    assert len(list(pacs.accepted[0].glob('*.dcm'))) == 9


def test_repair_stops_on_failed_image_without_leaking_partial_series(pacs, tmp_path):
    def move(assoc, request, n):
        if n == 1 and (request.QueryRetrieveLevel == 'SERIES' or request.SOPInstanceUID.endswith('.2')):
            yield status(0xCC00)
        else:
            yield from pacs.normal(assoc, request, n)
    pacs.behavior = move
    pacs.plan[0]['NumberOfSeriesRelatedInstances'] = 3
    assert pacs.fetch()
    assert len(pacs.accepted) == 3
    assert not list(tmp_path.rglob('001_Test'))
    assert not list(tmp_path.rglob('.receiving-*'))
    assert pacs.client.download_stats.failed_series == 1


@pytest.mark.parametrize('counter', [None, 0])
def test_unknown_count_requires_complete_instance_index(pacs, counter):
    pacs.plan = pacs.plan[:1]
    pacs.plan[0]['NumberOfSeriesRelatedInstances'] = counter
    assert pacs.fetch()
    assert pacs.queries == ['STUDY', 'SERIES', 'IMAGE']


def test_missing_number_and_inconsistent_image_index(pacs):
    pacs.plan[0]['NumberOfSeriesRelatedInstances'] = 0
    def move(assoc, request, n):
        pacs.store(request, i=2 if n == 1 else 1)
        yield status()
    pacs.behavior = move
    pacs.image_status = 0xA900
    assert pacs.fetch()
    assert len(pacs.accepted) == 3


def test_large_series_never_turns_into_unbounded_image_requests(pacs):
    pacs.plan = pacs.plan[:1]
    pacs.plan[0]['NumberOfSeriesRelatedInstances'] = 3000
    assert not pacs.fetch()
    assert pacs.moves == [(1, 'SERIES')] * 2
    assert not pacs.accepted


@pytest.mark.parametrize('key,value', [('StudyInstanceUID', '1.2.998'), ('SeriesInstanceUID', '1.2.997'),
                                       ('SeriesInstanceUID', ''), ('SOPInstanceUID', None)])
def test_unknown_or_misrouted_objects_cannot_fill_deficit(pacs, key, value):
    def move(assoc, request, n):
        pacs.store(request, **{key: value})
        yield status(NumberOfCompletedSuboperations=1)
    pacs.plan = pacs.plan[:1]
    pacs.behavior = move
    assert not pacs.fetch()
    assert all(code != 0 for code in pacs.stores)
    assert not pacs.accepted


def test_first_scout_filtered_second_diagnostic_and_same_name_collision(pacs):
    pacs.plan = pacs.plan[:3]
    for s in pacs.plan:
        s['SeriesNumber'] = '1'
    def move(assoc, request, n):
        pacs.store(request, derived=n == 1)
        yield status()
    pacs.behavior = move
    assert pacs.fetch()
    assert len(set(pacs.accepted)) == 2
    stats = pacs.client.download_stats
    assert (stats.completed_series, stats.filtered_series, stats.filtered_instances) == (3, 1, 1)
    assert pacs.stores == [0]*3


def test_derived_flag_in_series_query_is_not_a_mixed_mr_verdict(pacs):
    pacs.plan = pacs.plan[:1]
    pacs.plan[0].update(ImageType=['DERIVED', 'SECONDARY'], NumberOfSeriesRelatedInstances=2)
    def move(assoc, request, n):
        pacs.store(request, 1, derived=True)
        pacs.store(request, 2)
        yield status(NumberOfCompletedSuboperations=2)
    pacs.behavior = move
    assert pacs.fetch()
    assert pacs.client.download_stats.filtered_instances == 1


def test_failed_callback_stops_and_counts_unattempted(pacs, tmp_path):
    def broken(*args):
        raise OSError('queue failure')
    assert not pacs.client.download_study('SYNTHETIC', str(tmp_path), on_series_downloaded=broken)
    stats = pacs.client.download_stats
    assert (stats.total_series, stats.completed_series, stats.failed_series, stats.unattempted_series) == (4, 0, 4, 3)
    assert pacs.moves == [(1, 'SERIES')]
    assert pacs.closed and not pacs.client._cmove_lock.locked()


@pytest.mark.parametrize('parallel', [True, False])
def test_workflow_failure_cannot_leave_a_downloadable_directory(pacs, tmp_path, parallel):
    def move(assoc, request, n):
        if n == 2:
            yield status(0xCC00)
        else:
            yield from pacs.normal(assoc, request, n)
    pacs.behavior = move
    pacs.client._process_single_series = lambda *args, **kwargs: {'file_count': 1, 'path': args[0]}
    result = pacs.client.process_complete_workflow('SYNTHETIC', str(tmp_path), parallel_pipeline=parallel,
                                                  allow_partial_retrieval=False)
    assert not result['success'] and 'incomplete' in result['error']
    assert '0xCC00' in result['error']
    assert result['retrieval']['failed_series'] == 1
    assert not result.get('zip_file') and not result.get('organized_dir')
    assert not list(tmp_path.rglob('*.dcm'))


def test_workflow_never_ignores_silent_organizer_skip(pacs, tmp_path):
    def organize(folder, *args, **kwargs):
        if Path(folder).name.startswith('003'):
            return None
        return {'file_count': 1, 'path': folder}
    pacs.client._process_single_series = organize
    result = pacs.client.process_complete_workflow('SYNTHETIC', str(tmp_path), auto_metadata=False)
    assert not result['success'] and 'incomplete' in result['error']
    assert not list(tmp_path.rglob('*.dcm'))


def test_retrieval_cache_rejects_legacy_incomplete_or_interrupted_writes(tmp_path, monkeypatch):
    from src.utils import cache
    from src.utils.packaging import create_result_zip
    monkeypatch.setattr(cache, 'enforce_cache_limit', lambda *a, **kw: 0)
    source = tmp_path / 'data'
    folder = source / '001_Test'
    folder.mkdir(parents=True)
    (folder / 'volume.nii.gz').write_bytes(b'test')
    excel = source / 'test.xlsx'
    excel.write_bytes(b'Excel')
    target = tmp_path / 'cache'
    archive = create_result_zip(str(source), 'test', str(tmp_path))
    assert cache.save_to_cache(str(source), str(target), archive, str(excel))
    assert not cache.cache_exists(str(target))
    plan = Server().plan[:1]
    summary = unified.DownloadStats(total_series=1, completed_series=1, stored_instances=1).get_summary()
    assert not cache.save_to_cache(str(source), str(target), archive, str(excel),
                                   retrieval=dict(summary, failed_series=1))
    assert not cache.save_to_cache(str(source), str(target), archive, str(excel), series_metadata=plan,
                                   retrieval=dict(summary, volume_exclusions={'mixed_acquisition_groups': 1}))
    assert cache._try_mark_cache_active(str(target))
    try:
        assert not cache.save_to_cache(str(source), str(target), archive, str(excel), retrieval=summary, series_metadata=plan)
    finally:
        cache._unmark_cache_active(str(target))
    assert cache.save_to_cache(str(source), str(target), archive, str(excel), retrieval=summary, series_metadata=plan)
    assert cache.cache_exists(str(target))
    copied = cache.copy_from_cache(str(target), str(tmp_path / 'copy'), 'copy', series_metadata=plan)
    assert copied['success'] and copied['retrieval'] == summary
    (target / 'result.zip').write_bytes(b'truncated')
    assert not cache.cache_exists(str(target))
    assert not cache.copy_from_cache(str(target), str(tmp_path / 'copy2'), 'bad', series_metadata=plan)['success']


@pytest.mark.parametrize('dual,relay_outage', [
    (False, None), (True, None), (True, 'once'), (True, 'persistent'),
])
def test_loopback_move_and_store_protocol(tmp_path, monkeypatch, dual, relay_outage):
    """Real local DIMSE. The simulated archive has no access to patient data."""
    import socketserver
    import threading

    from pynetdicom import AE, evt
    from pynetdicom.sop_class import (
        StudyRootQueryRetrieveInformationModelFind as Find,
        StudyRootQueryRetrieveInformationModelMove as Move,
    )
    load_dotenv()
    for name, value in {'PACS_IP': '127.0.0.1', 'CALLED_AET': 'SYNTH_PACS', 'CALLING_AET': 'SYNTH_SCU',
                        'DOWNLOAD_LOW_WATERMARK_GB': '0', 'DOWNLOAD_CRITICAL_FREE_GB': '0'}.items():
        monkeypatch.setenv(name, value)
    calls = []
    storage = []
    relay_connections = []
    original = AE.start_server

    class UnavailableReceiver(socketserver.BaseRequestHandler):
        def handle(self):
            # The TCP relay accepted the connection but could not reach the Storage SCP.
            relay_connections.append(bool(self.request.recv(6)))

    def local_server(self, address, *args, **kwargs):
        srv = original(self, ('127.0.0.1', 0), *args, **kwargs)
        storage.append(srv.server_address)
        return srv

    def find(event):
        query = event.identifier
        if query.QueryRetrieveLevel == 'STUDY':
            yield 0xFF00, row(StudyInstanceUID=STUDY, PatientID='QA-ID')
        elif query.QueryRetrieveLevel == 'SERIES':
            for n in range(1, 4):
                yield 0xFF00, row(SeriesInstanceUID=f'{STUDY}.{n}', SeriesNumber=n,
                                  NumberOfSeriesRelatedInstances=2, Modality='MR', SeriesDescription='SYNTH')
        else:
            for i in (1, 2):
                ds = row(SOPInstanceUID=f'{query.SeriesInstanceUID}.{i}', StudyInstanceUID=STUDY,
                         SeriesInstanceUID=query.SeriesInstanceUID, Modality='MR', SeriesDescription='SYNTH',
                         ImageType=['DERIVED','SECONDARY','OTHER','SC' if i==2 else 'SUBTRACT'],
                         SOPClassUID=SecondaryCaptureImageStorage if i==2 else MRImageStorage)
                if event.context.abstract_syntax == unified.PatientFind:
                    assert query.PatientID == 'QA-ID'
                    ds.PatientID = query.PatientID
                yield 0xFF00, ds

    def move(event):
        req = event.identifier
        number = int(req.SeriesInstanceUID.split('.')[-1])
        calls.append((number, req.QueryRetrieveLevel))
        assert event.move_destination == 'SYNTH_SCU'
        if relay_outage and number == 2 and (relay_outage == 'persistent' or not relay_connections):
            yield relay.server_address
            yield 2
            return
        yield storage[-1]
        if not relay_outage and number == 2 and req.QueryRetrieveLevel == 'SERIES':
            yield 2
            yield 0xCC00, row(FailedSOPInstanceUIDList=[f'{STUDY}.2.1', f'{STUDY}.2.2'])
            return
        if dual and req.QueryRetrieveLevel == 'IMAGE':
            assert req.SOPInstanceUID == f'{STUDY}.2.1'
            if event.context.abstract_syntax == Move:
                yield 1
                yield 0xCC00, row(FailedSOPInstanceUIDList=[req.SOPInstanceUID])
                return
            assert event.context.abstract_syntax == unified.PatientMove and req.PatientID == 'QA-ID'
        ids = [req.SOPInstanceUID] if req.QueryRetrieveLevel == 'IMAGE' else [
            f'{req.SeriesInstanceUID}.1', f'{req.SeriesInstanceUID}.2']
        yield len(ids)
        for sop in ids:
            ds = row(SOPClassUID=MRImageStorage, SOPInstanceUID=sop,
                     StudyInstanceUID=STUDY, SeriesInstanceUID=req.SeriesInstanceUID,
                     Modality='MR', PatientID='QA-ID', ImageType=['ORIGINAL', 'PRIMARY'], BitsAllocated=16,
                     Rows=4, Columns=4, PixelData=b'\x11\x00' * 16)
            ds.file_meta = FileMetaDataset()
            ds.file_meta.TransferSyntaxUID = ExplicitVRLittleEndian
            yield 0xFF00, ds

    ae = AE(ae_title='SYNTH_PACS')
    ae.add_supported_context(Find)
    ae.add_supported_context(Move)
    if dual:
        ae.add_supported_context(unified.PatientFind)
        ae.add_supported_context(unified.PatientMove)
    ae.add_requested_context(MRImageStorage)
    server = ae.start_server(('127.0.0.1', 0), block=False,
                             evt_handlers=[(evt.EVT_C_FIND, find), (evt.EVT_C_MOVE, move)])
    if relay_outage:
        relay = socketserver.TCPServer(('127.0.0.1', 0), UnavailableReceiver)
        thread = threading.Thread(target=relay.serve_forever, args=(0.02,), daemon=True)
        thread.start()
    monkeypatch.setattr(AE, 'start_server', local_server)
    try:
        client = unified.DICOMDownloadClient()
        client.pacs_config['PACS_PORT'] = server.server_address[1]
        client._cmove_base_timeouts = {k: 5 for k in client._cmove_base_timeouts}
        client.ae.dimse_timeout = client.ae.acse_timeout = 5
        result = client.download_study('SYNTHETIC', str(tmp_path))
        if relay_outage:
            failed = relay_outage == 'persistent'
            assert result
            assert relay_connections == [True] * (2 if failed else 1)
            assert calls == [(1, 'SERIES'), (2, 'SERIES'), (2, 'SERIES'), (3, 'SERIES')]
            assert len(list(tmp_path.rglob('*.dcm'))) == (4 if failed else 6)
            stats = client.download_stats
            assert stats.failed_series == int(failed) and stats.unattempted_series == 0
            assert stats.index_excluded_instances == stats.repaired_series == 0
            if failed:
                assert '0xA801' in client._retrieval_error
            return
        assert result
        assert calls == [(1, 'SERIES'), (2, 'SERIES'), (2, 'SERIES'),
                         (2, 'IMAGE'), (2, 'IMAGE'), (3, 'SERIES')]
        assert len(list(tmp_path.rglob('*.dcm'))) == (5 if dual else 6)
        assert client.download_stats.index_excluded_instances == int(dual)
        assert client.download_stats.patient_root_instances == int(dual)
        assert client.download_stats.repaired_series == 1
        for path in tmp_path.rglob('*.dcm'):
            assert unified.pydicom.dcmread(path).PixelData == b'\x11\x00' * 16
    finally:
        if relay_outage:
            relay.shutdown()
            relay.server_close()
            unified._safe_thread_join(thread, timeout=2)
            assert not thread.is_alive()
        server.shutdown()
        ae.shutdown()


@pytest.mark.parametrize('reported,ok', [(3, False), (4, True), (5, False), (None, True)])
def test_distinct_study_count_checked_before_filtering(pacs, reported, ok):
    original = pacs.find
    pacs.plan.append(dict(pacs.plan[0]))
    pacs.plan[2]['Modality'] = 'PR'

    def find(query, *args):
        for response, match in original(query, *args):
            if match and query.QueryRetrieveLevel == 'STUDY':
                match.NumberOfStudyRelatedSeries = reported
            yield response, match

    pacs.find = find
    assert bool(pacs.fetch()) == ok
    assert [n for n, level in pacs.moves] == ([1, 2, 4] if ok else [])


def test_missing_dicom_after_verification_is_fatal(pacs, tmp_path):
    from src.core.organize import _verified_input
    pacs.plan = pacs.plan[:2]

    def organize(folder, *args, **kwargs):
        files = list(Path(folder).glob('*.dcm'))
        if Path(folder).name.startswith('002'):
            files.pop().unlink()
        _verified_input(pacs.client, folder, files)
        return {'path': folder, 'file_count': len(files)}

    pacs.client._process_single_series = organize
    result = pacs.client.process_complete_workflow('SYNTHETIC', str(tmp_path), auto_metadata=False)
    assert not result['success'] and 'incomplete before conversion' in result['error']
    assert not result.get('conversion_errors') and not list(tmp_path.rglob('*.dcm'))


def test_serial_input_loss_is_reported_as_retrieval_failure(pacs, tmp_path):
    pacs.plan = pacs.plan[:1]

    def remove(folder):
        next(Path(folder).rglob('*.dcm')).unlink()

    pacs.client._wait_for_files_stable = remove
    result = pacs.client.process_complete_workflow('SYNTHETIC', str(tmp_path), auto_metadata=False,
                                                   parallel_pipeline=False)
    assert not result['success'] and 'incomplete before conversion' in result['error']


def test_storage_exhaustion_stops_without_retry(pacs, tmp_path, monkeypatch):
    from src.client import retrieval

    def full(*a, **kw):
        raise OSError(28, 'no space')

    monkeypatch.setattr(retrieval, '_save', full)
    assert not pacs.fetch()
    assert pacs.stores == [0xA702]
    assert pacs.moves == [(1, 'SERIES')]
    assert pacs.client.download_stats.unattempted_series == 3
    assert 'Disk full' in pacs.client._retrieval_error
    assert not list(tmp_path.rglob('.receiving-*'))
    assert not pacs.client._cmove_lock.locked()


def test_retry_fails_without_discarding_original_cause(pacs):
    pacs.plan = pacs.plan[:1]
    pacs.behavior = lambda *a: iter([status(0xCC00)])
    pacs.image_status = 0xA900
    assert not pacs.fetch()
    assert '0xCC00' in pacs.client._retrieval_error
    assert 'C-FIND IMAGE 0xA900' in pacs.client._retrieval_error


def test_repair_budget_applies_across_series(pacs, monkeypatch):
    monkeypatch.setattr(unified, 'MAX_REPAIR_PER_DOWNLOAD', 3)
    pacs.plan = pacs.plan[:2]
    for item in pacs.plan:
        item['NumberOfSeriesRelatedInstances'] = 2

    def move(assoc, request, n):
        if request.QueryRetrieveLevel == 'IMAGE':
            yield from pacs.normal(assoc, request, n)
        else:
            yield status(0xCC00)

    pacs.behavior = move
    assert pacs.fetch()
    assert len(pacs.accepted) == 1 and pacs.accepted[0].name.startswith("001_")
    assert pacs.client.download_stats.repaired_series == 1
    assert sum(level == 'IMAGE' for _, level in pacs.moves) == 2
    assert (2, 'IMAGE') not in pacs.moves


def test_late_store_cannot_write_a_sealed_series(pacs):
    from src.client.retrieval import move_identifier
    pacs.plan = pacs.plan[:1]
    assert pacs.fetch()
    assert pacs.store(move_identifier(pacs.plan[0]), 42) != 0
    assert len(list(pacs.accepted[0].glob('*.dcm'))) == 1


@pytest.mark.parametrize('kind', ['warning', 'remaining', 'failed_list', 'destination', 'cancelled'])
def test_non_clean_response_never_authorizes_delivery(pacs, kind):
    pacs.plan = pacs.plan[:1]

    def move(assoc, request, n):
        pacs.store(request)
        if kind == 'failed_list':
            yield row(Status=0), row(FailedSOPInstanceUIDList=[f'{STUDY}.1.1'])
        elif kind == 'remaining':
            yield status(NumberOfRemainingSuboperations=1)
        elif kind == 'warning':
            yield status(NumberOfWarningSuboperations=1)
        elif kind == 'destination':
            yield status(0xA801)
        else:
            yield status(0xFE00)

    pacs.behavior = move
    assert not pacs.fetch()
    assert not pacs.accepted
    if kind in ('destination', 'cancelled'):
        assert 'IMAGE' not in pacs.queries


def test_atomic_result_zip_rejects_missing_output_and_preserves_hardlink(tmp_path):
    import os
    import zipfile
    from src.utils.packaging import create_result_zip
    source = tmp_path / 'source'
    folder = source / 'one'
    folder.mkdir(parents=True)
    volume = folder / 'volume.nii.gz'
    volume.write_bytes(b'first')
    summary = unified.DownloadStats(total_series=1, completed_series=1, stored_instances=1).get_summary()

    def pack():
        return create_result_zip(str(source), 'task', str(tmp_path), include_subdirs=['one'], retrieval=summary)

    previous = tmp_path / 'cached.zip'
    os.link(pack(), previous)
    volume.unlink()
    with pytest.raises(ValueError, match='series output'):
        pack()
    assert not list(tmp_path.glob('*.partial'))
    volume.write_bytes(b'second')
    with zipfile.ZipFile(pack()) as archive:
        assert archive.read('one/volume.nii.gz') == b'second'
    with zipfile.ZipFile(previous) as archive:
        assert archive.read('one/volume.nii.gz') == b'first'


@pytest.fixture
def web(pacs, tmp_path, monkeypatch):
    """Run actual handlers without importing app.py or starting background cleanup."""
    import ast
    import logging
    import os
    import time
    from src.utils import cache, packaging
    monkeypatch.setattr(cache, 'enforce_cache_limit', lambda *a, **kw: 0)
    pacs.client.login = lambda *a: True
    pacs.client.logout = lambda: None
    pacs.client.check_status = lambda **kw: True
    pacs.plan = pacs.plan[:2]
    output = tmp_path / 'web'
    output.mkdir()
    pacs.failed = set()
    pacs.conversion_failure = None
    pacs.request = None
    find = pacs.find

    def track_query(request, *args):
        if request.QueryRetrieveLevel == 'STUDY':
            pacs.request = request.AccessionNumber
        yield from find(request, *args)

    def move(assoc, request, n):
        if pacs.request in pacs.failed and n == 2:
            yield status(0xCC00)
        else:
            yield from pacs.normal(assoc, request, n)

    def convert(path, folder, fmt, **kw):
        files = list(Path(path).glob('*.dcm'))
        info = {'path': path, 'file_count': len(files)}
        if folder == pacs.conversion_failure:
            info['conversion_error'] = 'Synthetic conversion failure'
        else:
            for file in files:
                file.unlink()
            (Path(path) / 'image.nii.gz').write_bytes(pacs.request.encode())
        return info

    def metadata(folder, output_excel):
        unified.pd.DataFrame([{'Modality': 'MR'}]).to_excel(output_excel)
        return output_excel

    pacs.find = track_query
    pacs.behavior = move
    pacs.client._process_single_series = convert
    pacs.client.extract_dicom_metadata = metadata
    noop = lambda *args, **kwargs: None
    scope = dict(
        os=os, time=time, logger=logging.getLogger('DICOMApp'),
        app=SimpleNamespace(config={'RESULT_FOLDER': str(output)}),
        DICOMDownloadClient=lambda: pacs.client, _attach_task_log_handler=noop, _detach_task_log_handler=noop,
        _parse_derived_keywords=noop, get_cache_dir=cache.get_cache_dir, cache_exists=cache.cache_exists,
        copy_from_cache=cache.copy_from_cache, save_to_cache=cache.save_to_cache,
        run_cpu_bound=unified.run_cpu_bound, _record_task_completion=noop, check_and_cleanup_results=noop,
        create_result_zip=packaging.create_result_zip, create_batch_zip=packaging.create_batch_zip,
        apply_renames=packaging.apply_renames, retrieval_counts=unified.retrieval_counts,
    )
    source = Path(__file__).resolve().parents[1] / 'src/web/app.py'
    handlers = [node for node in ast.parse(source.read_text(encoding='utf-8')).body
                if isinstance(node, ast.FunctionDef) and node.name in
                ('_retrieval_notice', 'process_single_task', 'process_batch_task')]
    exec(compile(ast.Module(body=handlers, type_ignores=[]), str(source), 'exec'), scope)

    def invoke(studies, key='initial', **options):
        batch = isinstance(studies, list)
        params = {'accession_numbers' if batch else 'accession_number': studies, 'options': options}
        task = SimpleNamespace(task_id=key, parameters=params, status=None, result=None, error=None, logs=[],
                               get_duration=lambda: 1, is_cancelled=lambda: False, check_cancellation=noop)
        task.update_status = lambda state, *args: setattr(task, 'status', state)
        task.log_levels = {}

        def add_log(message, level='info'):
            task.logs.append(message)
            task.log_levels[message] = level

        task.add_log = add_log
        scope['process_batch_task' if batch else 'process_single_task'](task)
        task.retrieval_notice = scope['_retrieval_notice'](task.result)
        return task

    return invoke


def test_web_single_only_queries_once_and_cannot_publish_short_study(web, pacs, tmp_path):
    pacs.failed.add('BAD')
    task = web('BAD', allow_partial_retrieval=False)
    assert task.status == 'failed' and '0xCC00' in task.error
    assert task.retrieval_notice == {'verified': 1, 'total': 2}
    assert task.log_levels[task.error] == 'warning'
    assert task.result['retrieval_errors'][0]['position'] == 2
    assert not list(tmp_path.rglob('*.zip')) and not list(tmp_path.rglob('retrieval.json'))
    assert pacs.queries == ['STUDY', 'SERIES', 'IMAGE']


def plan_27_series(pacs):
    pacs.plan = [dict(pacs.plan[0], SeriesNumber=str(i), SeriesInstanceUID=f'{STUDY}.{i}')
                 for i in range(1, 28)]


def test_web_rejects_26_of_27_after_zero_counter_series_and_failed_image(web, pacs, tmp_path):
    """193 on 2026-12-13. A failing PACS can report all sub-operation counts as zero."""
    import json

    plan_27_series(pacs)

    def move(assoc, request, n):
        if n != 1:
            yield from pacs.normal(assoc, request, n)
            return
        failed = (row(FailedSOPInstanceUIDList=[request.SOPInstanceUID])
                  if request.QueryRetrieveLevel == 'IMAGE' else None)
        yield row(Status=0xCC00, NumberOfCompletedSuboperations=0,
                  NumberOfFailedSuboperations=0, NumberOfWarningSuboperations=0), failed

    pacs.behavior = move
    task = web('SYNTHETIC', allow_partial_retrieval=False)
    assert task.status == 'failed' and '26/27' in task.error
    assert task.retrieval_notice == {'verified': 26, 'total': 27}
    assert pacs.moves == [(1, 'SERIES'), (1, 'SERIES'), (1, 'IMAGE')] + [
        (i, 'SERIES') for i in range(2, 28)]
    stats = task.result['retrieval']
    assert (stats['completed_series'], stats['failed_series'], stats['unattempted_series']) == (26, 1, 0)
    assert (stats['retried_series'], stats['repaired_series']) == (1, 0)
    failure, = task.result['retrieval_errors']
    assert failure['position'] == 1 and 'IMAGE repair failed' in failure['error']
    assert 'failed_list=True' in failure['error'] and STUDY not in failure['error']
    assert 'result_zip' not in task.result
    diagnostic, = [p for p in tmp_path.rglob('*') if p.is_file()]
    assert diagnostic.name == '.failed_series.json'
    assert json.loads(diagnostic.read_text(encoding='utf-8'))['failures'] == [failure]


def test_batch_publishes_only_complete_studies_and_reuses_the_right_archive(web, pacs):
    import zipfile
    pacs.failed.add('BAD')
    task = web(['A', 'BAD', 'B', 'A'], allow_partial_retrieval=False)
    assert task.status == 'completed', task.error
    assert (task.result['total_processed'], task.result['total_failed']) == (2, 1)
    failed, = [r for r in task.result['batch_results'] if not r.get('success')]
    assert failed['retrieval_notice'] == {'verified': 1, 'total': 2}
    with zipfile.ZipFile(task.result['result_zip']) as archive:
        assert archive.testzip() is None
        assert {n.split('/')[0] for n in archive.namelist()} == {'A', 'B'}
        images = [n for n in archive.namelist() if n.endswith('.nii.gz')]
        assert len(images) == 4
        for name in images:
            assert archive.read(name) == name.split('/')[0].encode()
    calls = list(pacs.moves)
    pacs.plan.reverse()
    second = web(['B', 'A'], key='reuse')
    assert second.status == 'completed'
    assert all(r['from_cache'] for r in second.result['batch_results'])
    for key in ['A', 'B']:
        single = web(key, key=key)
        assert single.status == 'completed' and single.result['from_cache']
        with zipfile.ZipFile(single.result['result_zip']) as archive:
            assert archive.read('001_Test/image.nii.gz') == key.encode()
    assert pacs.moves == calls


def test_batch_total_failure_has_no_zip(web, pacs, tmp_path):
    pacs.failed.update(('A', 'B'))
    task = web(['A', 'B'], allow_partial_retrieval=False)
    assert task.status == 'failed' and task.result['total_failed'] == 2
    assert all(r['retrieval_notice'] == {'verified': 1, 'total': 2}
               for r in task.result['batch_results'])
    assert not list(tmp_path.rglob('*.zip'))


def test_web_all_series_retrieval_failed_remains_an_error(web, pacs, tmp_path):
    def fail_all(*args):
        yield status(0xCC00)

    pacs.behavior = fail_all
    task = web('SYNTHETIC', allow_partial_retrieval=True)
    assert task.status == 'failed'
    assert task.retrieval_notice == {'verified': 0, 'total': 2}
    assert task.log_levels[f'Process failed: {task.error}'] == 'error'
    assert not list(tmp_path.rglob('*.zip'))


@pytest.mark.parametrize('batch', [False, True])
def test_web_partial_download_contains_only_verified_series(web, pacs, tmp_path, batch):
    import json
    import zipfile
    pacs.failed.add('BAD')
    task = web(['BAD', 'GOOD'] if batch else 'BAD')
    assert task.status == 'completed', task.error
    with zipfile.ZipFile(task.result['result_zip']) as archive:
        assert archive.testzip() is None
        if batch:
            assert task.result['total_partial'] == 1
            study = task.result['batch_results'][0]
            assert study['retrieval_notice'] == {'verified': 1, 'total': 2, 'has_zip': True}
            names = [n for n in archive.namelist() if n.startswith('BAD/')]
        else:
            assert task.retrieval_notice == {'verified': 1, 'total': 2, 'has_zip': True}
            names = archive.namelist()
        image, = [n for n in names if n.endswith('.nii.gz')]
        assert image.endswith('001_Test/image.nii.gz')
        warning, = [n for n in names if n.endswith('retrieval-warning.json')]
        assert json.loads(archive.read(warning)) == {
            'complete': False, 'verified': 1, 'total': 2, 'omitted_series_positions': [2]}
        assert not any(n.endswith('.dcm') for n in names)
    second = web('BAD', key='strict', allow_partial_retrieval=False)
    assert second.status == 'failed' and task.result['result_zip']


@pytest.mark.parametrize('legacy_partial_option', [{}, {'allow_partial_retrieval': False}])
def test_web_research_packages_verified_volumes(web, pacs, tmp_path, legacy_partial_option):
    import zipfile

    def move(assoc, request, n):
        if n == 2:
            yield status(0xCC00)
            return
        for i in range(3):
            pacs.store(request, i + 1, ImageOrientationPatient=[1, 0, 0, 0, 1, 0],
                       ImagePositionPatient=[0, 0, i], PixelSpacing=[1, 1])
        yield status(NumberOfCompletedSuboperations=3)
    pacs.behavior = move
    pacs.plan[0]['NumberOfSeriesRelatedInstances'] = 3
    task = web('BAD', research_volumes=True, **legacy_partial_option)
    assert task.status == 'completed'
    assert task.retrieval_notice == {'verified': 1, 'total': 2, 'has_zip': True}
    assert not list(tmp_path.rglob('retrieval.json'))
    with zipfile.ZipFile(task.result['result_zip']) as archive:
        assert '001_Test/image.nii.gz' in archive.namelist()
        assert 'retrieval-warning.json' in archive.namelist()


def test_d24_partial_conversion_cannot_be_cached_as_full_success(web, pacs, tmp_path):
    import zipfile
    pacs.conversion_failure = '001_Test'
    task = web('SYNTH')
    assert task.status == 'completed' and '001_Test' in task.result['conversion_errors']
    assert not list(tmp_path.rglob('retrieval.json'))
    with zipfile.ZipFile(task.result['result_zip']) as archive:
        assert not any(n.endswith('.dcm') for n in archive.namelist())
        assert '002_Test/image.nii.gz' in archive.namelist()
    pacs.conversion_failure = None
    task = web('SYNTH', key='retry')
    assert task.status == 'completed' and not task.result.get('from_cache')
    assert len(pacs.moves) == 4


@pytest.mark.parametrize('studies', ['OK', ['OK']])
def test_raw_delivery_requires_explicit_request(web, pacs, studies):
    import zipfile
    task = web(studies, auto_organize=False)
    assert task.status == 'failed' and not pacs.moves
    task = web(studies, key='raw', auto_organize=False, output_format='dicom')
    assert task.status == 'completed', task.error
    with zipfile.ZipFile(task.result['result_zip']) as archive:
        assert len(archive.namelist()) == 2
        assert all(n.endswith('.dcm') for n in archive.namelist())


@pytest.mark.parametrize('batch', [False, True])
def test_cache_invalidated_after_archive_adds_a_series(web, pacs, batch):
    import zipfile
    req = ['SYNTH'] if batch else 'SYNTH'
    assert web(req).status == 'completed'
    pacs.plan.append(Server().plan[2])
    task = web(req, key='later')
    assert task.status == 'completed', task.error
    assert [n for n, level in pacs.moves] == [1, 2, 1, 2, 3]
    with zipfile.ZipFile(task.result['result_zip']) as archive:
        assert len([n for n in archive.namelist() if n.endswith('.nii.gz')]) == 3


def test_failed_requery_cannot_reuse_prior_cached_study(web, pacs):
    assert web('SYNTH').status == 'completed'
    pacs.query_status = None
    later = web('SYNTH', key='retry')
    assert later.status == 'failed'
    assert not (later.result or {}).get('result_zip')
    assert len(pacs.moves) == 2


def test_mr_rename_keeps_collisions_and_only_reports_applied_changes(pacs, tmp_path, monkeypatch):
    import os
    from src.core import mr_clean
    from src.utils.packaging import apply_renames
    root = tmp_path / 'mr'
    names = ('001_Test', '001_OTHER', '002_FAIL')
    for name in names:
        (root / name).mkdir(parents=True)
        (root / name / 'data.nii.gz').write_text(name)
    table = unified.pd.DataFrame([{'SeriesFolder': name, 'Modality': 'MR', 'SeriesNumber': i}
                                  for name, i in zip(names, [1, 1, 2])])
    excel = tmp_path / 'index.xlsx'
    table.to_excel(excel, sheet_name='DICOM_Metadata', index=False)
    monkeypatch.setattr(mr_clean, 'process_mri_dataframe', lambda df, **kw: df)
    monkeypatch.setattr(mr_clean, 'generate_standardized_name', lambda r: 'OTHER')
    monkeypatch.setattr(mr_clean, 'build_v2_dataframe', lambda frame: frame)
    rename = os.rename

    def partial(src, dst, *args):
        if Path(src).name == '002_FAIL':
            raise PermissionError('synthetic file lock')
        return rename(src, dst, *args)

    monkeypatch.setattr(os, 'rename', partial)
    changes = pacs.client.rename_mr_series_folders(str(root), str(excel))
    assert changes == {'001_Test': '001_OTHER_1'}
    result = {'organized_dir': str(root), 'series_info': {key: {'file_count': 1} for key in names},
              'conversion_errors': {'001_Test': 'synthetic'}}
    apply_renames(result, changes)
    assert set(result['series_info']) == {'001_OTHER_1', '001_OTHER', '002_FAIL'}
    assert set(result['conversion_errors']) == {'001_OTHER_1'}
    assert set(unified.pd.read_excel(excel).SeriesFolder) == set(result['series_info'])
    for old in names:
        new = result['series_info'][changes.get(old, old)]
        assert new['file_count'] == 1
        assert (Path(new['path']) / 'data.nii.gz').read_text() == old


def cc00_model(pacs, types, *, patient='QA-ID', alter=None, fail_study=False, fail_patient=False):
    """Reproduce single derived MR and mixed 5 MR + 4 SC from the two sites."""
    pacs.plan[0]['NumberOfSeriesRelatedInstances'] = len(types)
    pacs.repair_contexts = [unified.PatientFind, unified.PatientMove]
    previous = pacs.find
    pacs.image_models = []

    def find(q, model):
        if q.QueryRetrieveLevel != 'IMAGE':
            for st, ds in previous(q, model):
                if q.QueryRetrieveLevel == 'STUDY' and ds is not None:
                    ds.PatientID = patient
                yield st, ds
            return
        pacs.image_models.append(model)
        assert q.StudyInstanceUID == STUDY and q.SeriesInstanceUID == STUDY+'.1'
        for i, kind in enumerate(types,1):
            data = row(StudyInstanceUID=STUDY, SeriesInstanceUID=STUDY+'.1',
                       SOPInstanceUID=f'{STUDY}.1.{i}', Modality='MR', SeriesDescription='Test',
                       SOPClassUID=SecondaryCaptureImageStorage if kind == 'SC' else MRImageStorage,
                       ImageType=(['ORIGINAL','SECONDARY','OTHER'] if kind == 'MR' else
                                  ['DERIVED','SECONDARY','OTHER',kind]))
            if model == unified.PatientFind:
                assert q.PatientID == patient
                data.PatientID = patient
            if alter:
                alter(data, model)
            yield row(Status=0xFF00), data
        yield status()

    def move(assoc, request, n):
        if n != 1:
            yield from pacs.normal(assoc, request, n)
            return
        pr = pacs.models[-1][0] == unified.PatientMove
        if pr:
            assert request.PatientID == patient and request.QueryRetrieveLevel == 'IMAGE'
        else:
            assert 'PatientID' not in request
        if request.QueryRetrieveLevel == 'SERIES' or (fail_patient if pr else fail_study):
            yield status(0xCC00, NumberOfCompletedSuboperations=0, NumberOfFailedSuboperations=0)
            return
        kind = types[int(request.SOPInstanceUID.split('.')[-1])-1]
        pacs.store(request, PatientID=patient, derived=kind=='SC',
                   ImageType=['ORIGINAL','SECONDARY'] if kind=='MR' else ['DERIVED','SECONDARY','OTHER',kind])
        yield status(NumberOfCompletedSuboperations=1)

    pacs.find = find
    pacs.behavior = move


@pytest.mark.parametrize('studies', ['SYNTH', ['SYNTH']])
def test_cc00_proven_derived_mr_does_not_lose_eligible_series_or_enter_cache(web, pacs, studies, tmp_path):
    """Reproduce the 193 retry. The first of 27 series has only one excluded object."""
    import zipfile

    plan_27_series(pacs)
    cc00_model(pacs, ['REFORMAT'], fail_study=True, fail_patient=True)
    task = web(studies)
    assert task.status == 'completed', task.error
    result = task.result['batch_results'][0] if isinstance(studies, list) else task.result
    stats = result['retrieval']
    assert stats['total_series'] == stats['completed_series'] == 27
    assert stats['failed_series'] == stats['unattempted_series'] == 0
    assert stats['index_excluded_series'] == stats['index_excluded_instances'] == stats['filtered_series'] == 1
    assert stats['stored_instances'] == 26
    assert stats['filtered_instances'] == stats['repaired_series'] == stats['patient_root_instances'] == 0
    assert pacs.moves == [(1, 'SERIES')] * 2 + [(n, 'SERIES') for n in range(2, 28)]
    with zipfile.ZipFile(task.result['result_zip']) as archive:
        assert archive.testzip() is None
        assert {Path(n).parent.name for n in archive.namelist() if n.endswith('.nii.gz')} == {
            f'{n:03d}_Test' for n in range(2, 28)}
        assert not any(n.endswith('.dcm') for n in archive.namelist())
    assert not list(tmp_path.rglob('retrieval.json'))
    assert not list(tmp_path.rglob('*.dcm'))


@pytest.mark.parametrize('kind,exclude', [('MR', True), ('SUBTRACT', True), ('REFORMAT', False)])
def test_cc00_required_first_image_still_blocks_26_of_27(web, pacs, tmp_path, kind, exclude):
    plan_27_series(pacs)
    cc00_model(pacs, [kind], fail_study=True, fail_patient=True)
    task = web('SYNTH', exclude_derived=exclude, allow_partial_retrieval=False)
    assert task.status == 'failed' and '26/27' in task.error
    assert pacs.moves == ([(1, 'SERIES')] * 2 + [(1, 'IMAGE')] * 2
                          + [(n, 'SERIES') for n in range(2, 28)])
    assert pacs.models[3][0] == unified.PatientMove
    stats = task.result['retrieval']
    assert stats['failed_series'] == 1 and stats['unattempted_series'] == 0
    assert stats['index_excluded_instances'] == stats['patient_root_instances'] == 0
    assert not list(tmp_path.rglob('*.zip')) and not list(tmp_path.rglob('retrieval.json'))


@pytest.mark.parametrize('mr', ['MR','SUBTRACT','ADC','DWI'])
def test_cc00_mixed_mr_requires_all_five_and_preserves_whitelist(pacs,mr):
    pacs.plan = pacs.plan[:1]
    cc00_model(pacs,['SC',mr,mr,'SC','SC',mr,mr,mr,'SC'])
    assert pacs.fetch()
    assert pacs.moves == [(1,'SERIES')]*2 + [(1,'IMAGE')]*5
    assert len(pacs.image_models)==2 and pacs.image_models[1]==unified.PatientFind
    assert {p.stem.split('.')[-1] for p in pacs.accepted[0].glob('*.dcm')}=={'2','3','6','7','8'}
    stats = pacs.client.download_stats
    assert (stats.stored_instances, stats.index_excluded_instances, stats.filtered_instances)==(5,4,0)
    assert stats.repaired_series==1 and stats.index_excluded_series==0


def test_cc00_fallback_only_for_negotiated_patient_root_and_same_sop(pacs):
    pacs.plan = pacs.plan[:1]
    cc00_model(pacs,['MR','SC','SUBTRACT'],fail_study=True)
    assert pacs.fetch()
    assert pacs.client.download_stats.patient_root_instances==2
    q = pacs.models[2:]
    assert len(q)==4 and pacs.client.download_stats.stored_instances==2
    for i in [0,2]:
        assert q[i][0]==unified.StudyRootQueryRetrieveInformationModelMove
        assert q[i+1][0]==unified.PatientMove
        assert q[i][1].SOPInstanceUID==q[i+1][1].SOPInstanceUID
    assert pacs.client._repair_requests==4


@pytest.mark.parametrize('counters', [
    {},
    dict(NumberOfCompletedSuboperations=0, NumberOfFailedSuboperations=0, NumberOfWarningSuboperations=0),
], ids=['absent', 'zero'])
def test_a800_mixed_mr_both_models_name_failed_sop_without_store(web, pacs, tmp_path, counters):
    """2026-12-13. Both models return CC00 with one failed SOP and no C-STORE."""
    cc00_model(pacs, ['MR'] * 5 + ['SC'] * 4)
    original = pacs.behavior

    def move(assoc, request, number):
        if number == 1 and request.QueryRetrieveLevel == 'IMAGE':
            yield row(Status=0xCC00, **counters), row(FailedSOPInstanceUIDList=request.SOPInstanceUID)
            return
        yield from original(assoc, request, number)

    pacs.behavior = move
    task = web('SYNTH', allow_partial_retrieval=False)
    assert task.status == 'failed'
    assert pacs.moves == [(1, 'SERIES')] * 2 + [(1, 'IMAGE')] * 2 + [(2, 'SERIES')]
    (first, study), (second, patient) = pacs.models[2:4]
    assert (first, second) == (unified.StudyRootQueryRetrieveInformationModelMove, unified.PatientMove)
    assert study.SOPInstanceUID == patient.SOPInstanceUID == STUDY + '.1.1'
    stats = task.result['retrieval']
    assert stats['failed_series'] == 1 and stats['completed_series'] == 1
    assert stats['repaired_series'] == stats['patient_root_instances'] == 0
    assert stats['index_excluded_instances'] == stats['unattempted_series'] == 0
    failure, = task.result['retrieval_errors']
    assert 'failed_list=True' in failure['error'] and STUDY not in failure['error']
    assert 'result_zip' not in task.result
    assert not any(p.suffix in ('.dcm', '.zip') or p.name == 'retrieval.json' for p in tmp_path.rglob('*'))


def test_cc00_unavailable_patient_move_does_not_change_destination_or_skip_original(pacs,tmp_path):
    cc00_model(pacs, ['MR','SC'], fail_study=True)
    pacs.repair_contexts = [unified.PatientFind]
    assert pacs.fetch()
    assert all(not path.name.startswith("001_") for path in pacs.accepted)
    assert pacs.moves[:3]==[(1,'SERIES'),(1,'SERIES'),(1,'IMAGE')]
    assert pacs.client.download_stats.failed_series==1
    assert not list(tmp_path.rglob('001_Test'))
    assert '0xCC00' in pacs.client._retrieval_error


@pytest.mark.parametrize('patient', ['','A*','A?','x y','非默认字符'])
def test_ambiguous_patient_identifier_never_used_for_queries_or_skipping(pacs,patient):
    cc00_model(pacs,['SC'],patient=patient,fail_study=True)
    assert pacs.fetch()
    assert all(not path.name.startswith("001_") for path in pacs.accepted)
    assert len(pacs.image_models)==1 and unified.PatientFind not in pacs.image_models
    assert not any(model==unified.PatientMove for model,_ in pacs.models)


@pytest.mark.parametrize('change', ['vm','type','class','description','modality','primary','blank'])
def test_metadata_uncertainty_requires_the_object(pacs,change):
    def alter(data, model):
        if change=='vm':data.ImageType=['DERIVED','SECONDARY']
        if change=='blank':del data.ImageType
        if change=='primary':data.ImageType=['DERIVED','PRIMARY','OTHER']
        if change=='type' and model==unified.PatientFind:data.ImageType=['ORIGINAL','PRIMARY','OTHER']
        if change=='class':data.SOPClassUID='1.2.3'
        if change=='description':data.SeriesDescription='Unknown'
        if change=='modality':data.Modality='DX'
    cc00_model(pacs,['SC'],alter=alter,fail_study=True,fail_patient=True)
    assert pacs.fetch()
    assert all(not path.name.startswith("001_") for path in pacs.accepted)
    assert pacs.moves.count((1,'IMAGE'))==2
    assert pacs.client.download_stats.index_excluded_instances==0


@pytest.mark.parametrize('change',['wrong_pid','wrong_study','wrong_sop','duplicate'])
def test_identity_conflict_never_certifies_repair(pacs,change):
    def alter(data, model):
        if model==unified.PatientFind:
            if change=='wrong_pid':data.PatientID='WRONG'
            if change=='wrong_study':data.StudyInstanceUID='1.2.999'
            if change=='wrong_sop':data.SOPInstanceUID+='0'
            if change=='duplicate':data.SOPInstanceUID=STUDY+'.1.1'
    cc00_model(pacs,['MR','SC'],alter=alter)
    assert pacs.fetch()
    assert all(not path.name.startswith("001_") for path in pacs.accepted)
    assert not any(level=='IMAGE' for n,level in pacs.moves)
    assert 'C-FIND' in pacs.client._retrieval_error and 'QA-ID' not in pacs.client._retrieval_error


def test_cc00_no_filter_retains_every_object(pacs):
    pacs.plan = pacs.plan[:1]
    cc00_model(pacs,['MR','SC','REFORMAT'])
    assert pacs.fetch(exclude_derived=False)
    assert len(list(pacs.accepted[0].glob('*.dcm')))==3
    assert pacs.client.download_stats.index_excluded_instances==0


def test_cc00_retry_budget_prevents_unbounded_patient_root_retry(pacs,monkeypatch):
    monkeypatch.setattr(unified,'MAX_REPAIR_PER_DOWNLOAD',3)
    cc00_model(pacs,['MR','MR'],fail_study=True)
    assert pacs.fetch()
    assert all(not path.name.startswith("001_") for path in pacs.accepted)
    assert pacs.moves.count((1,'IMAGE'))==3
    assert pacs.client._repair_requests==3
    assert pacs.client.download_stats.failed_series==1


def test_cc00_only_filtered_is_not_a_success(pacs,tmp_path):
    pacs.plan=pacs.plan[:1]
    cc00_model(pacs,['SC'])
    assert not pacs.fetch()
    assert pacs.client._retrieval_error=='No eligible files after receive filters'
    assert pacs.client.download_stats.stored_instances==0
    assert not list(tmp_path.rglob('*.dcm'))


def test_cc00_wrong_patient_store_is_rejected(pacs,monkeypatch):
    cc00_model(pacs,['MR'],fail_study=True)
    store = pacs.store
    def mismatched(request,**kw):
        if 'PatientID' in request:
            kw['PatientID']='OTHER'
        return store(request,**kw)
    monkeypatch.setattr(pacs,'store',mismatched)
    assert pacs.fetch()
    assert all(not path.name.startswith("001_") for path in pacs.accepted)
    assert pacs.stores[0]!=0 and pacs.client.download_stats.failed_series==1


def test_optional_index_keys_missing_fall_back_to_all_sops(pacs):
    pacs.plan = pacs.plan[:1]
    def alter(data, model):
        del data.StudyInstanceUID
    cc00_model(pacs, ['MR','SC'], alter=alter)
    assert pacs.fetch()
    assert pacs.moves.count((1,'IMAGE'))==2
    assert pacs.client.download_stats.index_excluded_instances==0
    assert pacs.client.download_stats.filtered_instances==1


def test_ambiguous_derived_vm3_is_not_excluded_by_index(pacs):
    def alter(data, model):
        data.ImageType=['DERIVED','SECONDARY','OTHER']
    cc00_model(pacs, ['SC'], alter=alter, fail_study=True, fail_patient=True)
    assert pacs.fetch()
    assert all(not path.name.startswith("001_") for path in pacs.accepted)
    assert pacs.moves.count((1,'IMAGE'))==2


def test_derived_index_requires_two_empty_series_attempts(pacs):
    cc00_model(pacs, ['SC'], fail_study=True)
    move = pacs.behavior
    def received_first(assoc, req, n):
        if n==1 and pacs.moves.count((1,'SERIES')) == 1:
            assert pacs.store(req)==0
        yield from move(assoc,req,n)
    pacs.behavior = received_first
    assert pacs.fetch()
    assert all(not path.name.startswith("001_") for path in pacs.accepted)
    assert unified.PatientFind not in pacs.image_models
    assert pacs.client.download_stats.index_excluded_instances==0


@pytest.mark.parametrize('counters,count', [
    ({}, 1),
    (dict(NumberOfCompletedSuboperations=0, NumberOfFailedSuboperations=0), 2),
])
def test_cc00_diagnostic_missing_counters_and_private_details(counters, count):
    from src.client.retrieval import EmptyCC00, move_final
    status_ds = row(Status=0xCC00, ErrorComment='SENSITIVE FREE TEXT 1.2.999.1',
                    OffendingElement=0x00080018, **counters)
    identifier = row(FailedSOPInstanceUIDList=[f'{STUDY}.{i}' for i in range(count)])
    with pytest.raises(EmptyCC00) as failure:
        move_final([(status_ds, identifier)])
    message = str(failure.value)
    assert f'failed_sops={count}' in message
    assert ('completed=0 failed=0' if counters else 'completed=None failed=None') in message
    assert 'warning=None remaining=None' in message
    assert 'error_comment=True offending_element=True' in message
    assert 'SENSITIVE' not in message and STUDY not in message


@pytest.mark.parametrize('batch', [False, True])
def test_same_request_with_legacy_zip_rechecks_all_series_and_caches_only_success(web, pacs, tmp_path, batch):
    """Exercise a downstream retry with a readable but unverified historical archive."""
    import os
    import zipfile
    from src.utils.cache import get_cache_dir
    acc = 'LEGACY'
    request = [acc] if batch else acc
    root = Path(get_cache_dir(str(tmp_path / 'web'), acc, {}))
    original = root / 'organized' / '001_Test'
    original.mkdir(parents=True)
    (original / 'image.nii.gz').write_bytes(b'short')
    (root / 'metadata.xlsx').write_bytes(b'old')
    archive = root / 'result.zip'
    with zipfile.ZipFile(archive, 'w') as zipped:
        zipped.writestr('001_Test/image.nii.gz', b'short')
    historical = tmp_path / 'historical.zip'
    os.link(archive, historical)
    saved = historical.read_bytes()
    pacs.failed.add(acc)
    failed = web(request, allow_partial_retrieval=False)
    assert failed.status == 'failed'
    assert not (failed.result or {}).get('result_zip')
    assert not (root / 'retrieval.json').exists()
    assert historical.read_bytes() == saved
    pacs.failed.clear()
    pacs.moves.clear()
    retried = web(request, key='retry')
    assert retried.status == 'completed', retried.error
    assert pacs.moves == [(1, 'SERIES'), (2, 'SERIES')]
    with zipfile.ZipFile(retried.result['result_zip']) as fresh:
        images = [p for p in fresh.namelist() if p.endswith('.nii.gz')]
        assert len(images) == 2 and all(fresh.read(p) == acc.encode() for p in images)
    assert (root / 'retrieval.json').is_file()
    assert historical.read_bytes() == saved
    pacs.moves.clear()
    cached = web(request, key='after')
    assert cached.status == 'completed' and not pacs.moves
    info = cached.result['batch_results'][0] if batch else cached.result
    assert info.get('from_cache')


@pytest.mark.parametrize('reason', ['mixed_or_partial_volume', 'mixed_plane_orientations',
                                   'unverified_repeated_positions', 'mixed_acquisition_groups'])
def test_research_quarantines_whole_mixed_series_after_complete_retrieval(pacs, tmp_path, reason):
    pacs.plan = pacs.plan[:2]
    pacs.client.research_volumes = True
    size = {'mixed_or_partial_volume': 53, 'mixed_plane_orientations': 51}.get(reason, 32)
    pacs.plan[0]['NumberOfSeriesRelatedInstances'] = size
    pacs.plan[1]['NumberOfSeriesRelatedInstances'] = 16

    def move(assoc, request, n):
        count = size if n == 1 else 16
        for i in range(count):
            z = i % 16
            changes = dict(InstanceNumber=i+1, ImageOrientationPatient=[1, 0, 0, 0, 1, 0])
            if n == 1:
                if reason == 'mixed_plane_orientations':
                    z = i % 17
                    changes['ImageOrientationPatient'] = ([1, 0, 0, 0, 1, 0], [1, 0, 0, 0, 0, 1],
                                                         [0, 1, 0, 0, 0, 1])[i // 17]
                elif reason == 'unverified_repeated_positions':
                    changes['InstanceNumber'] = z + 1
                elif reason == 'mixed_acquisition_groups':
                    changes['AcquisitionNumber'] = int(i > 16) + 1
            pacs.store(request, i+1, ImagePositionPatient=[0, 0, z], SeriesDescription='T1WI', **changes)
        yield status(NumberOfCompletedSuboperations=count)
    pacs.behavior = move
    assert pacs.fetch()
    assert pacs.stores == [0]*(size+16)
    assert len(pacs.accepted) == 1 and pacs.accepted[0].name.startswith('002')
    assert len(list(tmp_path.rglob('*.dcm'))) == 16
    stats = pacs.client.download_stats
    assert stats.volume_exclusions == {reason: 1}
    assert stats.filtered_series == 1 and stats.failed_series == 0 and stats.filtered_instances == size


def test_mosaic_single_file_passes_minimum_series_file_count(pacs):
    pacs.plan = pacs.plan[:1]
    pacs.client.research_volumes = True

    def move(assoc, request, n):
        pacs.store(request, ImageType=['ORIGINAL', 'PRIMARY', 'MOSAIC'], SeriesDescription='EPI BOLD',
                   ImageOrientationPatient=[1, 0, 0, 0, 1, 0], mosaic_slices=4)
        yield status(NumberOfCompletedSuboperations=1)
    pacs.behavior = move
    assert pacs.fetch(min_series_files=10)
    assert len(pacs.accepted) == 1 and pacs.stores == [0]


@pytest.mark.parametrize('object_role', ['sc', 'late_primary_localizer'])
def test_primary_auxiliary_in_series_rejects_group_but_secondary_capture_is_separable(pacs, object_role):
    pacs.plan = pacs.plan[:2]
    pacs.client.research_volumes = True
    for series in pacs.plan:
        series['NumberOfSeriesRelatedInstances'] = 8

    def move(assoc, request, n):
        for i in range(8):
            aux = n == 1 and i == 7
            pacs.store(request, i+1, derived=aux and object_role == 'sc',
                       ImageOrientationPatient=[1, 0, 0, 0, 1, 0], ImagePositionPatient=[0, 0, i],
                       ProtocolName='3-Plane' if aux else 'T1WI')
        yield status(NumberOfCompletedSuboperations=8)
    pacs.behavior = move
    assert pacs.fetch()
    assert pacs.stores == [0]*16
    stats = pacs.client.download_stats
    if object_role == 'sc':
        assert len(pacs.accepted) == 2 and stats.filtered_instances == 1
    else:
        assert len(pacs.accepted) == 1 and stats.filtered_instances == 8
        assert stats.volume_exclusions == {'mixed_or_filtered_frames': 1}


@pytest.mark.parametrize('case', ['exact', 'continuous', 'gap', 'repeated_layer', 'different_sops',
                                 'small_gap', 'missing_final', 'pacs_warning'])
def test_research_ct_checks_received_grid_before_overriding_pacs_count(pacs, case):
    pacs.client.research_volumes = True
    pacs.plan = pacs.plan[:2]
    for series in pacs.plan:
        series.update(Modality='CT', SeriesDescription='Chest iDose', NumberOfSeriesRelatedInstances=8)

    def move(assoc, request, n):
        count = 7 if case != 'exact' and n == 2 else 8
        for i in range(count):
            level, sop = i, i + 1
            if n == 2 and i == 4:
                if case == 'gap':
                    level = 7
                elif case == 'repeated_layer':
                    level = 3
                elif case == 'different_sops' and pacs.moves.count((2, 'SERIES')) == 2:
                    sop = 8
            if n == 2 and case == 'small_gap':
                level = (i + (i >= 4)) * 0.08
            pacs.store(request, sop, Modality='CT', SOPClassUID=CTImageStorage,
                       FrameOfReferenceUID='1.2.999.2', ImageOrientationPatient=[1, 0, 0, 0, 1, 0],
                       ImagePositionPatient=[0, 0, level], PixelSpacing=[1, 1], PhotometricInterpretation='MONOCHROME2',
                       AcquisitionNumber=1 if n == 1 else 1 + (i >= 4))
        if n == 2 and case == 'missing_final':
            return
        if n == 2 and case == 'pacs_warning':
            yield status(0xB000, NumberOfCompletedSuboperations=count, NumberOfFailedSuboperations=1)
            return
        yield status(NumberOfCompletedSuboperations=count)

    pacs.behavior = move
    pacs.image_status = 0xC000
    result = pacs.fetch(allow_partial_retrieval=True)
    stats = pacs.client.download_stats
    assert result and stats.volume_exclusions == {}
    if case == 'continuous':
        assert len(pacs.accepted) == stats.completed_series == 2
        assert len(list(pacs.accepted[1].glob('*.dcm'))) == 7
        assert stats.ct_count_discrepancies == [
            {'position': 2, 'pacs_series_instances': 8, 'received_instances': 7}]
        assert 'IMAGE' not in pacs.queries
    elif case == 'exact':
        assert len(pacs.accepted) == stats.completed_series == 2
        assert not stats.ct_count_discrepancies
    else:
        assert len(pacs.accepted) == stats.completed_series == stats.failed_series == 1
        assert not stats.ct_count_discrepancies


@pytest.mark.parametrize('with_missing_series', [False, True])
def test_web_ct_with_320_received_of_324_indexed_is_delivered_with_warning(web, pacs, tmp_path,
                                                                         with_missing_series):
    import json
    import zipfile
    import nibabel as nib
    import numpy as np
    from src.core.convert import convert_dicom_to_nifti

    pacs.plan[0].update(Modality='CT', SeriesDescription='Chest', NumberOfSeriesRelatedInstances=324)
    if not with_missing_series:
        pacs.plan = pacs.plan[:1]

    def move(assoc, request, n):
        if n == 2:
            yield status(0xCC00)
            return
        pixels = np.arange(128, dtype='<u2').reshape(8, 16)
        for i in range(320):
            pacs.store(request, i + 1, Modality='CT', SOPClassUID=CTImageStorage,
                       FrameOfReferenceUID='1.2.999.2', ImageOrientationPatient=[1, 0, 0, 0, 1, 0],
                       ImagePositionPatient=[0, 0, i], PixelSpacing=[1, 1],
                       PhotometricInterpretation='MONOCHROME2', InstanceNumber=i + 1, SliceThickness=1,
                       Rows=8, Columns=16, SamplesPerPixel=1, BitsStored=16, HighBit=15, PixelRepresentation=0,
                       PixelData=(pixels + i * 16).tobytes())
        yield status(NumberOfCompletedSuboperations=320)

    def convert_folder(path, folder, fmt, **kwargs):
        files = sorted(str(file) for file in Path(path).glob('*.dcm'))
        header = unified.pydicom.dcmread(files[0], stop_before_pixels=True)
        result = convert_dicom_to_nifti(pacs.client, path, folder, files, header, 'CT')
        if not result['success']:
            return {'path': path, 'conversion_error': result['error']}
        return {'path': path, 'file_count': len(files)}

    pacs.behavior = move
    pacs.client._process_single_series = convert_folder
    pacs.client._generate_series_preview = lambda *args: None
    task = web('SYNTHETIC')
    assert task.status == 'completed', task.error
    assert len(task.result['series_info']) == 1
    assert next(iter(task.result['series_info'].values()))['file_count'] == 320
    with zipfile.ZipFile(task.result['result_zip']) as archive:
        volume, = [name for name in archive.namelist() if name.endswith('.nii.gz')]
        assert sorted(nib.load(archive.extract(volume, tmp_path / 'verified')).shape) == [8, 16, 320]
        warning = json.loads(archive.read('retrieval-warning.json'))
        assert warning == {
            'complete': False, 'verified': 1, 'total': 1 + with_missing_series,
            'omitted_series_positions': [2] if with_missing_series else [],
            'ct_count_discrepancies': [{'position': 1, 'pacs_series_instances': 324, 'received_instances': 320}],
        }
    assert not list(tmp_path.rglob('retrieval.json'))


def test_filtered_ct_objects_are_counted_and_audited_separately(pacs, caplog):
    pacs.client.research_volumes = True
    pacs.plan = pacs.plan[:1]
    pacs.plan[0].update(Modality='CT', SeriesDescription='Chest CT', NumberOfSeriesRelatedInstances=2)

    def move(assoc, request, n):
        for i in range(2):
            pacs.store(request, i + 1, Modality='CT', SOPClassUID=CTImageStorage,
                       SeriesDescription='LOCALIZER')
        yield status(NumberOfCompletedSuboperations=2)

    pacs.behavior = move
    with caplog.at_level('INFO', logger='DICOMApp'):
        assert not pacs.fetch()
    assert pacs.client.download_stats.completed_series == 1
    assert pacs.client.download_stats.failed_series == 0
    assert pacs.client.download_stats.filtered_instances == 2
    assert "Rejected C-STORE objects at verified series 1: {'role=localizer': 2}" in caplog.text


def test_research_mr_query_defers_truncated_descriptor_to_actual_mosaic(pacs):
    pacs.plan = pacs.plan[:1]
    pacs.client.research_volumes = True
    pacs.plan[0].update(ImageType=['DERIVED', 'PRIMARY'], SliceThickness=0)

    def move(assoc, request, n):
        pacs.store(request, SeriesDescription='BOLD', ImageType=['DERIVED', 'PRIMARY', 'MOSAIC'],
                   ImageOrientationPatient=[1, 0, 0, 0, 1, 0], mosaic_slices=4)
        yield status(NumberOfCompletedSuboperations=1)
    pacs.behavior = move
    assert pacs.fetch(min_series_files=10)
    assert len(pacs.accepted) == 1 and pacs.stores == [0]
