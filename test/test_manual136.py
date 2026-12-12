import io
import json
import os
from pathlib import Path
import stat
import zipfile

import pytest

from deploy.project_ops import manual136 as m


@pytest.fixture
def project(tmp_path):
    p = tmp_path/'project';(p/'src').mkdir(parents=True)
    (p/'src/main.py').write_text('print("ready")\n')
    (p/'requirements.txt').write_text('numpy\n')
    (p/'.env').write_text('PASSWORD=PRIVATE_ENV_VALUE')
    (p/'logs').mkdir();(p/'logs/private.txt').write_text('PRIVATE_LOG')
    return p


def test_package_excludes_runtime_and_environment(project):
    files, meta = m.inspect(m.pack(project))
    assert set(files) == {'src/main.py', 'requirements.txt'}
    assert b'PRIVATE' not in b''.join(files.values())
    assert meta['target'] == '136_MANUAL_STAGING_ONLY'
    assert m.pack(project) == m.pack(project)


@pytest.mark.parametrize('name', ['../x', '/src/x.py', 'src/../x.py', 'src//x.py', 'src/x.py:stream',
                                'src/x.py.', 'src/CON.py', 'src/a\\b.py', '.env', 'src/.env',
                                'logs/x.py', 'src/test/x.py', 'src/AUX.txt'])
def test_windows_and_scope_path_rejections(name):
    assert not m.allowed(name)


def test_credentials_and_source_symlink_rejected(project):
    (project/'src/main.py').write_text("password = 'DO_NOT_EXPORT_THIS'\n")
    with pytest.raises(ValueError, match='CREDENTIAL'):
        m.pack(project)
    (project/'src/main.py').unlink();(project/'src/main.py').symlink_to(project/'requirements.txt')
    with pytest.raises(ValueError, match='SYMLINK'):
        m.pack(project)


def test_manual_staging_never_runs_or_changes_existing_execution_tree(project, tmp_path):
    target = tmp_path/'share';target.mkdir()
    execution = tmp_path/'execution';execution.mkdir();(execution/'.env').write_text('KEEP')
    raw = m.pack(project);result = m.publish(raw, target)
    assert result['state'] == m.STATE and not result['service_restarted']
    assert not result['execution_directory_modified']
    assert (target/m.digest(raw)/'project/src/main.py').read_text() == 'print("ready")\n'
    assert (execution/'.env').read_text() == 'KEEP'
    assert m.publish(raw, target) == result
    (target/m.digest(raw)/'project/src/main.py').write_text('changed')
    with pytest.raises(ValueError, match='TARGET_CHANGED'):
        m.publish(raw, target)


def test_zip_links_and_duplicate_case_rejected():
    for names, mode in [(['src/x.py'], stat.S_IFLNK), (['src/a.py', 'src/A.py'], stat.S_IFREG)]:
        out = io.BytesIO()
        with zipfile.ZipFile(out, 'w') as z:
            for name in names:
                info = zipfile.ZipInfo(name);info.external_attr = (mode | 0o644) << 16;z.writestr(info, b'x')
        with pytest.raises(ValueError):
            m.inspect(out.getvalue())


def test_modified_manifest_rejected(project):
    raw = m.pack(project);out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(raw)) as source, zipfile.ZipFile(out, 'w') as dest:
        for name in source.namelist():
            value = source.read(name)
            if name == 'src/main.py':value = b'changed'
            dest.writestr(name, value)
    with pytest.raises(ValueError, match='MANIFEST_MISMATCH'):
        m.inspect(out.getvalue())


def test_receiver_consumes_only_bound_package_and_publishes_receipt(project, tmp_path):
    inbox = tmp_path/'inbox';target = tmp_path/'share';receipts = tmp_path/'receipts'
    for p in [inbox, target, receipts]:p.mkdir()
    raw = m.pack(project);release = m.digest(raw)
    p = inbox/('a'*32+'__dicom136-'+release+'.zip');p.write_bytes(raw)
    m.tick(inbox, target, receipts)
    assert json.loads((receipts/('dicom136-'+release+'.status.json')).read_text())['state'] == m.STATE
    assert len(list(target.iterdir())) == 1
    m.tick(inbox, target, receipts)
    assert len(list(target.iterdir())) == 1


def test_incomplete_or_wrong_digest_not_published(project, tmp_path):
    inbox = tmp_path/'inbox';target = tmp_path/'share';receipts = tmp_path/'receipts'
    for p in [inbox, target, receipts]:p.mkdir()
    (inbox/('a'*32+'__dicom136-'+'b'*64+'.zip')).write_bytes(m.pack(project))
    m.tick(inbox, target, receipts)
    result = json.loads(next(receipts.iterdir()).read_text())
    assert result['error'] == 'PACKAGE_SHA_MISMATCH' and not list(target.iterdir())


def test_windows_handoff_preserves_external_receipts_and_produces_readable_package(project, tmp_path):
    inbox, ready, status, delivered = (tmp_path / name for name in ('inbox', 'ready', 'status', 'delivered'))
    for directory in (inbox, ready, status, delivered):
        directory.mkdir()
    raw = m.pack(project)
    release = m.digest(raw)
    filename = f'dicom136-{release}.status.json'
    (inbox / ('a' * 32 + f'__dicom136-{release}.zip')).write_bytes(raw)
    m.tick(inbox, ready, status, handoff=True, delivered=delivered)
    assert not list(delivered.iterdir())
    package = ready / release
    assert stat.S_IMODE(package.stat().st_mode) == 0o755
    script = package / 'project/src/main.py'
    assert stat.S_IMODE(script.stat().st_mode) == 0o644
    assert m.digest(script.read_bytes()) == json.loads((package / 'MANIFEST.json').read_text())['files']['src/main.py']['sha256']
    receipt = status / filename
    assert stat.S_IMODE(receipt.stat().st_mode) == 0o644
    assert json.loads(receipt.read_text())['release'] == release

    completed = delivered / filename
    completed.write_bytes(receipt.read_bytes())
    fresh_ready = tmp_path / 'fresh-ready'
    fresh_status = tmp_path / 'fresh-status'
    fresh_ready.mkdir()
    fresh_status.mkdir()
    m.tick(inbox, fresh_ready, fresh_status, handoff=True, delivered=delivered)
    assert not list(fresh_ready.iterdir())
    assert not list(fresh_status.iterdir())
    assert completed.read_bytes() == receipt.read_bytes()
