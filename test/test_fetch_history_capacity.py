"""H217 retained history must not change admission identity or active slots."""
from types import SimpleNamespace

import pytest

from deploy.research_export.install_direct_route import _add_route
from src.research_export import cohort_fetch as fetch
from src.research_export.cohorts import atomic
from src.research_export.direct_site import DIRECT, RELAY


def cid(n):
    return f'{n:032x}'


def history(n):
    return {cid(i): {'source_id': 'dicom193', 'project_id': 'synthetic',
                     'transport': 'direct-v1', 'spec_sha256': f'{i:064x}'}
            for i in range(1, n + 1)}


@pytest.mark.parametrize('count', [129, 256])
def test_existing_installs_and_followers_survive_growth(tmp_path, monkeypatch, count):
    routes = history(count)
    last = cid(count)
    scope = routes.pop(last)
    assert _add_route(routes, last, scope)
    assert not _add_route(routes, last, scope)
    with pytest.raises(ValueError, match='EXISTING_ROUTE_IMMUTABLE'):
        _add_route(routes, last, dict(scope, source_id='dicom136'))
    assert routes == history(count)
    config = tmp_path / 'config.json'
    atomic(config, dict(state=str(tmp_path), server=RELAY, cohorts=routes))
    f = fetch.CohortFollower(SimpleNamespace(config=config))
    monkeypatch.setattr(fetch, 'tls_context', lambda c, endpoint: None)
    assert f.settings(last)[0]['server'] == DIRECT['dicom193']
    rows = {key: dict(cohort_id=key, state='COMPLETE', follow=False)
            for key in routes if key != last}
    path = tmp_path / 'cohort-following.json'
    atomic(path, rows)
    request = dict(operation='cohort_start', cohort_id=last)
    started = f.call(request)
    assert started['state'] == 'QUEUED' and started['follow']
    assert f.call(request) == started
    assert f.store()[2] == {**rows, last: started}
    assert f.settings(cid(1))[0]['server'] == DIRECT['dicom193']


def test_overflow_rejected_without_pruning_or_replacing(tmp_path):
    routes = history(256)
    extra = cid(257)
    with pytest.raises(ValueError, match='COHORT_REGISTRY_LIMIT'):
        _add_route(routes, extra, routes[cid(1)])
    assert routes == history(256)
    config = tmp_path / 'config.json'
    atomic(config, dict(state=str(tmp_path), server=RELAY, cohorts=history(257)))
    f = fetch.CohortFollower(SimpleNamespace(config=config))
    with pytest.raises(ValueError, match='unknown_grant'):
        f.settings(extra)
    path = tmp_path / 'cohort-following.json'
    rows = {key: dict(state='COMPLETE', follow=False) for key in routes}
    atomic(path, rows)
    before = path.read_bytes()
    with pytest.raises(ValueError, match='cohort_state_limit'):
        f.call(dict(operation='cohort_start', cohort_id=extra))
    assert path.read_bytes() == before
    atomic(path, {**rows, extra: {}})
    with pytest.raises(ValueError, match='cohort_state_invalid'):
        f.store()


def test_full_history_has_no_extra_active_slots(tmp_path):
    assert fetch.ACTIVE_FOLLOW_LIMIT == 8
    routes = history(256)
    config = tmp_path / 'config.json'
    atomic(config, dict(state=str(tmp_path), server=RELAY, cohorts=routes))
    f = fetch.CohortFollower(SimpleNamespace(config=config))
    rows = {cid(i): dict(follow=i <= 9, state='RUNNING' if i <= 9 else 'COMPLETE')
            for i in range(1, 256)}
    atomic(tmp_path / 'cohort-following.json', rows)
    result = f.call(dict(operation='cohort_start', cohort_id=cid(256)))
    assert result['state'] == fetch.WAITING_FOR_SLOT and not result['follow']
    assert fetch.follow_usage(routes, f.store()[2]) == (8, {'dicom193'})
