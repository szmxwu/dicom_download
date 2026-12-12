"""Place new reads on approved equivalent PACS frontends, preserving the original grant."""
from collections import Counter
import time

from . import direct_site, source_contract
from .cohorts import CohortDenied, SOURCES


def routes(worker, spec):
    origin = direct_site.validate_site(worker.c, spec)
    configured = worker.c.get('relay_acquisition_pools', {}).get(spec['cohort_id'])
    if configured is None:
        return (origin,)
    if (worker.c.get('site_source_id') is not None or spec['backend'] != 'legacy_http'
            or not isinstance(configured, list) or not 2 <= len(configured) <= len(SOURCES)
            or any(not isinstance(sid, str) or sid not in SOURCES for sid in configured)
            or len(set(configured)) != len(configured) or origin not in configured):
        raise CohortDenied('SOURCE_SCOPE')
    return tuple(configured)


def physical(spec, row):
    return row.get('acquisition_source_id', spec.get('source_id', 'dicom193'))


def client(worker, spec, row):
    source = physical(spec, row)
    if source == direct_site.validate_site(worker.c, spec):
        return worker.source_for(spec)
    if (worker.c.get('site_source_id') is not None or source not in SOURCES
            or source_contract.select(worker, spec, source) is None):
        raise CohortDenied('SOURCE_CONTRACT_INVALID')
    return worker.source_for({'source_id': source})


def select(worker, spec, row, *, queue_only=False):
    from . import batch_pipeline
    sources = routes(worker, spec)
    if len(sources) == 1:
        batch_pipeline.source_admission(worker, spec, row)
        return physical(spec, row)

    pipeline = batch_pipeline.policy(worker.c)
    limit = pipeline['per_source_inflight']
    extra = pipeline.get('remote_prefetch_extra', 0) if queue_only else 0
    pending = worker.ledger.state(spec['cohort_id'])['cases']
    remote = Counter(physical(spec, r) for r in pending
                     if extra and r['state'] == 'ACQUIRING' and batch_pipeline.queue_only_input(worker, spec, r))
    full = {sid for sid, n in remote.items() if n >= limit + extra}
    pinned = ('acquisition_source_id' in row or row.get('source_task_id')
              or row.get('source_attempt_history') or row.get('submission_read_retry') or row.get('channel_retries'))
    if pinned:
        sid = physical(spec, row)
        if sid not in sources:
            raise CohortDenied('SOURCE_SCOPE')
        if sid in full:
            raise CohortDenied('SOURCE_ROUTE_BACKPRESSURE')
        try:
            batch_pipeline.source_admission(worker, spec, row)
        except CohortDenied as error:
            if str(error) not in {'CLINICAL_QUEUE_BUSY', 'SOURCE_BATCH_BACKPRESSURE', 'SOURCE_TRANSIENT'}:
                raise
            raise CohortDenied('SOURCE_ROUTE_BACKPRESSURE') from error
        return sid

    # The worker is the sole submitter. Its durable row records the chosen host
    # before the POST, so retries and result lookups always use the same host.
    owned = batch_pipeline.owned_by_source(worker)
    counts = Counter(physical(spec, r) for r in pending
                     if r['state'] in {'ACQUIRING', 'VERIFYING', 'PUBLISHING'})
    last = getattr(worker, 'last_acquisition_source', None)
    if last in sources:
        index = sources.index(last) + 1
        sources = sources[index:] + sources[:index]
    candidates = []
    denied = 0
    if not hasattr(worker, 'queue_probe_retry'):
        worker.queue_probe_retry = {}
    for sid in sources:
        if sid in full or worker.queue_probe_retry.get(sid, 0) > time.monotonic():
            continue
        # A separate protected source contract must explicitly bind this exact
        # cohort digest to each additional physical source.
        try:
            adapter = client(worker, spec, {'acquisition_source_id': sid})
        except CohortDenied as error:
            if str(error) not in source_contract.ERRORS:
                raise
            denied += 1
            continue
        try:
            availability = adapter.available(owned.get(sid, set()), limit)
        except (OSError, ValueError):
            worker.queue_probe_retry[sid] = time.monotonic() + 15
            continue
        if not availability['foreign'] and availability['slots']:
            candidates.append((availability['slots'], -counts[sid], sid))
    if not candidates:
        if denied == len(sources):
            raise CohortDenied('SOURCE_CONTRACT_INVALID')
        # A busy or unreachable individual executor never parks the whole batch.
        raise CohortDenied('SOURCE_BATCH_BACKPRESSURE')
    selected = max(candidates, key=lambda entry: entry[:2])[2]
    worker.last_acquisition_source = selected
    return selected
