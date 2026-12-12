"""Project confirmed case failures as terminal while preserving ledger evidence."""

COMPLETE_STATES = frozenset({'COMPLETE', 'COMPLETE_WITH_FAILURES'})
PUBLICATION_FIELDS = ('export_id', 'grant_id', 'manifest_sha256', 'delivery_ack')
INVALID_REMOTE_FORMAT = frozenset({'SOURCE_SIZE', 'SOURCE_ZIP_METADATA', 'ARCHIVE_ENTRY_LIMIT'})
REJECTED_SOURCE_CONTENT = frozenset({'SOURCE_CONTRACT_FORMAT', 'SOURCE_CONTRACT_NO_IMAGE'})


def parked_format_rejection(row):
    return (row.get('state') == 'HOLD' and row.get('reason') == 'SOURCE_FORMAT_VALIDATION_REJECTED'
            and row.get('resume_state') == 'VERIFYING' and bool(row.get('source_manifest_sha256'))
            and not any(row.get(key) for key in PUBLICATION_FIELDS))


def closed_failure(row):
    if row.get('state') != 'HOLD' or any(row.get(key) for key in PUBLICATION_FIELDS):
        return False
    reason = row.get('reason')
    # These two codes originate in the bound-input check before the publisher
    # creates its staging directory, even when the case phase is PUBLISHING.
    if reason in REJECTED_SOURCE_CONTENT:
        return (row.get('resume_state') in {'VERIFYING', 'PUBLISHING'}
                and bool(row.get('source_manifest_sha256')))
    if row.get('resume_state') in {'SUBMITTING', 'PUBLISHING'}:
        return False
    if parked_format_rejection(row):
        return True
    if reason == 'SOURCE_RETRY_EXHAUSTED':
        return type(row.get('attempts')) is int and row['attempts'] >= 3
    if row.get('source_manifest_sha256'):
        return False
    if row.get('quarantined_by_operator') is True:
        return True
    if reason in INVALID_REMOTE_FORMAT:
        return row.get('resume_state') == 'ACQUIRING' and bool(row.get('source_task_id'))
    if reason == 'SOURCE_OR_REVIEW_REJECTED':
        return (row.get('resume_state') == 'ACQUIRING' and row.get('source_queue_only') is True
                and bool(row.get('source_task_id')) and row.get('retained_source_error') in INVALID_REMOTE_FORMAT)
    if (reason != 'SOURCE_TASK_FAILED' or not row.get('source_task_id')
            or row.get('source_terminal_failed_no_payload') is not True):
        return False
    if row.get('source_terminal_status') == 'cancelled':
        return True
    confirmed = (row.get('source_terminal_status') in {'failed', 'missing'}
                 or (row.get('source_failure_for_task') == row['source_task_id']
                     and bool(row.get('source_failure_code'))))
    return confirmed and type(row.get('channel_retries')) is int and row['channel_retries'] >= 3


def summarize(rows):
    succeeded = sum(r.get('state') == 'PUBLISHED' for r in rows)
    failed = sum(closed_failure(r) for r in rows)
    review = sum(r.get('state') == 'HOLD' and not closed_failure(r) for r in rows)
    return dict(total=len(rows), succeeded=succeeded, failed=failed,
                requires_review=review, pending=len(rows)-succeeded-failed)


def verified_summary(status):
    """Validate the finite terminal projection before accepting a partial batch."""
    value = status.get('outcomes')
    keys = {'total', 'succeeded', 'failed', 'requires_review', 'pending'}
    if type(value) is not dict or set(value) != keys:
        raise ValueError('manifest_identity')
    if any(type(n) is not int or not 0 <= n <= 1000 for n in value.values()):
        raise ValueError('manifest_identity')
    if (value['total'] == 0 or value['pending'] or value['requires_review']
            or value['succeeded'] + value['failed'] != value['total']
            or value['succeeded'] != status.get('counts', {}).get('PUBLISHED')
            or value['failed'] != status.get('counts', {}).get('HOLD')
            or len(status.get('published', [])) != value['succeeded']):
        raise ValueError('manifest_identity')
    return value
