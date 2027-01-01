"""Explicit one-shot report execution. Preview remains independently read-only."""
import json
import os
import sqlite3
import uuid
from datetime import datetime, timezone

from . import report_analysis as contract, report_builder as reports, analysis
from .openai_client import ResponsesClient, APIError, network_config, safe_diagnostics
from .runner import _os_collector_lock


def now():
    return datetime.now(timezone.utc)


def key_present():
    return bool(os.environ.get('OPENAI_API_KEY', '').strip())


def store_path():
    return reports.DATA_DIR / 'report-analyses.sqlite3'


def history(path, cache_key):
    if not path.exists():
        return []
    conn = sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)
    try:
        if conn.execute('PRAGMA quick_check').fetchone()[0] != 'ok':
            raise ValueError('report_analysis_store_corrupt')
        return [json.loads(row[0]) for row in conn.execute(
            'SELECT record FROM report_attempt_events WHERE cache_key=? ORDER BY sequence', (cache_key,))]
    finally:
        conn.close()


def append(path, record):
    conn = sqlite3.connect(path)
    try:
        with conn:
            conn.execute('CREATE TABLE IF NOT EXISTS report_attempt_events '
                         '(sequence INTEGER PRIMARY KEY, cache_key TEXT NOT NULL, record TEXT NOT NULL)')
            conn.execute('INSERT INTO report_attempt_events(cache_key,record) VALUES (?,?)',
                         (record['cache_key'], reports.encoded(record)))
    finally:
        conn.close()


def parse(response, preview):
    texts = []
    for item in response.get('output', []):
        if item.get('type') == 'reasoning':
            continue
        if item.get('type') != 'message':
            raise ValueError('unexpected_tool_output')
        for part in item.get('content', []):
            if part.get('type') == 'refusal':
                raise ValueError('refusal')
            if part.get('type') != 'output_text':
                raise ValueError('invalid_response')
            texts.append(part.get('text'))
    if len(texts) != 1 or not isinstance(texts[0], str):
        raise ValueError('invalid_response')
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('duplicate_json_key')
            result[key] = value
        return result
    value = json.loads(texts[0], object_pairs_hook=pairs)
    validate(value, preview)
    return value


def validate(value, preview):
    contract.shape(value, preview['output_schema'])
    contract.validate_output(value, preview['input'])
    if value['probability_questions']:
        raise ValueError('probability_execution_not_supported')


RETRY_FIX_VERSION = 'report-response-diagnostics-v1'
RETRYABLE_FAILURES = {'invalid_response','invalid_content_type','unsupported_content_encoding',
                     'invalid_json','invalid_utf8','invalid_response_shape','response_too_large',
                     'schema_error','ineligible_citation','unsupported_fact','output_validation_failed',
                     'refusal','duplicate_json_key','unsupported_numeric_or_url_claim','prohibited_claim'}


def retry_parent(rows):
    """Fail closed for orphaned, uncertain or malformed attempts, including older ones."""
    attempts = {}
    for row in rows:
        if row.get('derived_status')=='UNKNOWN_OUTCOME': return None
        identity = row.get('attempt_id')
        if not identity: return None
        attempts.setdefault(identity, []).append(row)
    for events in attempts.values():
        if (len(events)!=2 or events[0].get('status')!='STARTED'
                or events[1].get('status')!='FAILED'
                or events[1].get('error_type') not in RETRYABLE_FAILURES):
            return None
    return rows[-1]['attempt_id'] if rows else None


def append_truncation_correction(path, attempt_id):
    """Offline, idempotent correction from retained metadata; original rows untouched."""
    conn=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)
    try: rows=[json.loads(r[0]) for r in conn.execute('SELECT record FROM report_attempt_events ORDER BY sequence')]
    finally: conn.close()
    matching=[r for r in rows if r.get('attempt_id')==attempt_id]
    existing=[r for r in matching if r.get('correction_rule_version')=='truncated-response-v1']
    if existing:return existing[0]
    failed=[r for r in matching if r.get('status')=='FAILED']
    if len(failed)!=1:raise ValueError('ambiguous_attempt')
    old=failed[0];d=safe_diagnostics(old.get('response_diagnostics'))
    expected,received=d.get('content_length'),d.get('bytes_read')
    if not (type(expected) is int and type(received) is int and 0<=received<expected and d.get('raw_sha256')):
        raise ValueError('truncation_not_proven')
    correction={'status':'DIAGNOSTIC_CORRECTION','attempt_id':attempt_id,'cache_key':old['cache_key'],
                'report_id':old['report_id'],'derived_status':'UNKNOWN_OUTCOME',
                'derived_error_type':'truncated_response_body','expected_bytes':expected,
                'received_bytes':received,'missing_bytes':expected-received,'raw_sha256':d['raw_sha256'],
                'tracking_id':d.get('tracking_id'),'hash_scope':'received_bytes_only',
                'correction_rule_version':'truncated-response-v1','corrected_at':now().isoformat()}
    with _os_collector_lock(path):
        # Recheck under the writer lock so repeated/concurrent correction is idempotent.
        for row in history(path,old['cache_key']):
            if row.get('attempt_id')==attempt_id and row.get('correction_rule_version')=='truncated-response-v1':return row
        append(path,correction)
    return correction


def run(report_id, client_factory=None, retry_failed=False):
    preview = contract.preview(report_id)
    payload = preview['input']
    result = {'status': 'NOT_ELIGIBLE', 'report_id': report_id,
              'input_hash': preview['input_hash'], 'cache_key': preview['proposed_cache_key'],
              'eligibility': preview['eligibility'], 'api_calls': 0,
              'input_tokens': 0, 'output_tokens': 0, 'reserved_tokens': 0,
              'requires_human_review': True, 'label': 'AI_ANALYSIS', 'epistemic_status': 'hypothesis',
              'warnings': ['AI hypotheses require human review; unverified discoveries are not confirmed facts.']}
    def expired():
        return now() >= datetime.fromisoformat(payload['forecast_window']['end'].replace('Z', '+00:00'))
    if expired():
        result['status'] = 'REPORT_EXPIRED'
        return result
    if (preview['eligibility']['eligibility_status'] != 'ELIGIBLE'
            or not preview['eligibility']['conclusion_eligible']):
        if preview['eligibility']['eligibility_status'] == 'INPUT_TOO_LARGE':
            result['status'] = 'INPUT_TOO_LARGE'
        return result
    if preview['eligibility']['probability_eligible']:
        result['status'] = 'PROBABILITY_EXECUTION_NOT_SUPPORTED'
        return result
    if not preview['budget']['within_limit']:
        result['status'] = 'INPUT_TOO_LARGE'
        return result
    if not preview.get('output_contract',{}).get('mandatory_fields_fit',True):
        result['status']='OUTPUT_CONTRACT_TOO_SMALL'
        return result
    path = store_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    with _os_collector_lock(path):
        rows = history(path, result['cache_key'])
        # An uncertain outcome blocks this report even after a budget/version change.
        if path.exists():
            conn=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)
            try: report_rows=[json.loads(r[0]) for r in conn.execute('SELECT record FROM report_attempt_events')]
            finally: conn.close()
            if any(r.get('report_id')==report_id and (r.get('status')=='UNKNOWN_OUTCOME' or r.get('derived_status')=='UNKNOWN_OUTCOME') for r in report_rows):
                result['status']='UNKNOWN_OUTCOME_BLOCKED'
                return result
        for row in reversed(rows):
            if row['status'] == 'SUCCESS':
                validate(row['analysis'], preview)
                result.update(status='CACHED', analysis=row['analysis'], response_id=row['response_id'])
                return result
        parent = retry_parent(rows) if retry_failed else None
        if rows and not parent:
            result.update(status='PRIOR_ATTEMPT_BLOCKED', prior_status=rows[-1]['status'],
                          warning='Outcome may already be billed. No automatic retry; prior audit is retained.')
            return result
        if retry_failed and not rows:
            result['status'] = 'NO_FAILED_ATTEMPT'
            return result
        if not key_present():
            result['status'] = 'NOT_CONFIGURED'
            return result
        settings = network_config()
        maximum = (preview['output_contract']['max_output_tokens'] if 'output_contract' in preview
                   else analysis.integer_env('GMI_AI_MAX_OUTPUT_TOKENS', 6000, 256, 16000))
        body = {'model': preview['model'], 'input': [
            {'role': 'developer', 'content': preview['developer_instructions']},
            {'role': 'user', 'content': reports.encoded(payload)}],
            'tools': [], 'tool_choice': 'none', 'store': False, 'stream': False, 'background': False,
            'reasoning': {'effort': 'low'}, 'max_output_tokens': maximum,
            'text': {'format': {'type': 'json_schema', 'name': 'report_hypothesis',
                                'strict': True, 'schema': preview['output_schema']}}}
        # Recheck immutable bytes and the complete binding immediately before dispatch.
        fresh = contract.preview(report_id)
        if fresh['proposed_cache_key'] != preview['proposed_cache_key'] or expired():
            result['status'] = 'INPUT_CHANGED_OR_EXPIRED'
            return result
        record = {'attempt_id': uuid.uuid4().hex, 'report_id': report_id,
                  'retry_of_attempt_id': parent,
                  'retry_fix_version': RETRY_FIX_VERSION if parent else None,
                  'retry_reason': 'explicit_manual_retry_after_response_diagnostics_fix' if parent else None,
                  'content_hash': preview['content_hash'], 'input_hash': preview['input_hash'],
                  'cache_key': result['cache_key'], 'prompt_version': preview['prompt_version'],
                  'schema_version': preview['schema_version'], 'model': preview['model'],
                  'eligibility_rule_version': preview['eligibility_rule_version'],
                  'eligibility': preview['eligibility'], 'started_at': now().isoformat(),
                  'network_mode': settings['network'], 'tls_verification': 'enabled',
                  'status': 'STARTED', 'response_id': None, 'input_tokens': None, 'output_tokens': None,
                  'incomplete_reason': None, 'error_type': None, 'analysis': None}
        append(path, record)
        result['reserved_tokens'] = preview['budget']['estimated_input_token_upper_bound'] + maximum
        response = None
        try:
            client = (client_factory or ResponsesClient)()
            result['api_calls'] = 1
            response = client.create(body)
            diagnostics = getattr(client, 'last_diagnostics', None)
            if isinstance(diagnostics, dict): record['response_diagnostics'] = safe_diagnostics(diagnostics)
            if not isinstance(response, dict):
                raise ValueError('invalid_response')
            rid, model, it, ot = analysis.safe_response_metadata(response)
            record.update(response_id=rid, response_model=model, input_tokens=it, output_tokens=ot)
            if response.get('status') == 'failed':
                record.update(status='FAILED', error_type='api_response_failed')
            elif response.get('status') != 'completed':
                record.update(status='INCOMPLETE', error_type='incomplete_response',
                              incomplete_reason=analysis.incomplete_reason(response))
            else:
                value = parse(response, preview)
                secret = os.environ.get('OPENAI_API_KEY', '').strip()
                if secret and secret in reports.encoded(value):
                    raise ValueError('sensitive_output')
                if expired():
                    raise ValueError('report_expired_during_request')
                if contract.preview(report_id)['proposed_cache_key'] != preview['proposed_cache_key']:
                    raise ValueError('input_changed_during_request')
                record.update(status='SUCCESS', analysis=value)
        except APIError as exc:
            kind = exc.kind if exc.kind in ('timeout','tls_error','network_error','not_configured',
                'rate_limited','authentication_error','permission_denied','api_http_error',
                'invalid_response','invalid_content_type','unsupported_content_encoding','invalid_json',
                'truncated_response_body','invalid_content_length','conflicting_content_length','content_length_too_large','content_length_mismatch',
                'invalid_utf8','invalid_response_shape','response_too_large',
                'model_or_endpoint_unavailable','unexpected_redirect','unexpected_endpoint') else 'client_error'
            record.update(status='UNKNOWN_OUTCOME' if kind in ('timeout','network_error','tls_error','truncated_response_body','content_length_mismatch') else 'FAILED', error_type=kind)
            record['response_diagnostics'] = safe_diagnostics(exc.diagnostics)
        except (Exception, KeyboardInterrupt) as exc:
            safe_codes = {'refusal','invalid_response','schema_error','duplicate_json_key',
                          'unexpected_tool_output','ineligible_citation','unsupported_fact',
                          'unsupported_numeric_or_url_claim','prohibited_claim','sensitive_output',
                          'report_expired_during_request','input_changed_during_request',
                          'report_binding_mismatch','eligibility_mismatch','evidence_set_mismatch',
                          'unknown_information_changed','probability_execution_not_supported'}
            code = str(exc) if type(exc) is ValueError and str(exc) in safe_codes else None
            record.update(status='FAILED' if response is not None else 'UNKNOWN_OUTCOME',
                          error_type=code or ('output_validation_failed' if response is not None else 'client_interrupted_or_failed'))
        record['completed_at'] = now().isoformat()
        append(path, record)
        result.update({k: record[k] for k in ('status','response_id','input_tokens','output_tokens',
                                             'incomplete_reason','error_type','analysis')})
        result['response_diagnostics'] = record.get('response_diagnostics', {})
        if result['status'] != 'SUCCESS':
            result['warnings'].append('This attempt may already be billed. Actual usage is separate from reservation; no retry.')
        return result
