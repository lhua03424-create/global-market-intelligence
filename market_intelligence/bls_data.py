"""Explicit, single-request BLS monthly evidence. No news/pipeline/AI integration."""
import calendar
import hashlib
import http.client
import json
import re
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from decimal import Decimal, ROUND_HALF_UP, localcontext
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request
from urllib.parse import urlsplit

URL = 'https://api.bls.gov/publicAPI/v2/timeseries/data/'
DB = Path(__file__).resolve().parent.parent / 'data' / 'bls-data.sqlite3'
MAX_BYTES = 2 * 1024 * 1024
CONTRACT_VERSION = 'bls-monthly-1'
# Fixed official series contracts; provenance links are references, never fetched.
CONTRACTS = {
    'CUSR0000SA0': ('CPI-U All items', 'index, 1982-84=100', 'percent_change'),
    'CUSR0000SA0L1E': ('CPI-U All items less food and energy', 'index, 1982-84=100', 'percent_change'),
    'LNS14000000': ('Unemployment rate', 'percent', 'percentage_points'),
    'CES0000000001': ('All employees, total nonfarm', 'thousands of persons', 'level_difference'),
    'CES0500000003': ('Average hourly earnings of all employees, total private', 'US dollars per hour', 'percent_change'),
}


class DataError(ValueError):
    def __init__(self, code):
        self.error_code = code
        super().__init__(code)


def now():
    return datetime.now(timezone.utc)


def dump(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(value).hexdigest()


def contract(series):
    name, unit, calculation = CONTRACTS[series]
    return dict(series_id=series, name=name, unit=unit, seasonally_adjusted=True,
                contract_version=CONTRACT_VERSION, calculation=calculation,
                official_reference='https://data.bls.gov/timeseries/' + series)


def build_request(year, url=URL):
    parsed = urlsplit(url)
    if url != URL or parsed.scheme != 'https' or parsed.hostname != 'api.bls.gov':
        raise DataError('unapproved_endpoint')
    return Request(url, data=dump(dict(seriesid=list(CONTRACTS), startyear=str(year-1), endyear=str(year))).encode(),
                   headers={'Content-Type':'application/json', 'Accept':'application/json',
                            'User-Agent':'GlobalMarketIntelligence/1.0 public monthly data'}, method='POST')


def connect(write=False):
    if write:
        DB.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(DB if write else DB.resolve().as_uri() + '?mode=ro', uri=not write)
    connection.row_factory = sqlite3.Row
    try:
        if connection.execute('PRAGMA quick_check').fetchone()[0] != 'ok':
            raise DataError('database_corrupt')
        if write:
            connection.executescript('''
                CREATE TABLE IF NOT EXISTS requests (
                    id INTEGER PRIMARY KEY, started_at TEXT NOT NULL, completed_at TEXT,
                    audit TEXT NOT NULL, response BLOB, result TEXT);
                CREATE TABLE IF NOT EXISTS versions (
                    series_id TEXT, data_period TEXT, version INTEGER,
                    semantic_hash TEXT NOT NULL, payload TEXT NOT NULL,
                    first_seen_at TEXT NOT NULL, latest_fetched_at TEXT NOT NULL,
                    request_id INTEGER NOT NULL,
                    PRIMARY KEY(series_id,data_period,version));
                CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL);
            ''')
        return connection
    except BaseException:
        connection.close()
        raise


def view():
    if not DB.exists():
        return dict(status='NOT_FETCHED', requests=[], series=[], http_requests=0)
    with closing(connect()) as db:
        state = db.execute('SELECT payload FROM state WHERE id=1').fetchone()
        requests = []
        saved = db.execute('SELECT result FROM requests WHERE result IS NOT NULL ORDER BY id DESC LIMIT 1').fetchone()
        latest = json.loads(saved[0]) if saved else None
        for row in db.execute('SELECT id,audit,result FROM requests ORDER BY id DESC LIMIT 20'):
            audit = json.loads(row['audit'])
            requests.append(dict(audit, id=row['id']))
        result = json.loads(state[0]) if state else dict(status='NOT_FETCHED')
        return dict(result, requests=requests, latest_success=latest, http_requests=0)


def plan():
    stamp = now()
    state = view()
    return dict(url=URL, url_category='official_public_api', method='POST',
                series=[contract(x) for x in CONTRACTS], startyear=stamp.year-1, endyear=stamp.year,
                max_http_requests=1, max_bytes=MAX_BYTES, registration_key=False,
                next_attempt_at=state.get('next_attempt_at'), status=state['status'], http_requests=0)


def strict_number(value):
    if not isinstance(value, str) or len(value) > 40 or not re.fullmatch(r'\d+(?:\.\d+)?', value):
        raise DataError('invalid_numeric_value')
    result = Decimal(value)
    if not result.is_finite():
        raise DataError('invalid_numeric_value')
    return result


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise DataError('duplicate_json_key')
        result[key] = value
    return result


def decode(body):
    if len(body) > MAX_BYTES:
        raise DataError('response_too_large')
    try:
        data = json.loads(body.decode('utf-8-sig'), object_pairs_hook=unique_object,
                          parse_constant=lambda _: (_ for _ in ()).throw(DataError('invalid_json_number')))
    except (UnicodeError, json.JSONDecodeError, RecursionError):
        raise DataError('invalid_json') from None
    if not isinstance(data, dict):
        raise DataError('invalid_json_structure')
    return data


def api_metadata(data):
    status, messages = data.get('status'), data.get('message')
    if not isinstance(status, str) or len(status) > 80 or not isinstance(messages, list):
        raise DataError('invalid_api_metadata')
    if len(messages) > 30 or any(not isinstance(x, str) or len(x) > 2000 for x in messages):
        raise DataError('invalid_api_metadata')
    return dict(api_status=status, api_message=messages)


def parse(data, years):
    metadata = api_metadata(data)
    if metadata['api_status'] != 'REQUEST_SUCCEEDED':
        raise DataError('api_status_failed')
    series_list = (data.get('Results') or {}).get('series')
    if not isinstance(series_list, list) or len(series_list) != 5:
        raise DataError('series_set_mismatch')
    ids = [x.get('seriesID') for x in series_list if isinstance(x, dict)]
    if len(ids) != 5 or len(set(ids)) != 5 or set(ids) != set(CONTRACTS):
        raise DataError('series_set_mismatch')
    observations, warnings = [], []
    for item in series_list:
        sid = item['seriesID']
        fixed = contract(sid)
        # Optional metadata must agree; absence does not turn the fixed unit into API metadata.
        for key in ('unit', 'seasonally_adjusted', 'name'):
            if key in item and item[key] != fixed[key]:
                raise DataError('contract_conflict')
        for key in ('units', 'seriesName', 'seasonality'):
            if key in item:
                raise DataError('unverified_contract_metadata')
        if 'catalog' in item:
            raise DataError('unverified_catalog_metadata')
        rows = item.get('data')
        if not isinstance(rows, list) or len(rows) > 26 or not rows:
            raise DataError('invalid_series_data')
        seen = set()
        for row in rows:
            if not isinstance(row, dict):
                raise DataError('invalid_observation')
            if row.get('period') == 'M13':
                warnings.append(sid + ':annual_average_excluded')
                continue
            year, period = row.get('year'), row.get('period')
            if year not in [str(y) for y in years] or not isinstance(period, str) or not re.fullmatch(r'M(0[1-9]|1[0-2])', period):
                raise DataError('invalid_data_period')
            month = int(period[1:])
            if row.get('periodName') != calendar.month_name[month]:
                raise DataError('period_name_conflict')
            identity = year + '-' + period[1:]
            if identity in seen:
                raise DataError('duplicate_period')
            seen.add(identity)
            value = strict_number(row.get('value'))
            if sid == 'LNS14000000' and value > 100:
                raise DataError('invalid_numeric_range')
            if fixed['calculation'] == 'percent_change' and value <= 0:
                raise DataError('invalid_numeric_range')
            if 'unit' in row and row['unit'] != fixed['unit']:
                raise DataError('contract_conflict')
            if 'units' in row:
                raise DataError('unverified_contract_metadata')
            notes = row.get('footnotes', [])
            if not isinstance(notes, list) or len(notes) > 30:
                raise DataError('invalid_footnotes')
            for note in notes:
                if not isinstance(note, dict) or set(note) - {'code', 'text'} or any(not isinstance(v, str) or len(v) > 2000 for v in note.values()):
                    raise DataError('invalid_footnotes')
            notes = sorted([n for n in notes if n], key=dump)
            preliminary = any(n.get('code', '').upper() == 'P' or
                              re.fullmatch(r'preliminary\.?', n.get('text', '').strip(), re.I) for n in notes)
            if 'preliminary' in row:
                if type(row['preliminary']) is not bool:
                    raise DataError('invalid_preliminary')
                if preliminary and not row['preliminary']:
                    raise DataError('preliminary_conflict')
                preliminary = row['preliminary']
            observations.append(dict(fixed, year=int(year), month=month, period=period,
                periodName=row['periodName'], data_period=identity, raw_value=row['value'],
                value=str(value), footnotes=notes, preliminary=preliminary,
                preliminary_basis='explicit_field' if 'preliminary' in row else 'footnote_marker',
                published_at=None, published_at_raw=None, evidence_status='official_api_value',
                warnings=[], unknown_fields=['published_at', 'release_time']))
        if not seen:
            raise DataError('no_monthly_observations')
    return sorted(observations, key=lambda x: (x['series_id'], x['data_period'])), sorted(set(warnings))


def derived(current, previous):
    if previous is None:
        return None
    if (current['year']*12+current['month']) - (previous['year']*12+previous['month']) != 1:
        return None
    if current['unit'] != previous['unit'] or current['series_id'] != previous['series_id']:
        return None
    a, b = Decimal(current['value']), Decimal(previous['value'])
    kind = current['calculation']
    with localcontext() as ctx:
        ctx.prec = 80
        if kind == 'percent_change':
            if b <= 0:
                return None
            change, formula, unit = (a/b-1)*100, '(current / previous - 1) * 100', 'percent'
        else:
            change, formula = a-b, 'current - previous'
            unit = 'percentage points' if kind == 'percentage_points' else 'thousand persons'
        value = format(change.quantize(Decimal('0.000001'), rounding=ROUND_HALF_UP), 'f')
    return dict(kind='derived', value=value, unit=unit, formula=formula,
                rounding='6 decimal places, ROUND_HALF_UP',
                inputs=[{k: x[k] for k in ('series_id', 'data_period', 'value', 'raw_value', 'unit')} for x in (current, previous)])


def save_observations(db, request_id, rows, stamp, warnings):
    counts = dict(inserted=0, duplicates=0, revised=0)
    latest = []
    for row in rows:
        old = db.execute('SELECT * FROM versions WHERE series_id=? AND data_period=? ORDER BY version DESC LIMIT 1',
                         (row['series_id'], row['data_period'])).fetchone()
        row.update(first_seen_at=old['first_seen_at'] if old else stamp, latest_fetched_at=stamp, fetched_at=stamp)
        # Decimal equality without context-dependent rounding of long raw values.
        with localcontext() as context:
            context.prec = 80
            normalized = format(Decimal(row['value']).normalize(), 'f')
        semantic = digest(dump([normalized, row['footnotes'], row['preliminary'], CONTRACT_VERSION]).encode())
        if old and old['semantic_hash'] == semantic:
            counts['duplicates'] += 1
            db.execute('UPDATE versions SET latest_fetched_at=? WHERE series_id=? AND data_period=? AND version=?',
                       (stamp, row['series_id'], row['data_period'], old['version']))
            row.update(version=old['version'], official_value_revision=False)
        else:
            version = old['version']+1 if old else 1
            counts['revised' if old else 'inserted'] += 1
            row.update(version=version, official_value_revision=bool(old),
                       revision_meaning='API observation changed; cause unknown' if old else None)
            db.execute('INSERT INTO versions VALUES (?,?,?,?,?,?,?,?)',
                       (row['series_id'],row['data_period'],version,semantic,dump(row),
                        old['first_seen_at'] if old else stamp,stamp,request_id))
    for sid in CONTRACTS:
        ordered = sorted([r for r in rows if r['series_id'] == sid], key=lambda r:r['data_period'], reverse=True)
        current, previous = ordered[0], ordered[1] if len(ordered)>1 else None
        computed = derived(current, previous)
        latest.append(dict(current=current, previous=previous, derived=computed,
                           warnings=[] if computed else ['consecutive_valid_previous_month_unavailable']))
    # Preserve the previous-period inputs for every observation in this request snapshot,
    # independently of immutable official observation versions.
    period_inputs = []
    for row in rows:
        previous = [x for x in rows if x['series_id']==row['series_id'] and
                    (row['year']*12+row['month'])-(x['year']*12+x['month'])==1]
        previous = previous[0] if previous else None
        period_inputs.append(dict(series_id=row['series_id'],data_period=row['data_period'],version=row['version'],
                                  previous_period=previous['data_period'] if previous else None,
                                  previous_value=previous['value'] if previous else None,derived=derived(row,previous)))
    return dict(counts, received=len(rows), series=latest, period_inputs=period_inputs, warnings=warnings, published_at=None)


def refresh():
    from . import news
    from .runner import _os_collector_lock
    from .ofac_transport import classify
    with _os_collector_lock(DB):
        start = now()
        with closing(connect(write=True)) as db:
            row = db.execute('SELECT payload FROM state WHERE id=1').fetchone()
            old = json.loads(row[0]) if row else {}
            if old.get('next_attempt_at') and start < datetime.fromisoformat(old['next_attempt_at']):
                return dict(old, skipped='waiting', http_requests=0)
            audit = dict(url=URL, method='POST', started_at=start.isoformat(), completed_at=None,
                         http_status=None, content_type=None, bytes=None, sha256=None,
                         error_type='UNKNOWN_OUTCOME', api_status=None, api_message=None)
            state = dict(status='UNAVAILABLE', last_attempt_at=start.isoformat(),
                         last_success_at=old.get('last_success_at'), consecutive_failures=old.get('consecutive_failures',0),
                         next_attempt_at=(start+timedelta(hours=1)).isoformat(), last_error='UNKNOWN_OUTCOME')
            with db:
                rid = db.execute('INSERT INTO requests(started_at,audit) VALUES (?,?)',(start.isoformat(),dump(audit))).lastrowid
                db.execute('INSERT OR REPLACE INTO state VALUES (1,?)',(dump(state),))
            result, body = None, None
            timer = time.monotonic()
            retry_after = 0
            phase = 'connect'
            try:
                request = build_request(start.year)
                # Existing opener rejects all redirects and validates TLS/domain; no proxy change.
                with news.urlopen(request, timeout=30) as response:
                    phase = 'read'
                    audit.update(http_status=response.status,content_type=response.headers.get('Content-Type'))
                    if response.geturl() != URL or response.status != 200:
                        raise DataError('unexpected_response_or_redirect')
                    if (audit['content_type'] or '').split(';')[0].strip().lower() != 'application/json':
                        raise DataError('invalid_content_type')
                    if int(response.headers.get('Content-Length','0')) > MAX_BYTES:
                        raise DataError('response_too_large')
                    chunks, size = [], 0
                    while True:
                        chunk = response.read(min(65536, MAX_BYTES+1-size))
                        if not chunk:
                            break
                        chunks.append(chunk)
                        size += len(chunk)
                        if size > MAX_BYTES:
                            raise DataError('response_too_large')
                        if time.monotonic()-timer > 60:
                            raise DataError('read_time_budget_exceeded')
                    body = b''.join(chunks)
                    if response.headers.get('Content-Length') and len(body) != int(response.headers['Content-Length']):
                        raise DataError('incomplete_response_body')
                audit.update(bytes=len(body),sha256=digest(body))
                # Durable immutable response BEFORE parsing; parser failure cannot erase it.
                with db:
                    db.execute('UPDATE requests SET response=?,audit=? WHERE id=?',(body,dump(audit),rid))
                data = decode(body)
                audit.update(api_metadata(data))
                observations, warnings = parse(data, (start.year-1,start.year))
                with db:
                    result = save_observations(db,rid,observations,now().isoformat(),warnings)
                    db.execute('UPDATE requests SET result=? WHERE id=?',(dump(result),rid))
                audit['error_type'] = None
                state.update(status='AVAILABLE',last_success_at=now().isoformat(),consecutive_failures=0,last_error=None)
                delay = 900
            except (OSError, ValueError, sqlite3.Error, TypeError, KeyError, AttributeError, http.client.HTTPException) as error:
                if isinstance(error, HTTPError):
                    audit['http_status'] = error.code
                    # No error body is read or stored. Only a bounded retry time is used.
                    raw_retry = (error.headers or {}).get('Retry-After','')
                    if raw_retry.isdigit():
                        retry_after = int(raw_retry) if len(raw_retry)<10 else 604800000
                    elif raw_retry:
                        try:
                            retry_after = max(0,(parsedate_to_datetime(raw_retry)-now()).total_seconds())
                        except (ValueError, TypeError, OverflowError):
                            pass
                    if error.fp:
                        error.close()
                code = error.error_code if isinstance(error,DataError) else None
                audit['error_type'] = code or ('http_error_'+str(error.code) if isinstance(error,HTTPError) else
                    'storage_error' if isinstance(error,sqlite3.Error) else
                    'incomplete_http_response' if isinstance(error,http.client.HTTPException) else
                    classify(error,phase).kind if isinstance(error,OSError) else 'invalid_response_structure')
                state.update(last_error=audit['error_type'],consecutive_failures=state['consecutive_failures']+1)
                delay = max(retry_after,86400 if audit['http_status']==403 else 3600)
            end = now()
            audit.update(completed_at=end.isoformat(),elapsed_seconds=round(time.monotonic()-timer,3))
            state['next_attempt_at'] = (end+timedelta(seconds=delay)).isoformat()
            with db:
                db.execute('UPDATE requests SET completed_at=?,audit=? WHERE id=?',(end.isoformat(),dump(audit),rid))
                db.execute('INSERT OR REPLACE INTO state VALUES (1,?)',(dump(state),))
            return dict(state,http_requests=1,audit=audit,result=result)
