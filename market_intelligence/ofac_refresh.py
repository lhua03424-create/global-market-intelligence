"""Finite OFAC refresh plans and persistent per-URL retry state; no scheduler."""
import json
import sqlite3
from datetime import datetime, timedelta

from . import ofac_evidence as o
from .ofac_transport import NetworkFailure, RETRYABLE, classify, context_and_policy
from urllib.error import HTTPError
from email.utils import parsedate_to_datetime


def schema(conn):
    with conn:
        conn.execute('CREATE TABLE IF NOT EXISTS refresh_state (url TEXT PRIMARY KEY, snapshot TEXT NOT NULL)')
        conn.execute('''CREATE TABLE IF NOT EXISTS request_diagnostics (
            request_id INTEGER PRIMARY KEY, attempt_number INTEGER, error_at TEXT, error_type TEXT,
            phase TEXT, next_attempt_at TEXT, retryable INTEGER, network_policy TEXT)''')


def add_seconds(when, seconds):
    return (datetime.fromisoformat(when)+timedelta(seconds=seconds)).isoformat()


def stored(conn, url):
    exists=conn.execute("SELECT 1 FROM sqlite_master WHERE name='refresh_state'").fetchone()
    row=conn.execute('SELECT snapshot FROM refresh_state WHERE url=?',(url,)).fetchone() if exists else None
    if row: return json.loads(row[0])
    old=conn.execute('SELECT * FROM page_state WHERE url=?',(url,)).fetchone()
    # Preserve earlier waits and failures; unknown legacy errors are never re-labelled.
    return {'attempts':old['failures'] if old else 0,'pending':False,
            'terminal':'retry_exhausted' if old and old['failures'] >= 3 else None,
            'next_attempt_at':old['next_attempt_at'] if old else None}


def put(conn,url,state):
    conn.execute('INSERT OR REPLACE INTO refresh_state VALUES (?,?)',(url,o.encoded(state)))


def eligibility(state,when):
    if state.get('terminal'): return state['terminal']
    if state.get('next_attempt_at') and state['next_attempt_at'] > when: return 'backoff'
    if state['attempts'] >= 3: return 'retry_exhausted'
    return None


def plan(path,limit=3,record_ids=None,when=None):
    if not 1 <= limit <= 10: raise ValueError('OFAC refresh limit must be 1..10')
    when=when or o.utc_now()
    rows=o.existing(path,limit,record_ids)
    target=o.db_path(path)
    result={'mode':'PLAN','planned_at':when,'request_count':0,'max_urls':limit,'max_attempts_per_url':3,'pages':[]}
    restriction=o.upstream_restriction(path)
    conn=None
    try:
        if target.exists():
            conn=sqlite3.connect(target.as_uri()+'?mode=ro',uri=True); conn.row_factory=sqlite3.Row
            conn.execute('BEGIN')
            gate=conn.execute('SELECT * FROM gate WHERE id=1').fetchone()
            restriction=restriction or (gate['blocked_reason'] if gate else None)
        for row in rows:
            state=stored(conn,row['url']) if conn else {'attempts':0,'next_attempt_at':None}
            reason=restriction or eligibility(state,when)
            result['pages'].append({**row,'status':'READY' if not reason else 'SKIPPED','reason':reason,
                'attempts_used':state['attempts'],'attempts_remaining':max(0,3-state['attempts']),
                'next_attempt_at':state['next_attempt_at']})
    finally:
        if conn: conn.close()
    return result


def retry_after(error,when):
    raw=error.headers.get('Retry-After','') if error.headers else ''
    try: return min(31536000,max(0,int(raw)))
    except ValueError:
        try: return min(31536000,max(0,(parsedate_to_datetime(raw)-datetime.fromisoformat(when)).total_seconds()))
        except (ValueError,TypeError,OverflowError): return 0


def refresh(path,limit=3,record_ids=None,fetcher=None,clock=None,sleeper=None,max_requests=None):
    if not 1 <= limit <= 10: raise ValueError('OFAC refresh limit must be 1..10')
    cap=limit*3 if max_requests is None else max_requests
    if not 1 <= cap <= limit*3: raise ValueError('Invalid request budget')
    fetcher,clock,sleeper=fetcher or o.fetch,clock or o.utc_now,sleeper or o.time.sleep
    report={'mode':'REFRESH','started_at':clock(),'request_count':0,'received':0,'parsed_count':0,
        'inserted':0,'duplicates':0,'revised':0,'object_count':0,'program_code_count':0,'program_name_count':0,
        'skipped_count':0,'backoff_count':0,'failed_attempts':0,'failed_pages':0,'warning_count':0,'results':[]}
    rows=o.existing(path,limit,record_ids)
    restriction=o.upstream_restriction(path)
    if restriction:
        report.update(stop_reason=restriction,skipped_count=len(rows),completed_at=clock()); return report
    _,policy=context_and_policy()
    report['network_policy']=policy
    with o.collector_lock(o.db_path(path)):
        conn=o.connect(o.db_path(path))
        try:
            schema(conn)
            for record in rows:
                url=record['url']
                state=stored(conn,url)
                reason=eligibility(state,clock())
                if reason:
                    report['skipped_count']+=1
                    report['backoff_count']+=int(reason=='backoff')
                    report['results'].append({'url':url,'status':'SKIPPED','error_type':reason,'next_attempt_at':state['next_attempt_at']})
                    continue
                while True:
                    gate=conn.execute('SELECT * FROM gate WHERE id=1').fetchone()
                    if gate and gate['blocked_reason']:
                        report['stop_reason']=gate['blocked_reason']; break
                    if report['request_count'] >= cap:
                        report['stop_reason']='request_budget'; break
                    when=clock()
                    due=max(filter(None,[state.get('next_attempt_at'),gate['next_request_at'] if gate else None,when]))
                    delay=(datetime.fromisoformat(due)-datetime.fromisoformat(when)).total_seconds()
                    if delay>60:
                        report['backoff_count']+=1
                        report['skipped_count']+=1
                        report['results'].append({'url':url,'status':'SKIPPED','error_type':'backoff','next_attempt_at':due})
                        break
                    if delay>0:
                        sleeper(delay)
                        # A sleep interrupted by user input must never bypass a persisted deadline.
                        if clock()<due:
                            report['stop_reason']='wait_interrupted'; break
                    when=clock(); attempt=state['attempts']+1
                    last=conn.execute('SELECT * FROM page_state WHERE url=?',(url,)).fetchone()
                    state={'attempts':attempt,'pending':False,'terminal':'unknown_outcome','next_attempt_at':add_seconds(when,o.INTERVAL)}
                    with conn:
                        put(conn,url,state)
                        rid=conn.execute("INSERT INTO requests(url,attempted_at,status) VALUES (?,?,'IN_PROGRESS')",(url,when)).lastrowid
                        conn.execute('INSERT INTO request_diagnostics VALUES (?,?,NULL,NULL,NULL,?,0,?)',
                                     (rid,attempt,state['next_attempt_at'],o.encoded(policy)))
                        conn.execute('INSERT OR REPLACE INTO page_state VALUES (?,?,?,?,?,?,?)',
                            (url,when,last['last_success_at'] if last else None,'IN_PROGRESS',None,attempt,state['next_attempt_at']))
                        conn.execute('INSERT OR REPLACE INTO gate VALUES (1,?,NULL)',(add_seconds(when,o.SPACING),))
                    report['request_count']+=1
                    parsed=None; failure=None; http=None; wait=0
                    try:
                        data=fetcher(url); http=200; report['received']+=1
                        parsed=o.parse(data,url)
                    except HTTPError as error:
                        http=error.code; wait=retry_after(error,when)
                        failure=classify(error); error.close()
                    except o.UpstreamRestriction:
                        failure=NetworkFailure('blocked_by_upstream','http',http)
                    except (OSError,ValueError,RecursionError) as error:
                        failure=classify(error) if isinstance(error,OSError) else NetworkFailure('page_parse_error','parse',http)
                        http=http or failure.http_status
                    finished=clock()
                    stop=bool(http in (401,403,407,429) or http and 300<=http<400 or failure and failure.kind=='blocked_by_upstream')
                    can_retry=bool(failure and failure.kind in RETRYABLE and attempt<3 and not stop)
                    if parsed:
                        state={'attempts':0,'pending':False,'terminal':None,'next_attempt_at':add_seconds(finished,o.INTERVAL)}
                    else:
                        terminal=None if can_retry else 'retry_exhausted' if failure.kind in RETRYABLE and attempt>=3 else failure.kind
                        state={'attempts':attempt,'pending':can_retry,'terminal':terminal,
                               'next_attempt_at':add_seconds(finished,max(30*2**(attempt-1) if can_retry else o.INTERVAL,wait))}
                    item={'url':url,'attempt_number':attempt,'http_status':http,'status':parsed['parse_status'] if parsed else 'UNAVAILABLE',
                        'error_type':failure.kind if failure else None,'phase':failure.phase if failure else None,
                        'error_at':finished if failure else None,'next_attempt_at':state['next_attempt_at'],
                        'retry_scheduled':can_retry,'warnings':parsed['warnings'] if parsed else [],
                        'object_count':len(parsed['evidence']['objects']) if parsed else 0,
                        'program_code_count':len(parsed['evidence']['sanctions_programs'] or []) if parsed else 0,
                        'program_name_count':len(parsed['evidence']['sanctions_program_names'] or []) if parsed else 0}
                    with conn:
                        if parsed:
                            change=o.save(conn,record,parsed,finished); report[change]+=1; item['change']=change
                            report['parsed_count']+=1
                            for key in ('object_count','program_code_count','program_name_count'): report[key]+=item[key]
                            report['warning_count']+=len(item['warnings'])
                        else: report['failed_attempts']+=1
                        put(conn,url,state)
                        conn.execute('UPDATE requests SET completed_at=?,http_status=?,status=?,error_type=? WHERE id=?',
                                     (finished,http,item['status'],item['error_type'],rid))
                        conn.execute('UPDATE request_diagnostics SET error_at=?,error_type=?,phase=?,next_attempt_at=?,retryable=? WHERE request_id=?',
                                     (item['error_at'],item['error_type'],item['phase'],state['next_attempt_at'],int(can_retry),rid))
                        conn.execute('INSERT OR REPLACE INTO page_state VALUES (?,?,?,?,?,?,?)',
                            (url,when,finished if parsed else last['last_success_at'] if last else None,item['status'],item['error_type'],
                             0 if parsed else attempt,state['next_attempt_at']))
                        if stop:
                            report['stop_reason']=item['error_type'] or 'http_error'
                            conn.execute('UPDATE gate SET blocked_reason=?,next_request_at=? WHERE id=1',
                                         (report['stop_reason'],state['next_attempt_at']))
                    report['results'].append(item)
                    if parsed or not can_retry or stop: break
                if report.get('stop_reason'): break
        finally: conn.close()
    latest={r['url']:r for r in report['results'] if r['status']!='SKIPPED'}
    seen={item['url'] for item in report['results']}
    for record in rows:
        if record['url'] not in seen:
            report['results'].append({'url':record['url'],'status':'SKIPPED','error_type':report.get('stop_reason','not_attempted'),'next_attempt_at':None})
            report['skipped_count']+=1
    report['failed_pages']=sum(r['status']=='UNAVAILABLE' for r in latest.values())
    report['completed_at']=clock()
    return report
