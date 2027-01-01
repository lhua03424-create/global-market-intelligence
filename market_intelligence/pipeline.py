"""Foreground pipeline. Immutable report bundles, one atomic manifest, no AI calls."""
import copy
import hashlib
import json
import os
import re
import shutil
import sqlite3
import time
import uuid
from contextlib import closing, nullcontext, contextmanager, ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

from . import candidates, report_builder as report, runner, news
from .sources import SOURCES

DATA_DIR = Path(__file__).resolve().parent.parent / 'data'
VERSION = 'pipeline-v1'
ID = re.compile(r'^[0-9a-f]{64}$')
EMAIL = re.compile(r'[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}')


@contextmanager
def offline_guard():
    """Lifetime guard, including idle heartbeats; never allow a network fallback."""
    def forbidden(*args,**kwargs):
        raise RuntimeError('pipeline_offline_network_forbidden')
    with ExitStack() as stack:
        stack.enter_context(report.offline_guard())
        for name in ('socket.socket','socket.getaddrinfo','http.client.HTTPConnection.request'):
            stack.enter_context(patch(name,side_effect=forbidden))
        yield


def now():
    return datetime.now(timezone.utc)


def interval():
    value = int(os.environ.get('GMI_PIPELINE_REPORT_INTERVAL_SECONDS', '900'))
    if not 900 <= value <= 86400:
        raise ValueError('pipeline_interval_invalid')
    return value


def location(relative):
    root = DATA_DIR.resolve()
    path = (root / relative).resolve()
    if root not in path.parents:
        raise ValueError('pipeline_path_invalid')
    return path


def read_json(path, default=None):
    if not path.exists():
        return default
    if path.stat().st_size > 16 * 1024 * 1024:
        raise ValueError('pipeline_file_too_large')
    return json.loads(path.read_text(encoding='utf-8'))


def write_atomic(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name('.' + path.name + '.' + uuid.uuid4().hex + '.tmp')
    try:
        with temporary.open('x', encoding='utf-8', newline='\n') as f:
            f.write(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2))
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


def failure(error):
    # No exception text, authentication data or upstream body reaches the audit.
    if isinstance(error, sqlite3.Error):
        return 'database_error'
    if isinstance(error, OSError):
        return 'filesystem_or_network_error'
    if isinstance(error, KeyboardInterrupt):
        return 'interrupted'
    return 'validation_error'


def audit(event):
    event=dict(event)
    if 'cycle_id' not in event:
        event['cycle_id']=read_json(location('pipeline/state.json'),{}).get('current_cycle')
    path = location('pipeline/events.jsonl')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a', encoding='utf-8') as f:
        f.write(report.encoded(event) + '\n')
        f.flush()
        os.fsync(f.fileno())


def is_running():
    owner = location('pipeline/owner')
    if not Path(str(owner) + '.collector.lock').exists():
        return False
    try:
        with runner._os_collector_lock(owner):
            return False
    except runner.AlreadyRunning:
        return True


def bundle(manifest):
    identity = manifest.get('report_id', '')
    if not ID.fullmatch(identity):
        raise ValueError('invalid_report_id')
    path = location('reports/history/' + identity)
    if path.parent != location('reports/history'):
        raise ValueError('invalid_report_path')
    for filename in ('report.json', 'report.md', 'metadata.json'):
        target = path / filename
        if target.resolve().parent != path or not target.is_file():
            raise ValueError('invalid_report_file')
        if hashlib.sha256(target.read_bytes()).hexdigest() != manifest['files'][filename]:
            raise ValueError('report_file_hash_mismatch')
    payload = read_json(path / 'report.json')
    metadata = read_json(path / 'metadata.json')
    content_hash = report.digest(report.semantic({k:v for k,v in payload.items() if k!='report_content_hash'}))
    if content_hash != manifest['content_hash'] or payload['report_content_hash'] != content_hash:
        raise ValueError('report_content_hash_mismatch')
    if payload['metadata']['report_id'] != identity or metadata['report_id'] != identity or metadata['content_hash'] != content_hash:
        raise ValueError('report_identity_mismatch')
    return path


def status():
    state = read_json(location('pipeline/state.json'), {})
    state = dict(state, running=is_running())
    if not state['running'] and state.get('phase') == 'RUNNING':
        state['phase'] = 'INTERRUPTED'
    manifest = read_json(location('reports/current.json'))
    if manifest:
        try:
            path = bundle(manifest)
            state['current_report'] = dict(manifest, json_path=str(path/'report.json'), markdown_path=str(path/'report.md'))
        except (OSError, ValueError, KeyError):
            state['current_report'] = {'status':'INVALID', 'error':'report_validation_failed'}
    return state


def check_databases():
    for path in sorted(DATA_DIR.glob('news*.sqlite3')):
        if path.resolve().parent != DATA_DIR.resolve():
            raise ValueError('database_path_invalid')
        with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as conn:
            if conn.execute('PRAGMA quick_check').fetchone()[0] != 'ok':
                raise ValueError('database_integrity_failed')


def fingerprint():
    rows = candidates.read_records(location('news.sqlite3'))
    # Exclude polling noise recursively, including revision/reference snapshots.
    # news_tracking.last_change describes the most recent polling outcome. A
    # first_seen/updated -> duplicate transition is not a source-content change.
    # Keep record_status, revision_count, version history and all actual facts.
    from .gdelt_precise_time import candidate_semantic
    hashes = sorted(report.digest(report.semantic(candidate_semantic(row) if row.get('source_code')=='GDELT' else {k:v for k,v in row.items() if k!='last_change'})) for row in rows)
    return report.digest([candidates.RULE_VERSION, hashes])


def batch_read(path, batch_id):
    if not ID.fullmatch(batch_id):
        raise ValueError('invalid_batch_id')
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        batch = conn.execute('SELECT * FROM candidate_batches WHERE batch_id=?',(batch_id,)).fetchone()
        rows = [dict(r) for r in conn.execute('SELECT * FROM candidate_results WHERE batch_id=? ORDER BY candidate_id',(batch_id,))]
    if not batch:
        raise ValueError('candidate_batch_missing')
    batch = dict(batch)
    if len(rows) != json.loads(batch['statistics'])['candidate_count']:
        raise ValueError('candidate_count_mismatch')
    for row in rows:
        if json.loads(row['snapshot'])['candidate_id'] != row['candidate_id']:
            raise ValueError('candidate_identity_mismatch')
    return {'candidate_batches':[batch], 'candidate_results':rows}


def ensure_candidates(identity, clock):
    binding_path = location('pipeline/candidate.json')
    binding = read_json(binding_path)
    target = location('news.candidates.sqlite3')
    if binding and binding['fingerprint'] == identity:
        saved = batch_read(target, binding['batch_id'])
        if report.digest(saved) != binding['snapshot_hash']:
            raise ValueError('candidate_hash_mismatch')
        return binding, saved, False
    # A first pipeline run creates a verifiable binding, without guessing an old batch match.
    staging = location('.pipeline-candidates-' + uuid.uuid4().hex + '.sqlite3')
    try:
        result = candidates.generate(location('news.sqlite3'), staging, limit=1, as_of=clock().isoformat())
        saved = batch_read(staging, result['batch_id'])
        if fingerprint() != identity:
            raise ValueError('candidate_input_changed')
        # Append in one SQLite transaction; old batches are never replaced.
        with closing(sqlite3.connect(target)) as conn:
            with conn:
                conn.execute('CREATE TABLE IF NOT EXISTS candidate_batches (batch_id TEXT PRIMARY KEY, rule_version TEXT, evaluated_at TEXT, input_digest TEXT, statistics TEXT)')
                conn.execute('CREATE TABLE IF NOT EXISTS candidate_results (batch_id TEXT, candidate_id TEXT, snapshot TEXT, PRIMARY KEY(batch_id,candidate_id))')
                b = saved['candidate_batches'][0]
                conn.execute('INSERT OR IGNORE INTO candidate_batches VALUES (?,?,?,?,?)',tuple(b[k] for k in ('batch_id','rule_version','evaluated_at','input_digest','statistics')))
                conn.executemany('INSERT OR IGNORE INTO candidate_results VALUES (?,?,?)',[(r['batch_id'],r['candidate_id'],r['snapshot']) for r in saved['candidate_results']])
        if report.digest(batch_read(target, result['batch_id'])) != report.digest(saved):
            raise ValueError('candidate_commit_mismatch')
        binding = {'fingerprint':identity, 'batch_id':result['batch_id'], 'snapshot_hash':report.digest(saved), 'statistics':result['statistics']}
        write_atomic(binding_path, binding)
        return binding, saved, True
    finally:
        if staging.exists():
            staging.unlink()


def clean_delivery(value):
    if isinstance(value,dict):
        return {k:clean_delivery(v) for k,v in value.items()}
    if isinstance(value,list):
        return [clean_delivery(v) for v in value]
    if isinstance(value,str):
        from .reference_urls import delivery_text
        value = EMAIL.sub('[EMAIL_REDACTED]',value)
        value = delivery_text(value)
        return value
    return value


def publish(saved, binding, cutoff, health, clock, offline=False):
    with report.offline_guard():
        data = report.load(saved_candidates=saved)
        if data['invalid'] or any(s['status']=='UNAVAILABLE' for s in data['health'].values()):
            raise ValueError('report_database_invalid')
        payload = report.assemble(data,cutoff,24,clock().isoformat())
    payload = clean_delivery(payload)
    report_id = report.digest([VERSION,cutoff,binding['batch_id'],binding['fingerprint']])
    payload['metadata'].update(report_id=report_id,pipeline_version=VERSION,candidate_batch_id=binding['batch_id'],
                               pipeline_health=health,delivery_sanitization='emails redacted; shared official-reference-url-v1 policy')
    if offline:
        payload['metadata']['pipeline_health_reasons']=['SKIPPED_OFFLINE']
    payload['report_content_hash'] = report.digest(report.semantic({k:v for k,v in payload.items() if k!='report_content_hash'}))
    content_hash = payload['report_content_hash']
    text = '报告ID：`'+report_id+'`\n\n'+report.markdown(payload)
    if offline:
        text = '离线报告：PARTIAL / SKIPPED_OFFLINE。未采集外部来源，不代表当前来源可用性。\n\n'+text
    metadata = {'report_id':report_id,'content_hash':content_hash,'cutoff':cutoff,
                'window':payload['metadata']['window_shanghai'],'batch_id':binding['batch_id'],
                'created_at':clock().isoformat(),'statistics':payload['statistics'],'health':health}
    if offline:metadata['health_reasons']=['SKIPPED_OFFLINE']
    history = location('reports/history')
    history.mkdir(parents=True,exist_ok=True)
    stage = history/('.tmp-'+uuid.uuid4().hex)
    stage.mkdir()
    final = history/report_id
    manifest = dict(metadata,files={})
    try:
        values = {'report.json':json.dumps(payload,ensure_ascii=False,sort_keys=True,indent=2),
                  'report.md':text,'metadata.json':report.encoded(metadata)}
        for name,value in values.items():
            raw = value.encode('utf-8')
            if len(raw)>report.MAX_BYTES:
                raise ValueError('report_output_limit')
            with (stage/name).open('xb') as f:
                f.write(raw);f.flush();os.fsync(f.fileno())
            manifest['files'][name]=hashlib.sha256(raw).hexdigest()
        if final.exists():
            raise ValueError('report_id_already_exists')
        os.replace(stage,final)
        bundle(manifest)
        # The ONLY current switch: readers resolve this once, then read immutable files.
        write_atomic(location('reports/current.json'),manifest)
        return manifest
    finally:
        if stage.exists():
            # Only files created in this known temporary directory, no recursive arbitrary deletion.
            for name in ('report.json','report.md','metadata.json'):
                (stage/name).unlink(missing_ok=True)
            stage.rmdir()


def cleanup(clock):
    current = read_json(location('reports/current.json'),{}).get('report_id')
    history = location('reports/history')
    if not history.exists():
        return 0
    rows=[]
    for path in history.iterdir():
        if not ID.fullmatch(path.name) or path.is_symlink() or path.resolve().parent != history:
            continue
        meta=read_json(path/'metadata.json',{})
        if meta.get('report_id')!=path.name or not report.timestamp(meta.get('created_at')):
            continue
        rows.append((report.timestamp(meta['created_at']),path))
    rows.sort(key=lambda x:(x[0],x[1].name),reverse=True)
    removed=0
    for index,(created,path) in enumerate(rows):
        if path.name==current:
            continue
        if index>=672 or created<clock()-timedelta(days=7):
            if path.resolve().parent!=location('reports/history') or path.is_symlink():
                raise ValueError('cleanup_path_invalid')
            shutil.rmtree(path)
            removed+=1
    return removed


def collect_cycle(clock, heartbeat, fetch=news.fetch_feed):
    results={}
    with runner.active_sources(location('news.sqlite3'),tuple(SOURCES)):
        for code in SOURCES:
            heartbeat()
            started=time.monotonic()
            # Count transport calls before each request; never record URL/header/body.
            calls=[0]
            original=news.urlopen
            def counted(*args,**kwargs):
                calls[0]+=1
                heartbeat()
                audit({'kind':'request_attempt','source':code,'attempt':calls[0],'at':clock().isoformat()})
                try:
                    response=original(*args,**kwargs)
                    audit({'kind':'request_result','source':code,'attempt':calls[0],'at':clock().isoformat(),'http_status':response.status})
                    return response
                except OSError as error:
                    audit({'kind':'request_result','source':code,'attempt':calls[0],'at':clock().isoformat(),'http_status':getattr(error,'code',None),'error_type':runner.safe_error(error)})
                    raise
            try:
                with patch.object(news,'urlopen',counted):
                    runner.recover_interrupted(location('news.sqlite3'),runner.interval_from_env(),lambda:clock().isoformat(),code)
                    raw=runner.source_attempt(location('news.sqlite3'),runner.interval_from_env(),code,fetch,lambda:clock().isoformat())
                fields=('status','skipped','received','inserted','duplicates','revised','withdrawn','http_status','next_attempt_at','error')
                result={k:raw[k] for k in fields if k in raw}
                if raw.get('feeds'):
                    result['feeds']={feed:{k:value[k] for k in fields if k in value} for feed,value in raw['feeds'].items()}
                result['warning_count']=len(raw.get('warnings',[]))+sum(len(x.get('warnings',[])) for x in raw.get('feeds',{}).values())
                # Error strings originate in runner.safe_error, not exception text.
                if result.get('error') and not re.fullmatch(r'[a-z0-9_]+',result['error']):
                    result['error']='source_failed'
            except Exception as error:
                result={'error':failure(error)}
            result.update(request_count=calls[0],elapsed_seconds=round(time.monotonic()-started,3))
            results[code]=result
    return results


class Pipeline:
    def __init__(self, clock=now, sleeper=time.sleep, collector=None):
        self.clock=clock;self.sleeper=sleeper;self.collector=collector or collect_cycle
        self.state={};self.report_interval=interval()

    def heartbeat(self):
        self.state['last_heartbeat']=self.clock().isoformat()
        write_atomic(location('pipeline/state.json'),self.state)

    def cycle(self,no_collect=False,force_report=False):
        started=self.clock();record={'cycle_id':uuid.uuid4().hex,'started_at':started.isoformat(),'steps':{}}
        self.state.update(current_cycle=record['cycle_id'],cycle_in_progress=True)
        self.heartbeat();audit(dict(record,kind='cycle_started'))
        step='integrity';timer=time.monotonic()
        try:
            with report.offline_guard():
                check_databases();before=fingerprint()
            record['fingerprint_before']=before
            record['steps'][step]={'status':'SUCCESS','elapsed_seconds':round(time.monotonic()-timer,3)}
            step='collect';timer=time.monotonic()
            sources={} if no_collect else self.collector(self.clock,self.heartbeat)
            record['sources']=sources
            record['totals']={k:sum(x.get(k,0) for x in sources.values()) for k in ('request_count','inserted','duplicates','revised','withdrawn')}
            partial=any(x.get('error') or x.get('status') in ('PARTIAL','UNAVAILABLE','NOT_CONFIGURED') for x in sources.values())
            record['steps'][step]={'status':'SKIPPED_OFFLINE' if no_collect else 'PARTIAL' if partial else 'SUCCESS','elapsed_seconds':round(time.monotonic()-timer,3)}
            if not no_collect:self.state['last_collection']=self.clock().isoformat()
            step='candidates';timer=time.monotonic()
            with report.offline_guard():
                check_databases();after=fingerprint();record['fingerprint_after']=after
                binding,saved,created=ensure_candidates(after,self.clock)
            record.update(candidate_generated=created,batch_id=binding['batch_id'],candidate_statistics=binding['statistics'])
            self.state['last_candidate_batch']=binding['batch_id']
            record['steps'][step]={'status':'GENERATED' if created else 'REUSED','elapsed_seconds':round(time.monotonic()-timer,3)}
            step='report';timer=time.monotonic()
            current=read_json(location('reports/current.json'))
            if current:bundle(current)
            due=not current or self.clock()>=report.timestamp(current['cutoff'])+timedelta(seconds=self.report_interval)
            if created or force_report or due or (current and current['batch_id']!=binding['batch_id']):
                cutoff=self.clock().astimezone(ZoneInfo('Asia/Shanghai')).isoformat()
                if fingerprint()!=binding['fingerprint']:
                    raise ValueError('report_candidate_input_mismatch')
                manifest=publish(saved,binding,cutoff,'PARTIAL' if partial or no_collect else 'SUCCESS',self.clock,offline=no_collect)
                self.state['last_report']=manifest
                record.update(report_id=manifest['report_id'],cutoff=cutoff,window=manifest['window'],content_hash=manifest['content_hash'],report_statistics=manifest['statistics'])
                record['steps'][step]={'status':'PUBLISHED','elapsed_seconds':round(time.monotonic()-timer,3)}
                try:record['reports_cleaned']=0 if no_collect else cleanup(self.clock)
                except (OSError,ValueError):record['cleanup_warning']='cleanup_failed'
            else:record['steps'][step]={'status':'NOT_DUE','elapsed_seconds':round(time.monotonic()-timer,3)}
            record['status']='PARTIAL' if partial or no_collect else 'SUCCESS'
            self.state['last_error']=next((x['error'] for x in sources.values() if x.get('error')),None)
        except (OSError,ValueError,KeyError,sqlite3.Error,KeyboardInterrupt) as error:
            record['status']='INTERRUPTED' if isinstance(error,KeyboardInterrupt) else 'FAILED'
            record['error_type']=failure(error);record['steps'][step]={'status':'FAILED','elapsed_seconds':round(time.monotonic()-timer,3)}
            self.state['last_error']=record['error_type']
            if isinstance(error,KeyboardInterrupt):self.state['stop_requested']=True
        finally:
            record['completed_at']=self.clock().isoformat()
            due=[report.timestamp(r.get('next_attempt_at')) for r in record.get('sources',{}).values()]
            due=[d for d in due if d and d>self.clock()]
            report_due=report.timestamp(self.state.get('last_report',{}).get('cutoff'))
            if report_due:due.append(report_due+timedelta(seconds=self.report_interval))
            # Failed steps back off instead of retrying in a tight loop.
            next_time=min(due,default=self.clock()+timedelta(seconds=60))
            if next_time<=self.clock() or record.get('status')=='FAILED':next_time=self.clock()+timedelta(seconds=60)
            record['next_cycle_at']=next_time.isoformat()
            self.state.update(cycle_in_progress=False,last_cycle=record,next_cycle_at=record['next_cycle_at'])
            audit(record);self.heartbeat()
        return record

    def execute(self,once=False,no_collect=False):
        with runner.collector_lock(location('news.sqlite3')),runner._os_collector_lock(location('pipeline/owner')):
            previous=read_json(location('pipeline/state.json'),{})
            if previous.get('cycle_in_progress') or previous.get('phase')=='RUNNING':
                audit({'kind':'interrupted_cycle','cycle_id':previous.get('current_cycle'),'detected_at':self.clock().isoformat()})
            self.state={'phase':'RUNNING','pid':os.getpid(),'started_at':self.clock().isoformat(),'last_report':read_json(location('reports/current.json')) or {},'last_error':None,'offline':no_collect}
            self.heartbeat();result=None
            try:
                with offline_guard() if no_collect else patch('market_intelligence.openai_client.ResponsesClient.__init__',side_effect=RuntimeError('pipeline_ai_forbidden')):
                    while True:
                        with report.offline_guard() if no_collect else nullcontext():
                            result=self.cycle(no_collect,force_report=once)
                        if once or self.state.get('stop_requested'):break
                        due=report.timestamp(self.state['next_cycle_at'])
                        while self.clock()<due:
                            self.sleeper(min(5,max(0,(due-self.clock()).total_seconds())))
                            self.heartbeat()
            except KeyboardInterrupt:
                self.state['stop_requested']=True
            except RuntimeError:
                if not no_collect:raise
                # Guard violations are fatal, including during the idle interval.
                self.state['last_error']='offline_execution_forbidden'
                result=dict(self.state.get('last_cycle') or {},status='FAILED',error_type='offline_execution_forbidden')
                self.state['last_cycle']=result
                audit(dict(result,kind='offline_failure',at=self.clock().isoformat()))
            finally:
                self.state.update(phase='STOPPED',stopped_at=self.clock().isoformat(),cycle_in_progress=False)
                self.heartbeat()
            return {'exit_status':'STOPPED' if self.state.get('stop_requested') else 'COMPLETE','last_cycle':result,'current_report':status().get('current_report')}


def cached_candidates(limit=20,category=None,asset=None,evidence_status=None,min_priority=0):
    binding=read_json(location('pipeline/candidate.json'))
    if not binding:raise ValueError('pipeline_candidates_not_ready')
    saved=batch_read(location('news.candidates.sqlite3'),binding['batch_id'])
    if report.digest(saved)!=binding['snapshot_hash']:raise ValueError('candidate_hash_mismatch')
    rows=[json.loads(r['snapshot']) for r in saved['candidate_results']]
    rows.sort(key=lambda c:(-c['priority'],c['candidate_id']))
    selected=[c for c in rows if c['priority']>=min_priority and (not category or category in c['categories']) and (not asset or asset in c['asset_classes']) and (not evidence_status or evidence_status==c['evidence_status'])]
    return {'read_only':True,'batch_id':binding['batch_id'],'statistics':binding['statistics'],'candidates':selected[:limit],'matching_count':len(selected)}
