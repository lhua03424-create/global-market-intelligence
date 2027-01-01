"""Opt-in BOJ index discovery and isolated, audited PDF evidence. Never edits news."""
import hashlib
import json
import re
import sqlite3
import ssl
import time
import http.client
from datetime import datetime,timedelta
from pathlib import Path
from urllib.parse import urljoin
from urllib.request import Request,ProxyHandler,build_opener
from urllib.error import HTTPError

from . import boj_pdf as pdf
from .list_pages import Tree
from .news import tls_context,NoRedirect,utc_now
from .ofac_evidence import clean,digest,encoded
from .ofac_transport import Handler,NetworkFailure,classify,RETRYABLE
from .runner import collector_lock

INDEX='https://www.boj.or.jp/en/mopo/mpmdeci/index.htm'
RSS='https://www.boj.or.jp/en/rss/whatsnew.xml'
UNSUPPORTED=pdf.UNSUPPORTED


def db_path(path):
    p=Path(path).resolve();return p.with_name(p.stem+'.boj-evidence.sqlite3')


def later(when,seconds):return (datetime.fromisoformat(when)+timedelta(seconds=seconds)).isoformat()


def connect(path):
    path.parent.mkdir(parents=True,exist_ok=True)
    c=sqlite3.connect(str(path));c.row_factory=sqlite3.Row
    with c:
        c.execute('CREATE TABLE IF NOT EXISTS records(url TEXT PRIMARY KEY,snapshot TEXT,first_seen_at TEXT,last_seen_at TEXT)')
        c.execute('CREATE TABLE IF NOT EXISTS requests(id INTEGER PRIMARY KEY,url TEXT,kind TEXT,attempted_at TEXT,completed_at TEXT,http_status INTEGER,status TEXT,error_type TEXT,attempt_number INTEGER,next_attempt_at TEXT,report TEXT)')
        c.execute('CREATE TABLE IF NOT EXISTS states(url TEXT PRIMARY KEY,last_attempt_at TEXT,last_success_at TEXT,status TEXT,error_type TEXT,attempts INTEGER,next_attempt_at TEXT,terminal INTEGER)')
        c.execute('CREATE TABLE IF NOT EXISTS gate(id INTEGER PRIMARY KEY,next_request_at TEXT,blocked_reason TEXT)')
        c.execute('CREATE TABLE IF NOT EXISTS files(sha256 TEXT PRIMARY KEY,payload BLOB,bytes INTEGER,first_fetched_at TEXT,last_fetched_at TEXT)')
        c.execute('CREATE TABLE IF NOT EXISTS file_versions(url TEXT,sha256 TEXT,first_fetched_at TEXT,last_fetched_at TEXT,PRIMARY KEY(url,sha256))')
        if 'policy_version' not in {r[1] for r in c.execute('PRAGMA table_info(file_versions)')}:
            c.execute('ALTER TABLE file_versions ADD COLUMN policy_version INTEGER')
        c.execute('CREATE TABLE IF NOT EXISTS versions(url TEXT,version INTEGER,record_id TEXT,first_fetched_at TEXT,last_fetched_at TEXT,raw_sha256 TEXT,snapshot TEXT,PRIMARY KEY(url,version))')
        c.execute('CREATE TABLE IF NOT EXISTS corrections(id INTEGER PRIMARY KEY,url TEXT,version INTEGER,parsed_at TEXT,raw_sha256 TEXT,snapshot TEXT)')
        c.execute('CREATE TABLE IF NOT EXISTS parse_attempts(id INTEGER PRIMARY KEY,url TEXT,parsed_at TEXT,raw_sha256 TEXT,parser_version TEXT,status TEXT,error_type TEXT,change TEXT)')
    return c


def read(path):
    target=db_path(path)
    if not target.exists():return {'records':[],'versions':[],'effective_versions':[],'corrections':[],'requests':[],'states':[],'file_versions':[],'gate':None}
    c=sqlite3.connect(target.as_uri()+'?mode=ro',uri=True);c.row_factory=sqlite3.Row
    try:
        c.execute('BEGIN')
        result={}
        for table in ('records','versions','corrections','requests','states','file_versions'):
            result[table]=[dict(r) for r in c.execute('SELECT * FROM '+table+' ORDER BY rowid')]
            for r in result[table]:
                if 'snapshot' in r:r['snapshot']=json.loads(r['snapshot'])
                if r.get('report'):r['report']=json.loads(r['report'])
        corrections={(r['url'],r['version']):r for r in result['corrections']}
        result['effective_versions']=[dict(r,snapshot=corrections[(r['url'],r['version'])]['snapshot']) if (r['url'],r['version']) in corrections else r for r in result['versions']]
        result['gate']=next((dict(r) for r in c.execute('SELECT * FROM gate')),None)
        result['parse_attempts']=[dict(r) for r in c.execute('SELECT * FROM parse_attempts ORDER BY id')] if c.execute("SELECT 1 FROM sqlite_master WHERE name='parse_attempts'").fetchone() else []
        result['index_corrections']=[dict(r,report=json.loads(r['report'])) for r in c.execute('SELECT id,request_id,report FROM index_corrections ORDER BY id')] if c.execute("SELECT 1 FROM sqlite_master WHERE name='index_corrections'").fetchone() else []
        return result
    finally:c.close()


def parse_index(data,listing_url=INDEX):
    if len(data)>pdf.MAX_BYTES:raise ValueError('Index too large')
    tree=Tree();tree.feed(data.decode('utf-8-sig'))
    records={};excluded=duplicates=0;warnings=[]
    # Explicit rows/list items only. Never follow year links or derive PDF names.
    containers=[n for n in tree.root.walk() if n.tag=='tr']
    if not containers:
        links=[urljoin(INDEX,a.attrs.get('href','')) for n in tree.root.walk() if n.tag=='ul' and n.has_class('link-list01') for a in n.walk()
            if a.tag=='a' and clean(a.text())=='Statements on Monetary Policy']
        if listing_url==INDEX and len(links)==1 and re.fullmatch(r'https://www\.boj\.or\.jp/en/mopo/mpmdeci/state_\d{4}/index\.htm',links[0]):
            return {'status':'PARTIAL','records':[],'discovered_count':0,'excluded_count':0,'duplicates':0,
                'statement_index_url':links[0],'warnings':['official_navigation_requires_statement_index']}
        raise ValueError('Unknown index structure')
    for row in containers:
        cells=[n for n in row.children if not isinstance(n,str) and n.tag in ('td','th')]
        day=None
        if cells:
            text=clean(cells[0].text())
            day=pdf.date(text)
        for link in row.walk():
            if link.tag!='a' or not link.attrs.get('href'):continue
            label=clean(link.text())
            label=re.sub(r'\s*\[PDF[^\]]*\]\s*$','',label).strip()
            url=urljoin(listing_url,link.attrs['href'])
            canonical=pdf.canonical(url)
            if label!=pdf.TITLE or not url.startswith('https://') or canonical is None:
                excluded+=1;continue
            if canonical in records:duplicates+=1;continue
            if not day:warnings.append('statement_date_missing_in_index')
            records[canonical]={'id':'BOJ_MPD:'+digest(canonical),'title':pdf.TITLE,'url':canonical,
                'source_code':'BOJ','source_name':'Bank of Japan','country_region':'JP','category':'central_bank',
                'publication_date':day,'published_at':None,'discovery_url':listing_url,'index_confirmed':True}
    if not records:warnings.append('no_supported_statements_in_index')
    return {'status':'PARTIAL' if warnings else 'PARSED','records':sorted(records.values(),key=lambda r:(r['publication_date'] or '',r['url']),reverse=True),
        'discovered_count':len(records),'excluded_count':excluded,'duplicates':duplicates,'warnings':sorted(set(warnings))}


def is_index(url):return url==INDEX or bool(re.fullmatch(r'https://www\.boj\.or\.jp/en/mopo/mpmdeci/state_\d{4}/index\.htm',url))


def fetch(url):
    if not is_index(url) and not pdf.valid_url(url):raise pdf.PDFError('invalid_official_url')
    context=tls_context()
    if not context.check_hostname or context.verify_mode!=ssl.CERT_REQUIRED:raise ValueError('TLS verification required')
    opener=build_opener(ProxyHandler(),NoRedirect(),Handler(context=context))
    request=Request(url,headers={'User-Agent':'GlobalMarketIntelligence/1.0 official-evidence','Accept':'text/html' if is_index(url) else 'application/pdf'})
    with opener.open(request,timeout=30) as response:
        if response.geturl()!=url:raise NetworkFailure('blocked_by_upstream','http')
        if response.status!=200:raise NetworkFailure('http_error','http',response.status)
        content_type=response.headers.get('Content-Type','')
        if is_index(url) and content_type.split(';')[0].strip().lower()!='text/html':raise pdf.PDFError('invalid_content_type',200)
        if not is_index(url) and content_type.split(';')[0].strip().lower()!='application/pdf':raise pdf.PDFError('invalid_content_type',200)
        size=response.headers.get('Content-Length')
        if size and size.isdigit() and int(size)>pdf.MAX_BYTES:raise pdf.PDFError('file_too_large',200)
        try:data=response.read(pdf.MAX_BYTES+1)
        except (OSError,http.client.HTTPException) as error:raise classify(error,'read') from None
    if len(data)>pdf.MAX_BYTES:raise pdf.PDFError('file_too_large',200)
    return data,content_type


def existing(path):
    stored=read(path);by_url={r['url']:dict(r['snapshot'],first_seen_at=r['first_seen_at'],last_seen_at=r['last_seen_at'],fetched_at=r['first_seen_at'],input_table='boj_mpd',references=[]) for r in stored['records']}
    p=Path(path).resolve()
    if p.exists():
        c=sqlite3.connect(p.as_uri()+'?mode=ro',uri=True);c.row_factory=sqlite3.Row
        try:
            for raw in c.execute("SELECT * FROM news WHERE source_code='BOJ'"):
                row=dict(raw);key=pdf.canonical(row['url'])
                if key in by_url and clean(row['title'])==pdf.TITLE:
                    # Index provides an explicit HTTPS link; original RSS row is never rewritten.
                    by_url[key].update(original_record_id=row['id'],original_url=row['url'])
        finally:c.close()
    return sorted(by_url.values(),key=lambda r:(r['publication_date'] or '',r['url']),reverse=True)


def supported(row):return row.get('source_code')=='BOJ' and row.get('index_confirmed') is True and clean(row.get('title') or '')==pdf.TITLE and pdf.valid_url(row.get('url'))


def plan(path,limit=3,discover=False,when=None):
    if not 1<=limit<=3:raise ValueError('BOJ limit must be 1..3')
    when=when or utc_now();stored=read(path);states={r['url']:r for r in stored['states']};gate=stored['gate']
    rows=[{'url':INDEX,'title':'Official BOJ decision index'}] if discover else existing(path)[:limit]
    pages=[];unsupported_count=0;unconfirmed_count=0;restriction=None
    p=Path(path).resolve()
    if p.exists():
        c=sqlite3.connect(p.as_uri()+'?mode=ro',uri=True)
        try:
            known={r['url'] for r in existing(path)}
            for title,url in c.execute("SELECT title,url FROM news WHERE source_code='BOJ'"):
                in_scope=clean(title)==pdf.TITLE and pdf.canonical(url) is not None
                unsupported_count+=int(not in_scope)
                unconfirmed_count+=int(in_scope and pdf.canonical(url) not in known)
            if c.execute("SELECT 1 FROM sqlite_master WHERE name='source_state'").fetchone() and 'http_status' in {r[1] for r in c.execute('PRAGMA table_info(source_state)')}:
                status=c.execute("SELECT http_status FROM source_state WHERE source_code='BOJ'").fetchone()
                if status and status[0] in (401,403,429):restriction='existing_boj_upstream_restriction'
        finally:c.close()
    for row in rows:
        s=states.get(row['url']);reason=None
        if restriction:reason=restriction
        elif gate and gate['blocked_reason']:reason=gate['blocked_reason']
        elif s and s['terminal'] and not (s['error_type'] in RETRYABLE and s['attempts']<3):reason=s['error_type'] or s['status']
        elif s and s['next_attempt_at']>when:reason='backoff'
        pages.append(dict(row,status='READY' if reason is None else 'SKIPPED',reason=reason))
    return {'mode':'PLAN','request_count':0,'pages':pages,'limit':limit,'rss_request_count':0,
        'unsupported_existing_count':unsupported_count,'index_confirmation_required_count':unconfirmed_count,
        'note':'Only cached index-confirmed statements; no remote discovery in plan mode. Other BOJ documents are unsupported.'}


def save(c,row,parsed,data,when,correction_at=None):
    sha=hashlib.sha256(data).hexdigest()
    prior_file=c.execute('SELECT * FROM file_versions WHERE url=? AND sha256=?',(row['url'],sha)).fetchone()
    c.execute('INSERT OR IGNORE INTO files VALUES (?,?,?,?,?)',(sha,data,len(data),when,when))
    c.execute('UPDATE files SET last_fetched_at=? WHERE sha256=?',(when,sha))
    c.execute('INSERT OR IGNORE INTO file_versions(url,sha256,first_fetched_at,last_fetched_at) VALUES (?,?,?,?)',(row['url'],sha,when,when))
    c.execute('UPDATE file_versions SET last_fetched_at=? WHERE url=? AND sha256=?',(when,row['url'],sha))
    old=c.execute('SELECT * FROM versions WHERE url=? ORDER BY version DESC LIMIT 1',(row['url'],)).fetchone()
    corrected=c.execute('SELECT snapshot FROM corrections WHERE url=? AND version=? ORDER BY id DESC LIMIT 1',(row['url'],old['version'])).fetchone() if old else None
    snapshot=json.loads(corrected['snapshot'] if corrected else old['snapshot']) if old else None
    if old and snapshot['evidence_input_hash']==parsed['evidence_input_hash']:
        c.execute('UPDATE versions SET last_fetched_at=? WHERE url=? AND version=?',(when,row['url'],old['version']))
        c.execute('UPDATE file_versions SET policy_version=? WHERE url=? AND sha256=?',(old['version'],row['url'],sha))
        return 'duplicates' if prior_file else 'file_revisions'
    if old and prior_file and prior_file['policy_version']==old['version']:
        c.execute('INSERT INTO corrections(url,version,parsed_at,raw_sha256,snapshot) VALUES (?,?,?,?,?)',(row['url'],old['version'],correction_at or when,sha,encoded(parsed)))
        return 'parser_corrections'
    first_download=c.execute('SELECT MIN(completed_at) FROM requests WHERE url=? AND http_status=200',(row['url'],)).fetchone()[0]
    c.execute('INSERT INTO versions VALUES (?,?,?,?,?,?,?)',(row['url'],old['version']+1 if old else 1,row['id'],old['first_fetched_at'] if old else first_download or when,when,sha,encoded(parsed)))
    c.execute('UPDATE file_versions SET policy_version=? WHERE url=? AND sha256=?',(old['version']+1 if old else 1,row['url'],sha))
    return 'revised' if old else 'inserted'


def reparse(path,url):
    """Explicit local parser correction; do not change HTTP request/failure history."""
    if not pdf.valid_url(url):raise ValueError('Official indexed PDF URL required')
    row=next((r for r in existing(path) if r['url']==url),None)
    if row is None:raise ValueError('Indexed record required')
    with collector_lock(db_path(path)):
        c=connect(db_path(path))
        try:
            request=c.execute('SELECT report,completed_at FROM requests WHERE url=? AND http_status=200 ORDER BY id DESC LIMIT 1',(url,)).fetchone()
            if not request:raise ValueError('Retained successful HTTP download required')
            sha=json.loads(request['report']).get('pdf',{}).get('sha256')
            file=c.execute('SELECT payload FROM files WHERE sha256=?',(sha,)).fetchone()
            if not file:raise ValueError('Retained PDF unavailable')
            when=utc_now();change=None;error=None
            try:
                parsed=pdf.parse(file['payload'],url);status=parsed['status']
                with c:
                    if status!=UNSUPPORTED:change=save(c,row,parsed,file['payload'],request['completed_at'],correction_at=when)
            except pdf.PDFError as exc:status='UNAVAILABLE';error=exc.kind
            with c:c.execute('INSERT INTO parse_attempts(url,parsed_at,raw_sha256,parser_version,status,error_type,change) VALUES (?,?,?,?,?,?,?)',
                (url,when,sha,pdf.VERSION,status,error,change))
            return {'mode':'OFFLINE_REPARSE','request_count':0,'url':url,'status':status,'error_type':error,'change':change,'raw_sha256':sha}
        finally:c.close()


def run(path,limit=3,discover=False,fetcher=None,clock=None,sleeper=None,max_requests=None,index_url=None):
    clock=clock or utc_now;sleeper=sleeper or time.sleep;fetcher=fetcher or fetch
    cap=max_requests if max_requests is not None else (1 if discover else limit*3)
    if not 1<=cap<=(1 if discover else limit*3):raise ValueError('Invalid request budget')
    report={'started_at':clock(),'request_count':0,'index_requests':0,'rss_requests':0,'pdf_requests':0,
        'inserted':0,'duplicates':0,'revised':0,'file_revisions':0,'parser_corrections':0,'success_count':0,
        'skipped_count':0,'unsupported_count':0,'backoff_count':0,'failed_count':0,'warning_count':0,'results':[]}
    with collector_lock(db_path(path)):
        initial=plan(path,limit,discover,clock());c=connect(db_path(path))
        if index_url is not None:
            try:
                if not discover or not is_index(index_url):raise ValueError('Invalid index continuation')
                confirmed=c.execute('SELECT report FROM index_corrections').fetchall() if c.execute("SELECT 1 FROM sqlite_master WHERE name='index_corrections'").fetchone() else []
                if not any(json.loads(r['report']).get('statement_index_url')==index_url for r in confirmed):raise ValueError('Audited official navigation required')
                state=c.execute('SELECT * FROM states WHERE url=?',(index_url,)).fetchone()
                gate=c.execute('SELECT * FROM gate WHERE id=1').fetchone()
                reason=gate['blocked_reason'] if gate else None
                if state and (state['terminal'] or state['next_attempt_at']>clock()):reason=reason or 'backoff'
                initial['pages']=[{'url':index_url,'status':'SKIPPED' if reason else 'READY','reason':reason}]
            except Exception:c.close();raise
        report['unsupported_count']=initial['unsupported_existing_count']
        report['index_confirmation_required_count']=initial['index_confirmation_required_count']
        report['planned_count']=sum(r['status']=='READY' for r in initial['pages'])
        try:
            for row in initial['pages']:
                if row['status']!='READY':
                    report['skipped_count']+=1;report['backoff_count']+=int(row['reason']=='backoff');report['results'].append(row);continue
                state=c.execute('SELECT * FROM states WHERE url=?',(row['url'],)).fetchone()
                attempt=state['attempts'] if state else 0
                while True:
                    gate=c.execute('SELECT * FROM gate WHERE id=1').fetchone()
                    if report['request_count']>=cap or gate and gate['blocked_reason']:
                        report['skipped_count']+=1;break
                    state=c.execute('SELECT * FROM states WHERE url=?',(row['url'],)).fetchone()
                    due=max(filter(None,[clock(),gate['next_request_at'] if gate else None,state['next_attempt_at'] if state else None]))
                    delay=(datetime.fromisoformat(due)-datetime.fromisoformat(clock())).total_seconds()
                    if delay>0:
                        if delay>60:report['backoff_count']+=1;break
                        sleeper(delay)
                        if clock()<due:report['backoff_count']+=1;break
                    attempt+=1;started=clock();kind='index' if discover else 'pdf'
                    with c:
                        rid=c.execute("INSERT INTO requests(url,kind,attempted_at,status,attempt_number,next_attempt_at) VALUES (?,?,?,'UNKNOWN_OUTCOME',?,?)",(row['url'],kind,started,attempt,later(started,1800))).lastrowid
                        c.execute('INSERT OR REPLACE INTO states VALUES (?,?,?,?,?,?,?,1)',(row['url'],started,state['last_success_at'] if state else None,'UNKNOWN_OUTCOME','interrupted',attempt,later(started,1800)))
                        c.execute('INSERT OR REPLACE INTO gate VALUES (1,?,NULL)',(later(started,10),))
                    report['request_count']+=1;report[kind+'_requests']+=1
                    http=None;error=None;parsed=None;data=None;file_meta={};ctype=None
                    try:
                        data,ctype=fetcher(row['url']);http=200
                        if not discover:file_meta={'sha256':hashlib.sha256(data).hexdigest(),'bytes':len(data),'pages':None,'extraction_status':'FAILED'}
                        parsed=parse_index(data,row['url']) if discover else pdf.parse(data,row['url'],ctype)
                        if not discover:file_meta=parsed['pdf']
                    except HTTPError as exc:http=exc.code;error=classify(exc);exc.close()
                    except OSError as exc:error=classify(exc);http=error.http_status
                    except pdf.PDFError as exc:
                        error=exc;http=exc.http_status or http
                        if file_meta and exc.pages is not None:file_meta['pages']=exc.pages
                    except (ValueError,RecursionError,UnicodeError):error=pdf.PDFError('page_parse_error')
                    finished=clock();error_kind=error.kind if error else None
                    stop=bool(http in (401,403,407,429) or http and 300<=http<400 or isinstance(error,pdf.PDFError) and error_kind in ('invalid_content_type','file_too_large','invalid_pdf_signature','page_limit_exceeded','invalid_official_url') or error_kind in ('certificate_chain_error','certificate_invalid','certificate_hostname_mismatch','blocked_by_upstream'))
                    retry=bool(error_kind in RETRYABLE and attempt<3 and not stop)
                    status=parsed['status'] if parsed else 'UNSUPPORTED_PDF_TEXT' if error_kind=='UNSUPPORTED_PDF_TEXT' else 'UNAVAILABLE'
                    due=later(finished,30*2**(attempt-1) if retry else 1800)
                    item={'url':row['url'],'http_status':http,'status':status,'error_type':error_kind,'attempt_number':attempt,
                        'attempted_at':started,'completed_at':finished,'next_attempt_at':due,'pdf':file_meta,'warnings':parsed.get('warnings',[]) if parsed else []}
                    mime=ctype.split(';')[0].strip().lower() if isinstance(ctype,str) else None
                    item['content_type']=mime if mime in ('text/html','application/pdf') else None
                    with c:
                        # Retain valid downloaded PDF bytes even when extraction failed.
                        if data is not None and not discover and data.startswith(b'%PDF-') and len(data)<=pdf.MAX_BYTES:
                            sha=hashlib.sha256(data).hexdigest()
                            c.execute('INSERT OR IGNORE INTO files VALUES (?,?,?,?,?)',(sha,data,len(data),finished,finished))
                        if parsed and discover:
                            item.update({k:v for k,v in parsed.items() if k!='records'})
                            item['selected_count']=min(limit,len(parsed['records']))
                            for r in parsed['records'][:limit]:
                                old=c.execute('SELECT * FROM records WHERE url=?',(r['url'],)).fetchone()
                                report['duplicates']+=int(old is not None);report['inserted']+=int(old is None)
                                c.execute('INSERT OR REPLACE INTO records VALUES (?,?,?,?)',(r['url'],encoded(r),old['first_seen_at'] if old else finished,finished))
                        elif parsed and status!=UNSUPPORTED:
                            change=save(c,row,parsed,data,finished);report[change]+=1;item['change']=change
                            item['evidence_summary']={k:parsed['evidence'][k] for k in ('statement_date','meeting_date','official_time','overnight_call_rate','vote','dissenting_proposals','other_rates','unknown_fields')}
                        if parsed and status!=UNSUPPORTED:report['success_count']+=1
                        elif status==UNSUPPORTED:report['unsupported_count']+=1
                        else:report['failed_count']+=1
                        report['warning_count']+=len(item['warnings'])
                        c.execute('UPDATE requests SET completed_at=?,http_status=?,status=?,error_type=?,next_attempt_at=?,report=? WHERE id=?',(finished,http,status,error_kind,due,encoded(item),rid))
                        c.execute('INSERT OR REPLACE INTO states VALUES (?,?,?,?,?,?,?,?)',(row['url'],started,finished if parsed and status!=UNSUPPORTED else state['last_success_at'] if state else None,status,error_kind,0 if parsed else attempt,due,int(bool(error and not retry) or status==UNSUPPORTED)))
                        if stop:c.execute('UPDATE gate SET blocked_reason=? WHERE id=1',(error_kind or 'blocked_by_upstream',))
                    report['results'].append(item)
                    if not retry:break
        finally:c.close()
    report['completed_at']=clock();return report


def reparse_index(path,request_id,data,limit=3):
    """Offline correction of a retained index; never replace its first parse audit."""
    if not 1<=limit<=3:raise ValueError('Invalid limit')
    with collector_lock(db_path(path)):
        c=connect(db_path(path))
        try:
            request=c.execute('SELECT * FROM requests WHERE id=? AND kind=? AND http_status=200',(request_id,'index')).fetchone()
            if not request:raise ValueError('Successful index download audit required')
            parsed=parse_index(data,request['url']);report={k:v for k,v in parsed.items() if k!='records'}
            report.update(request_count=0,original_request_id=request_id,payload_sha256=hashlib.sha256(data).hexdigest(),parsed_at=utc_now())
            with c:
                c.execute('CREATE TABLE IF NOT EXISTS index_corrections(id INTEGER PRIMARY KEY,request_id INTEGER,payload BLOB,report TEXT)')
                previous=c.execute('SELECT report FROM index_corrections WHERE request_id=? ORDER BY id DESC LIMIT 1',(request_id,)).fetchone()
                old=json.loads(previous['report']) if previous else {}
                if any(old.get(k)!=report.get(k) for k in ('payload_sha256','status','statement_index_url','discovered_count','warnings')):
                    c.execute('INSERT INTO index_corrections(request_id,payload,report) VALUES (?,?,?)',(request_id,data,encoded(report)))
                c.execute('UPDATE states SET last_success_at=?,status=?,error_type=NULL,attempts=0,terminal=0 WHERE url=?',
                    (request['completed_at'],parsed['status'],request['url']))
                for row in parsed['records'][:limit]:
                    old=c.execute('SELECT * FROM records WHERE url=?',(row['url'],)).fetchone()
                    c.execute('INSERT OR REPLACE INTO records VALUES (?,?,?,?)',(row['url'],encoded(row),old['first_seen_at'] if old else request['completed_at'],request['completed_at']))
            return report
        finally:c.close()


def attach(path,rows):
    stored=read(path);latest={}
    for v in stored['effective_versions']:latest[v['url']]=v
    by_url={pdf.canonical(r['url']):r for r in rows if r.get('source_code')=='BOJ' and clean(r.get('title') or '')==pdf.TITLE}
    for item in existing(path):
        row=by_url.get(item['url'])
        if row is None:
            row=dict(item,evidence_type='official evidence',record_status='active');rows.append(row)
        row['boj_discovery_reference']={'url':item.get('discovery_url',INDEX),'entry_url':INDEX,'detail_url':item['url']}
        row['boj_document_status']='NOT_FETCHED'
        if item['url'] in latest:
            v=latest[item['url']];s=v['snapshot']
            row.update(boj_document_status=s['status'],boj_evidence=s['evidence'],boj_evidence_version=v['version'],
                boj_evidence_input_hash=s['evidence_input_hash'],boj_warnings=s['warnings'])
    for row in rows:
        if row.get('source_code')=='BOJ' and 'boj_document_status' not in row:
            row['boj_document_status']='INDEX_CONFIRMATION_REQUIRED' if clean(row.get('title') or '')==pdf.TITLE and pdf.canonical(row['url']) else UNSUPPORTED
    return rows
