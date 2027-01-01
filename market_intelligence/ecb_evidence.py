"""Finite, opt-in ECB monetary policy decision evidence. No AI, calendars or linked downloads."""
import json
import re
import sqlite3
import ssl
import time
import http.client
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, ProxyHandler, build_opener
from urllib.error import HTTPError

from .list_pages import Tree
from .news import NoRedirect, utc_now
from .ofac_evidence import clean, digest, encoded
from .ofac_transport import Handler, NetworkFailure, classify, RETRYABLE
from .runner import collector_lock

TITLE = 'Monetary policy decisions'
VERSION = 'ecb-decision-v2'
UNSUPPORTED = 'UNSUPPORTED_DOCUMENT_TYPE'
MAX_BYTES = 5 * 1024 * 1024


def valid_url(url):
    try:
        p=urlsplit(url)
        return p.scheme=='https' and p.netloc in ('www.ecb.europa.eu','ecb.europa.eu') and not p.query and not p.fragment and bool(re.fullmatch(r'/{1,2}press/pr/date/\d{4}/html/ecb\.mp\d{6}~[a-zA-Z0-9]+\.en\.html',p.path))
    except (TypeError,ValueError): return False


def supported(row):
    return row.get('source_code') in ('ECB','ECB_MPD') and clean(row.get('title') or '').casefold()==TITLE.casefold() and valid_url(row.get('url'))


def db_path(path):
    p=Path(path).resolve(); result=p.with_name(p.stem+'.ecb-evidence.sqlite3')
    if result.exists() and p.exists() and p.samefile(result): raise ValueError('Independent evidence database required')
    return result


def fetch(url):
    if not valid_url(url): raise NetworkFailure('certificate_hostname_mismatch','connect')
    from .news import tls_context
    context=tls_context()
    if not context.check_hostname or context.verify_mode!=ssl.CERT_REQUIRED: raise ValueError('Verified TLS required')
    opener=build_opener(ProxyHandler(),NoRedirect(),Handler(context=context))
    request=Request(url,headers={'User-Agent':'GlobalMarketIntelligence/1.0 official-evidence','Accept':'text/html'})
    with opener.open(request,timeout=30) as response:
        if response.geturl()!=url: raise NetworkFailure('blocked_by_upstream','http')
        if response.status!=200 or 'text/html' not in response.headers.get('Content-Type','').lower():raise ValueError('Unexpected response')
        try: data=response.read(MAX_BYTES+1)
        except (OSError,http.client.HTTPException) as error: raise classify(error,'read') from None
    if len(data)>MAX_BYTES: raise ValueError('Response too large')
    return data



RATE_NAMES = {'deposit_facility':'deposit facility',
    'main_refinancing_operations':'main refinancing operations',
    'marginal_lending_facility':'marginal lending facility'}


def official_time(day, raw):
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
    from datetime import timezone
    result={'raw':raw,'official_timezone':None,'iana_timezone':'Europe/Berlin','local':None,'utc':None}
    match=re.fullmatch(r'(\d{1,2}):(\d{2})\s*(CET|CEST)',raw or '')
    if not day or not match:return result
    result['official_timezone']=match[3]
    try:
        naive=datetime.fromisoformat(day).replace(hour=int(match[1]),minute=int(match[2]))
        zone=ZoneInfo('Europe/Berlin');valid={}
        for fold in (0,1):
            local=naive.replace(tzinfo=zone,fold=fold);utc=local.astimezone(timezone.utc)
            if local.tzname()==match[3] and utc.astimezone(zone).replace(tzinfo=None)==naive:
                valid[utc.isoformat()]=local.isoformat()
        if len(valid)==1:result['utc'],result['local']=next(iter(valid.items()))
    except (ValueError,ZoneInfoNotFoundError):pass
    return result


def parse(data,url):
    if not valid_url(url) or len(data)>MAX_BYTES or b'\x00' in data:raise ValueError('Invalid official page')
    text=data.decode('utf-8-sig')
    if '\ufffd' in text:raise ValueError('Invalid text encoding')
    tree=Tree();tree.feed(text)
    article=next((n for n in tree.root.walk() if n.tag=='article'),None)
    if article is None:
        observed=[n for n in tree.root.walk() if n.tag=='main' and
            any(c.has_class('ecb-publicationDate') for c in n.walk())]
        if len(observed)==1:article=observed[0]
    if article is None:raise ValueError('Decision structure unavailable')
    title=next((clean(n.text()) for n in article.walk() if n.tag=='h1'),None)
    if title!=TITLE:return {'status':UNSUPPORTED,'warnings':[]}
    dates=[clean(n.text()) for n in article.walk() if n.tag=='time' or n.has_class('ecb-publicationDate')]
    date_raw=dates[0] if len(dates)==1 else None
    def date(value):
        for pattern in ('%d %B %Y','%Y-%m-%d'):
            try:return datetime.strptime(value,pattern).date().isoformat()
            except (ValueError,TypeError):pass
        return None
    day=date(date_raw)
    # Only paragraph leaves in the explicit article; never navigation/cookie widgets.
    def content(node):
        if node.tag in ('nav','footer','aside','script','style') or any(x in (node.attrs.get('class','')+' '+node.attrs.get('id','')).lower() for x in ('cookie','navigation','related','share')):return []
        if node.tag=='p':return [clean(node.text())]
        return [p for child in node.children if not isinstance(child,str) for p in content(child)]
    sections=[n for n in article.children if not isinstance(n,str) and n.has_class('section')]
    body_root=sections[0] if article.tag=='main' and len(sections)==1 else article
    body=sorted(set(p for p in content(body_root) if p and p not in (title,date_raw,'***')))
    if not body:raise ValueError('Decision body unavailable')
    citations=[{'position':'paragraph:'+digest(p)[:16],'quote':p,'url':url} for p in body]
    def cite(p):return next(c for c in citations if c['quote']==p)
    rates={k:{'value':None,'unit':None,'action':'unknown','basis_points':None,'effective_date':None,'citations':[]} for k in RATE_NAMES}
    warnings=[]
    for p in body:
        # Restrict extraction to one explicit sentence; avoid mixing projected future rates.
        for sentence in re.split(r'(?<=[.!?])\s+(?=[A-Z])',p):
            if re.search(r'\b(expect(?:s|ed)?|project(?:s|ed)?|forecast(?:s)?|could|would|may)\b',sentence,re.I):continue
            names=[k for k,n in RATE_NAMES.items() if n in sentence.lower()]
            if re.search(r'\bthree key ECB interest rates\b',sentence,re.I):names=list(RATE_NAMES)
            action='unknown'
            if re.search(r'\b(unchanged|maintain|keep)\b',sentence,re.I):action='maintain'
            elif re.search(r'\b(lower|reduce|cut|decrease)(?:d|ed|s)?\b',sentence,re.I):action='decrease'
            elif re.search(r'\b(raise|increase)(?:d|ed|s)?\b',sentence,re.I):action='increase'
            values=re.findall(r'(-?\d+(?:\.\d+)?)\s*(?:%|per cent|percent)',sentence)
            assigned={}
            if len(names)==1 and len(values)==1:assigned={names[0]:values[0]}
            elif len(names)==3 and len(values)==3 and 'respectively' in sentence.lower() and all(n in sentence.lower() for n in RATE_NAMES.values()):
                ordered=sorted(names,key=lambda k:sentence.lower().index(RATE_NAMES[k]))
                assigned=dict(zip(ordered,values))
            bp=re.search(r'\bby (\d+(?:\.\d+)?) basis points\b',sentence,re.I)
            effective=re.search(r'with effect from (\d{1,2} [A-Z][a-z]+ \d{4})',sentence)
            for k in names:
                r=rates[k]
                if k in assigned:
                    value=float(assigned[k])
                    if r['value'] is not None and r['value']!=value:
                        r['value']=None;warnings.append(k+'_conflicting_values')
                    elif k+'_conflicting_values' not in warnings:r['value']=value;r['unit']='percent'
                if action!='unknown':
                    if r['action'] not in ('unknown',action):warnings.append(k+'_conflicting_actions');r['action']='unknown'
                    elif k+'_conflicting_actions' not in warnings:r['action']=action
                if bp:r['basis_points']=float(bp[1])
                if effective:r['effective_date']=date(effective[1])
                if assigned or action!='unknown' or bp or effective:r['citations'].append(cite(p))
    def excerpts(pattern):return [cite(p) for p in body if re.search(pattern,p,re.I)] or None
    times=[p for p in body if re.fullmatch(r'\d{1,2}:\d{2}\s*(?:CET|CEST)',p)]
    timing=official_time(day,times[0] if len(times)==1 else None)
    meeting=None
    for p in body:
        m=re.search(r'(?:meeting on|met on) (\d{1,2} [A-Z][a-z]+ \d{4})',p)
        if m:meeting={'date':date(m[1]),'citation':cite(p)}
    evidence={'official_title':title,'official_url':url,'document_type':'ECB_MONETARY_POLICY_DECISION',
        'publication_date':day,'publication_date_raw':date_raw,'official_time':timing,'meeting_date':meeting,
        'rates':rates,'APP':excerpts(r'\bAPP\b|asset purchase programme'),
        'PEPP':excerpts(r'\bPEPP\b|pandemic emergency purchase programme'),
        'reinvestment_policy':excerpts(r'reinvest'), 'liquidity_operations_policy':excerpts(r'refinancing operations|liquidity|TLTRO'),
        'inflation_assessment':excerpts(r'inflation'),'growth_assessment':excerpts(r'economic activity|economy|growth'),
        'forward_guidance':excerpts(r'data.dependent|meeting.by.meeting|future|outlook|not pre.committ'),
        'vote':excerpts(r'\bvot(?:e|es|ing|ed)\b|unanimous|dissent'),
        'statement_body':body,'citations':citations}
    unknown=[k for k in ('publication_date','meeting_date','APP','PEPP','reinvestment_policy','liquidity_operations_policy','inflation_assessment','growth_assessment','forward_guidance','vote') if evidence[k] is None]
    if not timing['utc']:unknown.append('official_time')
    for k,r in rates.items():
        r['citations']=sorted({encoded(c):c for c in r['citations']}.values(),key=encoded)
        unknown.extend('rates.'+k+'.'+field for field in ('value','action','basis_points','effective_date') if r[field] is None or r[field]=='unknown')
    evidence['unknown_fields']=sorted(unknown)
    warnings=sorted(set(warnings+['unknown:'+k for k in unknown]))
    return {'status':'PARTIAL' if warnings else 'PARSED','warnings':warnings,'parser_version':VERSION,
        'body_content_hash':digest(body),'evidence_input_hash':digest(evidence),'evidence':evidence}

def connect(path):
    path.parent.mkdir(parents=True,exist_ok=True)
    conn=sqlite3.connect(str(path),timeout=30);conn.row_factory=sqlite3.Row
    with conn:
        conn.execute('CREATE TABLE IF NOT EXISTS versions (url TEXT,version INTEGER,record_id TEXT,first_fetched_at TEXT,last_fetched_at TEXT,snapshot TEXT,PRIMARY KEY(url,version))')
        conn.execute('CREATE TABLE IF NOT EXISTS states (url TEXT PRIMARY KEY,last_attempt_at TEXT,last_success_at TEXT,status TEXT,error_type TEXT,attempts INTEGER,next_attempt_at TEXT,terminal INTEGER)')
        conn.execute('CREATE TABLE IF NOT EXISTS requests (id INTEGER PRIMARY KEY,url TEXT,attempted_at TEXT,completed_at TEXT,http_status INTEGER,status TEXT,error_type TEXT,attempt_number INTEGER,next_attempt_at TEXT)')
        conn.execute('CREATE TABLE IF NOT EXISTS gate (id INTEGER PRIMARY KEY,next_request_at TEXT,blocked_reason TEXT)')
        conn.execute('CREATE TABLE IF NOT EXISTS corrections (id INTEGER PRIMARY KEY,url TEXT,version INTEGER,parsed_at TEXT,snapshot TEXT)')
    return conn


def save(conn,row,parsed,when):
    old=conn.execute('SELECT * FROM versions WHERE url=? ORDER BY version DESC LIMIT 1',(row['url'],)).fetchone()
    if old and json.loads(old['snapshot'])['evidence_input_hash']==parsed['evidence_input_hash']:
        conn.execute('UPDATE versions SET last_fetched_at=? WHERE url=? AND version=?',(when,row['url'],old['version']))
        return 'duplicates'
    conn.execute('INSERT INTO versions VALUES (?,?,?,?,?,?)',(row['url'],old['version']+1 if old else 1,row['id'],old['first_fetched_at'] if old else when,when,encoded(parsed)))
    return 'revised' if old else 'inserted'


def read(path):
    target=db_path(path)
    if not target.exists():return {'versions':[],'effective_versions':[],'corrections':[],'states':[],'requests':[],'gate':None}
    conn=sqlite3.connect(target.as_uri()+'?mode=ro',uri=True);conn.row_factory=sqlite3.Row
    try:
        conn.execute('BEGIN')
        versions=[dict(r,snapshot=json.loads(r['snapshot'])) for r in conn.execute('SELECT * FROM versions ORDER BY url,version')]
        corrections=[dict(r,snapshot=json.loads(r['snapshot'])) for r in conn.execute('SELECT * FROM corrections ORDER BY id')] if conn.execute("SELECT 1 FROM sqlite_master WHERE name='corrections'").fetchone() else []
        latest={(r['url'],r['version']):r for r in corrections}
        return {'versions':versions,'corrections':corrections,
                'effective_versions':[dict(r,snapshot=latest[(r['url'],r['version'])]['snapshot']) if (r['url'],r['version']) in latest else r for r in versions],
                'reparses':[dict(r) for r in conn.execute('SELECT * FROM reparses ORDER BY id')] if conn.execute("SELECT 1 FROM sqlite_master WHERE name='reparses'").fetchone() else [],
                'states':[dict(r) for r in conn.execute('SELECT * FROM states')],
                'requests':[dict(r) for r in conn.execute('SELECT * FROM requests ORDER BY id')],
                'gate':next((dict(r) for r in conn.execute('SELECT * FROM gate')),None)}
    finally:conn.close()


def existing(path):
    conn=sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True);conn.row_factory=sqlite3.Row
    try:
        from .ecb_mpd import merge
        rows=merge(path,[dict(r) for r in conn.execute("SELECT id,title,url,source_code FROM news WHERE source_code='ECB' ORDER BY url DESC")])
        return sorted(rows,key=lambda r:r['url'],reverse=True)
    finally:conn.close()


def reparse_response(path,url,data):
    """Offline repair of a retained successful HTTP body; preserve request errors."""
    parsed=parse(data,url)
    if parsed['status']==UNSUPPORTED:raise ValueError('Unsupported cached response')
    rows=[r for r in existing(path) if r['url']==url]
    if len(rows)!=1:raise ValueError('Existing discovered URL required')
    with collector_lock(db_path(path)):
        c=connect(db_path(path))
        try:
            request=c.execute('SELECT * FROM requests WHERE url=? AND http_status=200 ORDER BY id DESC LIMIT 1',(url,)).fetchone()
            if not request:raise ValueError('Successful HTTP request audit required')
            with c:
                c.execute('CREATE TABLE IF NOT EXISTS reparses(id INTEGER PRIMARY KEY,request_id INTEGER,parsed_at TEXT,payload_hash TEXT,status TEXT)')
                change=save(c,rows[0],parsed,request['completed_at'])
                c.execute('INSERT INTO reparses(request_id,parsed_at,payload_hash,status) VALUES (?,?,?,?)',(request['id'],utc_now(),digest(data.decode('utf-8-sig')),parsed['status']))
                c.execute('UPDATE states SET last_success_at=?,status=?,error_type=NULL,terminal=0,attempts=0 WHERE url=?',(request['completed_at'],parsed['status'],url))
            return {'url':url,'request_count':0,'original_request_id':request['id'],'status':parsed['status'],'change':change,
                'warnings':parsed['warnings'],'evidence':parsed['evidence']}
        finally:c.close()


def plan(path,limit=1,when=None):
    if not 1<=limit<=5:raise ValueError('ECB limit must be 1..5')
    now=when or utc_now();stored=read(path);states={s['url']:s for s in stored['states']};gate=stored['gate'];pages=[];chosen=0
    conn=sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)
    restriction=None
    try:
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name='source_state'").fetchone() and 'http_status' in {r[1] for r in conn.execute('PRAGMA table_info(source_state)')}:
            row=conn.execute("SELECT http_status FROM source_state WHERE source_code='ECB'").fetchone()
            if row and row[0] in (401,403,429):restriction='existing_ecb_upstream_restriction'
    finally:conn.close()
    for row in existing(path):
        state=states.get(row['url']);reason=None
        if not supported(row):reason=UNSUPPORTED
        elif chosen>=limit:reason='limit'
        else:
            chosen+=1
            if restriction:reason=restriction
            elif gate and gate['blocked_reason']:reason=gate['blocked_reason']
            elif state and state['terminal']:reason=state['error_type'] or state['status']
            elif state and state['next_attempt_at'] and state['next_attempt_at']>now:reason='backoff'
        pages.append(dict(row,status=UNSUPPORTED if reason==UNSUPPORTED else 'READY' if not reason else 'SKIPPED',reason=reason))
    return {'mode':'PLAN','request_count':0,'planned_at':now,'pages':pages,'unsupported_count':sum(p['reason']==UNSUPPORTED for p in pages)}


def later(when,seconds):return (datetime.fromisoformat(when)+timedelta(seconds=seconds)).isoformat()


def refresh(path,limit=1,fetcher=None,clock=None,sleeper=None,max_requests=None):
    clock=clock or utc_now;sleeper=sleeper or time.sleep;fetcher=fetcher or fetch
    cap=limit*3 if max_requests is None else max_requests
    if not 1<=cap<=limit*3:raise ValueError('Invalid request budget')
    report={'started_at':clock(),'request_count':0,'success_count':0,'inserted':0,'duplicates':0,'revised':0,'skipped_count':0,'unsupported_count':0,'backoff_count':0,'failed_count':0,'warning_count':0,'results':[]}
    with collector_lock(db_path(path)):
        initial=plan(path,limit,clock());conn=connect(db_path(path))
        report['planned_count']=sum(r['status']=='READY' for r in initial['pages'])
        try:
            for row in initial['pages']:
                if row['status']!='READY':
                    report['unsupported_count']+=int(row['reason']==UNSUPPORTED);report['backoff_count']+=int(row['reason']=='backoff');report['skipped_count']+=1
                    report['results'].append({'url':row['url'],'status':row['reason'],'http_status':None});continue
                old=conn.execute('SELECT * FROM states WHERE url=?',(row['url'],)).fetchone();attempt=old['attempts'] if old else 0
                while True:
                    gate=conn.execute('SELECT * FROM gate WHERE id=1').fetchone()
                    if report['request_count']>=cap or (gate and gate['blocked_reason']):
                        report['skipped_count']+=1;report['results'].append({'url':row['url'],'status':'SKIPPED','reason':'request_budget_or_blocked'});break
                    state=conn.execute('SELECT * FROM states WHERE url=?',(row['url'],)).fetchone()
                    due=max(filter(None,[clock(),gate['next_request_at'] if gate else None,state['next_attempt_at'] if state else None]))
                    delay=(datetime.fromisoformat(due)-datetime.fromisoformat(clock())).total_seconds()
                    if delay>0:
                        if delay>60:report['backoff_count']+=1;report['skipped_count']+=1;break
                        sleeper(delay)
                        if clock()<due:report['backoff_count']+=1;break
                    attempt+=1;started=clock()
                    with conn:
                        rid=conn.execute("INSERT INTO requests(url,attempted_at,status,attempt_number) VALUES (?,?,'IN_PROGRESS',?)",(row['url'],started,attempt)).lastrowid
                        conn.execute('INSERT OR REPLACE INTO states VALUES (?,?,?,?,?,?,?,1)',(row['url'],started,old['last_success_at'] if old else None,'UNKNOWN_OUTCOME','interrupted',attempt,later(started,1800)))
                        conn.execute('INSERT OR REPLACE INTO gate VALUES (1,?,NULL)',(later(started,10),))
                    report['request_count']+=1;http=None;error=None;parsed=None
                    try:
                        data=fetcher(row['url']);http=200;parsed=parse(data,row['url'])
                    except HTTPError as exc:http=exc.code;error=classify(exc);exc.close()
                    except OSError as exc:error=classify(exc);http=error.http_status
                    except (ValueError,RecursionError):error=NetworkFailure('page_parse_error','parse',http)
                    finished=clock();stop=bool(http in (401,403,407,429) or http and 300<=http<400 or error and error.kind in ('certificate_chain_error','certificate_hostname_mismatch','certificate_invalid','blocked_by_upstream'))
                    retry=bool(error and error.kind in RETRYABLE and attempt<3 and not stop)
                    status=parsed['status'] if parsed else 'UNAVAILABLE';due=later(finished,30*2**(attempt-1) if retry else 1800)
                    item={'url':row['url'],'http_status':http,'status':status,'error_type':error.kind if error else None,'attempt_number':attempt,'next_attempt_at':due,'warnings':parsed['warnings'] if parsed else []}
                    with conn:
                        if parsed and status!=UNSUPPORTED:
                            change=save(conn,row,parsed,finished);report[change]+=1;report['success_count']+=1;report['warning_count']+=len(parsed['warnings']);item['change']=change
                            item['evidence_summary']={k:parsed['evidence'][k] for k in ('meeting_date','publication_date','rates','APP','PEPP','official_time','vote')}
                        elif status==UNSUPPORTED:report['unsupported_count']+=1
                        else:report['failed_count']+=1
                        conn.execute('UPDATE requests SET completed_at=?,http_status=?,status=?,error_type=?,next_attempt_at=? WHERE id=?',(finished,http,status,item['error_type'],due,rid))
                        conn.execute('INSERT OR REPLACE INTO states VALUES (?,?,?,?,?,?,?,?)',(row['url'],started,finished if parsed and status!=UNSUPPORTED else old['last_success_at'] if old else None,status,item['error_type'],0 if parsed else attempt,due,int(bool(error and not retry) or status==UNSUPPORTED)))
                        if stop:conn.execute('UPDATE gate SET blocked_reason=? WHERE id=1',(item['error_type'],))
                    report['results'].append(item)
                    if not retry:break
        finally:conn.close()
    report['completed_at']=clock();return report
