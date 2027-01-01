"""Finite WPSR evidence, independent storage; no API keys, AI or PDF downloads."""
import csv
import hashlib
import io
import json
import re
import sqlite3
import ssl
import time
from datetime import datetime,timedelta,timezone
from decimal import Decimal,InvalidOperation
from pathlib import Path
from urllib.parse import urlsplit,urlunsplit,urljoin
from urllib.request import Request,ProxyHandler,build_opener
from .news import tls_context,NoRedirect,utc_now
from .ofac_transport import Handler,classify
from .runner import collector_lock
from .list_pages import Tree

INDEX='https://www.eia.gov/petroleum/supply/weekly/'
SCHEDULE=INDEX+'schedule.php'
TITLE='Weekly Petroleum Status Report'
MAX_BYTES=2*1024*1024
MAX_ROWS=10000
MAX_FIELDS=40
MAX_CELL=4096
VERSION='wpsr-v1'
FIELDS={
 'commercial_crude_oil':('Crude Oil (Excluding SPR)','million barrels'),
 'spr':('Strategic Petroleum Reserve','million barrels'),
 'gasoline':('Total Motor Gasoline','million barrels'),
 'distillate':('Distillate Fuel Oil','million barrels'),
 'production':('U.S. Crude Oil Production','thousand barrels per day'),
 'refinery_inputs':('Refinery Inputs of Crude Oil','thousand barrels per day'),
 'refinery_utilization':('Refinery Utilization','percent'),
 'imports':('Crude Oil Imports','thousand barrels per day'),
 'exports':('Crude Oil Exports','thousand barrels per day'),
 'net_imports':('Crude Oil Net Imports','thousand barrels per day'),
 'product_supplied':('Total Products Supplied','thousand barrels per day')}

class ParseError(ValueError):pass

def encoded(x):return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'))
def sha(data):return hashlib.sha256(data).hexdigest()
def later(t,seconds):return (datetime.fromisoformat(t)+timedelta(seconds=seconds)).isoformat()
def canonical(url):
    p=urlsplit(url)
    if p.scheme!='https' or not ((p.netloc=='www.eia.gov' and p.path.startswith('/petroleum/supply/weekly/')) or (p.netloc=='ir.eia.gov' and p.path=='/wpsr/psw00.json')) or '..' in p.path or '%' in p.path:
        raise ParseError('non_official_url')
    return urlunsplit((p.scheme,p.netloc,p.path,'',''))
def db_path(path):
    p=Path(path).resolve();target=p.with_name(p.stem+'.eia-wpsr.sqlite3')
    if target.exists() and p.exists() and target.samefile(p):raise ValueError('Independent database required')
    return target

def day(raw):
    for fmt in ('%Y-%m-%d','%B %d, %Y','%m/%d/%Y'):
        try:return datetime.strptime(raw.strip(),fmt).date().isoformat()
        except (ValueError,AttributeError):pass
    raise ParseError('invalid_date')

def release_time(date_,raw):
    result={'raw':raw or None,'timezone':None,'local':None,'utc':None}
    if not date_ or not raw:return result
    m=re.fullmatch(r'(\d{1,2}):(\d{2})\s*(a\.m\.|p\.m\.|AM|PM)\s*(EST|EDT|ET)',raw)
    if not m:return result
    from zoneinfo import ZoneInfo
    hour=int(m[1]);minute=int(m[2])
    if not 1<=hour<=12 or minute>59:raise ParseError('invalid_release_time')
    local=datetime.fromisoformat(date_).replace(hour=hour%12+(12 if m[3] in ('p.m.','PM') else 0),minute=minute,tzinfo=ZoneInfo('America/New_York'))
    if m[4]!='ET' and local.tzname()!=m[4]:raise ParseError('timezone_mismatch')
    return dict(raw=raw,timezone='America/New_York',local=local.isoformat(),utc=local.astimezone(timezone.utc).isoformat())

def numeric(raw):
    if not isinstance(raw,str) or len(raw)>MAX_CELL:raise ParseError('invalid_numeric')
    value=raw.strip();mark=None
    if value in ('','NA','N/A','--'):return {'raw':raw,'value':None,'missing':True,'revision_marker':None}
    if value.endswith(('R','r')):value=value[:-1].rstrip();mark='R'
    if not re.fullmatch(r'[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?',value):raise ParseError('invalid_numeric')
    number=Decimal(value.replace(',',''))
    if abs(number)>Decimal('1e12'):raise ParseError('numeric_out_of_range')
    return {'raw':raw,'value':str(number),'missing':False,'revision_marker':mark}

def parse_index(data,content_type):
    if content_type.split(';')[0].lower()!='text/html':raise ParseError('invalid_content_type')
    if len(data)>MAX_BYTES:raise ParseError('file_too_large')
    tree=Tree();tree.feed(data.decode('utf-8-sig'))
    if TITLE not in tree.root.text():raise ParseError('not_wpsr')
    links=set()
    for node in tree.root.walk():
        if node.tag!='a':continue
        url=urljoin(INDEX,node.attrs.get('href',''))
        if not re.search(r'\.(csv|json)(?:\?|$)',url,re.I):continue
        try:stable=canonical(url)
        except ParseError:continue
        # Current root files only: dated archives/subdirectories are never followed.
        if '/' not in stable[len(INDEX):]:links.add(stable)
    if not links:raise ParseError('machine_readable_links_unconfirmed')
    return sorted(links,key=lambda u:(not u.endswith('psw01.csv'),u))[:3]

def parse(data,content_type,url):
    stable=canonical(url)
    if len(data)>MAX_BYTES:raise ParseError('file_too_large')
    started=time.monotonic();mime=content_type.split(';')[0].strip().lower()
    text=data.decode('utf-8-sig')
    # Strict metadata/column contract; never infer meanings from column position.
    if mime in ('application/json','text/json') and stable.endswith('.json'):
        def pairs(items):
            result={}
            for k,v in items:
                if k in result:raise ParseError('duplicate_json_key')
                result[k]=v
            return result
        doc=json.loads(text,object_pairs_hook=pairs)
        if not isinstance(doc,dict):raise ParseError('unrecognized_json_layout')
        rows=doc.get('rows');meta=doc.get('metadata',{})
    elif mime in ('text/csv','application/csv','application/vnd.ms-excel') and stable.endswith('.csv'):
        table=list(csv.reader(io.StringIO(text),strict=True))
        if len(table)>MAX_ROWS or any(len(r)>MAX_FIELDS or any(len(v)>MAX_CELL for v in r) for r in table):raise ParseError('table_limits')
        meta={};position=0
        for r in table:
            if r and r[0]=='Table':break
            if len(r)==2:
                if r[0] in meta:raise ParseError('duplicate_metadata')
                meta[r[0]]=r[1]
            position+=1
        if position>=len(table):raise ParseError('unrecognized_csv_layout')
        header=table[position]
        if header!=['Table','Row','Unit','Current','Previous','Change']:raise ParseError('unrecognized_columns')
        if any(len(r)!=len(header) for r in table[position+1:] if r):raise ParseError('row_width')
        rows=[dict(zip(header,r)) for r in table[position+1:] if r]
    else:raise ParseError('invalid_content_type')
    if not isinstance(meta,dict) or meta.get('Report')!=TITLE:raise ParseError('not_wpsr')
    if not isinstance(rows,list) or len(rows)>MAX_ROWS:raise ParseError('table_limits')
    week=day(meta.get('Week Ending'));publication=day(meta['Release Date']) if meta.get('Release Date') else None
    timing=release_time(publication,meta.get('Release Time'))
    values={};warnings=[]
    if not publication:warnings.append('publication_date_unknown')
    if not timing['utc']:warnings.append('publication_time_unknown')
    for row in rows:
        if time.monotonic()-started>2:raise ParseError('parse_timeout')
        if not isinstance(row,dict) or set(row)!={'Table','Row','Unit','Current','Previous','Change'}:raise ParseError('unrecognized_columns')
        if any(not isinstance(v,str) or len(v)>MAX_CELL for v in row.values()):raise ParseError('table_limits')
        match=next((k for k,(label,unit) in FIELDS.items() if row['Row']==label),None)
        if not match:continue
        if match in values:raise ParseError('ambiguous_field')
        if row['Unit']!=FIELDS[match][1] or not row['Table']:raise ParseError('unit_or_table_unconfirmed')
        cells={k:dict(numeric(row[k]),column=k,unit=row['Unit'],table=row['Table'],row=row['Row'],url=stable) for k in ('Current','Previous','Change')}
        check=None
        if all(cells[k]['value'] is not None for k in cells):
            calculated=Decimal(cells['Current']['value'])-Decimal(cells['Previous']['value'])
            check={'recomputed':str(calculated),'matches_official':calculated==Decimal(cells['Change']['value'])}
            if not check['matches_official']:warnings.append(match+':change_mismatch')
        if any(c['missing'] for c in cells.values()):warnings.append(match+':missing_value')
        values[match]={'official_name':row['Row'],'cells':cells,'recomputation_check':check}
    if not values:raise ParseError('no_supported_fields')
    missing=sorted(set(FIELDS)-set(values));warnings.extend('field_unavailable:'+k for k in missing)
    return {'data_week':week,'publication_date':publication,'official_time':timing,'fields':values,'missing_fields':missing,
        'warnings':warnings,'parse_status':'PARTIAL' if warnings else 'PARSED','official_page':INDEX,'data_url':stable,'parser_version':VERSION}

def connect(path):
    path.parent.mkdir(parents=True,exist_ok=True);c=sqlite3.connect(str(path));c.row_factory=sqlite3.Row
    with c:
        c.execute('CREATE TABLE IF NOT EXISTS requests(id INTEGER PRIMARY KEY,url TEXT,attempted_at TEXT,completed_at TEXT,http_status INTEGER,status TEXT,error_type TEXT,next_attempt_at TEXT,content_type TEXT,bytes INTEGER,sha256 TEXT,payload BLOB,report TEXT)')
        c.execute('CREATE TABLE IF NOT EXISTS versions(id INTEGER PRIMARY KEY,identity TEXT,version INTEGER,request_id INTEGER,first_seen_at TEXT,fetched_at TEXT,sha256 TEXT,snapshot TEXT,UNIQUE(identity,version))')
    return c

def read(path):
    target=db_path(path)
    if not target.exists():return {'requests':[],'versions':[]}
    c=sqlite3.connect(target.as_uri()+'?mode=ro',uri=True);c.row_factory=sqlite3.Row
    try:
        requests=[{k:r[k] for k in r.keys() if k!='payload'} for r in c.execute('SELECT * FROM requests ORDER BY id')]
        versions=[dict(r,snapshot=json.loads(r['snapshot'])) for r in c.execute('SELECT * FROM versions ORDER BY id')]
        corrections=[json.loads(r[0]) for r in c.execute('SELECT report FROM parser_corrections ORDER BY id')] if c.execute("SELECT 1 FROM sqlite_master WHERE name='parser_corrections'").fetchone() else []
        diagnostics=[json.loads(r[0]) for r in c.execute('SELECT report FROM request_diagnostics ORDER BY id')] if c.execute("SELECT 1 FROM sqlite_master WHERE name='request_diagnostics'").fetchone() else []
        return {'requests':requests,'versions':versions,'parser_corrections':corrections,'request_diagnostics':diagnostics}
    finally:c.close()

def plan(path):
    return {'mode':'PLAN','request_count':0,'index':INDEX,'schedule_reference':SCHEDULE,'schedule_requested':False,
        'max_requests':4,'max_index_requests':1,'max_data_requests':3,'cached_versions':len(read(path)['versions']),
        'note':'Latest root CSV/JSON links only; unknown remote format stops the run. No PDF or history.'}

def fetch(url):
    canonical(url)
    context=tls_context()
    if not context.check_hostname or context.verify_mode!=ssl.CERT_REQUIRED:raise ParseError('tls_required')
    opener=build_opener(ProxyHandler(),NoRedirect(),Handler(context=context))
    request=Request(url,headers={'User-Agent':'GlobalMarketIntelligence/1.0 official-evidence','Accept':'text/html,text/csv,application/json'})
    with opener.open(request,timeout=25) as response:
        if response.geturl()!=url:raise ParseError('redirect_blocked')
        content_type=response.headers.get_content_type()
        try:data=response.read(MAX_BYTES+1)
        except OSError as error:raise classify(error,'read') from None
        return data,content_type,response.status

def store(c,parsed,rid,data,when):
    identity=sha(encoded([parsed['data_week'],sorted({v['cells']['Current']['table'] for v in parsed['fields'].values()}),parsed['data_url']]).encode())
    previous=c.execute('SELECT * FROM versions WHERE identity=? ORDER BY version DESC LIMIT 1',(identity,)).fetchone()
    if previous and previous['sha256']==sha(data):return 'duplicate'
    with c:c.execute('INSERT INTO versions(identity,version,request_id,first_seen_at,fetched_at,sha256,snapshot) VALUES (?,?,?,?,?,?,?)',
        (identity,previous['version']+1 if previous else 1,rid,previous['first_seen_at'] if previous else when,when,sha(data),encoded(parsed)))
    return 'revision' if previous else 'inserted'

def refresh(path,fetcher=None,clock=utc_now,sleeper=time.sleep):
    report={'request_count':0,'index_requests':0,'data_requests':0,'inserted':0,'duplicate':0,'revision':0,'results':[],'status':'COMPLETED','openai_requests':0}
    target=db_path(path)
    with collector_lock(target):
        c=connect(target)
        try:
            last=c.execute('SELECT * FROM requests ORDER BY id DESC LIMIT 1').fetchone()
            blocked=c.execute("SELECT 1 FROM requests WHERE http_status IN (403,429) OR error_type IN ('certificate_invalid','certificate_chain_error','certificate_hostname_mismatch','redirect_blocked')").fetchone()
            if blocked:return dict(report,status='BLOCKED_BY_UPSTREAM')
            if last and last['next_attempt_at']>clock():return dict(report,status='BACKOFF',next_attempt_at=last['next_attempt_at'])
            urls=[INDEX];week=None
            while urls and report['request_count']<4:
                url=urls.pop(0)
                if report['request_count']:sleeper(10)
                when=clock();failures=c.execute("SELECT COUNT(*) FROM requests WHERE status IN ('FAILED','UNKNOWN_OUTCOME') AND url=? AND id>COALESCE((SELECT MAX(id) FROM requests WHERE url=? AND status NOT IN ('FAILED','UNKNOWN_OUTCOME')),0)",(url,url)).fetchone()[0];due=later(when,min(86400,1800*(2**min(failures,6))));data=None;mime=None;http=None;error=None;parsed=None
                with c:rid=c.execute("INSERT INTO requests(url,attempted_at,status,next_attempt_at) VALUES (?,?,'UNKNOWN_OUTCOME',?)",(url,when,due)).lastrowid
                report['request_count']+=1;report['index_requests' if url==INDEX else 'data_requests']+=1
                try:
                    data,mime,http=(fetcher or fetch)(url)
                    if http!=200:raise ParseError('http_error')
                    if len(data)>MAX_BYTES:raise ParseError('file_too_large')
                    # Persist before parsing; crashes retain bytes and UNKNOWN_OUTCOME.
                    with c:c.execute('UPDATE requests SET payload=?,content_type=?,bytes=?,sha256=?,http_status=? WHERE id=?',(data,mime,len(data),sha(data),http,rid))
                    if url==INDEX:urls=parse_index(data,mime)
                    else:
                        parsed=parse(data,mime,url)
                        if week and parsed['data_week']!=week:raise ParseError('mixed_data_weeks')
                        parsed.update(fetched_at=when,file_content_type=mime,file_bytes=len(data),file_sha256=sha(data))
                        week=parsed['data_week'];outcome=store(c,parsed,rid,data,when);report[outcome]+=1
                except (OSError,ValueError,RecursionError,csv.Error) as exc:
                    if isinstance(exc,ParseError):error=str(exc)
                    elif isinstance(exc,(ValueError,RecursionError,csv.Error)):error='parse_error'
                    else:
                        classified=classify(exc);error=classified.kind;http=classified.http_status
                        if hasattr(exc,'close'):exc.close()
                    report['status']='UNAVAILABLE';urls=[]
                result={'url':url,'http_status':http,'status':'FAILED' if error else parsed['parse_status'] if parsed else 'DISCOVERED','error_type':error,
                    'attempted_at':when,'next_attempt_at':due,'content_type':mime,'bytes':len(data) if data is not None else None,'sha256':sha(data) if data is not None else None}
                if parsed:result['evidence']=parsed
                with c:c.execute('UPDATE requests SET completed_at=?,http_status=?,status=?,error_type=?,content_type=?,bytes=?,sha256=?,payload=?,report=? WHERE id=?',
                    (clock(),http,result['status'],error,mime,result['bytes'],result['sha256'],data,encoded(result),rid))
                report['results'].append(result)
            return report
        finally:c.close()
