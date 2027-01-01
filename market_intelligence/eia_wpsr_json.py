"""Cached-index-only WPSR JSON transport. Signed redirect URLs live in memory only."""
from contextlib import closing
import json
import ssl
import sqlite3
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit,urljoin
from urllib.request import Request,ProxyHandler,build_opener,HTTPRedirectHandler
from . import eia_wpsr as w
from .news import tls_context,utc_now
from .ofac_transport import Handler,classify
from .list_pages import Tree
from .runner import collector_lock

DATA_URL='https://ir.eia.gov/wpsr/psw00.json'
REDIRECTS=(301,302,303,307,308)
TERMINAL=('certificate_invalid','certificate_chain_error','certificate_hostname_mismatch','redirect_rejected')

def redirect_target(url):
    p=urlsplit(url)
    if (p.scheme!='https' or p.netloc!='ir.eia.gov' or not p.path.startswith('/secure/wpsr/')
        or '..' in p.path or '%' in p.path or '\\' in p.path or p.fragment):
        raise w.ParseError('redirect_rejected')
    return url

def cached_index(path):
    target=w.db_path(path)
    if not target.exists():raise w.ParseError('cached_index_required')
    with closing(sqlite3.connect(target.as_uri()+'?mode=ro',uri=True)) as c, c:
        row=c.execute('SELECT id,payload,content_type FROM requests WHERE url=? AND http_status=200 ORDER BY id DESC LIMIT 1',(w.INDEX,)).fetchone()
    if not row or not row[1] or row[2].split(';')[0]!='text/html':raise w.ParseError('cached_index_required')
    tree=Tree();tree.feed(row[1].decode('utf-8-sig'))
    if w.TITLE not in tree.root.text() or not any(n.tag=='a' and urljoin(w.INDEX,n.attrs.get('href',''))==DATA_URL for n in tree.root.walk()):
        raise w.ParseError('json_link_not_in_cached_index')
    return row[0]

def plan(path):
    return {'mode':'PLAN','request_count':0,'index_requests':0,'cached_index_request_id':cached_index(path),
        'data_url':DATA_URL,'max_http_exchanges':3,'max_redirects':2,'openai_requests':0}

class AuditedRedirect(HTTPRedirectHandler):
    def redirect_request(self,req,fp,code,msg,headers,newurl):
        # Returning None lets urllib raise HTTPError with original headers/fp;
        # it performs no follow-up request. Location remains memory-only.
        return None

def exchange(url):
    if url!=DATA_URL:redirect_target(url)
    ctx=tls_context()
    if ctx.verify_mode!=ssl.CERT_REQUIRED or not ctx.check_hostname:raise w.ParseError('tls_required')
    opener=build_opener(ProxyHandler(),AuditedRedirect(),Handler(context=ctx))
    request=Request(url,headers={'User-Agent':'GlobalMarketIntelligence/1.0 official-evidence','Accept':'application/json'})
    try:response=opener.open(request,timeout=25)
    except HTTPError as error:
        try:return error.code,error.headers.get('Content-Type','').split(';')[0],None,error.headers.get('Location') if error.code in REDIRECTS else None
        finally:
            if error.fp is not None:error.close()
    with response:
        status=response.status
        if response.geturl()!=url:raise w.ParseError('redirect_rejected')
        if status in REDIRECTS:return status,response.headers.get_content_type(),None,response.headers.get('Location')
        try:data=response.read(w.MAX_BYTES+1) if status==200 else None
        except OSError as error:raise classify(error,'read') from None
        return status,response.headers.get_content_type(),data,None

def correction_table(c):
    with c:c.execute('CREATE TABLE IF NOT EXISTS parser_corrections(id INTEGER PRIMARY KEY,request_id INTEGER,parser_version TEXT,created_at TEXT,status TEXT,report TEXT,UNIQUE(request_id,parser_version))')

def parse_saved(data,mime):
    if len(data)>w.MAX_BYTES:raise w.ParseError('file_too_large')
    if mime.split(';')[0].strip().lower() not in ('application/json','text/json'):raise w.ParseError('invalid_content_type')
    from decimal import Decimal
    def pairs(items):
        result={}
        for k,v in items:
            if k in result:raise w.ParseError('duplicate_json_key')
            result[k]=v
        return result
    def invalid_number(value):raise w.ParseError('invalid_numeric')
    doc=json.loads(data.decode('utf-8-sig'),parse_float=Decimal,parse_int=Decimal,parse_constant=invalid_number,object_pairs_hook=pairs)
    if not isinstance(doc,dict):raise w.ParseError('unrecognized_json_layout')
    meta=doc.get('metadata',{})
    if not isinstance(meta,dict):raise w.ParseError('unrecognized_json_layout')
    if 'release_name' not in meta:
        # Legacy TEST ONLY contract retained for offline regression, not assumed official.
        return w.parse(data,mime,DATA_URL)
    if (meta.get('source')!='U.S. Energy Information Administration' or meta.get('release_name')!=w.TITLE
        or meta.get('data_description')!='Commercial Crude Oil Stocks (Excluding SPR)' or meta.get('periodicity')!='Weekly'):
        raise w.ParseError('unconfirmed_series_semantics')
    dataset=doc.get('data')
    if not isinstance(dataset,dict):raise w.ParseError('unrecognized_json_layout')
    series=dataset.get('U.S.')
    if not isinstance(series,dict) or series.get('sourcekey')!='WCESTUS1' or series.get('description')!='U.S. Weekly Crude Oil Ending Stocks Excluding SPR (thousand barrels)':
        raise w.ParseError('unconfirmed_series_semantics')
    if series.get('units')!='thousand barrels':raise w.ParseError('unit_unconfirmed')
    rows=series.get('time_series')
    if not isinstance(rows,list) or not rows or len(rows)>w.MAX_ROWS:raise w.ParseError('table_limits')
    started=time.monotonic();by_date={}
    for entry in rows:
        if time.monotonic()-started>2:raise w.ParseError('parse_timeout')
        if not isinstance(entry,dict) or len(entry)>w.MAX_FIELDS or 'date' not in entry:raise w.ParseError('unrecognized_series_entry')
        date=w.day(entry['date'])
        if date in by_date:raise w.ParseError('ambiguous_series_date')
        by_date[date]=entry
    week=max(by_date)
    period=meta.get('time_period') or {}
    if not isinstance(period,dict):raise w.ParseError('invalid_date')
    if period.get('end_date') and w.day(period['end_date'])!=week:raise w.ParseError('data_week_mismatch')
    # Select by exact calendar date, never by array position or nearest missing week.
    previous=(w.datetime.fromisoformat(week)-w.timedelta(days=7)).date().isoformat()
    publication=w.day(meta['release_date']) if meta.get('release_date') else None
    raw_time=meta.get('release_time')
    if raw_time is not None and (not isinstance(raw_time,str) or len(raw_time)>w.MAX_CELL):raise w.ParseError('invalid_release_time')
    timing=w.release_time(publication,raw_time)
    warnings=['official_change_unavailable','historical_rows_not_ingested','regional_series_not_ingested']
    if publication is None:warnings.append('publication_date_unknown')
    if timing['utc'] is None:warnings.append('publication_timezone_unconfirmed')
    table=meta['data_description'];unit=series['units']
    def cell(role,date):
        entry=by_date.get(date);number=entry.get('value') if entry else None
        flag=entry.get('suppression_flag') if entry else None
        if flag is not None and (not isinstance(flag,str) or len(flag)>w.MAX_CELL):raise w.ParseError('invalid_suppression_flag')
        raw=str(number) if isinstance(number,Decimal) else number
        if raw is not None and not isinstance(raw,str):raise w.ParseError('invalid_numeric')
        normalized=None
        if flag is None and raw is not None:normalized=w.numeric(raw)['value']
        if normalized is None:warnings.append(role.lower()+':missing_or_suppressed_value')
        return {'raw':raw,'value':normalized,'missing':normalized is None,'suppression_flag':flag,'revision_marker':None,
            'column':'value' if entry else None,'role':role,'unit':unit,'table':table,'table_label_source':'metadata.data_description',
            'row':'U.S.','row_description':series['description'],'sourcekey':series['sourcekey'],
            'url':DATA_URL,'data_week':date,'json_location':'data.U.S..time_series[date='+date+'].value' if entry else None}
    current=cell('Current',week);prior=cell('Previous',previous)
    change=dict(current,raw=None,value=None,missing=True,column=None,role='Change',json_location=None,suppression_flag=None)
    check={'recomputed':str(Decimal(current['value'])-Decimal(prior['value'])) if current['value'] is not None and prior['value'] is not None else None,
        'matches_official':None,'unit':unit,'basis':'current_minus_previous_only; official change absent'}
    missing=sorted(set(w.FIELDS)-{'commercial_crude_oil'})
    warnings.extend('field_unavailable:'+name for name in missing)
    return {'parser_version':'wpsr-psw00-series-v1','data_week':week,'previous_week':previous,'publication_date':publication,
        'official_time':timing,'official_page':w.INDEX,'data_url':DATA_URL,'fields':{'commercial_crude_oil':{
            'official_name':series['description'],'cells':{'Current':current,'Previous':prior,'Change':change},'recomputation_check':check}},
        'missing_fields':missing,'warnings':sorted(set(warnings)),'parse_status':'PARTIAL','selected_periods':2,
        'available_national_periods':len(rows),'omitted_national_periods':len(rows)-int(week in by_date)-int(previous in by_date)}


def refresh(path,fetcher=None,clock=utc_now,sleeper=time.sleep):
    index_id=cached_index(path)
    report={'request_count':0,'index_requests':0,'redirect_count':0,'results':[],'status':'UNAVAILABLE',
        'inserted':0,'duplicate':0,'revision':0,'openai_requests':0,'cached_index_request_id':index_id}
    with collector_lock(w.db_path(path)):
        c=w.connect(w.db_path(path))
        try:
            previous=c.execute('SELECT * FROM requests WHERE url=? ORDER BY id DESC LIMIT 1',(DATA_URL,)).fetchone()
            if previous and (previous['http_status'] in (403,429) or previous['error_type'] in TERMINAL):return dict(report,status='BLOCKED_BY_UPSTREAM')
            if previous and previous['next_attempt_at']>clock():return dict(report,status='BACKOFF',next_attempt_at=previous['next_attempt_at'])
            url=DATA_URL
            for number in range(1,4):
                if number>1:sleeper(10)
                when=clock();due=w.later(when,1800);http=None;mime=None;data=None;error=None;location=None;parsed=None
                # Stable URL only, never persist transient signed URL or Location.
                with c:rid=c.execute("INSERT INTO requests(url,attempted_at,status,next_attempt_at) VALUES (?,?,'UNKNOWN_OUTCOME',?)",(DATA_URL,when,due)).lastrowid
                report['request_count']+=1
                try:
                    http,mime,data,location=(fetcher or exchange)(url)
                    if http==200:
                        with c:c.execute('UPDATE requests SET payload=?,content_type=?,bytes=?,sha256=?,http_status=?,completed_at=? WHERE id=?',
                            (data,mime,len(data),w.sha(data),http,clock(),rid))
                        if len(data)>w.MAX_BYTES:raise w.ParseError('file_too_large')
                        parsed=parse_saved(data,mime)
                        parsed.update(fetched_at=when,file_content_type=mime,file_bytes=len(data),file_sha256=w.sha(data))
                        report[w.store(c,parsed,rid,data,when)]+=1
                        report['status']=parsed['parse_status']
                    elif http in REDIRECTS:
                        report['redirect_count']+=1
                        if report['redirect_count']>2 or number==3 or not location:raise w.ParseError('redirect_rejected')
                        location=redirect_target(urljoin(url,location))
                    else:raise w.ParseError('http_error')
                except (OSError,ValueError,RecursionError) as exc:
                    if isinstance(exc,w.ParseError):error=str(exc)
                    elif isinstance(exc,(ValueError,RecursionError)):error='parse_error'
                    else:
                        failure=classify(exc);error=failure.kind;http=failure.http_status
                        if hasattr(exc,'close'):exc.close()
                except Exception:
                    # Never expose exception text, which could contain signed URLs.
                    error='client_error'
                status='FAILED' if error else 'REDIRECT' if http in REDIRECTS else parsed['parse_status'] if parsed else 'UNAVAILABLE'
                result={'request_id':rid,'exchange_number':number,'url':DATA_URL,'host':'ir.eia.gov',
                    'path_class':'initial' if number==1 else 'secure_redirect','clean_path':urlsplit(url).path,'attempted_at':when,'http_status':http,
                    'status':status,'error_type':error,'content_type':mime,'bytes':len(data) if data is not None else None,
                    'sha256':w.sha(data) if data is not None else None,'next_attempt_at':due}
                if parsed:result['evidence']=parsed
                with c:c.execute('UPDATE requests SET completed_at=?,http_status=?,status=?,error_type=?,content_type=?,bytes=?,sha256=?,payload=?,report=? WHERE id=?',
                    (clock(),http,status,error,mime,result['bytes'],result['sha256'],data,w.encoded(result),rid))
                report['results'].append(result)
                if error or http==200:break
                url=location
            return report
        finally:c.close()

def reparse(path,request_id,clock=utc_now):
    """Append a parser correction; do not rewrite original request or snapshot."""
    with collector_lock(w.db_path(path)):
        c=w.connect(w.db_path(path))
        try:
            row=c.execute('SELECT * FROM requests WHERE id=? AND url=? AND http_status=200',(request_id,DATA_URL)).fetchone()
            if not row or row['payload'] is None:raise w.ParseError('retained_json_required')
            correction_table(c)
            parsed=parse_saved(row['payload'],row['content_type'])
            existing=c.execute('SELECT report FROM parser_corrections WHERE request_id=? AND parser_version=?',(request_id,parsed['parser_version'])).fetchone()
            if existing:return json.loads(existing[0])
            parsed.update(fetched_at=row['completed_at'],file_content_type=row['content_type'],file_bytes=row['bytes'],file_sha256=row['sha256'])
            outcome=w.store(c,parsed,request_id,row['payload'],row['attempted_at'])
            report={'storage_outcome':outcome,'request_id':request_id,'request_count':0,'parser_version':parsed['parser_version'],'status':parsed['parse_status'],
                'created_at':clock(),'evidence':parsed,'payload_sha256':row['sha256'],'kind':'parser_correction_not_official_revision'}
            with c:c.execute('INSERT OR IGNORE INTO parser_corrections(request_id,parser_version,created_at,status,report) VALUES (?,?,?,?,?)',
                (request_id,parsed['parser_version'],report['created_at'],report['status'],w.encoded(report)))
            return report
        finally:c.close()
