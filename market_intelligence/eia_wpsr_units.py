"""Finite Table 9 retry and explicitly discovered PDF unit evidence; no AI."""
from contextlib import closing
import copy
import json
import re
import sqlite3
import ssl
import time
from urllib.parse import urlsplit, urljoin
from urllib.request import Request, ProxyHandler, build_opener
from urllib.error import HTTPError
from . import eia_wpsr as w, eia_wpsr_json as j, eia_wpsr_tables as t, boj_pdf
from .list_pages import Tree
from .news import utc_now, tls_context
from .ofac_transport import Handler, classify
from .runner import collector_lock

PDFS = ('https://www.eia.gov/petroleum/supply/weekly/pdf/table1.pdf',
        'https://www.eia.gov/petroleum/supply/weekly/pdf/table9.pdf')
URLS = (t.URLS[1],) + PDFS
MAX_BYTES = 5 * 1024 * 1024
VERSION = 'wpsr-pdf-units-v1'


def plan(path, clock=utc_now):
    target = w.db_path(path)
    with closing(sqlite3.connect(target.as_uri()+'?mode=ro', uri=True)) as c, c:
        row = c.execute('SELECT id,payload FROM requests WHERE url=? AND http_status=200 ORDER BY id DESC LIMIT 1', (w.INDEX,)).fetchone()
        if not row: raise w.ParseError('cached_index_required')
        tree = Tree(); tree.feed(row[1].decode('utf-8-sig'))
        if w.TITLE not in tree.root.text(): raise w.ParseError('cached_index_required')
        links = {urljoin(w.INDEX,n.attrs.get('href','')) for n in tree.root.walk() if n.tag=='a'}
        files = []
        for url in URLS:
            last = c.execute('SELECT status,next_attempt_at,http_status,error_type FROM requests WHERE url=? ORDER BY id DESC LIMIT 1',(url,)).fetchone()
            retained = c.execute('SELECT id FROM requests WHERE url=? AND http_status=200 AND payload IS NOT NULL ORDER BY id DESC LIMIT 1',(url,)).fetchone()
            status = 'READY'
            if url not in links: status = 'NOT_DISCOVERED_ACTIVE_LINK'
            elif retained: status = 'RETAINED_NO_DOWNLOAD'
            elif last and (last[2] in (403,429) or last[3] in j.TERMINAL): status = 'BLOCKED_BY_UPSTREAM'
            elif last and last[1] and last[1] > clock(): status = 'BACKOFF'
            files.append({'url':url,'status':status,'next_attempt_at':last[1] if last else None,
                          'retained_request_id':retained[0] if retained else None})
    return {'request_count':0,'index_requests':0,'openai_requests':0,'cached_index_request_id':row[0],
            'max_http_exchanges':5,'files':files}


def redirect_target(url, stable):
    if stable == t.URLS[1]: return j.redirect_target(url)
    p = urlsplit(url)
    if stable not in PDFS or p.scheme!='https' or p.netloc!='www.eia.gov' or not p.path.startswith('/petroleum/supply/weekly/pdf/') or '..' in p.path or '%' in p.path or '\\' in p.path or p.fragment:
        raise w.ParseError('redirect_rejected')
    return url


def exchange(url, stable):
    if stable not in URLS: raise w.ParseError('unapproved_url')
    if url != stable: redirect_target(url,stable)
    ctx = tls_context()
    if ctx.verify_mode!=ssl.CERT_REQUIRED or not ctx.check_hostname: raise w.ParseError('tls_required')
    opener = build_opener(ProxyHandler(), j.AuditedRedirect(), Handler(context=ctx))
    request = Request(url,headers={'User-Agent':'GlobalMarketIntelligence/1.0 official-evidence','Accept':'application/pdf' if stable in PDFS else 'text/csv'})
    try: response = opener.open(request,timeout=25)
    except HTTPError as error:
        try: return error.code,error.headers.get('Content-Type','').split(';')[0],None,error.headers.get('Location') if error.code in j.REDIRECTS else None
        finally:
            if error.fp is not None: error.close()
    with response:
        if response.geturl()!=url: raise w.ParseError('redirect_rejected')
        limit = MAX_BYTES if stable in PDFS else w.MAX_BYTES
        try: data = response.read(limit+1) if response.status==200 else None
        except OSError as error: raise classify(error,'read') from None
        return response.status,response.headers.get_content_type(),data,None


def parse_pdf(data, mime, url):
    if url not in PDFS: raise w.ParseError('unapproved_pdf_url')
    # Existing isolated, bounded pypdf text worker does not execute embedded content.
    pages = boj_pdf.extract(data,mime)
    return parse_unit_pages(pages,url,w.sha(data))


def parse_unit_pages(pages, url, digest):
    if url not in PDFS: raise w.ParseError('unapproved_pdf_url')
    if not pages or len(pages)>10: raise w.ParseError('page_limit_exceeded')
    number = 1 if url==PDFS[0] else 9
    title = 'U.S. Petroleum Balance Sheet' if number==1 else 'U.S. and PAD District Weekly Estimates'
    expected = 'Table '+str(number)+'. '+title
    if not any(' '.join(line.split())==expected for line in pages[0].splitlines()):
        raise w.ParseError('table_title_unconfirmed')
    # Unit evidence must be one explicit isolated heading, not inherited across blocks.
    headings = {'Petroleum Stocks':'stocks','Petroleum Supply':'supply',
                'Refinery Inputs':'refinery_inputs','Operable Utilization':'refinery_utilization'}
    result = {}; weeks = set()
    for page, text in enumerate(pages,1):
        for line in text.splitlines():
            clean = ' '.join(line.split())
            m = re.fullmatch(r'Week Ending (\d{4}-\d{2}-\d{2})',clean)
            if m: weeks.add(w.day(m[1]))
            for heading, block in headings.items():
                for unit in sorted(t.UNITS):
                    if clean.casefold() == (heading+' ('+unit+')').casefold():
                        if block in result: raise w.ParseError('ambiguous_unit_heading')
                        result[block] = dict(unit=unit,unit_evidence_url=url,unit_evidence_page=page,
                                             unit_evidence_quote=line,pdf_sha256=digest,table_number=number)
    if len(weeks)>1: raise w.ParseError('mixed_data_weeks')
    return {'parser_version':VERSION,'table_number':number,'table_name':title,'url':url,'pdf_sha256':digest,
            'page_count':len(pages),'data_week':next(iter(weeks)) if weeks else None,'units':result,
            'parse_status':'PARSED' if result and weeks else 'PARTIAL',
            'warnings':([] if result else ['unit_unconfirmed'])+([] if weeks else ['pdf_data_week_unknown'])}


def refresh(path, fetcher=None, clock=utc_now, sleeper=time.sleep):
    report = dict(request_count=0,index_requests=0,openai_requests=0,results=[],skipped=[],status='PARTIAL')
    with collector_lock(w.db_path(path)):
        planned = plan(path,clock)
        # Table 9 backoff stops the whole run, as explicitly requested.
        first = planned['files'][0]
        if first['status']=='BACKOFF': return dict(report,status='BACKOFF',next_attempt_at=first['next_attempt_at'])
        c = w.connect(w.db_path(path))
        try:
            for file in planned['files']:
                stable = file['url']
                if file['status']!='READY':
                    report['skipped'].append(file)
                    if file['status']=='BLOCKED_BY_UPSTREAM': return dict(report,status='BLOCKED_BY_UPSTREAM')
                    continue
                url = stable; redirects = 0
                while report['request_count']<5:
                    if report['request_count']: sleeper(10)
                    start=clock(); due=w.later(start,1800); http=mime=data=error=parsed=location=finish=None
                    with c: rid=c.execute("INSERT INTO requests(url,attempted_at,status,next_attempt_at) VALUES (?,?,'UNKNOWN_OUTCOME',?)",(stable,start,due)).lastrowid
                    report['request_count']+=1
                    try:
                        http,mime,data,location=(fetcher or exchange)(url,stable); finish=clock()
                        if http==200:
                            with c:c.execute('UPDATE requests SET http_status=?,content_type=?,payload=?,bytes=?,sha256=?,completed_at=? WHERE id=?',(http,mime,data,len(data),w.sha(data),finish,rid))
                            parsed=parse_pdf(data,mime,stable) if stable in PDFS else t.parse_saved(data,mime,stable)
                        elif http in j.REDIRECTS:
                            redirects+=1
                            if redirects>2 or report['request_count']==5 or not location: raise w.ParseError('redirect_rejected')
                            location=redirect_target(urljoin(url,location),stable)
                        else: raise w.ParseError('http_error')
                    except boj_pdf.PDFError as exc: error=exc.kind
                    except w.ParseError as exc: error=str(exc)
                    except OSError as exc:
                        failure=classify(exc);error=failure.kind;http=failure.http_status
                    except Exception: error='parse_or_client_error'
                    result=dict(request_id=rid,url=stable,clean_path=urlsplit(url).path,host=urlsplit(url).hostname,
                                attempted_at=start,fetch_completed_at=finish,completed_at=clock(),http_status=http,
                                content_type=mime,bytes=len(data) if data is not None else None,sha256=w.sha(data) if data is not None else None,
                                page_count=parsed.get('page_count') if parsed else None,redirect_number=redirects,
                                status='FAILED' if error else 'REDIRECT' if http in j.REDIRECTS else parsed['parse_status'],error_type=error,next_attempt_at=due)
                    if parsed: result['evidence']=parsed
                    with c:c.execute('UPDATE requests SET completed_at=?,http_status=?,status=?,error_type=?,content_type=?,report=? WHERE id=?',
                                     (result['completed_at'],http,result['status'],error,mime,w.encoded(result),rid))
                    report['results'].append(result)
                    if http in (403,429) or error in j.TERMINAL: return report
                    if error or http==200: break
                    url=location
            return report
        finally:c.close()


def bind_units(csv, pdf):
    result=copy.deepcopy(csv)
    if csv['table_number']!=pdf['table_number']: raise w.ParseError('unit_table_mismatch')
    if not pdf.get('data_week') or pdf['data_week']!=csv['data_week']: raise w.ParseError('mixed_data_weeks')
    groups={'commercial_crude_oil':'stocks','spr':'stocks','gasoline':'stocks','distillate':'stocks',
            'production':'supply','imports':'supply','exports':'supply','net_imports':'supply','product_supplied':'supply',
            'refinery_inputs':'supply' if csv['table_number']==1 else 'refinery_inputs','refinery_utilization':'refinery_utilization'}
    promoted=[]
    for key, field in list(result.get('unconfirmed_fields',{}).items()):
        unit=pdf['units'].get(groups.get(key))
        if not unit: continue
        allowed={'stocks':{'million barrels','thousand barrels'},'supply':{'thousand barrels per day'},
                 'refinery_inputs':{'thousand barrels per day'},'refinery_utilization':{'percent'}}
        if unit['unit'] not in allowed[groups[key]]:raise w.ParseError('unit_block_mismatch')
        if unit['unit_evidence_url']!=PDFS[0 if csv['table_number']==1 else 1] or not (1<=unit['unit_evidence_page']<=pdf['page_count']) or not unit['unit_evidence_quote'] or unit['pdf_sha256']!=pdf['pdf_sha256']:
            raise w.ParseError('unit_citation_invalid')
        for cell in field['cells'].values():
            cell.update(unit);cell['csv_sha256']=csv['file_sha256']
        field['measurement_verified']=True;field['recomputation_check']['unit']=unit['unit']
        result['fields'][key]=field;del result['unconfirmed_fields'][key];promoted.append(key)
    result['warnings']=[v for v in result['warnings'] if not any(v in (key+':unit_unconfirmed','field_unavailable:'+key) for key in promoted)]
    result['missing_fields']=sorted(set(w.FIELDS)-set(result['fields']))
    result['parser_version']=VERSION
    result['unit_document']=pdf
    result['parse_status']='PARTIAL' if result['warnings'] else 'PARSED'
    return result


def correct_units(path,csv_request_id,pdf_request_id,clock=utc_now):
    """Append a new evidence version even when CSV bytes are unchanged; never revision."""
    with collector_lock(w.db_path(path)):
        c=w.connect(w.db_path(path))
        try:
            csv=c.execute('SELECT * FROM requests WHERE id=? AND http_status=200',(csv_request_id,)).fetchone()
            pdf=c.execute('SELECT * FROM requests WHERE id=? AND http_status=200',(pdf_request_id,)).fetchone()
            if not csv or not pdf or csv['url'] not in t.URLS or pdf['url'] not in PDFS: raise w.ParseError('retained_files_required')
            parsed=t.parse_saved(csv['payload'],csv['content_type'],csv['url'])
            t.annotate(parsed,path,csv['completed_at'],csv['content_type'],csv['payload'])
            document=parse_pdf(pdf['payload'],pdf['content_type'],pdf['url'])
            enhanced=bind_units(parsed,document)
            if len(enhanced['fields'])<=len(parsed['fields']): raise w.ParseError('no_confirmed_units')
            key=VERSION+':'+w.sha(w.encoded([csv['sha256'],pdf['sha256'],enhanced]).encode())
            j.correction_table(c)
            prior=c.execute('SELECT report FROM parser_corrections WHERE request_id=? AND parser_version=?',(csv_request_id,key)).fetchone()
            if prior:return json.loads(prior[0])
            identity=w.sha(w.encoded([enhanced['data_week'],enhanced['table_number'],enhanced['data_url']]).encode())
            old=c.execute('SELECT * FROM versions WHERE identity=? ORDER BY version DESC LIMIT 1',(identity,)).fetchone()
            report=dict(request_count=0,status=enhanced['parse_status'],kind='parser_correction_not_official_revision',
                        csv_request_id=csv_request_id,pdf_request_id=pdf_request_id,evidence=enhanced,created_at=clock(),official_revision=0)
            with c:
                c.execute('INSERT INTO versions(identity,version,request_id,first_seen_at,fetched_at,sha256,snapshot) VALUES (?,?,?,?,?,?,?)',
                          (identity,old['version']+1 if old else 1,csv_request_id,old['first_seen_at'] if old else csv['attempted_at'],csv['completed_at'],csv['sha256'],w.encoded(enhanced)))
                c.execute('INSERT INTO parser_corrections(request_id,parser_version,created_at,status,report) VALUES (?,?,?,?,?)',
                          (csv_request_id,key,report['created_at'],report['status'],w.encoded(report)))
            return report
        finally:c.close()
