"""Opt-in ECB decision discovery; separate storage, no recurring collector."""
import json
import re
import sqlite3
import ssl
from datetime import datetime
from pathlib import Path
from urllib.parse import urljoin,urlsplit,urlunsplit
from urllib.request import Request,ProxyHandler,build_opener
from urllib.error import HTTPError
import xml.etree.ElementTree as ET

from . import ecb_evidence as evidence
from .list_pages import Tree
from .news import tls_context,NoRedirect,utc_now
from .ofac_evidence import clean,digest,encoded
from .ofac_transport import Handler,NetworkFailure,classify
from .runner import collector_lock

LIST_URL='https://www.ecb.europa.eu/press/govcdec/mopo/html/index.en.html'
MID_URL='https://mid.ecb.europa.eu/rss/mid.xml'
MID_DOC_URL='https://www.ecb.europa.eu/press/html/mid.en.html'
SOURCE_CODE='ECB_MPD'

def snippet_url(url):
    return bool(re.fullmatch(r'https://www\.ecb\.europa\.eu/press/govcdec/mopo/\d{4}/html/index_include\.en\.html',url))


def canonical(url):
    p=urlsplit(url)
    return urlunsplit((p.scheme,p.netloc,re.sub('/+','/',p.path),p.query,p.fragment))


def db_path(path):
    p=Path(path).resolve();return p.with_name(p.stem+'.ecb-mpd.sqlite3')


def date(value):
    for fmt in ('%d %B %Y','%Y-%m-%d'):
        try:return datetime.strptime(clean(value),fmt).date().isoformat()
        except (ValueError,TypeError):pass
    return None


def parse_list(data,listing_url=LIST_URL):
    if len(data)>evidence.MAX_BYTES:raise ValueError('Response too large')
    tree=Tree();tree.feed(('<dl>'+data.decode('utf-8-sig')+'</dl>') if snippet_url(listing_url) else data.decode('utf-8-sig'))
    containers=[]
    for node in tree.root.walk():
        if node.tag=='dl':
            day=None
            for child in node.children:
                if isinstance(child,str):continue
                if child.tag=='dt':day=date(child.text())
                elif child.tag=='dd':containers.append((child,day))
    if not containers:
        lazy=[n for n in tree.root.walk() if n.tag=='dl' and n.attrs.get('id')=='lazyload-container' and n.attrs.get('data-snippets')]
        if len(lazy)==1:
            snippets=[urljoin(LIST_URL,s) for s in lazy[0].attrs['data-snippets'].split(',')]
            return {'status':'PARTIAL','records':[],'discovered_count':0,'excluded_count':0,'duplicates':0,
                'warnings':['official_list_requires_additional_snippet_request'],
                'snippet_urls':[s for s in snippets if re.fullmatch(r'https://www\.ecb\.europa\.eu/press/govcdec/mopo/\d{4}/html/index_include\.en\.html',s)]}
        raise ValueError('Unrecognized decision list structure')
    records={};excluded=0;duplicates=0;warnings=[]
    for node,day in containers:
        for link in node.walk():
            if link.tag!='a' or not link.attrs.get('href'):continue
            title=clean(link.text());url=urljoin(LIST_URL,link.attrs['href'])
            if title!=evidence.TITLE or not evidence.valid_url(url):
                excluded+=1;continue
            url=canonical(url)
            if url in records:duplicates+=1;continue
            if day is None:warnings.append('publication_date_missing:'+url)
            records[url]={'id':'ECB_MPD:'+digest(url),'title':title,'url':url,'source_code':SOURCE_CODE,
                'source_name':'European Central Bank','country_region':'EURO_AREA','category':'central_bank',
                'publication_date':day,'published_at':None,'published_at_raw':None,
                'source_feed_url':LIST_URL,'discovery_url':LIST_URL,'listing_fragment_url':listing_url}
    if not records:warnings.append('no_eligible_english_decisions')
    return {'status':'PARTIAL' if warnings else 'PARSED','records':sorted(records.values(),key=lambda r:(r['publication_date'] or '',r['url']),reverse=True),
        'discovered_count':len(records),'excluded_count':excluded,'duplicates':duplicates,'warnings':sorted(set(warnings))}


def inspect_mid(data):
    """Diagnostic only: no verified category contract, never ingest MID items."""
    root=ET.fromstring(data)
    items=root.findall('.//item')
    recognized=sum(item.findtext('category')==evidence.TITLE and
        item.findtext('title')==evidence.TITLE and evidence.valid_url(item.findtext('link')) for item in items)
    return {'status':'UNSUPPORTED','received_count':len(items),'explicit_category_matches':recognized,
        'inserted':0,'reason':'official_category_contract_not_verified','warnings':['MID_not_enabled_as_discovery_or_evidence']}


def connect(path):
    path.parent.mkdir(parents=True,exist_ok=True)
    c=sqlite3.connect(str(path));c.row_factory=sqlite3.Row
    with c:
        c.execute('CREATE TABLE IF NOT EXISTS records(url TEXT PRIMARY KEY,id TEXT UNIQUE,snapshot TEXT,first_seen_at TEXT,last_seen_at TEXT)')
        c.execute('CREATE TABLE IF NOT EXISTS requests(id INTEGER PRIMARY KEY,url TEXT,attempted_at TEXT,http_status INTEGER,status TEXT,error_type TEXT,next_attempt_at TEXT,payload BLOB,report TEXT)')
    return c


def read(path):
    target=db_path(path)
    if not target.exists():return []
    c=sqlite3.connect(target.as_uri()+'?mode=ro',uri=True);c.row_factory=sqlite3.Row
    try:return [dict(json.loads(r['snapshot']),first_seen_at=r['first_seen_at'],last_seen_at=r['last_seen_at'],fetched_at=r['first_seen_at']) for r in c.execute('SELECT * FROM records ORDER BY url')]
    finally:c.close()


def merge(path,rows):
    """Keep original records and attach discovery provenance in memory only."""
    by_url={canonical(r['url']):r for r in rows if r.get('source_code') in ('ECB','ECB_MPD')}
    for item in read(path):
        key=canonical(item['url'])
        if key in by_url:
            by_url[key]['ecb_discovery_reference']={'url':LIST_URL,'source_code':SOURCE_CODE,'publication_date':item['publication_date'],
                'listing_fragment_url':item.get('listing_fragment_url')}
        else:
            row=dict(item,input_table='ecb_mpd',evidence_type='official evidence',references=[],record_status='active')
            rows.append(row);by_url[key]=row
    return rows


def fetch(url):
    if url not in (LIST_URL,MID_URL) and not snippet_url(url):raise ValueError('Unapproved discovery URL')
    context=tls_context()
    if not context.check_hostname or context.verify_mode!=ssl.CERT_REQUIRED:raise ValueError('Verified TLS required')
    opener=build_opener(ProxyHandler(),NoRedirect(),Handler(context=context))
    request=Request(url,headers={'User-Agent':'GlobalMarketIntelligence/1.0 official-evidence','Accept':'text/html,application/rss+xml,application/xml'})
    with opener.open(request,timeout=30) as response:
        if response.geturl()!=url:raise NetworkFailure('blocked_by_upstream','http')
        if response.status!=200:raise NetworkFailure('http_error','http',response.status)
        try:data=response.read(evidence.MAX_BYTES+1)
        except OSError as error:raise classify(error,'read') from None
    if len(data)>evidence.MAX_BYTES:raise ValueError('Response too large')
    return data


def current_snippet(path,when):
    target=db_path(path)
    if not target.exists():raise ValueError('Read official index first')
    c=sqlite3.connect(target.as_uri()+'?mode=ro',uri=True)
    try:row=c.execute('SELECT payload FROM requests WHERE url=? AND http_status=200 ORDER BY id DESC LIMIT 1',(LIST_URL,)).fetchone()
    finally:c.close()
    if not row:raise ValueError('Cached official index required')
    urls=parse_list(row[0]).get('snippet_urls',[])
    matching=[u for u in urls if '/'+when[:4]+'/' in u]
    if len(matching)!=1:raise ValueError('Current year snippet unavailable')
    return matching[0]


def plan(path,limit=3,current_year=False):
    if not 1<=limit<=3:raise ValueError('Discovery limit must be 1..3')
    return {'mode':'PLAN','request_count':0,'list_url':current_snippet(path,utc_now()) if current_year else LIST_URL,'limit':limit,
        'cached_records':len(read(path)),'note':'Plan cannot know new remote records without a request; no pagination or detail requests.',
        'mid_status':'UNSUPPORTED'}


def discover(path,limit=3,mid=False,fetcher=None,clock=None,current_year=False):
    plan(path,limit);clock=clock or utc_now;url=MID_URL if mid else current_snippet(path,clock()) if current_year else LIST_URL
    report={'url':url,'request_count':0,'http_status':None,'inserted':0,'duplicates':0,'warnings':[]}
    with collector_lock(db_path(path)):
        c=connect(db_path(path))
        try:
            previous=c.execute('SELECT * FROM requests WHERE url=? ORDER BY id DESC LIMIT 1',(url,)).fetchone()
            if previous and previous['next_attempt_at']>clock():
                return dict(report,status='BACKOFF',next_attempt_at=previous['next_attempt_at'])
            latest=c.execute('SELECT attempted_at FROM requests ORDER BY id DESC LIMIT 1').fetchone()
            if latest and evidence.later(latest[0],10)>clock():
                return dict(report,status='BACKOFF',next_attempt_at=evidence.later(latest[0],10))
            blocked=c.execute("SELECT 1 FROM requests WHERE http_status IN (401,403,429) OR error_type IN ('certificate_invalid','certificate_chain_error','certificate_hostname_mismatch','blocked_by_upstream')").fetchone()
            if blocked:return dict(report,status='BLOCKED_BY_UPSTREAM')
            when=clock();due=evidence.later(when,1800)
            with c:rid=c.execute("INSERT INTO requests(url,attempted_at,status,next_attempt_at) VALUES (?,?,'UNKNOWN_OUTCOME',?)",(url,when,due)).lastrowid
            report.update(request_count=1,attempted_at=when)
            data=None;error=None
            try:
                data=(fetcher or fetch)(url);report['http_status']=200
                parsed=inspect_mid(data) if mid else parse_list(data,url)
                report.update({k:v for k,v in parsed.items() if k!='records'})
                if not mid:
                    report['selected_count']=min(limit,len(parsed['records']))
                    with c:
                        for row in parsed['records'][:limit]:
                            old=c.execute('SELECT * FROM records WHERE url=?',(row['url'],)).fetchone()
                            report['duplicates']+=int(old is not None);report['inserted']+=int(old is None)
                            c.execute('INSERT OR REPLACE INTO records VALUES (?,?,?,?,?)',(row['url'],row['id'],encoded(row),old['first_seen_at'] if old else when,when))
            except HTTPError as exc:
                report['http_status']=exc.code;error=classify(exc);exc.close()
            except OSError as exc:error=classify(exc)
            except (ValueError,ET.ParseError,UnicodeError):error=NetworkFailure('page_parse_error','parse')
            if error:report.update(status='UNAVAILABLE',error_type=error.kind)
            report['next_attempt_at']=due
            with c:c.execute('UPDATE requests SET http_status=?,status=?,error_type=?,payload=?,report=? WHERE id=?',
                (report['http_status'],report['status'],error.kind if error else None,data,encoded(report),rid))
            return report
        finally:c.close()
