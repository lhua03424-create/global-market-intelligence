"""Fixed-report, explicitly initiated article identity checks. Never fact verification."""
import hashlib
import html
import json
import re
import sqlite3
import time
import unicodedata
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from difflib import SequenceMatcher
from html.parser import HTMLParser
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlsplit, urlunsplit
from urllib.request import Request, build_opener, ProxyHandler, HTTPSHandler

from .discovery import BLOCKED
from .news import NoRedirect, tls_context
from .runner import _os_collector_lock

DATA_DIR = Path(__file__).resolve().parent.parent / 'data'
REPORT_ID = '6d8381bf57d9bb5cb34cf3d3c300a202fb59e33c94638aba214e750fd454a046'
REPORT_SHA = 'b824312b89d88a487278da18bc2e759622324d9820d5678a8efa61dca1138e40'
VERSION = 'article-identity-v1'
# Closed scope, not a general public-suffix heuristic. No PSL downloads.
DOMAINS = ('bristolpost.co.uk', 'wtop.com', 'bordermail.com.au', 'fox5atlanta.com')
MAX_BYTES = 2 * 1024 * 1024
TITLE_THRESHOLD = .88
NOTICE = '原文读取和标题相符仅帮助确认页面身份；单一媒体不构成独立交叉核实，事件仍未核实。'


def now(): return datetime.now(timezone.utc).isoformat()
def encoded(x): return json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
def digest(x): return hashlib.sha256(encoded(x).encode('utf-8')).hexdigest()
def db_path(): return DATA_DIR / 'news.article-evidence.sqlite3'


def clean_url(url):
    try:
        p=urlsplit(url)
        if p.scheme not in ('http','https') or not p.hostname or p.username or p.password or p.port not in (None,80,443):return None
        return urlunsplit((p.scheme,p.hostname.lower(),p.path or '/','',''))
    except (ValueError,TypeError):return None


def safe_text(value, limit=1000):
    text=' '.join(str(value).split())[:limit]
    text=re.sub(r'https?://[^\s<>"\x27]+',lambda m:clean_url(m.group()) or '[URL_REDACTED]',text)
    text=re.sub(r'[\w.%+-]+@[\w.-]+\.[A-Za-z]{2,}','[EMAIL_REDACTED]',text)
    text=re.sub(r'\bsk-[A-Za-z0-9_-]{12,}','[SECRET_REDACTED]',text)
    return text


def domain(url):
    host=urlsplit(clean_url(url) or '').hostname or ''
    return next((d for d in DOMAINS if host==d or host.endswith('.'+d)),None)


def blocked(url):
    host=urlsplit(clean_url(url) or '').hostname or ''
    return any(host==d or host.endswith('.'+d) for d in BLOCKED)


def restricted_path(url):
    return bool(re.search(r'/(?:login|signin|sign-in|subscribe|subscription|captcha|challenge|cdn-cgi)(?:/|$)',urlsplit(url).path,re.I))


def redirect_target(current, location, initial):
    target=urljoin(current,location)
    p=urlsplit(target)
    if not clean_url(target) or p.fragment or blocked(target) or domain(target)!=domain(initial) or not domain(target):
        raise ValueError('redirect_domain_rejected')
    if p.scheme!='https':raise ValueError('redirect_protocol_rejected')
    if restricted_path(target):raise ValueError('access_gate_redirect')
    return target  # Query is transient in memory; clean_url is used for every audit.


def plan():
    from .report_builder import offline_guard
    with offline_guard():
        body=(DATA_DIR/'gdelt-precise-validation/report.json').read_bytes()
        if hashlib.sha256(body).hexdigest()!=REPORT_SHA:raise ValueError('fixed_report_hash_mismatch')
        report=json.loads(body)
        if report['metadata']['report_id']!=REPORT_ID:raise ValueError('fixed_report_identity_mismatch')
        rows=[]
        for e in report['events']:
            if e['bucket']!='gdelt_recent':continue
            links=sorted({r['url'] for r in e['references'] if 'GDELT 2.0 GKG' in r['source_names']})
            if len(links)!=1:raise ValueError('ambiguous_original_url')
            url=links[0]
            if clean_url(url)!=url:raise ValueError('fixed_url_requires_sanitization')
            rows.append(dict(candidate_id=e['candidate_id'],title=e['title'],url=url,
                gdelt_publication_utc=e['publication']['gdelt_precise_publication_utc'],
                media_domain=urlsplit(url).hostname,registered_domain=domain(url),
                evidence_status=e['evidence_status'],blocked_domain=blocked(url),
                source_kind='discovery',verification_status='unverified'))
        if len(rows)!=5 or len({r['candidate_id'] for r in rows})!=5:raise ValueError('fixed_scope_count_mismatch')
        return {'report_id':REPORT_ID,'rule_version':VERSION,'rows':rows,'count':5,
                'domains':len({r['registered_domain'] for r in rows}), 'network_requests':0,'openai_requests':0}


def page_time(raw):
    value={'raw':safe_text(raw,100) if raw is not None else None,'utc':None,'status':'MISSING'}
    if raw is None:return value
    if not isinstance(raw,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?(?:Z|[+-]\d{2}:\d{2})?',raw):
        value['status']='INVALID';return value
    try:dt=datetime.fromisoformat(raw.replace('Z','+00:00'))
    except ValueError:value['status']='INVALID';return value
    if dt.tzinfo is None:value['status']='TIMEZONE_UNKNOWN';return value
    value.update(status='EXPLICIT_OFFSET',utc=dt.astimezone(timezone.utc).isoformat());return value


class Page(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack=[];self.title=[];self.meta=[];self.canonical=[];self.language=None
        self.scripts=[];self.script=None;self.paragraph=None;self.paragraphs=[];self.visible=[]
        self.nodes=0;self.started=time.monotonic();self.warnings=[];self.challenge=False
    def handle_starttag(self,tag,attrs):
        self.nodes+=1
        if self.nodes>50000 or time.monotonic()-self.started>3:raise ValueError('html_parse_budget')
        a=dict(attrs);line,col=self.getpos();loc='html:'+str(line)+':'+str(col)
        if len(self.stack)>128:raise ValueError('html_depth_limit')
        if tag not in ('meta','link','br','hr','img','input','source','wbr','area','base','embed','param','track','col'):self.stack.append(tag)
        if tag=='html':self.language=safe_text(a.get('lang',''),80) or None
        if tag=='meta' and (a.get('property') or a.get('name')) in ('og:title','article:published_time'):
            self.meta.append({'field':a.get('property') or a['name'],'value':safe_text(a.get('content','')),'location':loc})
        if tag=='link' and 'canonical' in a.get('rel','').lower().split():self.canonical.append({'value':a.get('href','')[:4000],'location':loc})
        if tag=='script' and a.get('type','').lower()=='application/ld+json':self.script={'text':'','location':loc}
        if tag=='p':self.paragraph={'text':'','location':loc,'scope':'article_or_main' if any(t in self.stack for t in ('article','main')) else 'body_heuristic'}
        if any(x in str(a.get('id','')).lower() for x in ('cf-chl','challenge-form','px-captcha')):self.challenge=True
    def handle_startendtag(self,tag,attrs):self.handle_starttag(tag,attrs);self.handle_endtag(tag)
    def handle_endtag(self,tag):
        if tag=='script' and self.script is not None:self.scripts.append(self.script);self.script=None
        if tag=='p' and self.paragraph is not None:
            text=' '.join(self.paragraph['text'].split())
            if len(text)>=40:self.paragraphs.append({'text':text,'location':self.paragraph['location'],'scope':self.paragraph['scope']})
            self.paragraph=None
        if tag in self.stack:self.stack=self.stack[:len(self.stack)-1-self.stack[::-1].index(tag)]
    def handle_data(self,text):
        if self.script is not None:
            if len(self.script['text'])+len(text)>128*1024:raise ValueError('jsonld_size_limit')
            self.script['text']+=text
        if 'title' in self.stack:self.title.append(text)
        if not any(t in self.stack for t in ('script','style','nav','header','footer','aside','noscript')):
            self.visible.append(text[:4000])
            if self.paragraph is not None:self.paragraph['text']+=text[:4000]


def no_duplicate_keys(pairs):
    result={}
    for key,value in pairs:
        if key in result:raise ValueError('duplicate_jsonld_key')
        result[key]=value
    return result


def articles(scripts):
    found=[];warnings=[];nodes=0
    def walk(value,path,depth=0):
        nonlocal nodes
        nodes+=1
        if depth>20 or nodes>5000:raise ValueError('jsonld_structure_limit')
        if isinstance(value,dict):
            types=value.get('@type',[]);types=[types] if isinstance(types,str) else types
            if isinstance(types,list) and any(t in ('NewsArticle','Article','https://schema.org/NewsArticle','https://schema.org/Article') for t in types):found.append((value,path))
            for key,v in value.items():walk(v,path+'.'+key,depth+1)
        elif isinstance(value,list):
            for i,v in enumerate(value):walk(v,path+'['+str(i)+']',depth+1)
    for index,script in enumerate(scripts[:20]):
        try:walk(json.loads(script['text'],object_pairs_hook=no_duplicate_keys),script['location']+'/jsonld['+str(index)+']')
        except (ValueError,RecursionError):warnings.append('jsonld_invalid_or_excessive')
    return found[:20],warnings


def identity(value):
    if isinstance(value,str):return {'name':safe_text(value,200),'url':None}
    if isinstance(value,dict):return {'name':safe_text(value.get('name',''),200) or None,'url':clean_url(value.get('url'))}
    if isinstance(value,list):return [identity(v) for v in value[:10]]
    return None


def normalized(title):return ' '.join(re.findall(r'\w+',unicodedata.normalize('NFKC',title or '').casefold()))
def equivalent_url(a,b):
    if not clean_url(a) or not clean_url(b):return False
    pa,pb=urlsplit(clean_url(a)),urlsplit(clean_url(b))
    return pa.hostname.removeprefix('www.')==pb.hostname.removeprefix('www.') and pa.path.rstrip('/')==pb.path.rstrip('/')


def parse_page(body, final_url, row):
    page=Page();page.feed(body.decode('utf-8',errors='replace'));page.close()
    parsed,warnings=articles(page.scripts)
    if '\ufffd' in body.decode('utf-8',errors='replace'):warnings.append('utf8_replacement_characters')
    scoped=[p for p in page.paragraphs if p['scope']=='article_or_main']
    if scoped:page.paragraphs=scoped
    fields={'html_title':{'value':safe_text(''.join(page.title)),'location':'html/title'},
            'canonical':[{'value':clean_url(urljoin(final_url,x['value'])),'location':x['location']} for x in page.canonical[:10]],
            'meta':page.meta[:20],'language':{'value':page.language,'location':'html/@lang'},'jsonld':[]}
    paywall=False
    for value,loc in parsed:
        paywall |= value.get('isAccessibleForFree') in (False,'False','false')
        entry={'location':loc}
        for key in ('headline','datePublished','dateModified'):
            entry[key]={'value':safe_text(value[key]) if isinstance(value.get(key),str) else None,'location':loc+'.'+key}
        for key in ('publisher','author'):entry[key]={'value':identity(value.get(key)),'location':loc+'.'+key}
        fields['jsonld'].append(entry)
    visible=' '.join(page.visible).lower()
    paywall |= page.challenge or bool(re.search(r'\b(subscribe to (?:continue|read|unlock)|sign in to (?:continue|read)|verify (?:you are|that you are) human|checking your browser|enable javascript and cookies)\b',visible))
    sufficient=len(page.paragraphs)>=2 and sum(len(p['text']) for p in page.paragraphs)>=300
    if not sufficient and ('enable javascript' in visible or page.scripts):paywall=True
    titles=[x['headline']['value'] for x in fields['jsonld'] if x['headline']['value']]
    titles += [x['value'] for x in fields['meta'] if x['field']=='og:title' and x['value']]
    titles += [fields['html_title']['value']] if fields['html_title']['value'] else []
    ratios=[round(SequenceMatcher(None,normalized(row['title']),normalized(t),autojunk=False).ratio(),6) for t in titles]
    title_match=bool(ratios) and max(ratios)>=TITLE_THRESHOLD
    canonical_match=None if not fields['canonical'] else all(equivalent_url(x['value'],row['url']) for x in fields['canonical'])
    times=[]
    for x in fields['meta']:
        if x['field']=='article:published_time':times.append(dict(page_time(x['value']),location=x['location']))
    for x in fields['jsonld']:
        if x['datePublished']['value']:times.append(dict(page_time(x['datePublished']['value']),location=x['datePublished']['location']))
    utcs=sorted({t['utc'] for t in times if t['utc']})
    page_utc=utcs[0] if len(utcs)==1 else None
    if len(utcs)>1:warnings.append('conflicting_page_publication_times')
    delta=(datetime.fromisoformat(page_utc)-datetime.fromisoformat(row['gdelt_publication_utc'])).total_seconds() if page_utc else None
    publishers=[x['publisher']['value'] for x in fields['jsonld'] if isinstance(x['publisher']['value'],dict) and x['publisher']['value'].get('url')]
    media_match=None if not publishers else all(domain(p['url'])==domain(final_url) for p in publishers)
    mismatch=bool(titles) and not title_match or canonical_match is False or media_match is False or delta not in (None,0) or len(utcs)>1
    state='PAYWALL_OR_SCRIPT_ONLY' if paywall else 'SOURCE_OPENED_METADATA_MISMATCH' if mismatch else 'SOURCE_OPENED_CONTENT_INSUFFICIENT' if not sufficient or not titles else 'SOURCE_OPENED_METADATA_MATCH'
    unknown=[]
    if not page_utc:unknown.append('page_publication_missing_ambiguous_or_without_timezone')
    if canonical_match is None:unknown.append('canonical_not_provided')
    if media_match is None:unknown.append('publisher_identity_not_verifiable_from_explicit_url')
    if not sufficient:unknown.append('body_text_insufficient')
    excerpts=[] if paywall else [{'text':safe_text(p['text'],240),'location':p['location']} for p in page.paragraphs[:3]]
    return dict(status=state,parse_status='PARSED' if not warnings else 'PARTIAL',metadata=fields,
        title_similarity=max(ratios,default=None),title_threshold=TITLE_THRESHOLD,title_match=title_match,
        canonical_match=canonical_match,media_identity_match=media_match,page_publication_times=times,
        page_publication_utc=page_utc,gdelt_publication_utc=row['gdelt_publication_utc'],time_difference_seconds=delta,
        paragraph_count=len(page.paragraphs),paragraph_scope='article_or_main' if scoped else 'body_heuristic',body_sufficient=sufficient,excerpts=excerpts,
        excerpts_truncated=len(page.paragraphs)>len(excerpts),warnings=warnings,unknown_information=unknown)


def schema(c):
    c.executescript('''CREATE TABLE IF NOT EXISTS attempts (
        attempt_id TEXT PRIMARY KEY, report_id TEXT NOT NULL, candidate_id TEXT NOT NULL,
        url TEXT NOT NULL, started_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS request_events (id INTEGER PRIMARY KEY, attempt_id TEXT NOT NULL,
        phase TEXT NOT NULL, occurred_at TEXT NOT NULL, snapshot TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS results (attempt_id TEXT PRIMARY KEY, completed_at TEXT NOT NULL,
        snapshot TEXT NOT NULL);''')


def view(root=None):
    path=(root or DATA_DIR)/'news.article-evidence.sqlite3'
    if not path.exists():return {'status':'MISSING','rows':[],'http_exchanges':0}
    try:
        with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as c:
            c.execute('PRAGMA query_only=ON')
            if c.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('invalid_database')
            rows=[]
            for aid,rid,cid,url,started,snapshot in c.execute('SELECT a.*,r.snapshot FROM attempts a LEFT JOIN results r USING(attempt_id) ORDER BY a.started_at,a.attempt_id LIMIT 20'):
                if snapshot is not None and len(snapshot)>256*1024:raise ValueError('oversized_evidence')
                value=json.loads(snapshot) if snapshot else dict(status='UNKNOWN_OUTCOME',candidate_id=cid,url=url,started_at=started,parse_status='NOT_COMPLETED')
                if not isinstance(value,dict) or value.get('candidate_id')!=cid or value.get('url')!=url:raise ValueError('invalid_evidence_identity')
                value.update(source_kind='discovery',verification_status='unverified',report_id=rid)
                rows.append(value)
            count=c.execute("SELECT count(*) FROM request_events WHERE phase='START'").fetchone()[0]
            return {'status':'AVAILABLE','rows':rows,'http_exchanges':count}
    except (sqlite3.Error,ValueError,OSError,TypeError):return {'status':'UNAVAILABLE','error':'article_evidence_read_failed','rows':[],'http_exchanges':None}


def exchange(url):
    # No cookie jar, authentication, script engine, redirects or retry adapter.
    opener=build_opener(ProxyHandler(),NoRedirect(),HTTPSHandler(context=tls_context()))
    try:response=opener.open(Request(url,headers={'User-Agent':'GlobalMarketIntelligence/1.0 metadata validation','Accept':'text/html'}),timeout=20)
    except HTTPError as e:response=e
    with response:
        code=response.code;headers=response.headers
        outcome={'http_status':code,'final_url':response.geturl(),'content_type':safe_text(headers.get('Content-Type','').split(';')[0].strip().lower(),120),
                 'location':headers.get('Location'),'bytes':0,'sha256':None,'body':b''}
        if code!=200:return outcome
        if headers.get('Content-Disposition') or outcome['content_type'] not in ('text/html','application/xhtml+xml'):
            outcome['error']='unsupported_content_type_or_download';return outcome
        if headers.get('Content-Encoding','identity').lower() not in ('','identity'):
            outcome['error']='unsupported_content_encoding';return outcome
        try:length=int(headers.get('Content-Length','0'))
        except ValueError:outcome['error']='invalid_content_length';return outcome
        if length<0:outcome['error']='invalid_content_length';return outcome
        if length>MAX_BYTES:outcome['error']='response_too_large';return outcome
        data=bytearray();started=time.monotonic()
        while True:
            try:chunk=response.read(min(65536,MAX_BYTES+1-len(data)))
            except (OSError,HTTPException) as error:outcome['error']=error_kind(error);break
            data.extend(chunk)
            if len(data)>MAX_BYTES:outcome['error']='response_too_large';break
            if time.monotonic()-started>45:outcome['error']='read_time_budget';break
            if not chunk:break
        outcome.update(bytes=len(data),sha256=hashlib.sha256(data).hexdigest(),body=bytes(data))
        if not outcome.get('error') and (b'\0' in data[:8192] or not re.search(br'<(?:!doctype\s+html|html|head|title|body|article|meta)\b',data[:8192],re.I)):
            outcome['error']='not_html_content'
        return outcome


def error_kind(error):
    import socket,ssl
    if isinstance(error,URLError):return error_kind(error.reason)
    if isinstance(error,ssl.SSLCertVerificationError):return 'tls_certificate_error'
    if isinstance(error,ssl.SSLError):return 'tls_handshake_error'
    if isinstance(error,(TimeoutError,socket.timeout)):return 'timeout'
    if isinstance(error,socket.gaierror):return 'dns_failure'
    if isinstance(error,HTTPException):return 'http_protocol_error'
    return 'network_error'


def refresh(fetch=exchange):
    scope=plan()
    DATA_DIR.mkdir(exist_ok=True)
    with _os_collector_lock(db_path()),closing(sqlite3.connect(db_path())) as c:
        schema(c);c.commit()
        starts=c.execute("SELECT count(*) FROM request_events WHERE phase='START'").fetchone()[0]
        previous=view();stopped={domain(r['url']) for r in previous['rows'] if r.get('http_status') in (403,429)}
        requested=set()
        for phase,text in c.execute('SELECT phase,snapshot FROM request_events'):
            item=json.loads(text)
            if phase=='START':requested.add(item['url'])
            if phase=='FINISH' and item.get('http_status') in (403,429):stopped.add(domain(item['url']))
        output=[];duplicates=0;exchanges=0
        for row in scope['rows']:
            aid=digest([REPORT_ID,row['candidate_id'],row['url']])
            if c.execute('SELECT 1 FROM attempts WHERE attempt_id=?',(aid,)).fetchone():duplicates+=1;continue
            with c:c.execute('INSERT INTO attempts VALUES (?,?,?,?,?)',(aid,REPORT_ID,row['candidate_id'],row['url'],now()))
            result=dict(row,attempt_id=aid,rule_version=VERSION,started_at=now(),status='UNKNOWN_OUTCOME',parse_status='NOT_ATTEMPTED',
                        http_status=None,content_type=None,bytes=None,sha256=None,final_url=None,redirect_chain=[],warnings=[],
                        unknown_information=['page_not_read'],notice=NOTICE)
            if row['blocked_domain'] or not row['registered_domain']:
                result.update(status='BLOCKED_DOMAIN',warnings=['existing_blocklist_or_outside_fixed_domains'])
            elif domain(row['url']) in stopped:
                result.update(status='UNAVAILABLE',warnings=['domain_stopped_after_403_or_429'])
            elif c.execute('SELECT count(*) FROM attempts WHERE url=?',(row['url'],)).fetchone()[0]>1:
                result.update(status='UNAVAILABLE',warnings=['url_already_attempted'])
            else:
                current=row['url']
                for hop in range(2):
                    if clean_url(current) in requested:
                        result.update(status='UNAVAILABLE',warnings=['url_already_attempted']);break
                    if starts+exchanges>=10:
                        result.update(status='UNAVAILABLE',warnings=['exchange_budget_exhausted']);break
                    start=now()
                    with c:c.execute('INSERT INTO request_events(attempt_id,phase,occurred_at,snapshot) VALUES (?,?,?,?)',
                        (aid,'START',start,encoded({'url':clean_url(current),'hop':hop})))
                    exchanges+=1
                    requested.add(clean_url(current))
                    audit={'url':clean_url(current),'hop':hop,'started_at':start,'http_status':None}
                    response=None
                    try:
                        response=fetch(current)
                        audit.update({k:response.get(k) for k in ('http_status','content_type','bytes','sha256','error')})
                        audit['final_url']=clean_url(response.get('final_url'))
                        result.update({k:audit.get(k) for k in ('http_status','content_type','bytes','sha256','final_url')})
                        if response.get('final_url')!=current:raise ValueError('uncontrolled_redirect')
                    except (OSError,ValueError,HTTPException) as error:
                        audit['error']=str(error) if isinstance(error,ValueError) and str(error)=='uncontrolled_redirect' else error_kind(error)
                    audit['completed_at']=now()
                    with c:c.execute('INSERT INTO request_events(attempt_id,phase,occurred_at,snapshot) VALUES (?,?,?,?)',(aid,'FINISH',now(),encoded(audit)))
                    result['redirect_chain'].append(audit)
                    if audit.get('error'):
                        result.update(status='UNAVAILABLE',warnings=[audit['error']]);break
                    code=response['http_status']
                    if code in (403,429):
                        stopped.add(domain(row['url']));result.update(status='UNAVAILABLE',warnings=['http_'+str(code)]);break
                    if code in (301,302,303,307,308):
                        try:
                            if hop:raise ValueError('redirect_limit')
                            current=redirect_target(current,response.get('location') or '',row['url'])
                        except ValueError as error:
                            result.update(status='PAYWALL_OR_SCRIPT_ONLY' if str(error)=='access_gate_redirect' else 'UNAVAILABLE',warnings=[str(error)])
                            break
                        continue
                    if code!=200:result.update(status='UNAVAILABLE',warnings=['http_'+str(code)]);break
                    try:result.update(parse_page(response['body'],clean_url(current),row))
                    except (ValueError,RecursionError):result.update(status='UNAVAILABLE',parse_status='FAILED',warnings=['html_parse_failed'])
                    break
            with c:c.execute('INSERT INTO results VALUES (?,?,?)',(aid,now(),encoded(result)))
            output.append(result)
        return {'report_id':REPORT_ID,'results':output,'http_exchanges':exchanges,'inserted':len(output),'duplicates':duplicates,'revised':0,
                'status_counts':dict(Counter(r['status'] for r in output)),'openai_requests':0,'other_source_requests':0}


def report_projection(candidate_id, evidence):
    matches=[r for r in evidence.get('rows',[]) if r['candidate_id']==candidate_id and r.get('report_id')==REPORT_ID]
    if not matches:return {'status':'UNAVAILABLE','reason':'article_evidence_'+evidence.get('status','MISSING').lower(),
                           'verification_status':'unverified','source_kind':'discovery','notice':NOTICE}
    row=matches[-1]
    keys=('status','url','media_domain','started_at','page_publication_utc','gdelt_publication_utc','time_difference_seconds',
          'unknown_information','warnings','title_similarity','canonical_match','media_identity_match','paragraph_count','parse_status')
    return dict({k:row.get(k) for k in keys},verification_status='unverified',source_kind='discovery',notice=NOTICE)


def preview():
    from . import report_builder as report
    with report.offline_guard():
        plan()  # Revalidate immutable input before projecting, never rewrite it.
        payload=json.loads((DATA_DIR/'gdelt-precise-validation/report.json').read_text(encoding='utf-8'))
        evidence=view()
        for event in payload['events']:
            if event['bucket']=='gdelt_recent':event['article_reading']=report_projection(event['candidate_id'],evidence)
        payload['metadata'].update(parent_report_id=REPORT_ID,article_rule_version=VERSION,
            parent_generated_at=payload['metadata']['generated_at'],generated_at=now(),report_version=report.VERSION,
            report_id=digest([REPORT_ID,VERSION,[e.get('article_reading') for e in payload['events']]]),
            article_evidence_store_status=evidence['status'])
        payload['gdelt_discovery_notice']='GDELT元数据发现线索；页面读取状态另列，原文已打开不等于事件已独立核实或官方确认。'
        payload['report_content_hash']=report.digest(report.semantic({k:v for k,v in payload.items() if k!='report_content_hash'}))
        if len(report.encoded(payload).encode())>report.MAX_BYTES:raise ValueError('report_output_limit')
        return payload
