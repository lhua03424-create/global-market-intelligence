"""Finite, opt-in FOMC statement evidence. No AI, calendars or linked downloads."""
import json
import re
import sqlite3
import ssl
import time
import http.client
from datetime import datetime, timedelta
from fractions import Fraction
from pathlib import Path
from urllib.parse import urlsplit, urljoin
from urllib.request import Request, ProxyHandler, build_opener
from urllib.error import HTTPError

from .list_pages import Tree
from .news import NoRedirect, utc_now
from .ofac_evidence import clean, digest, encoded, paragraphs, date_only
from .ofac_transport import Handler, NetworkFailure, classify, RETRYABLE
from .runner import collector_lock

TITLE = 'Federal Reserve issues FOMC statement'
VERSION = 'fomc-statement-v2'
UNSUPPORTED = 'UNSUPPORTED_DOCUMENT_TYPE'
MAX_BYTES = 5 * 1024 * 1024


def valid_url(url):
    try:
        p=urlsplit(url)
        return p.scheme=='https' and p.netloc in ('www.federalreserve.gov','federalreserve.gov') and not p.query and not p.fragment and bool(re.fullmatch(r'/newsevents/pressreleases/monetary\d{8}[a-z]\.htm',p.path))
    except (TypeError,ValueError): return False


def supported(row):
    return row.get('source_code')=='FED' and clean(row.get('title') or '').casefold()==TITLE.casefold() and valid_url(row.get('url'))


def db_path(path):
    p=Path(path).resolve(); result=p.with_name(p.stem+'.fed-evidence.sqlite3')
    if result.exists() and p.exists() and p.samefile(result): raise ValueError('Independent evidence database required')
    return result


def fetch(url):
    if not valid_url(url): raise NetworkFailure('certificate_hostname_mismatch','connect')
    context=ssl.create_default_context()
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


def number(text):
    text=clean(text)
    for symbol,value in (('\u00bc','1/4'),('\u00bd','1/2'),('\u00be','3/4')):
        text=text.replace(symbol,' '+value)
    parts=re.split(r'[ -]+',text.strip())
    return float(sum((Fraction(x) for x in parts),Fraction(0)))


def parse(data,url):
    if not valid_url(url) or len(data)>MAX_BYTES or b'\x00' in data: raise ValueError('Invalid official page')
    tree=Tree();tree.feed(data.decode('utf-8-sig'))
    article=next((n for n in tree.root.walk() if n.attrs.get('id')=='article'),None)
    if article is None: raise ValueError('Statement structure unavailable')
    title=next((clean(n.text()) for n in article.walk() if n.tag in ('h1','h2','h3') and clean(n.text()).casefold()==TITLE.casefold()),None)
    if title is None: return {'status':UNSUPPORTED,'warnings':[]}
    date_text=next((clean(n.text()) for n in article.walk() if n.has_class('article__time')),None)
    published=date_only(date_text or '')
    raw=paragraphs(article)
    release=next((p for p in raw if re.match(r'For release at ',p,re.I)),None)
    # Observed official HTML has an unclosed releaseTime paragraph containing
    # the share menu. Read only its direct text, never descendants/navigation.
    release_nodes=[clean(' '.join(c for c in n.children if isinstance(c,str))) for n in article.walk() if n.has_class('releaseTime')]
    if len(release_nodes)==1:release=release_nodes[0]
    release_match=re.fullmatch(r'For release at (\d{1,2}:\d{2}\s*[ap]\.m\.)\s+(EST|EDT)',release or '',re.I)
    # Read statement paragraphs only, through the voting paragraph. Exclude contacts/footer.
    body=[];started=False
    for p in raw:
        if p==title or p==date_text or p==release: continue
        if re.match(r'For immediate release',p,re.I):continue
        if re.match(r'(For media inquiries|Last Update:)',p,re.I): break
        if not started and ('Committee' in p or 'Economic' in p or 'Available indicators' in p or 'Recent indicators' in p): started=True
        if started: body.append(p)
        if started and 'Voting for the monetary policy action' in p:
            # A following dissent paragraph is also permitted below.
            continue
    body=sorted(set(body))
    if not body or not any('Committee' in p for p in body): raise ValueError('Statement body unavailable')
    citations=[{'position':'paragraph:'+digest(p)[:16],'quote':p,'url':url} for p in body]
    def cite(p): return next(c for c in citations if c['quote']==p)
    warnings=[]
    target=None;action='unknown';basis=None
    token=r'(?:\d+(?:\.\d+)?(?:[ -]+\d/\d)?|\d*[\u00bc\u00bd\u00be])'
    matches=[]
    for p in body:
        m=re.search(r'target range for the federal funds rate (?:at|to)\s+('+token+r')\s+to\s+('+token+r')\s+percent',p,re.I)
        if m and re.search(r'Committee (?:decided|voted) to\b',p,re.I): matches.append((p,m))
    if len(matches)==1:
        p,m=matches[0];low,high=number(m[1]),number(m[2])
        if 0<=low<=high<=100:
            target={'lower':low,'upper':high,'unit':'percent','raw':m[0],'citation':cite(p)}
            a=re.search(r'(?:Committee (?:decided|voted) to)\s+(maintain|raise|lower)\b',p,re.I)
            if a: action={'maintain':'maintain','raise':'increase','lower':'decrease'}[a[1].lower()];basis={'rule':'explicit_committee_decision','phrase':a[0],'citation':cite(p)}
    if not target: warnings.append('explicit_target_range_unavailable_or_ambiguous')
    if action=='unknown': warnings.append('explicit_action_unavailable')
    voting=[p for p in body if 'Voting for the monetary policy action' in p]
    vote={'result':'unknown','for_members':None,'against_members':None,'citation':None}
    if len(voting)==1:
        p=voting[0];vote['citation']=cite(p)
        dissent=[x for x in body if 'Voting against' in x and x!=p]
        vote['additional_citations']=[cite(x) for x in dissent]
        p=' '.join([p]+dissent)
        split=re.split(r'Voting against the (?:monetary policy )?action (?:was|were) ',p,maxsplit=1)
        names=re.sub(r'^.*?Voting for the monetary policy action (?:was|were) ','',split[0])
        def members(text):
            text=re.split(r',?\s+who\b',text,maxsplit=1)[0].strip(' .')
            return sorted(set(x.strip(' .') for x in re.split(r';\s*|,\s*|\band\s+',text) if x.strip(' .') and x.strip(' .') not in ('Chair','Vice Chair')))
        vote['for_members']=members(names) or None
        if len(split)==2:
            vote['against_members']=members(split[1]) or None;vote['result']='dissent'
        elif 'Voting against' not in p and vote['for_members']:
            # Full official voting-for list with no dissent sentence; do not infer absent names.
            vote['result']='no_dissent_reported';vote['against_members']=[]
    if vote['result']=='unknown':warnings.append('voting_unavailable')
    # Newer observed template gives an explicit count and dissenters, not a full roster.
    counts=[(p,re.search(r'approved the following statement for release by a (\d+)\s*[-\u2013\u2014]\s*(\d+) vote',p,re.I)) for p in body]
    counts=[(p,m) for p,m in counts if m]
    vote['for_count']=None;vote['against_count']=None
    if len(counts)==1:
        p,m=counts[0];vote.update(for_count=int(m[1]),against_count=int(m[2]),count_citation=cite(p),result='dissent' if int(m[2]) else 'unanimous')
        dissent=[p for p in body if re.match(r'Voting against the monetary policy action (?:was|were) ',p)]
        if len(dissent)==1:
            text=re.sub(r'^Voting against the monetary policy action (?:was|were) ','',dissent[0])
            text=re.split(r',?\s+who\b',text,maxsplit=1)[0].strip(' .')
            vote['against_members']=sorted(x.strip(' .') for x in re.split(r';\s*|,\s*|\band\s+',text) if x.strip(' .'))
            vote['additional_citations']=[cite(dissent[0])]
        if not vote['for_members']:warnings.append('supporting_member_names_unavailable')
        if not int(m[2]):vote['against_members']=[]
        warnings=[w for w in warnings if w!='voting_unavailable']
    policy=[cite(p) for p in body if re.search(r'(holdings|balance sheet|securities|Treasury securities|ample reserves)',p,re.I)]
    meeting=None;effective=None
    for p in body:
        m=re.search(r'(?:meeting (?:on|of)|met on)\s+([A-Z][a-z]+ \d{1,2}(?:[-\u2013]\d{1,2})?, \d{4})',p)
        if m:meeting={'raw':m[1],'citation':cite(p)}
        m=re.search(r'effective\s+([A-Z][a-z]+ \d{1,2}, \d{4})',p)
        if m:effective={'date':date_only(m[1]),'raw':m[0],'citation':cite(p)}
    def note_url(value):
        p=urlsplit(value)
        return p.scheme=='https' and p.netloc in ('www.federalreserve.gov','federalreserve.gov') and not p.query and not p.fragment and bool(re.fullmatch(r'/newsevents/pressreleases/monetary\d{8}[a-z]1?\.htm',p.path))
    links=sorted({urljoin(url,n.attrs.get('href','')) for n in article.walk() if n.tag=='a' and re.search(r'Implementation Note',n.text(),re.I) and note_url(urljoin(url,n.attrs.get('href','')))})
    if not meeting:warnings.append('meeting_date_not_explicit')
    if not published:warnings.append('publication_date_unavailable')
    if not release_match:warnings.append('release_time_or_timezone_unavailable')
    evidence={'official_title':title,'official_url':url,'document_type':'FOMC_MONETARY_POLICY_STATEMENT',
        'meeting_date':meeting,'publication_date':published,'publication_date_raw':date_text,
        'release_time':release_match[1] if release_match else None,'release_timezone':release_match[2].upper() if release_match else None,
        'release_time_raw':release,'statement_body':body,'citations':citations,'target_range':target,
        'rate_action':action,'action_basis':basis,'effective_time':effective,'vote':vote,
        'balance_sheet_policy':policy or None,'implementation_note_links':links,
        'unknown_fields':[k for k,v in [('meeting_date',meeting),('effective_time',effective),('target_range',target),('balance_sheet_policy',policy),('release_time',release_match)] if not v]}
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
    if old and json.loads(old['snapshot'])['body_content_hash']==parsed['body_content_hash'] and all(json.loads(old['snapshot'])['evidence'].get(k)==parsed['evidence'].get(k) for k in ('official_title','publication_date','release_time','release_timezone','implementation_note_links')):
        correction=conn.execute('SELECT snapshot FROM corrections WHERE url=? AND version=? ORDER BY id DESC LIMIT 1',(row['url'],old['version'])).fetchone()
        effective=json.loads(correction[0] if correction else old['snapshot'])
        if effective['evidence_input_hash']!=parsed['evidence_input_hash']:
            conn.execute('INSERT INTO corrections(url,version,parsed_at,snapshot) VALUES (?,?,?,?)',(row['url'],old['version'],utc_now(),encoded(parsed)))
        conn.execute('UPDATE versions SET last_fetched_at=MAX(last_fetched_at,?) WHERE url=? AND version=?',(when,row['url'],old['version']))
        return 'duplicates'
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
    try:return [dict(r) for r in conn.execute("SELECT id,title,url,source_code FROM news WHERE source_code='FED' ORDER BY url DESC")]
    finally:conn.close()


def reparse_cached(path,url,payload):
    """Correct interpretation of the saved HTTP 200 body, without new official version."""
    parsed=parse(payload,url)
    if parsed['status']==UNSUPPORTED:raise ValueError('Unsupported saved page')
    with collector_lock(db_path(path)):
        conn=connect(db_path(path))
        try:
            old=conn.execute('SELECT * FROM versions WHERE url=? ORDER BY version DESC LIMIT 1',(url,)).fetchone()
            request=conn.execute('SELECT * FROM requests WHERE url=? AND http_status=200 ORDER BY id DESC LIMIT 1',(url,)).fetchone()
            if not old or not request or json.loads(old['snapshot'])['body_content_hash']!=parsed['body_content_hash']:
                raise ValueError('Matching saved official body required')
            correction=conn.execute('SELECT snapshot FROM corrections WHERE url=? AND version=? ORDER BY id DESC LIMIT 1',(url,old['version'])).fetchone()
            previous=json.loads(correction[0] if correction else old['snapshot'])
            changed=previous['evidence_input_hash']!=parsed['evidence_input_hash']
            with conn:
                conn.execute('CREATE TABLE IF NOT EXISTS reparses (id INTEGER PRIMARY KEY,request_id INTEGER,parsed_at TEXT,payload_hash TEXT)')
                if changed:
                    conn.execute('INSERT INTO corrections(url,version,parsed_at,snapshot) VALUES (?,?,?,?)',(url,old['version'],utc_now(),encoded(parsed)))
                    conn.execute('INSERT INTO reparses(request_id,parsed_at,payload_hash) VALUES (?,?,?)',(request['id'],utc_now(),digest(payload.decode('utf-8-sig'))))
                    conn.execute('UPDATE states SET status=? WHERE url=?',(parsed['status'],url))
            return {'request_count':0,'official_revisions':0,'parser_corrections':int(changed),'parsed_at':utc_now(),'snapshot':parsed}
        finally:conn.close()


def plan(path,limit=1,when=None):
    if not 1<=limit<=5:raise ValueError('FED limit must be 1..5')
    now=when or utc_now();stored=read(path);states={s['url']:s for s in stored['states']};gate=stored['gate'];pages=[];chosen=0
    conn=sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)
    restriction=None
    try:
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name='source_state'").fetchone() and 'http_status' in {r[1] for r in conn.execute('PRAGMA table_info(source_state)')}:
            row=conn.execute("SELECT http_status FROM source_state WHERE source_code='FED'").fetchone()
            if row and row[0] in (401,403,429):restriction='existing_fed_upstream_restriction'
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
                            item['evidence_summary']={k:parsed['evidence'][k] for k in ('meeting_date','publication_date','target_range','rate_action','vote')}
                        elif status==UNSUPPORTED:report['unsupported_count']+=1
                        else:report['failed_count']+=1
                        conn.execute('UPDATE requests SET completed_at=?,http_status=?,status=?,error_type=?,next_attempt_at=? WHERE id=?',(finished,http,status,item['error_type'],due,rid))
                        conn.execute('INSERT OR REPLACE INTO states VALUES (?,?,?,?,?,?,?,?)',(row['url'],started,finished if parsed and status!=UNSUPPORTED else old['last_success_at'] if old else None,status,item['error_type'],0 if parsed else attempt,due,int(bool(error and not retry) or status==UNSUPPORTED)))
                        if stop:conn.execute('UPDATE gate SET blocked_reason=? WHERE id=1',(item['error_type'],))
                    report['results'].append(item)
                    if not retry:break
        finally:conn.close()
    report['completed_at']=clock();return report
