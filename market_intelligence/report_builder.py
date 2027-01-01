"""Read-only, offline report projections. Never collect, classify or score events."""
import copy
import hashlib
import html
import json
import re
import socket
import sqlite3
from contextlib import ExitStack, contextmanager, closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit, quote
from unittest.mock import patch
from zoneinfo import ZoneInfo

from . import analysis, candidates, reference_urls

VERSION = 'local-report-v1.5-official-calendar'
DATA_DIR = Path(__file__).resolve().parent.parent / 'data'
ASSETS = ('crypto','gold','crude_oil','us_stocks','us_treasuries','usd')
MAX_ROWS = 5000
MAX_EVENTS = 100
MAX_REFS = 30
MAX_TEXT = 2000
MAX_BYTES = 1024 * 1024
APPENDIX_QUOTAS = {'gdelt_recent':20, 'date-only':25, 'unknown-time':25, 'unverified':20}
SECTIONS = {
    '金融经济与货币政策': ('monetary_policy','inflation_employment','fiscal_debt'),
    '政治、政策与制裁监管': ('sanctions_regulation','crypto_regulation'),
    '战争冲突与安全': ('war_conflict','cybersecurity'),
    '科技与产业': ('technology_ai','semiconductors','shipping_supply_chain'),
    '公司披露': ('major_company',), '能源与原油数据': ('energy_supply',)}
NOTICE = 'confirmed仅表示存在官方发布，不表示全部说法已经独立核实。AI_ANALYSIS / hypothesis不是事实认证、价格预测或交易建议。报告仅反映本地已采集数据，不代表全球新闻完整覆盖。'


def encoded(value):
    return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False)


def digest(value):
    return hashlib.sha256(encoded(value).encode('utf-8')).hexdigest()


def timestamp(raw):
    if not isinstance(raw,str) or not re.match(r'^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}',raw): return None
    try:
        dt=datetime.fromisoformat(raw.replace('Z','+00:00'))
        return dt.astimezone(timezone.utc) if dt.tzinfo is not None else None
    except ValueError:return None


def window(cutoff,hours):
    end=timestamp(cutoff)
    if end is None or type(hours) is not int or not 1<=hours<=168: raise ValueError('cutoff must be an explicit timezone-aware ISO timestamp; hours must be 1..168')
    return end-timedelta(hours=hours),end


def local(dt):
    return dt.astimezone(ZoneInfo('Asia/Shanghai')).isoformat() if dt else None


@contextmanager
def offline_guard():
    def forbidden(*args,**kwargs): raise RuntimeError('report_network_forbidden')
    with ExitStack() as stack:
        for name in ('socket.create_connection','socket.socket.connect','urllib.request.OpenerDirector.open',
                     'socket.getaddrinfo','http.client.HTTPConnection.request',
                     'market_intelligence.openai_client.ResponsesClient.__init__','socket.socket'):
            stack.enter_context(patch(name,side_effect=forbidden))
        yield


def read_tables(filename, tables, health):
    path=(DATA_DIR/filename).resolve()
    if path.parent!=DATA_DIR.resolve(): raise ValueError('Report database must stay inside project data directory')
    result={};state={'status':'AVAILABLE','tables':{},'truncated':False}
    health[filename]=state
    if not path.exists(): state['status']='MISSING';return result
    try:
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as c:
            c.row_factory=sqlite3.Row;c.execute('PRAGMA query_only=ON');c.execute('BEGIN')
            for name,(columns,order) in tables.items():
                if not c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(name,)).fetchone():
                    state['tables'][name]='MISSING';state['status']='PARTIAL';continue
                limit=20000 if name=='discovery_articles' else MAX_ROWS
                rows=[dict(r) for r in c.execute('SELECT '+columns+' FROM '+name+' ORDER BY '+order+' LIMIT ?', (limit+1,))]
                if len(rows)>limit:state['truncated']=True
                result[name]=rows[:limit];state['tables'][name]='AVAILABLE'
    except (sqlite3.Error,OSError):state['status']='UNAVAILABLE';state['error']='database_read_failed';return {}
    return result


def obj(text):
    if not isinstance(text,str) or len(text)>4*1024*1024: raise ValueError('snapshot_invalid')
    value=json.loads(text)
    if not isinstance(value,dict):raise ValueError('snapshot_invalid')
    return value


def load(saved_candidates=None):
    health={}
    raw=read_tables('news.sqlite3',{'news':('*','id'),'sec_filings':('*','id'),
        'discovery_articles':('*','id'),'source_state':('*','source_code'),'news_tracking':('*','id')},health)
    saved=saved_candidates if saved_candidates is not None else read_tables('news.candidates.sqlite3',{'candidate_batches':('*','evaluated_at DESC,batch_id'),
        'candidate_results':('*','batch_id,candidate_id')},health)
    ai=read_tables('news.analyses.sqlite3',{'ai_analyses':('*','called_at DESC,cache_key'),
        'ai_attempt_history':('*','called_at DESC,cache_key')},health)
    official={};invalid=0
    for code in ('FED','ECB','BOJ','OFAC'):
        name='news.'+code.lower()+'-evidence.sqlite3'
        version_table='evidence_versions' if code=='OFAC' else 'versions'
        correction_table='evidence_corrections' if code=='OFAC' else 'corrections'
        data=read_tables(name,{version_table:('*','url,version'),correction_table:('*','url,version,id')},health)
        current={}
        for r in data.get(version_table,[])+data.get(correction_table,[]):
            try:
                s=obj(r['snapshot'])
                if not isinstance(s.get('evidence'),dict):raise ValueError('evidence_invalid')
            except (ValueError,TypeError):invalid+=1;continue
            key=(r.get('version',0),r.get('parsed_at',''),digest(s))
            if r['url'] not in current or key>current[r['url']][0]:current[r['url']]=(key,dict(r,snapshot=s))
        official[code]={url:r for url,(_,r) in current.items()}
    wpsr=read_tables('news.eia-wpsr.sqlite3',{'versions':('*','id'),
        'requests':('id,url,status,error_type,attempted_at,completed_at,http_status','id')},health)
    records={};tracking={r['id']:r for r in raw.get('news_tracking',[])}
    for table in ('news','sec_filings','discovery_articles'):
        for r in raw.get(table,[]):
            if table=='discovery_articles':
                try:r=dict(obj(r['snapshot']),cluster_id=r['cluster_id'],id=r['id'],first_seen_at=r['first_seen_at'],last_seen_at=r['last_seen_at'])
                except (ValueError,KeyError):invalid+=1;continue
            r=dict(r,input_table=table);r.update(tracking.get(r['id'],{}));records[(table,r['id'])]=r
    events=[]
    batch=saved.get('candidate_batches',[None])[0] if saved.get('candidate_batches') else None
    for r in saved.get('candidate_results',[]):
        if batch and r['batch_id']!=batch['batch_id']:continue
        try:events.append(obj(r['snapshot']))
        except ValueError:invalid+=1
    # Do not rebuild candidates or priorities. Attach the latest *existing* official evidence.
    for event in events:
        for ref in event.get('evidence',[]):
            code=ref.get('source_code');code='ECB' if code=='ECB_MPD' else code
            current=official.get(code,{}).get(ref.get('url'))
            record=records.get((ref.get('input_table'),ref.get('record_id')))
            if record:
                for k in ('title','url','published_at','record_status'):
                    if k in record:ref[k]=record[k]
            if code in official:
                prefix=code.lower()
                if current:
                    snapshot=current['snapshot']
                    ref[prefix+'_evidence']=snapshot['evidence'];ref[prefix+'_evidence_version']=current['version']
                    ref[prefix+'_evidence_input_hash']=snapshot.get('evidence_input_hash')
                    ref[prefix+('_parse_status' if code=='OFAC' else '_document_status')]=snapshot.get('status',snapshot.get('parse_status'))
                    ref[prefix+'_warnings']=snapshot.get('warnings',[])
                else:
                    for k in list(ref):
                        if k.startswith(prefix+'_'):ref.pop(k)
    from .ecb_ai_input import attach_previous
    from .boj_ai_input import attach_previous as boj_previous
    try:events=boj_previous(attach_previous(events))
    except (ValueError,KeyError,TypeError):invalid+=1
    from .article_evidence import view as article_view
    from .official_calendar import view as calendar_view
    return {'calendar':calendar_view(DATA_DIR),'events':events,'records':records,'official':official,'article_evidence':article_view(DATA_DIR),'ai':ai.get('ai_analyses',[])+ai.get('ai_attempt_history',[]),
            'wpsr':wpsr,'health':health,'source_states':raw.get('source_state',[]),'batch':batch,'invalid':invalid}


def bounded(value, flags, depth=0):
    if depth>12:flags.add('structure_truncated');return None
    if isinstance(value,str):
        if len(value)>MAX_TEXT:flags.add('text_truncated');return value[:MAX_TEXT]+'…'
        return ''.join(c for c in value if ord(c)>=32 or c in '\n\t')
    if isinstance(value,list):
        if len(value)>50:flags.add('array_truncated')
        return [bounded(x,flags,depth+1) for x in value[:50]]
    if isinstance(value,dict):return {str(k):bounded(v,flags,depth+1) for k,v in sorted(value.items())}
    return value


def publication(ref,record):
    if ref.get('source_code') == 'GDELT' or record.get('source_code') == 'GDELT':
        from .gdelt_time import provenance
        from .gdelt_precise_time import from_snapshot
        # Article time comes ONLY from the retained article-specific XML tag.
        source = record or ref
        precise=from_snapshot(source)
        dt=timestamp(precise['gdelt_precise_publication_utc']) if precise['gdelt_precise_publication_status']=='VALID' else None
        return {'precision':'exact' if dt else 'unknown-time', 'utc':dt.isoformat() if dt else None,
                'shanghai':local(dt), 'source_original':precise['gdelt_precise_publication_raw'], 'source_raw':precise['gdelt_precise_publication_raw'],
                'source_timezone':'UTC' if dt else None, 'publication_date':None,
                'event_dates':{}, 'gdelt_time':ref.get('gdelt_time') or provenance(source),
                **precise}
    raw=record.get('published_at_raw') or ref.get('published_at_raw')
    published=record.get('published_at',ref.get('published_at'))
    # A normalized midnight must not disguise explicitly date-only original text.
    date_only=isinstance(raw,str) and bool(re.fullmatch(r'\d{4}-\d{2}-\d{2}',raw.strip()))
    dt=None if date_only else timestamp(published)
    source=published;zone=None
    dates={'filing_date':record.get('filing_date'),'statement_date':None,'data_week':None,'action_date':None,'meeting_date':None}
    pub_date=raw if date_only else None
    for prefix in ('fed','ecb','boj','ofac'):
        e=ref.get(prefix+'_evidence') or {}
        for key in dates:
            if e.get(key) is not None:dates[key]=e[key]
        pub_date=pub_date or e.get('publication_date')
        timing=e.get('official_time') or e.get('release_time') or {}
        if isinstance(timing,dict):
            official=timestamp(timing.get('utc') or timing.get('local'))
            if official and timing.get('raw'):
                if dt is None:dt=official;source=timing.get('local') or timing.get('utc');raw=timing['raw'];zone=timing.get('timezone')
    if not pub_date and isinstance(published,str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}',published):pub_date=published
    precision='exact' if dt else 'date-only' if pub_date or any(dates.values()) else 'unknown-time'
    return {'precision':precision,'utc':dt.isoformat() if dt else None,'shanghai':local(dt),'source_original':source,
            'source_raw':raw,'source_timezone':zone or (str(datetime.fromisoformat(source.replace('Z','+00:00')).tzinfo) if dt and timestamp(source) else None),
            'publication_date':pub_date,'event_dates':dates}


def link_status(url):
    if not url:return 'missing'
    return reference_urls.inspect(url)['status']


def references(refs):
    grouped={}
    expanded=[]
    for ref in refs:
        expanded.append(ref)
        if ref.get('source_code')=='GDELT':
            batches=set()
            timing=ref.get('gdelt_time') or {}
            if timing.get('batch_url'):batches.add(timing['batch_url'])
            for saved in ref.get('references',[]) or []:
                if isinstance(saved,dict) and saved.get('batch_url'):batches.add(saved['batch_url'])
            for url in sorted(batches):
                expanded.append(dict(ref,url=url,source_name='GDELT GKG batch reference',references=[]))
        for extra in ref.get('references',[]) or []:
            if isinstance(extra,str):expanded.append(dict(ref,url=extra,references=[]))
            elif isinstance(extra,dict) and extra.get('url'):expanded.append(dict(ref,**{k:v for k,v in extra.items() if k!='references'}))
    for ref in expanded:
        official=ref.get('evidence_type')=='official evidence' and ref.get('source_code')!='GDELT'
        checked=reference_urls.inspect(ref.get('url'),ref.get('source_code'),official)
        url=checked['canonical_url'];key=url or 'missing:'+str(ref.get('record_id'))
        item=grouped.setdefault(key,{'url':url,'url_status':link_status(url),'source_ids':[], 'source_names':[],
                                    'official':False,'reachability':'not_checked_offline','url_audits':[]})
        item['url_status']=checked['status']
        if checked not in item['url_audits']:item['url_audits'].append(checked)
        sid=ref.get('source_id') or 'src_'+candidates.digest([ref.get('input_table'),ref.get('record_id')])[:20]
        item['source_ids'].append(sid);item['source_names'].append(ref.get('source_name') or ref.get('source_code'))
        item['official']|=ref.get('evidence_type')=='official evidence' and ref.get('source_code')!='GDELT'
    for item in grouped.values():
        item['source_ids']=sorted(set(item['source_ids']));item['source_names']=sorted({x for x in item['source_names'] if x})
    all_refs=sorted(grouped.values(),key=lambda r:(not r['official'],r['url'] or '',r['source_ids']))
    return all_refs[:MAX_REFS],max(0,len(all_refs)-MAX_REFS)


def ai_for(candidate, rows, unverified):
    eligible=not unverified and candidate.get('priority',0)>=60 and candidate.get('evidence_status') in analysis.ELIGIBLE
    result={'status':'analysis_unavailable','stale':False,'currently_eligible':eligible,'warnings':[],
            'analysis_version':None,'model':None,'called_at':None,'assets':None,'label':'AI_ANALYSIS / hypothesis'}
    history=sorted([r for r in rows if r.get('candidate_id')==candidate['candidate_id']],key=lambda r:(r.get('called_at') or '',r.get('analysis_version') or 0,r.get('cache_key') or ''),reverse=True)
    if not history:return result
    result['latest_attempt_status']=history[0].get('status')
    try:payload=analysis.prepare(candidate)
    except (ValueError,KeyError,TypeError):result.update(stale=True,warnings=['current_input_unavailable']);return result
    for r in history:
        if r.get('status')!='SUCCESS':continue
        match=(r.get('input_hash')==candidates.digest(payload) and r.get('prompt_version')==analysis.prompt_version(payload)
               and r.get('schema_version')==analysis.schema_version(payload) and r.get('cache_key')==analysis.cache_identity(payload,r.get('model_id')))
        if not match:result['stale']=True;continue
        result.update(analysis_version=r.get('analysis_version'),model=r.get('model_id'),called_at=r.get('called_at'))
        if not eligible:result['warnings'].append('currently_ineligible');return result
        try:
            saved=obj(r.get('analysis'))
            if set(saved.get('assets',{}))!=set(ASSETS):raise ValueError('assets_contract')
        except ValueError:result['warnings'].append('saved_analysis_invalid');return result
        result.update(status='SUCCESS',stale=False,assets=saved['assets'],saved_analysis=saved,
                      warnings=['仅显示已有SUCCESS结果；非事实认证，需人工审阅'])
        return result
    if result['stale']:result['warnings'].append('stale_cache_not_displayed')
    return result


def event_view(candidate, data):
    flags=set();refs=candidate.get('evidence',[])
    times=[];facts=[];official=[];fetched=[]
    for ref in sorted(refs,key=lambda r:(r.get('input_table',''),r.get('record_id',''))):
        record=data['records'].get((ref.get('input_table'),ref.get('record_id')), {})
        times.append(dict(publication(ref,record),record_id=ref.get('record_id'),source_code=ref.get('source_code'),fetched_at=record.get('fetched_at')))
        if record.get('fetched_at'):fetched.append(record['fetched_at'])
        facts.append({'title':ref.get('title'),'source_code':ref.get('source_code'),'record_id':ref.get('record_id'),
                      'filing_metadata':ref.get('filing_metadata'),'claim_stance':ref.get('stance')})
        for prefix in ('fed','ecb','boj','ofac'):
            if ref.get(prefix+'_evidence'):
                e=copy.deepcopy(ref[prefix+'_evidence']);e.pop('statement_body',None)
                e.pop('official_explanation',None);e.pop('citations',None)
                official.append({'source_code':prefix.upper(),'url':ref.get('url'),'evidence_version':ref.get(prefix+'_evidence_version'),
                    'evidence_input_hash':ref.get(prefix+'_evidence_input_hash'),'status':ref.get(prefix+'_document_status',ref.get(prefix+'_parse_status')),
                    'facts':e,'warnings':ref.get(prefix+'_warnings',[])})
    has_official=any(ref.get('source_code')!='GDELT' and ref.get('evidence_type')=='official evidence' for ref in refs)
    selection=[t for t in times if t['source_code']!='GDELT'] if has_official else times
    exact=[t for t in selection if t['precision']=='exact']
    chosen=min(exact,key=lambda t:(t['utc'],t['record_id'] or '')) if exact else next((t for t in selection if t['precision']=='date-only'),selection[0] if selection else publication({},{}))
    unverified=candidate.get('evidence_status') in ('single_source','unverified') or not any(r.get('source_code')!='GDELT' and r.get('evidence_type')=='official evidence' for r in refs)
    state='unverified' if refs and all(r.get('source_code')=='GDELT' for r in refs) else candidate.get('evidence_status','unverified')
    links,omitted=references(refs)
    if omitted:flags.add('references_truncated')
    unknown=list(candidate.get('warnings',[]))
    if any(o['status']=='PARTIAL' for o in official):unknown.append('PARTIAL官方证据存在未知字段')
    if chosen['precision']!='exact':unknown.append('发布时间不足，不能计入严格时间窗口')
    for item in times:
        if item.get('gdelt_time_provenance'):
            unknown.extend(item['gdelt_time_provenance']['warnings'])
    event={'candidate_id':candidate['candidate_id'],'title':candidate.get('title'),'countries_regions':candidate.get('countries_regions',[]),
        'categories':candidate.get('categories',[]),'priority':candidate.get('priority',0),'priority_origin':'stored_candidate_no_rescoring',
        'evidence_status':state,'claim_stance':candidate.get('claim_stance','unknown'),'publication':chosen,
        'source_publication_times':times,'event_dates':[t['event_dates'] for t in times],'fact_summary':facts,
        'official_evidence_summary':official,'references':links,'references_omitted':omitted,
        'source_ids':sorted({sid for r in links for sid in r['source_ids']}),'has_conflict':state=='conflicting' or candidate.get('claim_stance')=='mixed',
        'unverified':unverified,'unknown_information':unknown,'analysis':ai_for(candidate,data['ai'],unverified)}
    event=bounded(event,flags)
    if state=='unverified' and any(ref.get('source_code')=='GDELT' for ref in refs):
        from .article_evidence import report_projection
        event['article_reading']=report_projection(candidate['candidate_id'],data.get('article_evidence',{'status':'MISSING'}))
    event['truncated']=bool(flags);event['truncation_reasons']=sorted(flags)
    event['stale']=event['analysis']['stale'];event['currently_eligible']=event['analysis']['currently_eligible']
    return event,fetched


def energy(data):
    latest={};warnings=set();invalid=0
    for r in data['wpsr'].get('versions',[]):
        try:e=obj(r['snapshot'])
        except ValueError:invalid+=1;continue
        url=e.get('data_url')
        if url not in latest or r['id']>latest[url][0]:latest[url]=(r['id'],e)
    rows=[]
    for _,e in sorted(latest.values(),key=lambda pair:pair[1].get('data_url','')):
        warnings.update(e.get('warnings',[]))
        for key,field in sorted(e.get('fields',{}).items()):
            if field.get('measurement_verified') is not True:continue
            cells=field.get('cells',{})
            if not cells.get('Current',{}).get('unit'):continue
            rows.append({'field':key,'official_name':field.get('official_name'),'table_number':e.get('table_number'),
                         'data_week':e.get('data_week'),'publication_date':e.get('publication_date'),'official_time':e.get('official_time'),
                         'source_url':e.get('data_url'),'file_sha256':e.get('file_sha256'),'cells':cells,
                         'derived_check':field.get('recomputation_check'),'measurement_verified':True})
    return {'status':'PARTIAL','rows':rows,'warnings':sorted(warnings),'invalid_snapshots':invalid,
            'time_scope':'数据周单独展示；不计入严格发布时间事件数','unit_boundary':'只显示measurement_verified=true，不补单位；derived_check不是官方Difference'}


def semantic(value):
    # Explicit volatile metadata remains visible but cannot change report identity.
    ignored={'generated_at','latest_fetched_at','fetched_at','first_seen_at','last_seen_at','first_fetched_at','last_fetched_at',
             'last_attempt_at','last_success_at','next_attempt_at','attempted_at','completed_at',
             'first_discovered_at','latest_confirmed_at','request_id'}
    if isinstance(value,dict):return {k:semantic(v) for k,v in sorted(value.items()) if k not in ignored}
    if isinstance(value,list):return [semantic(v) for v in value]
    return value


def assemble(data,cutoff,hours,generated_at):
    start,end=window(cutoff,hours);events=[];counts={'candidate_count':len(data['events']),'included':0,'excluded':0,
        'date_only':0,'unknown_time':0,'unverified':0,'analysis_available':0,'outside_window':0,'duplicate_candidate':0}
    seen=set();fetched=[r.get('fetched_at') or r.get('last_seen_at') for r in data['records'].values()]
    fetched.extend(r.get('completed_at') for r in data['wpsr'].get('requests',[]))
    for rows in data.get('official',{}).values():
        fetched.extend(r.get('last_fetched_at') for r in rows.values())
    for candidate in sorted(data['events'],key=lambda c:(c.get('candidate_id',''),digest(c))):
        identity=candidate.get('candidate_id')
        if not identity or identity in seen:counts['duplicate_candidate']+=1;continue
        seen.add(identity)
        try:event,observed=event_view(candidate,data)
        except (ValueError,KeyError,TypeError):counts['excluded']+=1;continue
        fetched.extend(observed);precision=event['publication']['precision'];dt=timestamp(event['publication']['utc'])
        if precision=='exact' and not start<=dt<end:counts['outside_window']+=1;counts['excluded']+=1;continue
        if precision=='date-only':counts['date_only']+=1
        if precision=='unknown-time':counts['unknown_time']+=1
        gdelt_only=bool(candidate.get('evidence')) and all(ref.get('source_code')=='GDELT' for ref in candidate['evidence'])
        bucket=('gdelt_recent' if gdelt_only and precision=='exact' else 'unverified') if event['unverified'] else 'main' if precision=='exact' else precision
        if bucket in ('unverified','gdelt_recent'):counts['unverified']+=1
        elif bucket=='main':counts['included']+=1
        event['bucket']=bucket;event['in_strict_window']=precision=='exact'
        if event['analysis']['status']=='SUCCESS':counts['analysis_available']+=1
        events.append(event)
    rank={'main':0,'gdelt_recent':1,'date-only':2,'unknown-time':3,'unverified':4}
    def order(event):
        dt=timestamp(event['publication']['utc'])
        date_key=-(dt.timestamp() if dt else 0)
        within=(-event['priority'],date_key) if event['bucket']=='main' else (dt is None,date_key,-event['priority'])
        return (rank[event['bucket']],*within,event['candidate_id'])
    events.sort(key=order)
    group_totals={name:sum(e['bucket']==name for e in events) for name in APPENDIX_QUOTAS}
    selected=[];allocated={name:0 for name in APPENDIX_QUOTAS}
    for event in events:
        bucket=event['bucket']
        if len(selected)>=MAX_EVENTS:continue
        if bucket in allocated:
            if allocated[bucket]>=APPENDIX_QUOTAS[bucket]:continue
            allocated[bucket]+=1
        selected.append(event)
    omitted=len(events)-len(selected);events=selected
    main=[e for e in events if e['bucket']=='main']
    sections={name:[] for name in SECTIONS}
    for e in main:
        name=next((name for name,types in SECTIONS.items() if any(x in types for x in e['categories'])),'政治、政策与制裁监管')
        sections[name].append(e['candidate_id'])
    raw_stats={'total':len(data['records']),'news':0,'sec_filings':0,'discovery_articles':0}
    for table,_ in data['records']:raw_stats[table]=raw_stats.get(table,0)+1
    known_records={(r.get('input_table'),r.get('record_id')) for c in data['events'] for r in c.get('evidence',[])}
    raw_stats['not_in_stored_candidate_batch']=sum(k not in known_records for k in data['records'])
    times=[timestamp(x) for x in fetched if timestamp(x)]
    flags=set();eia=bounded(energy(data),flags)
    states=[]
    for row in sorted(data['source_states'],key=lambda r:r.get('source_code','')):
        if row.get('source_code') == 'BLS':
            states.append(dict(row,health='blocked_by_upstream',status='UNAVAILABLE',disabled_reason='blocked_by_upstream'))
            continue
        states.append(dict(row,health='FAILURE_RECORDED' if row.get('last_error') else 'LAST_READ_SUCCEEDED' if row.get('last_success_at') else 'UNKNOWN',
                           health_scope='本地最后状态，未验证当前上游可用性'))
    input_identity=digest(sorted(digest(semantic(r)) for r in data['records'].values()))
    result={'metadata':{'report_version':VERSION,'generated_at':generated_at,'cutoff':end.isoformat(),'cutoff_original':cutoff,
        'window_start':start.isoformat(),'window_end':end.isoformat(),'window_shanghai':[local(start),local(end)],'interval':'[start,end)',
        'hours':hours,'display_timezone':'Asia/Shanghai','latest_fetched_at':max(times).isoformat() if times else None,
        'candidate_batch_evaluated_at':data['batch'].get('evaluated_at') if data['batch'] else None,
        'network_requests':0,'openai_requests':0,'raw_content_hash':input_identity},'statistics':counts,'raw_record_statistics':raw_stats,
        'source_states':bounded(states,set()),'database_status':data['health'],
        'events':events,'key_event_ids':[e['candidate_id'] for e in main[:15]],'sections':sections,
        'energy':eia,'limitations':['只读取已保存候选批次，不重算priority；没有候选的原始记录只计入覆盖统计',
        '日期不足和时间未知附录反映本地缓存，不声称发生在本窗口','本地采集未保证持续运行；严格窗口为0时不调整窗口',
        '预览不重建历史时点数据库状态；来源链接可达性未联网检查','未包含未来日程、历史类比、概率预测、网页、定时任务或通知'],
        'invalid_snapshots':data['invalid'],'truncation':{'events_omitted':omitted,'evidence_reasons':sorted(flags)},'disclaimer':NOTICE}
    # Reserve room for pretty JSON and escaped Markdown expansion.
    while len(encoded(result).encode('utf-8'))>MAX_BYTES//3 and result['events']:
        removed=result['events'].pop()['candidate_id'];result['truncation']['events_omitted']+=1
        result['key_event_ids']=[x for x in result['key_event_ids'] if x!=removed]
        for ids in result['sections'].values():
            if removed in ids:ids.remove(removed)
    result['statistics']['returned']=len(result['events'])
    result['appendix_groups']={name:{'total':total,'returned':sum(e['bucket']==name for e in result['events']),
        'omitted':total-sum(e['bucket']==name for e in result['events']),'limit':APPENDIX_QUOTAS[name]}
        for name,total in group_totals.items()}
    result['gdelt_discovery_notice']='新闻发现线索；时间来自GDELT元数据，页面读取状态另列，原文已打开不等于事件已独立核实或政府、公司、通讯社正式确认。'
    from .gdelt_precise_time import statistics
    result['gdelt_time_statistics']=statistics([v for (table,_),v in data['records'].items() if table=='discovery_articles'],cutoff)
    from .official_calendar import upcoming
    result['official_calendar']=upcoming(cutoff,saved=data.get('calendar',{'status':'NOT_CONFIGURED','events':[],'sources':{}}))
    result['report_content_hash']=digest(semantic(result))
    if len(encoded(result).encode('utf-8'))>MAX_BYTES:raise ValueError('report_output_limit')
    return result


def md(value):
    text=html.escape(str(value) if value is not None else 'null',quote=True)
    return re.sub(r'([\\`*_{}\[\]()#+.!|>~-])',r'\\\1',text).replace('\n',' / ').replace('\r','')


def ref_md(ref):
    label=md('/'.join(ref.get('source_names',[])) or '官方来源')
    canonical=reference_urls.canonical(ref.get('url'),official=bool(ref.get('official')))
    if canonical:
        url=quote(canonical,safe=':/?=&%#@+;,~')
        return '['+label+'](<'+url+'>)'
    return label+'（'+md(ref.get('url_status') or 'invalid')+'）'


def markdown(report):
    m=report['metadata'];s=report['statistics'];events={e['candidate_id']:e for e in report['events']}
    lines=['# 本地全球市场情报报告预览','',f"时间窗口：{md(m['window_shanghai'][0])} 至 {md(m['window_shanghai'][1])}（左闭右开，Asia/Shanghai）",'',
           '内容哈希：`'+report['report_content_hash']+'`','', '## 数据状态','',
           md(s), '', '本地最新抓取时间：'+md(m['latest_fetched_at']), '',
           '数据库状态：'+md({k:v['status'] for k,v in report['database_status'].items()}),'',
           '来源状态：'+md(report['source_states']),'','## 关键事件','',
           '| 候选ID | 标题 | 发布时间（北京时间） | priority | 证据状态 |','|---|---|---|---:|---|']
    for identity in report['key_event_ids']:
        e=events[identity];lines.append('| '+' | '.join(md(x) for x in (identity,e['title'],e['publication']['shanghai'],e['priority'],e['evidence_status']))+' |')
    if not report['key_event_ids']:lines+=['','严格时间窗口内关键事件为0；本地采集未保证持续运行。']
    def details(event):
        lines.extend(['','### '+md(event['title']),'',md({k:event[k] for k in ('candidate_id','countries_regions','categories','publication','event_dates','priority','evidence_status','claim_stance','has_conflict','stale','currently_eligible','truncated')}),'',
                      '事实摘要（原始标题与结构化字段，未重新改写）：'+md(event['fact_summary']),'',
                      '官方证据：'+md(event['official_evidence_summary']),'','来源：'+'；'.join(ref_md(r) for r in event['references']),
                      '', 'source_ids：'+md(event['source_ids']),'','未知信息：'+md(event['unknown_information'])])
        a=event['analysis'];lines.extend(['','AI_ANALYSIS / hypothesis：'+md({k:v for k,v in a.items() if k not in ('assets','saved_analysis')}),''])
        if event.get('article_reading'):
            lines.extend(['','原始报道读取（不构成事实确认）：'+md(event['article_reading']),''])
        if a['status']=='SUCCESS':
            lines.extend(['| 资产 | 已保存方向 | 置信度 | 传导机制（假设） |','|---|---|---|---|'])
            for asset in ASSETS:
                v=a['assets'][asset];lines.append('| '+' | '.join(md(x) for x in (asset,v.get('direction'),v.get('confidence'),v.get('transmission_mechanism_zh')))+' |')
            lines.extend(['','已保存AI详情：'+md(a['saved_analysis'])])
        else:lines.append('analysis_unavailable')
    for name,ids in report['sections'].items():
        lines.extend(['','## '+name,''])
        if not ids:lines.append('无符合严格窗口条件的候选。')
        for identity in ids:details(events[identity])
    lines+=['','## 能源数据表','','WPSR：PARTIAL。数据周不等于发布时间，不计入严格窗口事件数。','',
            '| 官方字段 | 数据周 | 本周 | 上周 | 官方Difference | 单位 | derived_check | 来源 |','|---|---|---:|---:|---|---|---|---|']
    for r in report['energy']['rows']:
        c=r['cells'];link=ref_md({'url':r['source_url'],'url_status':link_status(r['source_url']),'source_names':['EIA']})
        lines.append('| '+' | '.join(md(x) for x in (r['official_name'],r['data_week'],c['Current']['value'],c['Previous']['value'],c['Change']['value'],c['Current']['unit'],r['derived_check']))+' | '+link+' |')
    for label,buckets in (('最近24小时未核实新闻发现（GDELT）',('gdelt_recent',)),('官方来源：日期已知但时间不足',('date-only',)),('官方来源：时间未知',('unknown-time',)),('其他未核实或不完整记录',('unverified',))):
        lines+=['','## '+label,'']
        lines+=['总数、返回数和省略数：'+md(report.get('appendix_groups',{}).get(buckets[0],{})),'']
        if buckets==('gdelt_recent',):lines += [report['gdelt_discovery_notice'],'']
        selected=[e for e in report['events'] if e['bucket'] in buckets]
        if not selected:lines.append('无可展示记录。')
        for e in selected:details(e)
    lines+=['','## 数据缺失和限制','']+['- '+md(x) for x in report['limitations']+report['energy']['warnings']]
    lines+=['','截断：'+md(report['truncation']),'','## 免责声明','',NOTICE,'']
    if 'official_calendar' in report:
        from .official_calendar import markdown as calendar_markdown
        lines.append(calendar_markdown(report['official_calendar']))
    out='\n'.join(lines)
    if len(out.encode('utf-8'))>MAX_BYTES:raise ValueError('report_markdown_output_limit')
    return out


def build(cutoff,hours=24):
    window(cutoff,hours)
    with offline_guard():
        data=load()
        # Wall-clock generation time is non-identity metadata only.
        return assemble(data,cutoff,hours,datetime.now(timezone.utc).isoformat())
