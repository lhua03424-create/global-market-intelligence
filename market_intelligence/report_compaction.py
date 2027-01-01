"""Deterministic field projection. Manifest is local audit data, never model input."""
import copy
import hashlib
import os
import re
from datetime import timezone
from urllib.parse import urlsplit

from . import report_analysis as contract, report_builder as reports, reference_urls

VERSION = 'report-compaction-v1'
ENV = 'GMI_REPORT_AI_MAX_INPUT_BYTES'
DEFAULT_BYTES = 120000
FIELD_LIMITS = {'title':300, 'fact':600, 'source_excerpt':500, 'unknown':600,
                'facts_per_event':8, 'unknowns_per_event':8, 'success_summary':1500}
QUOTAS = {'main':15, 'calendar':20, 'success':15, 'official_background':5, 'gdelt':5}


def budget_config(value=None):
    if value is None: value = os.environ.get(ENV, str(DEFAULT_BYTES))
    if isinstance(value,bool): raise ValueError('report_input_budget_must_be_64000_to_256000')
    try:
        parsed=int(value)
        if str(parsed)!=str(value).strip(): raise ValueError()
    except (ValueError,TypeError): raise ValueError('report_input_budget_must_be_64000_to_256000') from None
    if not 64000<=parsed<=256000: raise ValueError('report_input_budget_must_be_64000_to_256000')
    return parsed


def byte_size(value): return len(reports.encoded(value).encode('utf-8'))
def text_hash(value): return hashlib.sha256(value.encode('utf-8')).hexdigest()


def rank(event):
    p=event.get('publication',{})
    dt=reports.timestamp(p.get('utc')) if p.get('precision')=='exact' else reports.timestamp(event.get('utc'))
    return (-event.get('priority',0), -dt.timestamp() if dt else float('inf'),
            event.get('candidate_id',event.get('event_id','')))


def link(value):
    return reference_urls.canonical(value) is not None


class Projection:
    def __init__(self, original, limit):
        self.original=original
        self.manifest={'compaction_rule_version':VERSION,'budget_limit_bytes':limit,'field_limits':FIELD_LIMITS,
            'before_bytes':byte_size(original),'after_bytes':None,'saving_ratio':None,'categories':{},
            'omitted_events':[],'truncated_fields':[],'omitted_fields':[],'reference_aliases':{},
            'reference_deduplication_count':0,'original_references':[],
            'all_main_events_preserved':True,'critical_evidence_lost':False,
            'report_appendix_coverage':original.get('report_appendix_coverage',{}),
            'analysis_exclusions':original.get('excluded_evidence',[]),'audit_evidence_bindings':[]}
        self.refs={}; self.alias={}; self.ref_catalog={}
        self.build_references()

    def loss(self, value, path, reason, critical=False):
        raw=value if isinstance(value,str) else reports.encoded(value)
        self.manifest['truncated_fields'].append({'path':path,'original_sha256':text_hash(raw),
            'omitted_characters':len(raw),'truncated':True,'reason':reason,'strategy':'whole_field_omitted'})
        if critical:
            self.manifest['critical_evidence_lost']=True
            if path.startswith('main/'):self.manifest['all_main_events_preserved']=False

    def text(self, value, limit, path, critical=False):
        if value is None: return None
        if not isinstance(value,str):
            self.loss(value,path,'unexpected_structured_field',critical); return None
        if len(value)<=limit: return value
        # Removing trailing whitespace is the only provably non-semantic text cut.
        # Never chop a sentence, number, unit, date or negation to fit a limit.
        trimmed=value.rstrip()
        if len(trimmed)<=limit:
            self.manifest['truncated_fields'].append({'path':path,'original_sha256':text_hash(value),
                'omitted_characters':len(value)-len(trimmed),'truncated':True,
                'reason':'trailing_whitespace_only','strategy':'unicode_whitespace_suffix'})
            return trimmed
        self.loss(value,path,'semantic_text_cannot_be_safely_cut',critical); return None

    def build_references(self):
        contents={}
        for group in self.original['sections'].values():
            for event in group:
                for sid in event.get('source_ids',[]):
                    contents.setdefault(sid,set()).update(f.get('title','') for f in event.get('fact_summary',[]))
        for fact in self.original['allowed_facts']:
            contents.setdefault(fact['source_id'],set()).add(fact['quote'])
        for entry in self.original['sections']['existing_ai_hypotheses']:
            for source in entry.get('sources',[]):
                if isinstance(source.get('title'),str):contents.setdefault(source['source_id'],set()).add(source['title'])
        groups={}
        for c in sorted(self.original['citations'],key=lambda c:c['source_id']):
            sid=c['source_id']
            usable=[]
            for ref in c['references']:
                canonical=reference_urls.canonical(ref.get('url'),official=bool(ref.get('official')))
                if canonical:usable.append(dict(ref,url=canonical))
            usable.sort(key=lambda ref:(not ref.get('official',False),
                                       urlsplit(ref['url']).hostname=='data.gdeltproject.org',ref['url']))
            self.manifest['original_references'].append({'source_id':sid,'references':c['references'],
                'content_sha256':reports.digest(sorted(contents.get(sid,[])))})
            if not usable: continue
            ref=usable[0]
            content_hash=reports.digest(sorted(contents.get(sid,[])))
            # Different evidence grades cannot collapse into an official citation.
            key=(ref['url'],content_hash if contents.get(sid) else sid,
                 bool(ref.get('official')),bool(c.get('eligible_official')))
            groups.setdefault(key,[]).append(sid)
            names=sorted(n for n in ref.get('source_names',[]) if isinstance(n,str))
            self.ref_catalog[sid]={'source_id':sid,'url':ref['url'],
                'source_name':self.text(names[0],300,'citations/'+sid+'/source_name') if names else None,
                'official':bool(ref.get('official')),'eligible_official':bool(c.get('eligible_official'))}
        for ids in groups.values():
            target=min(ids)
            for sid in ids: self.alias[sid]=target
            self.refs[target]=self.ref_catalog[target]
            if len(ids)>1:
                self.manifest['reference_deduplication_count']+=len(ids)-1
                self.manifest['reference_aliases'][target]=sorted(ids)

    def mapped(self, ids): return sorted({self.alias[s] for s in ids if s in self.alias})

    def event(self, event, group):
        identity=event['candidate_id']; path=group+'/'+identity; critical=group=='main'
        before=len(self.manifest['truncated_fields'])
        source_ids=self.mapped(event.get('source_ids',[]))
        source_ids.sort(key=lambda s:(not self.refs[s]['official'],s))
        selected=source_ids[:3]
        if source_ids[3:]:
            self.manifest['omitted_fields'].append({'path':path+'/source_ids','reason':'source_limit',
                'source_ids':source_ids[3:]})
        title=self.text(event.get('title'),300,path+'/title',critical)
        pub=event.get('publication',{})
        publication={k:pub.get(k) for k in ('utc','precision','source_raw','source_timezone','source_code')}
        publication['source_raw']=self.text(publication['source_raw'],300,path+'/publication/source_raw',critical)
        if group=='gdelt':
            # Never substitute a batch URL for an article URL.
            selected=[s for s in selected if urlsplit(self.refs[s]['url']).hostname!='data.gdeltproject.org'][:3]
            result={'candidate_id':identity,'title':title,'publication':publication,
                'domains':sorted({urlsplit(self.refs[s]['url']).hostname for s in selected}),
                'reading_status':event.get('article_reading',{}).get('status','NOT_READ'),
                'source_ids':selected,'source_kind':'discovery','evidence_status':'unverified'}
        else:
            facts=[]
            for f in self.original['allowed_facts']:
                if f['source_id'] in event.get('source_ids',[]):
                    facts.append({'quote':f['quote'],'source_ids':self.mapped([f['source_id']])})
            if group!='main':
                for f in event.get('fact_summary',[]):
                    ids=['src_'+reports.digest([table,f.get('record_id')])[:20] for table in ('news','sec_filings')]
                    sids=self.mapped([sid for sid in ids if sid in event.get('source_ids',[])])
                    if sids: facts.append({'quote':f.get('title'), 'source_ids':sids})
                for detail in event.get('official_evidence_summary',[]):
                    if detail.get('status') not in ('PARSED','PARTIAL'):continue
                    ids=[sid for ref in event.get('references',[]) if ref.get('official') and ref.get('url')==detail.get('url')
                         for sid in ref.get('source_ids',[])]
                    def quotes(value):
                        if isinstance(value,dict):
                            if isinstance(value.get('quote'),str) and value.get('url')==detail.get('url') and (value.get('position') or value.get('page')):
                                facts.append({'quote':value['quote'],'source_ids':self.mapped(ids)})
                            for child in value.values():quotes(child)
                        elif isinstance(value,list):
                            for child in value:quotes(child)
                    quotes(detail.get('facts',{}))
            unique={reports.encoded(f):f for f in facts}
            # Preserve explicit negatives/opposition before other extracts; never rank by length.
            facts=sorted(unique.values(),key=lambda f:(not bool(re.search(r'\b(?:not|no|never|dissent\w*|oppos\w*)\b|不|未|反对',f.get('quote') or '',re.I)),reports.encoded(f)))
            rendered=[]
            for index,f in enumerate(facts):
                field_path=path+'/facts/'+str(index)
                if index>=8:
                    self.loss(f,field_path,'fact_count_limit',critical); continue
                if not f['source_ids'] or not set(f['source_ids'])<=set(selected):
                    self.loss(f,field_path,'supporting_source_omitted',critical); continue
                quote=self.text(f['quote'],600,field_path+'/quote',critical)
                if quote is not None: rendered.append({'quote':quote,'source_ids':f['source_ids']})
            unknown=[]
            for index,text in enumerate(sorted(set(event.get('unknown_information',[])))):
                if index>=8: self.loss(text,path+'/unknown/'+str(index),'unknown_count_limit',critical); continue
                value=self.text(text,600,path+'/unknown/'+str(index),critical)
                if value is not None: unknown.append(value)
            # Do not drop an opposing claim to meet a source/field limit.
            for f in event.get('fact_summary',[]):
                if f.get('claim_stance') in ('denied','mixed'):
                    if not any(x['quote']==f.get('title') for x in rendered):
                        self.loss(f,path+'/counter_evidence','counter_evidence_not_preserved',critical)
            def labels(values,name):
                if values is None:return None
                result=[]
                for index,value in enumerate(values):
                    if index>=16:self.loss(value,path+'/'+name+'/'+str(index),'label_count_limit',critical);continue
                    text=self.text(value,100,path+'/'+name+'/'+str(index),critical)
                    if text is not None:result.append(text)
                return sorted(set(result))
            result={'candidate_id':identity,'title':title,'publication':publication,
                'countries_regions':labels(event.get('countries_regions',[]),'countries_regions'),
                'categories':labels(event.get('categories',[]),'categories'),
                'priority':event.get('priority',0),'evidence_status':event.get('evidence_status'),
                'claim_stance':event.get('claim_stance'),'source_ids':selected,'facts':rendered,
                'unknown_information':unknown,'asset_tags':labels(event.get('candidate_asset_tags',event.get('asset_classes')),'asset_tags')}
            for d in event.get('official_evidence_summary',[]):
                self.manifest['audit_evidence_bindings'].append({'candidate_id':identity,
                    **{k:d.get(k) for k in ('source_code','url','evidence_version','evidence_input_hash','status')}})
            if critical and not rendered: self.manifest['critical_evidence_lost']=True
        result['truncated']=len(self.manifest['truncated_fields'])>before
        kept={'candidate_id','title','publication','countries_regions','categories','priority','evidence_status',
              'claim_stance','source_ids','unknown_information','candidate_asset_tags','asset_classes'}
        for key,value in sorted(event.items()):
            if key not in kept:
                self.manifest['omitted_fields'].append({'path':path+'/'+key,'original_sha256':reports.digest(value),
                    'reason':'local_audit_or_explicit_field_projection'})
        if not selected:
            self.manifest['omitted_fields'].append({'path':path+'/source_ids','reason':'no_safe_citation'})
            if critical: self.manifest['critical_evidence_lost']=True
        return result

    def success(self, entry, selected_event):
        cid=entry['candidate_id']; path='success/'+cid; analysis=entry['analysis']
        summary=analysis.get('summary_zh',{})
        counter=analysis.get('strongest_counter_evidence',{})
        def note(value,name,limit):
            text=value.get('text_zh',value.get('text'))
            ids=self.mapped(value.get('source_ids',[]))
            if not set(ids)<=set(selected_event['source_ids']):
                self.loss(value,path+'/'+name,'success_citation_not_selected',True); return None
            if value.get('source_ids') and any(s not in self.alias for s in value['source_ids']):
                self.loss(value,path+'/'+name,'missing_success_citation',True);return None
            text=self.text(text,limit,path+'/'+name,True)
            return {'text':text,'source_ids':ids} if text is not None else None
        return {'candidate_id':cid,'label':'AI_ANALYSIS / hypothesis','can_support_main_judgment':True,
            'summary':note(summary,'summary',1500),'strongest_counter_evidence':note(counter,'counter_evidence',600),
            'source_ids':selected_event['source_ids'],'truncated':self.manifest['critical_evidence_lost']}

    def calendar(self, event):
        identity=event['event_id']; path='calendar/'+identity
        source_id='cal_'+reports.digest([event.get('source_code'),event.get('official_url'),identity])[:20]
        url=event.get('detail_url') or event.get('official_url')
        if not contract.official_url(url,event.get('source_code')): return None
        self.refs[source_id]={'source_id':source_id,'url':url,'source_name':event.get('source_code'),
                             'official':True,'eligible_official':False}
        title=self.text(event.get('official_title'),300,path+'/title')
        return {'event_id':identity,'title':title,'utc':event.get('utc'),
            'local_time':event.get('local_time'),'timezone':event.get('timezone_raw'),
            'country_region':event.get('country_region'),'importance':event.get('importance'),
            'source_ids':[source_id],'evidence_status':event.get('evidence_status'),
            'truncated':title!=event.get('official_title')}


def compact(original, budget=None, as_of=None):
    limit=budget_config(budget); p=Projection(original,limit); m=p.manifest
    if as_of is not None and as_of.tzinfo is None:raise ValueError('replay_check_time_requires_timezone')
    expired=as_of is not None and as_of.astimezone(timezone.utc)>=reports.timestamp(original['forecast_window']['end'])
    m['replay_status']='HISTORICAL_REPLAY_ONLY' if expired else 'OFFLINE_PREVIEW_ONLY'
    m['checked_at']=as_of.isoformat() if as_of else None
    raw=original['sections']
    mains=sorted(raw['confirmed_facts'],key=rank)
    background=sorted(raw['official_date_only']+raw['official_unknown_time'],key=rank)
    gdelt=sorted([e for e in raw['unverified_discoveries'] if e.get('publication',{}).get('source_code')=='GDELT'],key=rank)
    main_ids={e['candidate_id'] for e in mains}
    successes=sorted(raw['existing_ai_hypotheses'],
                     key=lambda e:rank(next((x for x in mains+background if x['candidate_id']==e['candidate_id']),e)))
    calendar=original['calendar_availability']
    start=reports.timestamp(original['forecast_window']['start']); end=reports.timestamp(original['forecast_window']['end'])
    calendars=sorted(calendar.get('events',[]),key=rank)
    out={'report_id':original['report_id'],'content_hash':original['content_hash'],'cutoff':original['cutoff'],
        'report_window':original['report_window'],'forecast_window':original['forecast_window'],
        'replay_status':m['replay_status'],'sections':{k:[] for k in raw},
        'calendar_availability':{'status':calendar.get('status','UNAVAILABLE'),'events':[],
                                'notice':'未取得日程不等于未来没有日程；只覆盖已验证的官方范围。'},
        'citations':[],'unknown_information':original['unknown_information'],
        'eligible_questions':[],'market_data':None,'eligibility':copy.deepcopy(original['eligibility'])}
    if expired:
        out['unknown_information']=out['unknown_information']+['历史重放，仅验收选择与预算；禁止实时预测或事后信息']
    groups=[('main',mains),('calendar',calendars),('success',successes),('official_background',background),('gdelt',gdelt)]
    dest={'main':'confirmed_facts','success':'existing_ai_hypotheses','gdelt':'unverified_discoveries'}
    exhausted=False
    def refresh_refs():
        ids=set()
        for group in out['sections'].values():
            for event in group: ids.update(event.get('source_ids',[]))
        for event in out['calendar_availability']['events']: ids.update(event['source_ids'])
        out['citations']=[p.refs[sid] for sid in sorted(ids)]
    for name,events in groups:
        m['categories'][name]={'total':len(events),'included':0,'omitted':0,'limit':QUOTAS[name]}
        for index,e in enumerate(events):
            identity=e.get('candidate_id',e.get('event_id'))
            reason='quota_limit' if index>=QUOTAS[name] else 'byte_budget_exhausted' if exhausted else None
            if name=='success' and (identity not in main_ids or not e.get('can_support_main_judgment')):
                reason='not_bound_to_main_event'
            if name=='calendar':
                time=reports.timestamp(e.get('utc'))
                if calendar.get('status')!='AVAILABLE' or time is None or not start<=time<end:
                    reason='calendar_unavailable_or_outside_window'
            if reason is None:
                if name=='calendar': item=p.calendar(e); target=out['calendar_availability']['events']
                elif name=='success':
                    parent=next((x for x in out['sections']['confirmed_facts'] if x['candidate_id']==identity),None)
                    item=p.success(e,parent) if parent else None; target=out['sections']['existing_ai_hypotheses']
                else:
                    item=p.event(e,name)
                    target=out['sections'][('official_date_only' if e.get('publication',{}).get('precision')=='date-only' else 'official_unknown_time')
                                           if name=='official_background' else dest[name]]
                if item is None or name!='success' and (item.get('title') is None or not item.get('source_ids')):
                    reason='required_evidence_unavailable'
                    if name=='main':exhausted=True
                else:
                    target.append(item);refresh_refs()
                    # Reserve a fixed safety allowance for final eligibility/status fields.
                    if byte_size(out)+2048>limit:
                        target.pop();refresh_refs();reason='byte_budget_exhausted';exhausted=True
            if reason:
                m['omitted_events'].append({'category':name,'event_id':identity,'reason':reason})
                m['categories'][name]['omitted']+=1
                if name=='main' or name=='success' and identity in main_ids:m['critical_evidence_lost']=True
                if name=='main':m['all_main_events_preserved']=False
            else: m['categories'][name]['included']+=1
    # Every unselected event/group remains explicitly accounted for locally.
    considered={e['candidate_id'] for e in mains+background+gdelt}
    for name,events in raw.items():
        for e in events:
            cid=e.get('candidate_id')
            if name!='existing_ai_hypotheses' and cid not in considered:
                m['omitted_events'].append({'category':name,'event_id':cid,'reason':'outside_compaction_scope'})
    for rejected in original.get('excluded_evidence',[]):
        if rejected.get('reason') in ('historical_success_binding_not_retained','success_current_binding_not_verified'):
            m['categories']['success']['total']+=1;m['categories']['success']['omitted']+=1
            m['omitted_events'].append({'category':'success','event_id':rejected.get('candidate_id'),
                                        'reason':rejected['reason']})
    ids={r['source_id'] for r in out['citations']}
    for q in original['eligible_questions']:
        q=copy.deepcopy(q);q['source_ids']=p.mapped(q['source_ids'])
        if not expired and set(q['source_ids'])<=ids:
            try: contract.qualify_question(q,out)
            except ValueError: continue
            out['eligible_questions'].append(q)
    out['eligibility']['evidence_ids']=sorted({f['source_id'] for f in contract.allowed_facts(out)})
    out['eligibility']['probability_eligible']=bool(out['eligible_questions'])
    if m['critical_evidence_lost'] or byte_size(out)>limit:
        out['eligibility'].update(eligibility_status='INPUT_TOO_LARGE',eligibility_reasons=['critical_evidence_cannot_be_preserved_within_contract'],
            conclusion_eligible=False,probability_eligible=False)
        out['eligible_questions']=[]
    elif expired:
        if out['eligibility']['eligibility_status']=='ELIGIBLE':
            out['eligibility'].update(eligibility_status='HISTORICAL_REPLAY_ONLY',eligibility_reasons=['forecast_window_already_ended'],conclusion_eligible=False)
        out['eligibility']['probability_reasons']=['historical_replay_no_forecast'];out['eligible_questions']=[]
    if byte_size(out)>limit:
        # Hard refusal, not a partially usable oversized model input.
        for name,events in list(out['sections'].items())+[('calendar',out['calendar_availability']['events'])]:
            group={'confirmed_facts':'main','existing_ai_hypotheses':'success',
                   'official_date_only':'official_background','official_unknown_time':'official_background',
                   'unverified_discoveries':'gdelt','calendar':'calendar'}.get(name)
            for e in events:
                m['omitted_events'].append({'category':group or name,'event_id':e.get('candidate_id',e.get('event_id')),
                                           'reason':'hard_budget_refusal'})
                if group:m['categories'][group]['included']-=1;m['categories'][group]['omitted']+=1
        out['sections']={key:[] for key in raw};out['calendar_availability']['events']=[]
        out['citations']=[];out['eligible_questions']=[];out['market_data']=None
        out['unknown_information']=['关键证据不能在预算内保留；不允许分析。']
        out['eligibility'].update(eligibility_status='INPUT_TOO_LARGE',conclusion_eligible=False,
            probability_eligible=False,evidence_ids=[])
        m['critical_evidence_lost']=True;m['all_main_events_preserved']=not bool(mains)
    m['after_bytes']=byte_size(out);m['saving_ratio']=round(1-m['after_bytes']/m['before_bytes'],6)
    m['references_before']=len(original['citations']);m['references_after']=len(out['citations'])
    m['omitted_events'].sort(key=lambda x:(x['category'],x['event_id'] or '',x['reason']))
    m['truncated_fields'].sort(key=lambda x:x['path'])
    return out,m
