"""Deterministic bounded ECB input and local-only previous-decision context."""
import copy
import re
from datetime import date
from . import candidates
from .ecb_evidence import valid_url,RATE_NAMES
from .ai_schema import InvalidAnalysis

INPUT_VERSION='ecb-ai-input-v1'
PARAGRAPH_LIMIT=6
PARAGRAPH_BYTES=6000
HISTORY_LIMIT=2
HISTORY_BYTES=2500
TOPICS=(('rates',r'deposit facility|main refinancing operations|marginal lending facility|three key ECB interest rates|basis points|with effect from'),
    ('inflation',r'inflation'),('growth',r'economic activity|growth|economy'),
    ('purchases',r'\bAPP\b|\bPEPP\b|asset purchase|pandemic emergency purchase'),
    ('liquidity',r'reinvest|liquidity|refinancing|TLTRO'),
    ('guidance',r'data.dependent|meeting.by.meeting|outlook|future|instruments|not pre.committ'),
    ('vote',r'\bvot(?:e|es|ing|ed)\b|unanimous|dissent'))


def eligible(ref):
    e=ref.get('ecb_evidence') or {}
    return (ref.get('source_code') in ('ECB','ECB_MPD') and ref.get('ecb_document_status') in ('PARSED','PARTIAL')
        and valid_url(e.get('official_url')) and e.get('document_type')=='ECB_MONETARY_POLICY_DECISION')


def dated(ref):
    try:date.fromisoformat(ref['ecb_evidence'].get('publication_date'))
    except (ValueError,TypeError):return False
    return ref.get('record_status')!='withdrawn' and not ref.get('uncertain_claim')


def attach_previous(events):
    """Nearest earlier date among locally stored validated decisions, not a full calendar."""
    output=copy.deepcopy(events)
    refs=[r for c in output for r in c['evidence'] if eligible(r)]
    for ref in refs:ref.pop('ecb_previous_decision',None)
    refs=[r for r in refs if dated(r)]
    for ref in refs:
        day=ref['ecb_evidence']['publication_date']
        earlier=[r for r in refs if r['ecb_evidence']['publication_date']<day]
        if earlier:
            nearest=max(r['ecb_evidence']['publication_date'] for r in earlier)
            choices={ (r['ecb_evidence']['official_url'],r['ecb_evidence_version'],r['ecb_evidence_input_hash']):r
                for r in sorted(earlier,key=lambda r:str(r['record_id'])) if r['ecb_evidence']['publication_date']==nearest}
            if len(choices)==1:
                previous=copy.deepcopy(next(iter(choices.values())))
                previous.pop('ecb_previous_decision',None)
                ref['ecb_previous_decision']=previous
    return output


def project(ref,original,historical=False):
    e=ref['ecb_evidence'];url=e['official_url']
    if not eligible(ref) or url!=original['url']:raise InvalidAnalysis('invalid_official_evidence')
    body=sorted(set(e.get('statement_body') or []))
    available={c['quote']:c for c in e.get('citations',[]) if c.get('url')==url}
    ranked=[]
    for quote in body:
        tags=[name for name,pattern in TOPICS if re.search(pattern,quote,re.I)]
        if tags and quote in available and (not historical or 'rates' in tags):
            ranked.append((next(i for i,t in enumerate(TOPICS) if t[0] in tags),quote,tags))
    ranked.sort(key=lambda r:(r[0],r[1]))
    limit=HISTORY_LIMIT if historical else PARAGRAPH_LIMIT;budget=HISTORY_BYTES if historical else PARAGRAPH_BYTES
    selected=[];used=0
    for _,quote,tags in ranked:
        if len(selected)>=limit:break
        size=len(quote.encode('utf-8'))
        if used+size<=budget:selected.append((quote,tags));used+=size
    version=ref['ecb_evidence_version'];hash_=ref['ecb_evidence_input_hash'];refs=[];ids={}
    kind='ecb_previous' if historical else 'ecb_official'
    def source(quote,position):
        identity=kind+'_'+candidates.digest([ref['record_id'],version,hash_,position,quote])[:24]
        refs.append(dict(original,title=quote,source_id=identity,input_table='ecb_evidence',reference_kind=kind,
            evidence_version=version,evidence_input_hash=hash_,position=position,url=url))
        return identity
    paragraphs=[]
    for quote,tags in selected:
        identity=source(quote,available[quote]['position']);ids[quote]=identity
        paragraphs.append({'source_id':identity,'topics':tags,'position':available[quote]['position']})
    def cited(c):return bool(c and c.get('url')==url and c.get('quote') in ids)
    def support(items):return sorted({ids[c['quote']] for c in items if cited(c)})
    def excerpts(items):return [{'quote':c['quote'],'source_id':ids[c['quote']]} for c in sorted(items or [],key=lambda c:c['quote']) if cited(c)] or None
    rates={};unknown=set(e.get('unknown_fields') or [])
    for name in RATE_NAMES:
        rate=e.get('rates',{}).get(name) or {};citations=rate.get('citations') or []
        complete=bool(citations) and all(cited(c) for c in citations)
        rates[name]={k:rate.get(k) if complete else 'unknown' if k=='action' else None
            for k in ('value','unit','action','basis_points','effective_date')}
        rates[name]['source_ids']=support(citations) if complete else []
        for k,v in rates[name].items():
            if v is None or v=='unknown':unknown.add('rates.'+name+'.'+k)
    metadata=[]
    if e.get('publication_date_raw'):metadata.append(source(e['publication_date_raw'],'metadata:publication_date'))
    time=e.get('official_time') or {};meeting=e.get('meeting_date')
    if time.get('raw'):metadata.append(source(time['raw'],'metadata:official_time'))
    result={'input_schema_version':INPUT_VERSION,'record_id':ref['record_id'],'official_title':e['official_title'],
        'official_url':url,'document_type':e['document_type'],'evidence_version':version,'evidence_input_hash':hash_,
        'parse_status':ref['ecb_document_status'],'decision_date':e.get('publication_date'),
        'official_time':copy.deepcopy(time),'meeting_date':meeting.get('date') if meeting and cited(meeting.get('citation')) else None,
        'rates':rates,'paragraph_total':len(body),'sent_paragraphs':len(selected),'omitted_paragraphs':len(body)-len(selected),
        'evidence_truncated':len(selected)<len(body),'paragraph_limit':limit,'paragraph_byte_limit':budget,
        'selected_paragraph_bytes':used,'paragraphs':paragraphs,'metadata_source_ids':metadata,
        'warnings':sorted(set(ref.get('ecb_warnings') or [])),'market_data_available':False,
        'context_type':'historical_background' if historical else 'current_decision'}
    if not historical:
        for name in ('APP','PEPP','reinvestment_policy','liquidity_operations_policy','inflation_assessment','growth_assessment','forward_guidance','vote'):
            result[name]=excerpts(e.get(name))
            if result[name] is None:unknown.add(name)
    if result['meeting_date'] is None:unknown.add('meeting_date')
    if result['decision_date'] is None:unknown.add('decision_date')
    if not time.get('utc'):unknown.add('official_time')
    result['unknown_fields']=sorted(unknown)
    result['evidence_boundary']='Official ECB publication and assessments; not verified economic outcomes or market impact.'
    if not historical:
        result['previous_decision_context']=None
        previous=ref.get('ecb_previous_decision')
        if previous and eligible(previous) and dated(previous) and dated(ref) and previous['ecb_evidence']['publication_date']<e['publication_date']:
            prior_source={k:previous.get(k) for k in original if k!='source_id'}
            context,prior_refs=project(previous,prior_source,historical=True)
            context['selection_basis']='unique_nearest_earlier_locally_verified_decision; local coverage may be incomplete'
            result['previous_decision_context']=context;refs.extend(prior_refs)
    return result,refs
