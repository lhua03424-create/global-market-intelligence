"""Read-only, bounded BOJ evidence projection; no transport or storage writes."""
import copy
import re
from datetime import date
from . import candidates
from .boj_pdf import valid_url, canonical
from .ai_schema import InvalidAnalysis

INPUT_VERSION='boj-ai-input-v1'
PARAGRAPH_LIMIT=6
PARAGRAPH_BYTES=4500

def eligible(ref):
    e=ref.get('boj_evidence') or {}
    return (ref.get('source_code')=='BOJ' and ref.get('boj_document_status') in ('PARSED','PARTIAL')
        and valid_url(e.get('official_url')) and e.get('document_type')=='BOJ_STATEMENT_ON_MONETARY_POLICY'
        and ref.get('record_status')!='withdrawn' and not ref.get('uncertain_claim'))

def attach_previous(events):
    result=copy.deepcopy(events)
    refs=[r for c in result for r in c['evidence'] if eligible(r)]
    for r in refs:r.pop('boj_previous_decision',None)
    def dated(r):
        try:date.fromisoformat(r['boj_evidence'].get('statement_date'));return True
        except (ValueError,TypeError):return False
    refs=[r for r in refs if dated(r)]
    for r in refs:
        earlier=[p for p in refs if p['boj_evidence']['statement_date']<r['boj_evidence']['statement_date']]
        if not earlier:continue
        day=max(p['boj_evidence']['statement_date'] for p in earlier)
        choices={(p['boj_evidence']['official_url'],p['boj_evidence_version'],p['boj_evidence_input_hash']):p
            for p in sorted(earlier,key=lambda p:str(p['record_id'])) if p['boj_evidence']['statement_date']==day}
        if len(choices)==1:
            previous=copy.deepcopy(next(iter(choices.values())));previous.pop('boj_previous_decision',None)
            r['boj_previous_decision']=previous
    return result

def project(ref,original,historical=False):
    if not eligible(ref):raise InvalidAnalysis('invalid_official_evidence')
    e=ref['boj_evidence'];url=e['official_url']
    if canonical(original['url'])!=url:raise InvalidAnalysis('invalid_official_evidence')
    version=ref.get('boj_evidence_version');fingerprint=ref.get('boj_evidence_input_hash')
    if not version or not fingerprint:raise InvalidAnalysis('missing_citation')
    evidence_id='boj_'+candidates.digest([url,version,fingerprint])
    body=sorted({(c.get('page'),c.get('quote')) for c in e.get('citations',[]) if c.get('url')==url and type(c.get('page')) is int and c['page']>0 and c.get('quote')})
    if not body:raise InvalidAnalysis('missing_citation')
    references={};kind='boj_previous' if historical else 'boj_official'
    def cite(c):
        if not c or c.get('url')!=url or not any(page==c.get('page') and c.get('quote') and c['quote'] in quote for page,quote in body):
            raise InvalidAnalysis('missing_citation')
        quote=next(q for page,q in body if page==c['page'] and c['quote'] in q)
        identity=kind+'_'+candidates.digest([evidence_id,c['page'],quote])[:24]
        references[identity]=dict(source_id=identity,title=quote,url=url,input_table='boj_evidence',
            source_code='BOJ',evidence_type='official evidence',record_status=original.get('record_status'),uncertain_claim=original.get('uncertain_claim'),stance=original.get('stance'),
            reference_kind=kind,evidence_id=evidence_id,evidence_version=version,evidence_input_hash=fingerprint,page=c['page'])
        return identity
    def structured(value):
        value=copy.deepcopy(value)
        if not value:return value
        citations=value.pop('citations',None)
        single=value.pop('citation',None)
        if single:citations=[single]
        known=any(v is not None and v!='unknown' and v!=[] for v in value.values())
        if known and not citations:raise InvalidAnalysis('missing_citation')
        value['source_ids']=sorted({cite(c) for c in citations or []})
        for key,v in value.items():
            if isinstance(v,list):value[key]=sorted(v,key=candidates.encoded)
        return value
    rate=structured(e['overnight_call_rate']);vote=structured(e['vote'])
    meeting=structured(e.get('meeting_date'))
    proposals=[structured(p) for p in sorted(e.get('dissenting_proposals') or [],key=candidates.encoded)]
    others={k:structured(v) for k,v in sorted(e.get('other_rates',{}).items())}
    # Date/title are also tied to an actual PDF page, never a list entry.
    metadata=[]
    for token in (e['official_title'],):
        match=next(({'page':p,'quote':q,'url':url} for p,q in body if token in q),None)
        metadata.append(cite(match))
    day=e.get('statement_date')
    if day:
        d=date.fromisoformat(day);pattern=d.strftime('%B')+r'\s+'+str(d.day)+r',\s+'+str(d.year)
        match=next(({'page':p,'quote':q,'url':url} for p,q in body if re.search(pattern,q)),None)
        metadata.append(cite(match))
    required={(s['page'],q) for s in references.values() for p,q in body if p==s['page'] and s['title'] in q}
    ranked=sorted(body,key=lambda x:(x not in required,not bool(re.search(r'call rate|vote|propos|government bonds|ETF|J.REIT',x[1],re.I)),x))
    selected=[];size=0
    for item in ranked:
        n=len(item[1].encode('utf-8'))
        if len(selected)<PARAGRAPH_LIMIT and size+n<=PARAGRAPH_BYTES:selected.append(item);size+=n
        elif item in required:raise InvalidAnalysis('official_evidence_budget')
    paragraphs=[{'page':p,'source_id':cite({'page':p,'quote':q,'url':url})} for p,q in selected]
    result={'input_schema_version':INPUT_VERSION,'record_id':ref['record_id'],'evidence_id':evidence_id,
        'evidence_version':version,'evidence_input_hash':fingerprint,'official_title':e['official_title'],'official_url':url,
        'document_type':e['document_type'],'parse_status':ref['boj_document_status'],'statement_date':day,
        'meeting_date':meeting,'official_time':{'timezone':'Asia/Tokyo','raw':None,'local':None,'utc':None},
        'final_overnight_call_rate':rate,'vote':vote,'dissenting_alternatives':proposals,'other_rates':others,
        'metadata_source_ids':sorted(set(metadata)),'paragraphs':paragraphs,'paragraph_total':len(body),
        'sent_paragraphs':len(selected),'omitted_paragraphs':len(body)-len(selected),'evidence_truncated':len(selected)<len(body),
        'paragraph_limit':PARAGRAPH_LIMIT,'paragraph_byte_limit':PARAGRAPH_BYTES,'selected_paragraph_bytes':size,
        'unknown_fields':sorted(set(e.get('unknown_fields') or [])|{'official_time'}),'warnings':sorted(set(ref.get('boj_warnings') or [])),
        'context_type':'historical_background' if historical else 'current_decision','market_data_available':False,
        'evidence_boundary':'Official publication only; dissent is not the final decision. Never infer action or basis points from historical targets.'}
    if not historical:
        result['previous_decision_context']=None
        previous=ref.get('boj_previous_decision')
        if previous:
            if not eligible(previous) or not day or previous['boj_evidence']['statement_date']>=day:raise InvalidAnalysis('invalid_official_evidence')
            prior={k:previous.get(k) for k in original if k!='source_id'}
            context,refs=project(previous,prior,True)
            context['selection_basis']='unique nearest earlier locally verified statement; incomplete local coverage'
            result['previous_decision_context']=context
            references.update({s['source_id']:s for s in refs})
    return result,sorted(references.values(),key=lambda s:s['source_id'])
