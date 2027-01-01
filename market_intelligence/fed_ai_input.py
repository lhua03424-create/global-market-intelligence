"""Bounded FOMC input projection and IANA time conversion; strictly offline."""
import re
from datetime import datetime,timezone
from zoneinfo import ZoneInfo,ZoneInfoNotFoundError
from . import candidates
from .fed_evidence import valid_url
from .ai_schema import InvalidAnalysis

INPUT_VERSION='fed-ai-input-v1'
PARAGRAPH_LIMIT=6
PARAGRAPH_BYTES=6000
TOPICS=(('rate_decision',r'target range|federal funds rate'),
        ('voting',r'Voting (?:for|against)|\bvote\b'),
        ('inflation',r'inflation|price stability'),
        ('employment_activity',r'employment|job gains|economic activity|workforce|productivity'),
        ('policy_outlook',r'outlook|uncertainty|determine|expects|risks|stance|met on|meeting of'),
        ('balance_sheet',r'holdings|balance sheet|securities|ample reserves'))


def official_time(e):
    result={'raw':e.get('release_time_raw'),'official_timezone':e.get('release_timezone'),
            'zone':'America/New_York','local':None,'utc':None,'warning':None}
    if not all(e.get(k) for k in ('publication_date','release_time','release_timezone')):
        result['warning']='explicit_release_time_missing';return result
    match=re.fullmatch(r'(\d{1,2}):(\d{2})\s*([ap])\.m\.',e['release_time'],re.I)
    if not match:result['warning']='release_time_format_unknown';return result
    try:
        hour=int(match[1]);minute=int(match[2])
        if not 1<=hour<=12 or not 0<=minute<60:raise ValueError()
        day=datetime.strptime(e['publication_date'],'%Y-%m-%d')
        naive=day.replace(hour=hour%12+(12 if match[3].lower()=='p' else 0),minute=minute)
        zone=ZoneInfo('America/New_York');valid={}
        for fold in (0,1):
            local=naive.replace(tzinfo=zone,fold=fold);utc=local.astimezone(timezone.utc)
            if utc.astimezone(zone).replace(tzinfo=None)==naive and local.tzname()==e['release_timezone']:
                valid[utc.isoformat()]=local.isoformat()
        if len(valid)!=1:result['warning']='release_timezone_mismatch_or_invalid_local_time'
        else:result['utc'],result['local']=next(iter(valid.items()))
    except ZoneInfoNotFoundError:result['warning']='iana_timezone_data_unavailable'
    except ValueError:result['warning']='release_time_invalid'
    return result


def project(ref,original):
    e=ref['fed_evidence'];url=e['official_url']
    if not valid_url(url) or url!=original['url'] or e.get('document_type')!='FOMC_MONETARY_POLICY_STATEMENT':
        raise InvalidAnalysis('invalid_official_evidence')
    body=sorted(set(e.get('statement_body') or []));available={c['quote']:c for c in e.get('citations',[]) if c.get('url')==url}
    ranked=[]
    for quote in body:
        tags=[name for name,pattern in TOPICS if re.search(pattern,quote,re.I)]
        if tags and quote in available:ranked.append((next(i for i,t in enumerate(TOPICS) if t[0] in tags),quote,tags))
    ranked.sort(key=lambda r:(r[0],r[1]));selected=[];used=0
    for _,quote,tags in ranked:
        if len(selected)>=PARAGRAPH_LIMIT:break
        size=len(quote.encode('utf-8'))
        if used+size>PARAGRAPH_BYTES:continue
        selected.append((quote,tags));used+=size
    version=ref['fed_evidence_version'];evidence_hash=ref['fed_evidence_input_hash'];refs=[]
    def reference(quote,position):
        identity='fed_'+candidates.digest([ref['record_id'],version,evidence_hash,position,quote])[:24]
        refs.append(dict(original,title=quote,source_id=identity,input_table='fed_evidence',reference_kind='fed_official',
                         evidence_version=version,evidence_input_hash=evidence_hash,position=position,url=url))
        return identity
    paragraphs=[];ids={}
    for quote,tags in selected:
        identity=reference(quote,available[quote]['position']);ids[quote]=identity
        paragraphs.append({'quote':quote,'topics':tags,'position':available[quote]['position'],'source_id':identity})
    metadata_ids=[]
    for key in ('publication_date_raw','release_time_raw'):
        if e.get(key):metadata_ids.append(reference(e[key],'metadata:'+key))
    def cited(value):
        return bool(value and value.get('quote') in ids and value.get('url')==url)
    def support(values):return sorted({ids[c['quote']] for c in values if cited(c)})
    target=e.get('target_range');target_ok=target and cited(target.get('citation'))
    action_ok=cited((e.get('action_basis') or {}).get('citation'))
    vote=e.get('vote') or {};vote_cites=[vote.get('citation'),vote.get('count_citation')]+(vote.get('additional_citations') or [])
    vote_ids=support(vote_cites)
    vote_result='unknown'
    if cited(vote.get('count_citation')):vote_result=vote.get('result','unknown')
    elif any(cited(c) and 'Voting against' in c['quote'] for c in vote_cites):vote_result='dissent'
    elif cited(vote.get('citation')) and vote.get('result')=='no_dissent_reported':vote_result='no_dissent_reported'
    def names(key):
        citations=[vote.get('citation')] if key=='for_members' else [vote.get('citation')]+(vote.get('additional_citations') or [])
        supported=any(cited(c) and (key=='for_members' or 'Voting against' in c['quote']) for c in citations)
        if key=='against_members' and cited(vote.get('count_citation')) and vote.get('against_count')==0:return []
        return sorted(vote[key]) if vote.get(key) is not None and supported else None
    release=official_time(e)
    policy=[{'quote':c['quote'],'source_id':ids[c['quote']]} for c in (e.get('balance_sheet_policy') or []) if cited(c)]
    unknown=set(e.get('unknown_fields') or [])
    result={'input_schema_version':INPUT_VERSION,'record_id':ref['record_id'],'official_title':e['official_title'],
        'official_url':url,'document_type':e['document_type'],'parse_status':ref.get('fed_document_status','PARTIAL'),
        'evidence_version':version,'evidence_input_hash':evidence_hash,'publication_date':e.get('publication_date'),
        'official_release_time':release,'meeting_date':e.get('meeting_date',{}).get('raw') if e.get('meeting_date') and cited(e['meeting_date'].get('citation')) else None,
        'target_range':{k:target[k] for k in ('lower','upper','unit','raw')} if target_ok else None,
        'rate_action':e.get('rate_action','unknown') if action_ok else 'unknown',
        'effective_time':e['effective_time'].get('date') if e.get('effective_time') and cited(e['effective_time'].get('citation')) else None,
        'vote':{'for_count':vote.get('for_count') if cited(vote.get('count_citation')) else None,
                'against_count':vote.get('against_count') if cited(vote.get('count_citation')) else None,
                'for_members':names('for_members'),'against_members':names('against_members'),
                'result':vote_result,'source_ids':vote_ids},
        'balance_sheet_policy':policy or None,'implementation_note_links':sorted(set(e.get('implementation_note_links') or [])),
        'implementation_notes_read':False,'paragraph_total':len(body),'sent_paragraphs':len(selected),
        'omitted_paragraphs':len(body)-len(selected),'evidence_truncated':len(selected)<len(body),
        'paragraph_limit':PARAGRAPH_LIMIT,'paragraph_byte_limit':PARAGRAPH_BYTES,'selected_paragraph_bytes':used,
        'paragraphs':paragraphs,'metadata_source_ids':metadata_ids,
        'field_source_ids':{'target_range':support([target.get('citation')]) if target else [],
                            'rate_action':support([(e.get('action_basis') or {}).get('citation')])},
        'warnings':sorted(set(ref.get('fed_warnings') or [])|({release['warning']} if release['warning'] else set())),
        'market_data_available':False,
        'evidence_boundary':'Official publication and Committee assessments, not independently verified economic outcomes or market impact.'}
    for key in ('meeting_date','effective_time','target_range','balance_sheet_policy'):
        if result[key] is None:unknown.add(key)
    for key,value in result['vote'].items():
        if value is None or value=='unknown':unknown.add('vote.'+key)
    if not release['utc']:unknown.add('release_time_utc')
    if result['rate_action']=='unknown':unknown.add('rate_action')
    result['unknown_fields']=sorted(unknown)
    return result,refs
