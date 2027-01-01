"""Deterministic bounded OFAC projection. No network, credentials or database writes."""
from collections import Counter
from . import candidates
from .ofac_evidence import valid_url
from .ai_schema import InvalidAnalysis

INPUT_VERSION = 'ofac-ai-input-v1'
OBJECT_LIMIT = 5
DETAIL_BYTE_LIMIT = 6500
FIELDS = ('action','name','object_type','countries_regions','aliases','addresses',
          'identifiers','programs','record_phase','official_excerpt','source_url')
MISSING_FIELDS = ('name','object_type','action','countries_regions','aliases','addresses','identifiers','programs')


def canonical(value):
    if isinstance(value, dict): return {k:canonical(v) for k,v in sorted(value.items())}
    if isinstance(value, list): return sorted((canonical(v) for v in value), key=candidates.encoded)
    return value


def project(ref, original):
    evidence = ref['ofac_evidence']
    url = evidence['official_url']
    if not valid_url(url) or url != original['url']: raise InvalidAnalysis('invalid_official_evidence')
    objects = []
    for raw in evidence.get('objects', []):
        item = {k:canonical(raw.get(k)) for k in FIELDS}
        item['action'] = item['action'] if item['action'] in ('added','modified','removed') else 'unknown'
        item['object_type'] = item['object_type'] or 'unknown'
        if item['source_url'] != url: raise InvalidAnalysis('invalid_official_evidence')
        item['missing_fields'] = [k for k in MISSING_FIELDS if not item[k] or item[k]=='unknown']
        objects.append(item)
    # Current entries first, then the most explicit fields, then stable content order.
    objects.sort(key=lambda x:(x['record_phase']=='prior',len(x['missing_fields']),candidates.encoded(x)))
    selected=[]; used=0; oversized=0
    for item in objects:
        if len(selected)>=OBJECT_LIMIT: break
        size=len(candidates.encoded(item).encode('utf-8'))
        if used+size>DETAIL_BYTE_LIMIT:
            oversized+=1
            continue
        selected.append(item);used+=size
    version=ref.get('ofac_evidence_version')
    evidence_hash=ref['ofac_evidence_input_hash']
    refs=[]
    # Only the official title and actually selected object excerpts are citable.
    quotes=[evidence['official_title']]+[x['official_excerpt'] for x in selected if x['official_excerpt']]
    for quote in sorted(set(quotes)):
        identity='ofac_'+candidates.digest([ref['record_id'],version,evidence_hash,quote])[:24]
        refs.append(dict(original,source_id=identity,title=quote,url=url,input_table='ofac_evidence',
                         reference_kind='enhanced_official',evidence_version=version,evidence_input_hash=evidence_hash))
    quote_ids={r['title']:r['source_id'] for r in refs}
    for item in selected: item['source_id']=quote_ids.get(item['official_excerpt'])
    status=ref.get('ofac_parse_status')
    status=status if status in ('PARSED','PARTIAL') else 'PARTIAL'
    warnings=sorted(set(ref.get('ofac_warnings') or []))
    if not ref.get('ofac_parse_status'): warnings.append('parse_status_unavailable')
    result={'input_schema_version':INPUT_VERSION,'record_id':ref['record_id'],
        'official_title':evidence['official_title'],'action_date':evidence.get('action_date'),
        'official_url':url,'evidence_version':version,'evidence_input_hash':evidence_hash,
        'parse_status':status,'program_codes':canonical(evidence.get('sanctions_programs')),
        'program_names':canonical(evidence.get('sanctions_program_names')),
        'object_total':len(objects),'object_type_counts':dict(sorted(Counter(x['object_type'] for x in objects).items())),
        'action_counts':dict(sorted(Counter(x['action'] for x in objects).items())),
        'missing_field_counts':{k:sum(k in x['missing_fields'] for x in objects) for k in MISSING_FIELDS},
        'missing_page_fields':[k for k in ('action_date','sanctions_program_names') if not evidence.get(k)],
        'warnings':warnings,'unknown_scope':'unparsed content may contain additional objects or actions' if status=='PARTIAL' else None,
        'sent_objects':len(selected),'omitted_objects':len(objects)-len(selected),
        'evidence_truncated':len(selected)<len(objects),'oversized_objects_skipped':oversized,
        'object_limit':OBJECT_LIMIT,'detail_byte_limit':DETAIL_BYTE_LIMIT,'objects':selected,
        'source_ids':[x['source_id'] for x in refs],
        'evidence_boundary':'Official publication only; allegations are not independently verified. Counts cover parsed entries, not unique subjects.'}
    return result,refs
