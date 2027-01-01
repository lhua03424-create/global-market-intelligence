"""Closed Structured Outputs contract plus local evidence checks."""
import json
import re
import copy

from .candidates import ASSETS

SCHEMA_VERSION = 'asset-explanation-v1'


def obj(properties):
    return {'type':'object','properties':properties,'required':list(properties),'additionalProperties':False}


TEXT = {'type':'string'}
IDS = {'type':'array','items':TEXT}
QUOTE = obj({'quote':TEXT,'source_ids':IDS})
NOTE = obj({'text_zh':TEXT,'source_ids':IDS})
ASSET = obj({'transmission_mechanism_zh':TEXT,
             'direction':{'type':'string','enum':['up','down','mixed','neutral','unknown']},
             'time_horizon':{'type':'string','enum':['0-24h','1-7d','8-30d']},
             'confidence':{'type':'string','enum':['low','medium','high']},'source_ids':IDS})
SCHEMA = obj({'label':{'type':'string','enum':['AI_ANALYSIS']},
              'epistemic_status':{'type':'string','enum':['hypothesis']},
              'summary_zh':NOTE,'confirmed_facts':{'type':'array','items':QUOTE},
              'unknown_information':{'type':'array','items':TEXT},
              'conflicting_claims':{'type':'array','items':QUOTE},
              'assets':obj({asset:ASSET for asset in ASSETS}),
              'strongest_counter_evidence':NOTE,
              'evidence_that_would_change_assessment':{'type':'array','items':NOTE}})

FED_SCHEMA_VERSION='asset-explanation-fed-v1'
FED_SCHEMA=copy.deepcopy(SCHEMA)
for spec in FED_SCHEMA['properties']['assets']['properties'].values():
    spec['properties'].update({'assessment_type':{'type':'string','enum':['hypothesis']},
        'official_facts':{'type':'array','items':QUOTE},'unknown_information':{'type':'array','items':TEXT},
        'validation_signals':{'type':'array','items':NOTE}})
    spec['required']=list(spec['properties'])


ECB_SCHEMA_VERSION='asset-explanation-ecb-v1'
ECB_SCHEMA=copy.deepcopy(FED_SCHEMA)
for spec in ECB_SCHEMA['properties']['assets']['properties'].values():
    spec['properties']['historical_context_facts']={'type':'array','items':QUOTE}
    spec['required']=list(spec['properties'])


BOJ_SCHEMA_VERSION='asset-explanation-boj-v1'
BOJ_SCHEMA=copy.deepcopy(ECB_SCHEMA)

def schema_for(payload):return BOJ_SCHEMA if payload.get('boj_official_evidence') else ECB_SCHEMA if payload.get('ecb_official_evidence') else FED_SCHEMA if payload.get('fed_official_evidence') else SCHEMA


def schema_version(payload):return BOJ_SCHEMA_VERSION if payload.get('boj_official_evidence') else ECB_SCHEMA_VERSION if payload.get('ecb_official_evidence') else FED_SCHEMA_VERSION if payload.get('fed_official_evidence') else SCHEMA_VERSION


class InvalidAnalysis(ValueError):
    def __init__(self, kind):
        self.kind = kind
        super().__init__(kind)


def shape(value, schema):
    """Validate precisely the small type/enum/closed-object subset used above."""
    kind = schema['type']
    if kind == 'object':
        if not isinstance(value,dict) or set(value) != set(schema['properties']):
            raise InvalidAnalysis('schema_error')
        for key, child in schema['properties'].items(): shape(value[key],child)
    elif kind == 'array':
        if not isinstance(value,list) or len(value) > 100: raise InvalidAnalysis('schema_error')
        for item in value: shape(item,schema['items'])
    elif kind == 'string':
        if not isinstance(value,str) or not value.strip() or len(value) > 12000: raise InvalidAnalysis('schema_error')
        if 'enum' in schema and value not in schema['enum']: raise InvalidAnalysis('schema_error')
    else:
        raise InvalidAnalysis('schema_error')


def validate(analysis, payload):
    shape(analysis,schema_for(payload))
    if set(payload.get("analysis_asset_classes", ASSETS)) != set(analysis["assets"]):
        raise InvalidAnalysis("schema_error")
    sources = {source['source_id']:source for source in payload['sources']}

    def citations(item, required=False):
        ids = item['source_ids']
        if len(ids) != len(set(ids)) or any(identity not in sources for identity in ids):
            raise InvalidAnalysis('unknown_source_id')
        if required and not ids: raise InvalidAnalysis('missing_citation')

    citations(analysis['summary_zh'], True)
    if not re.search(r'[\u4e00-\u9fff]',analysis['summary_zh']['text_zh']):
        raise InvalidAnalysis('summary_not_chinese')
    for name in ('confirmed_facts','conflicting_claims'):
        for fact in analysis[name]:
            citations(fact,True)
            if not all(fact['quote'] == sources[identity]['title'] for identity in fact['source_ids']):
                raise InvalidAnalysis('unsupported_fact')
            if name == 'confirmed_facts' and any(sources[i]['evidence_type'] != 'official evidence' or
                    sources[i]['record_status'] == 'withdrawn' or sources[i]['uncertain_claim'] for i in fact['source_ids']):
                raise InvalidAnalysis('unconfirmed_fact')
            if name=='confirmed_facts' and payload.get('ecb_official_evidence') and any(sources[i].get('reference_kind')!='ecb_official' for i in fact['source_ids']):
                raise InvalidAnalysis('unsupported_fact')
    if payload.get('boj_official_evidence'):
        for fact in analysis['confirmed_facts']:
            if any(sources[i].get('reference_kind')!='boj_official' for i in fact['source_ids']):raise InvalidAnalysis('unsupported_fact')
    for asset in analysis['assets'].values():
        citations(asset,asset['direction'] != 'unknown')
        if payload.get('fed_official_evidence') or payload.get('ecb_official_evidence') or payload.get('boj_official_evidence'):
            if not asset['unknown_information'] or not asset['validation_signals']:raise InvalidAnalysis('missing_uncertainty')
            for fact in asset['official_facts']:
                citations(fact,True)
                kind='boj_official' if payload.get('boj_official_evidence') else 'ecb_official' if payload.get('ecb_official_evidence') else 'fed_official'
                if any(sources[i].get('reference_kind')!=kind or fact['quote']!=sources[i]['title'] for i in fact['source_ids']):
                    raise InvalidAnalysis('unsupported_fact')
                if any(sources[i]['evidence_type']!='official evidence' or sources[i]['record_status']=='withdrawn' or sources[i]['uncertain_claim'] for i in fact['source_ids']):
                    raise InvalidAnalysis('unconfirmed_fact')
            for signal in asset['validation_signals']:citations(signal)
        if payload.get('ecb_official_evidence') or payload.get('boj_official_evidence'):
            if asset['direction']!='unknown' or asset['confidence']!='low':raise InvalidAnalysis('missing_market_data')
            for fact in asset['historical_context_facts']:
                citations(fact,True)
                if any(sources[i].get('reference_kind')!=('boj_previous' if payload.get('boj_official_evidence') else 'ecb_previous') or fact['quote']!=sources[i]['title'] or
                    sources[i]['evidence_type']!='official evidence' or sources[i]['record_status']=='withdrawn' or
                    sources[i]['uncertain_claim'] for i in fact['source_ids']):raise InvalidAnalysis('unsupported_fact')
        official = payload.get('official_evidence', [])
        if official and not any(e['action_counts'].get(action,0) for e in official
                                for action in ('added','modified','removed')) and asset['direction'] != 'unknown':
            raise InvalidAnalysis('unknown_action_direction')
        if payload['evidence_status'] == 'conflicting' and asset['confidence'] != 'low':
            raise InvalidAnalysis('conflict_confidence')
    citations(analysis['strongest_counter_evidence'])
    for item in analysis['evidence_that_would_change_assessment']: citations(item)
    if not analysis['unknown_information'] or not analysis['evidence_that_would_change_assessment']:
        raise InvalidAnalysis('missing_uncertainty')
    if payload['evidence_status'] == 'conflicting':
        stances = {sources[i]['stance'] for fact in analysis['conflicting_claims'] for i in fact['source_ids']}
        if not {'asserted','denied'} <= stances: raise InvalidAnalysis('missing_conflict')
    # Exact extracts are the only factual fields. Free text remains a hypothesis;
    # guard against new numeric assertions, tickers, URLs and explicit advice.
    free_text = [analysis['summary_zh']['text_zh'],*analysis['unknown_information'],
                 analysis['strongest_counter_evidence']['text_zh'],
                 *(item['text_zh'] for item in analysis['evidence_that_would_change_assessment']),
                 *(item['transmission_mechanism_zh'] for item in analysis['assets'].values())]
    if payload.get('fed_official_evidence') or payload.get('ecb_official_evidence') or payload.get('boj_official_evidence'):
        for asset in analysis['assets'].values():
            free_text.extend(asset['unknown_information'])
            free_text.extend(item['text_zh'] for item in asset['validation_signals'])
    source_text = json.dumps({'sources':[{key:source.get(key) for key in ('title','published_at','filing_metadata')}
                              for source in payload['sources']],
                             'official_evidence':payload.get('official_evidence',[]),
                             'fed_official_evidence':payload.get('fed_official_evidence',[]),
                             'boj_official_evidence':payload.get('boj_official_evidence',[]),
                             'ecb_official_evidence':payload.get('ecb_official_evidence',[])},ensure_ascii=False)
    numbers = set(re.findall(r'\d+(?:[.,]\d+)*',source_text))
    for text in free_text:
        if not set(re.findall(r'\d+(?:[.,]\d+)*',text)) <= numbers: raise InvalidAnalysis('new_numeric_claim')
        if re.search(r'https?://|\$[A-Z]{1,6}\b|\b(?:NASDAQ|NYSE):|目标价|建议买入|建议卖出|保证获利|概率为|price target',text,re.I):
            raise InvalidAnalysis('forbidden_prediction_or_advice')
        if (payload.get('fed_official_evidence') or payload.get('ecb_official_evidence') or payload.get('boj_official_evidence')) and re.search(r'已经(?:上涨|下跌|走高|走低)|保证收益|收益保证|\b(?:has|have) already (?:risen|fallen|rallied)|guaranteed returns',text,re.I):
            raise InvalidAnalysis('forbidden_prediction_or_advice')
    return analysis
