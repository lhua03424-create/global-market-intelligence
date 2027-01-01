"""Bounded output for reports with cutoff after adoption; old bindings stay frozen."""
import copy
import json
import os
from datetime import datetime

ACTIVATED_AT='2026-12-01T10:37:50.012557+00:00'
VERSION='report-output-bounded-v1'


def applies(payload):
    return datetime.fromisoformat(payload['cutoff'].replace('Z','+00:00')) > datetime.fromisoformat(ACTIVATED_AT)


def token_limit():
    raw=os.environ.get('GMI_REPORT_AI_MAX_OUTPUT_TOKENS','3000')
    try:value=int(raw)
    except ValueError:raise ValueError('invalid_report_output_token_limit') from None
    if not 256<=value<=3000:raise ValueError('invalid_report_output_token_limit')
    return value


def bounded_schema(schema):
    result=copy.deepcopy(schema)
    def visit(node):
        kind=node['type']
        if kind=='string':node['maxLength']=min(node.get('maxLength',2000),240)
        elif kind=='array':
            node['maxItems']=min(node['maxItems'],3)
            visit(node['items'])
        elif kind=='object':
            for name,child in node['properties'].items():
                visit(child)
                if name=='source_ids':child['items']['maxLength']=96
                if name=='quote':child['maxLength']=600
                if name=='fact_basis':child['maxItems']=2
    visit(result)
    p=result['properties']
    p['conclusions']['maxItems']=3
    p['probability_questions']['maxItems']=0
    p['cannot_reliably_estimate']['maxItems']=3
    # IDs are exact, not generated text. Retain a sufficient bounded collection.
    p['evidence_ids']['maxItems']=32
    p['evidence_ids']['items']['maxLength']=96
    p['unknown_information']['maxItems']=16
    return result


def maximum_json_bytes(schema):
    """Conservative UTF-8 bound, also covering ensure_ascii=True surrogate escapes."""
    if 'enum' in schema:
        return max(len(json.dumps(x,ensure_ascii=True,separators=(',',':')).encode()) for x in schema['enum'])
    kind=schema['type']
    if kind=='string':return 2+12*schema['maxLength']
    if kind=='boolean':return 5
    if kind=='integer':return max(len(str(schema['minimum'])),len(str(schema['maximum'])))
    if kind=='array':
        count=schema['maxItems'];return 2+count*maximum_json_bytes(schema['items'])+max(0,count-1)
    if kind=='object':
        fields=schema['properties']
        return 2+sum(len(json.dumps(k,ensure_ascii=True).encode())+1+maximum_json_bytes(v) for k,v in fields.items())+max(0,len(fields)-1)
    raise ValueError('unbounded_output_schema')


def mandatory_fields_fit(payload,schema,empty_result,shape):
    # Never shorten bound facts/unknowns to make the schema fit: refuse instead.
    try:shape(empty_result(payload),schema)
    except ValueError:return False
    return True
