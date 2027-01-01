"""Append an immutable URL-only report correction from its frozen candidate batch."""
import copy
import hashlib
import json
import os
import sqlite3
from contextlib import closing
from urllib.parse import urlsplit, urlunsplit
from . import report_builder as reports, report_analysis, reference_urls

REASON='official_reference_url_identity_parameter_repair_not_news_revision'


def project(old, snapshots):
    result=copy.deepcopy(old)
    by_id={row['candidate_id']:row for row in snapshots}
    audit=[]
    for event in result['events']:
        candidate=by_id.get(event['candidate_id'])
        if candidate is None:raise ValueError('frozen_candidate_missing')
        originals={}
        for evidence in candidate['evidence']:
            sid='src_'+reports.digest([evidence['input_table'],evidence['record_id']])[:20]
            originals.setdefault(sid,[]).append(evidence)
        for ref in event['references']:
            if not ref.get('official'):continue
            old_url=ref.get('url')
            matches=[e for sid in ref['source_ids'] for e in originals.get(sid,[])]
            exact=[]
            for e in matches:
                u=urlsplit(e.get('url') or '')
                stripped=urlunsplit((u.scheme,u.netloc,u.path,'',''))
                if old_url in (e.get('url'),stripped):exact.append(e)
            if len({e.get('url') for e in exact})>1:raise ValueError('ambiguous_original_reference')
            source=exact[0]['source_code'] if exact else event['publication'].get('source_code')
            original=exact[0]['url'] if exact else old_url
            check=reference_urls.inspect(original,source,True)
            if source=='EIA' and urlsplit(original or '').path=='/todayinenergy/detail.php' and not check['canonical_url']:
                raise ValueError('original_eia_identity_unrecoverable')
            ref.update(url=check['canonical_url'],url_status=check['status'],url_audits=[check])
            audit.append({'candidate_id':event['candidate_id'],'source_ids':ref['source_ids'],
                          'old_url_sha256':hashlib.sha256(str(old_url).encode()).hexdigest(),
                          'original_url_sha256':check['original_sha256'],'status':check['status']})
    # Only references and correction metadata differ; never regenerate facts or calendar.
    for prior,new in zip(old['events'],result['events']):
        assert {k:v for k,v in prior.items() if k!='references'}=={k:v for k,v in new.items() if k!='references'}
    meta=result['metadata']
    meta.update(supersedes_report_id=old['metadata']['report_id'],correction_reason=REASON,
                correction_rule_version=reference_urls.VERSION)
    identity=reports.digest([old['metadata']['report_id'],old['report_content_hash'],reference_urls.VERSION,audit,result['events']])
    meta['report_id']=identity
    result['report_content_hash']=reports.digest(reports.semantic({k:v for k,v in result.items() if k!='report_content_hash'}))
    return result,audit


def correct(report_id):
    with report_analysis.readonly_guard():
        old=report_analysis.load_report(report_id)
        batch=old['metadata']['candidate_batch_id']
        path=reports.DATA_DIR/'news.candidates.sqlite3'
        with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as conn:
            rows=[json.loads(row[0]) for row in conn.execute('SELECT snapshot FROM candidate_results WHERE batch_id=?',(batch,))]
        if not rows:raise ValueError('frozen_batch_missing')
        # Existing raw EIA records must still agree with the frozen batch; do not guess IDs.
        with closing(sqlite3.connect((reports.DATA_DIR/'news.sqlite3').resolve().as_uri()+'?mode=ro',uri=True)) as conn:
            shown={e['candidate_id'] for e in old['events']}
            for candidate in rows:
                if candidate['candidate_id'] not in shown:continue
                for e in candidate['evidence']:
                    if e['source_code']=='EIA' and e['input_table']=='news':
                        row=conn.execute('SELECT url FROM news WHERE id=?',(e['record_id'],)).fetchone()
                        if row is None or row[0]!=e['url']:raise ValueError('original_eia_snapshot_mismatch')
        result,audit=project(old,rows)
        identity=result['metadata']['report_id']
        parent=reports.DATA_DIR/'reports'/'history'; final=parent/identity
        metadata={'report_id':identity,'content_hash':result['report_content_hash'],
                  'cutoff':old['metadata']['cutoff'],'batch_id':batch,
                  'supersedes_report_id':report_id,'correction_reason':REASON,
                  'correction_rule_version':reference_urls.VERSION,'url_audit':audit}
        values={'report.json':json.dumps(result,ensure_ascii=False,sort_keys=True,indent=2),
                'report.md':'报告ID：`'+identity+'`\n\n'+reports.markdown(result),
                'metadata.json':json.dumps(metadata,ensure_ascii=False,sort_keys=True,indent=2)}
        if final.exists():
            for name,text in values.items():
                if (final/name).read_text(encoding='utf-8')!=text:raise ValueError('correction_collision')
        else:
            stage=parent/('.tmp-url-'+identity)
            stage.mkdir()
            try:
                for name,text in values.items():
                    raw=text.encode('utf-8')
                    if len(raw)>reports.MAX_BYTES:raise ValueError('report_output_limit')
                    with (stage/name).open('xb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
                report_analysis.load_report(report_id) # Original still validates before publication.
                os.replace(stage,final)
            finally:
                if stage.exists():
                    for name in values:(stage/name).unlink(missing_ok=True)
                    stage.rmdir()
        report_analysis.load_report(identity)
        return {'report_id':identity,'content_hash':result['report_content_hash'],'path':str(final),
                'supersedes_report_id':report_id,'files':{name:hashlib.sha256((final/name).read_bytes()).hexdigest() for name in values},
                'network_requests':0,'openai_requests':0,'database_writes':0}
