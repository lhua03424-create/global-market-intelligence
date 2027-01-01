"""Bounded article-time extraction, separate from the immutable v1 derivations."""
import re
from collections import Counter
from datetime import datetime, timezone, timedelta

RULE_VERSION = 'gkg-precise-publication-v2'
TAG = 'PAGE_PRECISEPUBTIMESTAMP'
MAX_EXTRAS = 512 * 1024
MAX_FIELD = 64
OFFICIAL_BASIS = {
    'url':'https://blog.gdeltproject.org/new-gkg-2-0-article-metadata-fields/',
    'sha256':'42bb974c1d3c9b3365708d2d517d750a37f01bb815d6bb938daf31085429221f',
    'definition':'Article publication YYYYMMDDHHMMSS; outlet local time converted to UTC.',
    'codebook_url':'https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf',
    'codebook_sha256':'64062c0173a5b97180c0cbdb8b858715d03d4c8a1ebbc9956e6db80dd376281f',
}


def result(raw, status, warnings=(), utc=None):
    return {'gdelt_precise_publication_raw':raw,
            'gdelt_precise_publication_utc':utc,
            'gdelt_precise_publication_status':status,
            'gdelt_time_provenance':{'rule_version':RULE_VERSION,'field':TAG,
                'column':'V2EXTRASXML','timezone':'UTC' if OFFICIAL_BASIS else None,
                'official_basis':OFFICIAL_BASIS,'warnings':list(warnings),
                'source_kind':'discovery','verification_status':'unverified'}}


def parse(raw, cutoff=None):
    if raw is None or raw=='':return result(raw,'MISSING')
    if not isinstance(raw,str):return result(None,'INVALID',['non_string'])
    if len(raw)>MAX_FIELD:return result(None,'INVALID',['field_too_long'])
    if raw=='00000000000000':return result(raw,'EMPTY')
    if not re.fullmatch(r'[0-9]{14}',raw):return result(raw,'INVALID',['expected_14_ascii_digits'])
    try:dt=datetime.strptime(raw,'%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)
    except ValueError:return result(raw,'INVALID',['invalid_calendar_time'])
    if not 1979<=dt.year<=2100:return result(raw,'OUT_OF_RANGE',['year_out_of_validation_bounds'])
    if not OFFICIAL_BASIS:return result(raw,'TIMEZONE_UNCONFIRMED',['official_basis_not_verified'])
    if cutoff is not None:
        end=datetime.fromisoformat(cutoff.replace('Z','+00:00'))
        if end.tzinfo is None:raise ValueError('aware_cutoff_required')
        if dt>end:return result(raw,'FUTURE',['later_than_report_cutoff'],dt.isoformat())
    return result(raw,'VALID',utc=dt.isoformat())


def extract(extras, cutoff=None):
    # Deliberately do not instantiate an XML parser, resolve entities, unescape
    # HTML, or retain unrelated XML. The only accepted element has plain digits.
    if not isinstance(extras,str) or len(extras)>MAX_EXTRAS:
        return result(None,'INVALID',['extras_too_large'])
    if re.search(r'<!\s*(?:DOCTYPE|ENTITY)\b',extras,re.I):
        return result(None,'UNSAFE_XML',['external_or_expanding_entities_forbidden'])
    if extras.count('<!--')!=extras.count('-->') or extras.count('<![CDATA[')!=extras.count(']]>'):
        return result(None,'INVALID',['unclosed_xml_comment_or_cdata'])
    text=re.sub(r'<!--.*?-->|<!\[CDATA\[.*?\]\]>', '', extras, flags=re.S)
    text=re.sub(r'<\?.*?\?>','',text,flags=re.S)
    opens=list(re.finditer(r'<'+TAG+r'(?=[\s/>])',text))
    closes=list(re.finditer(r'</'+TAG+r'\s*>',text))
    def marked(value):
        value['gdelt_time_provenance']['tag_count']=len(opens)
        return value
    if not opens and not closes:return marked(result(None,'MISSING'))
    if len(opens)>1 or len(closes)>1:return marked(result(None,'DUPLICATE_TAG',['precise_time_must_be_unique']))
    match=re.search(r'<'+TAG+r'>([^<]{0,65})</'+TAG+r'>',text)
    if len(opens)!=1 or len(closes)!=1 or not match:return marked(result(None,'INVALID',['malformed_or_oversize_tag']))
    return marked(parse(match.group(1),cutoff))


def from_snapshot(snapshot, cutoff=None):
    if 'gdelt_precise_publication_raw' not in snapshot or snapshot.get('gdelt_precise_publication_status')=='PRECISE_TIME_NOT_RETAINED':
        return result(None,'PRECISE_TIME_NOT_RETAINED',['legacy_snapshot_does_not_retain_article_time'])
    # Never turn a duplicate/malicious tag failure into a valid raw-value parse.
    old_status=snapshot.get('gdelt_precise_publication_status')
    if old_status in ('DUPLICATE_TAG','UNSAFE_XML','INVALID') and snapshot.get('gdelt_precise_publication_raw') is None:
        return result(None,old_status,(snapshot.get('gdelt_time_provenance') or {}).get('warnings',[]))
    return parse(snapshot.get('gdelt_precise_publication_raw'),cutoff)


def semantic(snapshot):
    """Facts identity excludes polling/batch lineage, which remains in raw refs."""
    excluded={'fetched_at','gdelt_id','gdelt_seen_raw','batch_url','stream','original_url',
              'first_seen_at','last_seen_at','gdelt_time','references','fingerprint','last_change',
              'gdelt_precise_publication_raw','gdelt_precise_publication_utc',
              'gdelt_precise_publication_status','gdelt_time_provenance'}
    value={k:v for k,v in snapshot.items() if k not in excluded}
    precise=from_snapshot(snapshot)
    value['article_publication']={'raw':precise['gdelt_precise_publication_raw'],
                                  'utc':precise['gdelt_precise_publication_utc']}
    for key in ('countries_regions','locations','people','organizations','gdelt_themes','topics','possible_asset_classes'):
        if isinstance(value.get(key),list):value[key]=sorted(value[key])
    return value


def candidate_semantic(snapshot):
    value=semantic(snapshot)
    # Keep distinct historical content, deduplicate sightings of identical facts.
    from .gdelt_time import digest
    refs={}
    for ref in snapshot.get('references',[]):
        old=ref.get('snapshot') if isinstance(ref,dict) else None
        if isinstance(old,dict):
            item=semantic(old);refs[digest(item)]=item
    value['historical_content']=[refs[key] for key in sorted(refs)]
    return value


def statistics(snapshots, cutoff):
    end=datetime.fromisoformat(cutoff.replace('Z','+00:00'))
    if end.tzinfo is None:raise ValueError('aware_cutoff_required')
    counts=Counter({s:0 for s in ('VALID','MISSING','EMPTY','INVALID','DUPLICATE_TAG','UNSAFE_XML','OUT_OF_RANGE','FUTURE','TIMEZONE_UNCONFIRMED','PRECISE_TIME_NOT_RETAINED')})
    times=[];present=0;presence_unknown=0
    for snapshot in snapshots:
        value=from_snapshot(snapshot,cutoff);status=value['gdelt_precise_publication_status']
        counts[status]+=1
        tag_count=(snapshot.get('gdelt_time_provenance') or {}).get('tag_count')
        if tag_count is not None:present+=int(tag_count>0)
        elif snapshot.get('gdelt_precise_publication_raw') is not None:present+=1
        elif status not in ('MISSING','PRECISE_TIME_NOT_RETAINED'):presence_unknown+=1
        if status=='VALID':times.append(value['gdelt_precise_publication_utc'])
    return {'rule_version':RULE_VERSION,'processed_records':sum(counts.values()),'tag_present':present,'tag_presence_unknown':presence_unknown,
            'parse_status_counts':dict(counts),'safely_normalized_count':len(times),
            'earliest_valid_utc':min(times,default=None),'latest_valid_utc':max(times,default=None),
            'within_24h_count':sum(end-timedelta(hours=24)<=datetime.fromisoformat(t)<end for t in times)}


def correct(news_path, cutoff):
    """Append v2 only for snapshots that retained the tag extraction result."""
    import json, sqlite3
    from contextlib import closing
    from pathlib import Path
    from .gdelt_time import store_path,digest,encoded
    from .report_builder import offline_guard,window
    window(cutoff,24);source=Path(news_path).resolve()
    added=duplicate=legacy=0;snapshots=[]
    with offline_guard(),closing(sqlite3.connect(source.as_uri()+'?mode=ro',uri=True)) as src:
        src.execute('PRAGMA query_only=ON');src.execute('BEGIN')
        with closing(sqlite3.connect(store_path(source))) as dst,dst:
            dst.execute('CREATE TABLE IF NOT EXISTS time_derivations (derivation_id TEXT PRIMARY KEY, origin_table TEXT NOT NULL, origin_id TEXT NOT NULL, article_id TEXT NOT NULL, input_hash TEXT NOT NULL, rule_version TEXT NOT NULL, snapshot TEXT NOT NULL, created_at TEXT NOT NULL)')
            for table,key in (('discovery_articles','id'),('discovery_references','reference_id')):
                for identity,text in src.execute('SELECT '+key+',snapshot FROM '+table+' ORDER BY '+key):
                    snapshot=json.loads(text)
                    if table=='discovery_articles':snapshots.append(snapshot)
                    if 'gdelt_precise_publication_raw' not in snapshot:
                        legacy+=1;continue
                    derived=from_snapshot(snapshot)
                    identity_hash=digest([table,str(identity),derived])
                    count=dst.execute('INSERT OR IGNORE INTO time_derivations VALUES (?,?,?,?,?,?,?,?)',
                        (identity_hash,table,str(identity),snapshot['id'],digest(derived),RULE_VERSION,encoded(derived),datetime.now(timezone.utc).isoformat())).rowcount
                    added+=count;duplicate+=1-count
    return dict(statistics(snapshots,cutoff),derivations_inserted=added,derivations_duplicate=duplicate,
                legacy_snapshots_untouched=legacy,network_requests=0,openai_requests=0)
