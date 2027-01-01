"""Offline GKG time provenance. No timezone is inferred from IDs or downloads."""
import hashlib
import json
import re
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

RULE_VERSION = 'gkg-time-v1-unconfirmed'
CODEBOOK_URL = 'https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf'
# No local official codebook was retained. Enabling normalization requires a
# reviewed official definition, a new rule version, and tests; never an env flag.
VERIFIED_TIMEZONE = None
TIMEZONE_EVIDENCE = None
MIN_YEAR, MAX_YEAR = 1979, 2100  # Validation bounds, not inferred publication dates.


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def digest(value):
    return hashlib.sha256(encoded(value).encode('utf-8')).hexdigest()


def parse(raw, cutoff=None):
    result = dict(raw=raw, rule_version=RULE_VERSION, status='INVALID',
                  format_status='INVALID', civil_time=None, utc=None,
                  timezone=None, timezone_evidence=TIMEZONE_EVIDENCE, warnings=[])
    if raw is None or raw == '' or raw == '00000000000000':
        result.update(status='EMPTY', format_status='EMPTY');return result
    if not isinstance(raw, str) or not re.fullmatch(r'[0-9]{14}', raw):
        result['warnings'] = ['invalid_14_digit_time'];return result
    try:
        dt = datetime.strptime(raw, '%Y%m%d%H%M%S')
    except ValueError:
        result['warnings'] = ['invalid_calendar_time'];return result
    if not MIN_YEAR <= dt.year <= MAX_YEAR:
        result.update(status='OUT_OF_RANGE', format_status='OUT_OF_RANGE', warnings=['year_out_of_validation_bounds']);return result
    result.update(format_status='VALID', civil_time=dt.isoformat())
    if VERIFIED_TIMEZONE != 'UTC' or not TIMEZONE_EVIDENCE:
        result.update(status='TIMEZONE_UNCONFIRMED', warnings=['official_timezone_not_verified_offline']);return result
    dt = dt.replace(tzinfo=timezone.utc)
    result.update(status='VALID', utc=dt.isoformat(), timezone='UTC')
    if cutoff is not None:
        end = datetime.fromisoformat(cutoff.replace('Z', '+00:00'))
        if end.tzinfo is None:raise ValueError('aware_cutoff_required')
        if dt > end:
            result.update(status='FUTURE', warnings=['later_than_report_cutoff'])
    return result


def provenance(snapshot, cutoff=None):
    identifier = snapshot.get('gdelt_id')
    match = re.fullmatch(r'([0-9]{14})-T?[0-9]+', identifier or '')
    raw = snapshot.get('v2_1date_raw', snapshot.get('gdelt_seen_raw'))
    return dict(rule_version=RULE_VERSION, gkg_record_id=identifier,
                batch_time_raw=match.group(1) if match else None,
                v2_1date=parse(raw, cutoff), batch_url=snapshot.get('batch_url'),
                source_kind='discovery', verification_status='unverified',
                documentation_url=CODEBOOK_URL, documentation_status='LOCAL_OFFICIAL_COPY_UNAVAILABLE')


def statistics(snapshots, cutoff):
    statuses = Counter({name:0 for name in ('VALID','EMPTY','INVALID','OUT_OF_RANGE','FUTURE','TIMEZONE_UNCONFIRMED')})
    formats = Counter();utc=[];civil=[]
    for snapshot in snapshots:
        p=provenance(snapshot,cutoff)['v2_1date']
        statuses[p['status']]+=1;formats[p['format_status']]+=1
        if p['civil_time']:civil.append(p['civil_time'])
        if p['status']=='VALID':utc.append(p['utc'])
    end=datetime.fromisoformat(cutoff.replace('Z','+00:00'))
    from datetime import timedelta
    start=end-timedelta(hours=24)
    return dict(processed_articles=sum(statuses.values()),parse_status_counts=dict(statuses),
        format_status_counts=dict(sorted(formats.items())),safely_normalized_count=len(utc),
        within_24h_count=sum(start<=datetime.fromisoformat(t)<end for t in utc),
        earliest_valid_utc=min(utc,default=None),latest_valid_utc=max(utc,default=None),
        earliest_civil_time_unconfirmed=min(civil,default=None) if VERIFIED_TIMEZONE is None else None,
        latest_civil_time_unconfirmed=max(civil,default=None) if VERIFIED_TIMEZONE is None else None)


def store_path(news_path):
    path = Path(news_path).resolve()
    return path.with_name(path.stem + '.gdelt-time.sqlite3')


def correct(news_path, cutoff):
    """Append one immutable derivation per raw input/rule. Original DB is read-only."""
    from .report_builder import offline_guard, window
    window(cutoff, 24)
    source = Path(news_path).resolve()
    counts, formats, dates = Counter(), Counter(), []
    inserted = duplicate = references = 0
    with offline_guard(), closing(sqlite3.connect(source.as_uri()+'?mode=ro', uri=True)) as src:
        src.execute('PRAGMA query_only=ON');src.execute('BEGIN')
        with closing(sqlite3.connect(str(store_path(source)))) as dst, dst:
            dst.execute('CREATE TABLE IF NOT EXISTS time_derivations (derivation_id TEXT PRIMARY KEY, origin_table TEXT NOT NULL, origin_id TEXT NOT NULL, article_id TEXT NOT NULL, input_hash TEXT NOT NULL, rule_version TEXT NOT NULL, snapshot TEXT NOT NULL, created_at TEXT NOT NULL)')
            for table, key in (('discovery_articles', 'id'), ('discovery_references', 'reference_id')):
                for row in src.execute('SELECT '+key+',snapshot FROM '+table+' ORDER BY '+key):
                    snapshot = json.loads(row[1]);derived = provenance(snapshot)
                    identity = digest([table, str(row[0]), derived])
                    changed = dst.execute('INSERT OR IGNORE INTO time_derivations VALUES (?,?,?,?,?,?,?,?)',
                        (identity, table, str(row[0]), snapshot['id'], digest(derived), RULE_VERSION,
                         encoded(derived), datetime.now(timezone.utc).isoformat())).rowcount
                    inserted += changed;duplicate += 1-changed
                    if table == 'discovery_references':references += 1;continue
                    parsed = provenance(snapshot, cutoff)['v2_1date']
                    counts[parsed['status']] += 1;formats[parsed['format_status']] += 1
                    if parsed['utc'] and parsed['status']=='VALID':dates.append(parsed['utc'])
    return dict(rule_version=RULE_VERSION, cutoff=cutoff, processed_articles=sum(counts.values()),
                processed_references=references, parse_status_counts=dict(sorted(counts.items())),
                format_status_counts=dict(sorted(formats.items())), safely_normalized_count=len(dates),
                earliest_valid_utc=min(dates, default=None), latest_valid_utc=max(dates, default=None),
                derivations_inserted=inserted, derivations_duplicate=duplicate,
                timezone_status='UNCONFIRMED', network_requests=0, openai_requests=0)
