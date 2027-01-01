"""Local, deterministic event candidates. Never write to the input database."""
import hashlib
import json
import re
import sqlite3
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path
from urllib.parse import urlsplit

from .sources import SOURCES

RULE_VERSION = 'candidate-v1.0'
STATES = ('confirmed', 'corroborated', 'single_source', 'conflicting', 'unverified')
ASSETS = ('us_stocks', 'gold', 'crude_oil', 'crypto', 'us_treasuries', 'usd')
# Pattern, possible asset classes, category priority points. No direction is inferred.
RULES = {
    'monetary_policy': (r'\b(fed(?=.{0,50}\brates?\b)|fomc|interest rates?|monetary policy|quantitative easing|quantitative tightening|policy rates?)\b|货币政策|央行|利率', ('us_stocks','gold','crypto','us_treasuries','usd'), 20),
    'inflation_employment': (r'\b(inflation|consumer prices?|cpi|payrolls?|unemployment|employment report|labor market|labour market|pce price index)\b|通胀|非农|失业', ('us_stocks','gold','us_treasuries','usd'), 18),
    'fiscal_debt': (r'\b(fiscal|sovereign debt|treasury auction|government debt|debt ceiling|budget deficit|government shutdown|tax reform)\b|财政|国债|债务上限', ('us_stocks','gold','us_treasuries','usd'), 16),
    'sanctions_regulation': (r'\b(sanctions?|embargo|enforcement|settles charges|antitrust|export controls?|financial regulation)\b|制裁|反垄断|出口管制', ('us_stocks','gold','crude_oil','usd'), 18),
    'war_conflict': (r'\b(war|missiles?|ceasefire|invasion|armed conflict|military strike)\b|战争|停火|导弹', ('us_stocks','gold','crude_oil','usd'), 20),
    'energy_supply': (r'\b(oil|petroleum|natural gas|opec|refinery|refineries|energy supply|crude production|power outage)\b|原油|石油|天然气|能源供应', ('us_stocks','crude_oil'), 18),
    'shipping_supply_chain': (r'\b(shipping|supply chain|maritime|tankers?|suez|red sea|freight|port closure)\b|航运|供应链|港口关闭', ('us_stocks','crude_oil'), 16),
    'technology_ai': (r'\b(artificial intelligence|openai|machine learning|ai regulation|ai chips?|ai model|ai infrastructure)\b|人工智能', ('us_stocks',), 12),
    'semiconductors': (r'\b(semiconductors?|microchips?|chipmakers?|tsmc|nvidia|chip exports?)\b|半导体|芯片', ('us_stocks',), 16),
    'cybersecurity': (r'\b(cyberattack|cybersecurity|ransomware|data breach|cyber attack|network breach)\b|网络攻击|网络安全|数据泄露', ('us_stocks','crypto'), 16),
    'crypto_regulation': (r'(?=.*\b(crypto\w*|bitcoin|stablecoins?|digital assets?)\b)(?=.*\b(regulat\w*|ban\w*|law|sec|license|enforcement)\b)|加密货币监管', ('crypto','us_stocks'), 18),
    'major_company': (r'\b(bankrupt\w*|merger|acquisition|earnings|profit warning|ceo resigns|mass layoffs|trading halt|product recall)\b|破产|并购|盈利预警|停牌', ('us_stocks',), 14),
}
SOURCE_CATEGORY = {'BLS':'inflation_employment', 'BLS_EMPLOYMENT':'inflation_employment', 'EIA':'energy_supply', 'TREASURY':'fiscal_debt',
                   'OFAC':'sanctions_regulation', 'CFTC':'sanctions_regulation', 'SEC':'major_company'}
INSTITUTIONS = {
    'FED':r'\bfederal reserve\b|\bfed\b|\bfomc\b',
    'ECB':r'\beuropean central bank\b|\becb\b',
    'BOJ':r'\bbank of japan\b', 'OPEC':r'\bopec\b',
    'SEC':r'\bsecurities and exchange commission\b|\bsec\b',
    'TREASURY':r'\bu\.?s\.? treasury\b', 'OFAC':r'\bofac\b', 'CFTC':r'\bcftc\b',
}
COUNTRIES = {'US':r'\bunited states\b|\bu\.s\.(?=\W|$)|(?-i:\bUS\b)|\bfederal reserve\b|美国|美联储',
             'CN':r'\bchina\b|\bchinese\b|中国', 'JP':r'\bjapan\b|\bjapanese\b|日本',
             'EU':r'\beuropean union\b|\beuropean commission\b|\beuropean central bank\b|欧盟|欧洲央行',
             'RU':r'\brussia\b|\brussian\b|俄罗斯', 'UA':r'\bukraine\b|\bukrainian\b|乌克兰'}


def encoded(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


def digest(value):
    return hashlib.sha256(encoded(value).encode('utf-8')).hexdigest()


def normalized(text):
    return ' '.join(re.findall(r'\w+', unicodedata.normalize('NFKC', text or '').casefold()))


def timestamp(value):
    try:
        date = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return date.astimezone(timezone.utc) if date.tzinfo else None
    except (ValueError, TypeError, AttributeError):
        return None


def read_records(path):
    """Read one consistent snapshot, including references; no migrations or HTTP."""
    conn = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute('BEGIN')
        records = []
        for table in ('news', 'sec_filings'):
            for raw in conn.execute('SELECT * FROM '+table+' ORDER BY id'):
                row = dict(raw)
                row['input_table'] = table
                row['evidence_type'] = 'official evidence'
                row['references'] = []
                tracked = conn.execute('SELECT * FROM news_tracking WHERE id=?', (row['id'],)).fetchone()
                if tracked:
                    row.update(dict(tracked))
                row['first_seen_at'] = row.get('first_seen_at') or row['fetched_at']
                row['last_seen_at'] = row.get('last_seen_at') or row['fetched_at']
                for version in conn.execute('SELECT * FROM news_versions WHERE id=? ORDER BY version', (row['id'],)):
                    row['references'].append(dict(version, snapshot=json.loads(version['snapshot'])))
                records.append(row)
        for raw in conn.execute('SELECT * FROM discovery_articles ORDER BY id'):
            row = json.loads(raw['snapshot'])
            row.update(input_table='discovery_articles', evidence_type='discovery evidence',
                       first_seen_at=raw['first_seen_at'], last_seen_at=raw['last_seen_at'])
            row['references'] = [dict(ref, snapshot=json.loads(ref['snapshot'])) for ref in conn.execute(
                'SELECT * FROM discovery_references WHERE article_id=? ORDER BY reference_id', (raw['id'],))]
            from .gdelt_time import provenance
            row['gdelt_time'] = provenance(row)
            from .gdelt_precise_time import from_snapshot
            row.update(from_snapshot(row))
            row['published_at']=row['gdelt_precise_publication_utc'] if row['gdelt_precise_publication_status']=='VALID' else None
            records.append(row)
        # Optional separate OFAC evidence store; original news and other sources stay unchanged.
        from .ofac_evidence import current
        try:
            enhanced = current(path)
        except (sqlite3.Error, OSError, ValueError):
            # An optional OFAC store must not stop candidates for other sources.
            enhanced = {}
            for row in records:
                if row.get('source_code') == 'OFAC':
                    row['ofac_evidence_error'] = 'evidence_store_unavailable'
        for row in records:
            if row.get('source_code') == 'OFAC' and row['url'] in enhanced:
                detail = enhanced[row['url']]
                row['ofac_evidence'] = detail['snapshot']['evidence']
                row['ofac_evidence_input_hash'] = detail['snapshot']['evidence_input_hash']
                row['ofac_evidence_version'] = detail['version']
                row['ofac_parse_status'] = detail['snapshot']['parse_status']
                row['ofac_warnings'] = detail['snapshot']['warnings']
        from . import fed_evidence
        try:
            fed_current={}
            for item in fed_evidence.read(path)['effective_versions']:fed_current[item['url']]=item
        except (sqlite3.Error,OSError,ValueError):fed_current=None
        for row in records:
            if row.get('source_code')!='FED':continue
            if not fed_evidence.supported(row):row['fed_document_status']=fed_evidence.UNSUPPORTED
            elif fed_current is None:row['fed_document_status']='evidence_store_unavailable'
            elif row['url'] in fed_current:
                item=fed_current[row['url']];snapshot=item['snapshot']
                row.update(fed_document_status=snapshot['status'],fed_evidence=snapshot['evidence'],
                    fed_evidence_version=item['version'],fed_evidence_input_hash=snapshot['evidence_input_hash'],
                    fed_warnings=snapshot['warnings'])
        from .ecb_mpd import merge
        try:records=merge(path,records)
        except (sqlite3.Error,OSError,ValueError,TypeError):
            for row in records:
                if row.get('source_code')=='ECB':row['ecb_discovery_status']='discovery_store_unavailable'
        from . import ecb_evidence
        try:
            ecb_current={}
            for item in ecb_evidence.read(path)['effective_versions']:ecb_current[item['url']]=item
        except (sqlite3.Error,OSError,ValueError):ecb_current=None
        for row in records:
            if row.get('source_code') not in ('ECB','ECB_MPD'):continue
            if not ecb_evidence.supported(row):row['ecb_document_status']=ecb_evidence.UNSUPPORTED
            elif ecb_current is None:row['ecb_document_status']='evidence_store_unavailable'
            elif row['url'] in ecb_current:
                item=ecb_current[row['url']];snapshot=item['snapshot']
                row.update(ecb_document_status=snapshot['status'],ecb_evidence=snapshot['evidence'],
                    ecb_evidence_version=item['version'],ecb_evidence_input_hash=snapshot['evidence_input_hash'],
                    ecb_warnings=snapshot['warnings'])
        from . import boj_evidence
        try:records=boj_evidence.attach(path,records)
        except (sqlite3.Error,OSError,ValueError):
            for row in records:
                if row.get('source_code')=='BOJ':row['boj_document_status']='evidence_store_unavailable'
        return records
    finally:
        conn.close()


def classify(row):
    title = row.get('title') or ''
    if not title.strip():
        return [], 'empty_title'
    if not row.get('url') or urlsplit(row['url']).scheme not in ('http','https'):
        return [], 'invalid_link'
    if row['evidence_type'] == 'discovery evidence' and row.get('language') not in (None,'eng','en','zho','chi','cmn','zh'):
        return [], 'unsupported_language'
    if row['evidence_type'] == 'discovery evidence' and re.search(
            r'\b(star wars|warhammer|video game|movie review|horoscope|fantasy football|celebrity gossip)\b|战锤|游戏攻略|游戏剧情|星球大战|迷你战役', title, re.I):
        return [], 'entertainment_or_noise'
    if row['evidence_type'] == 'official evidence' and row.get('source_code') == 'SEC':
        return ['major_company'], None  # Filing metadata cannot establish a company's substantive event.
    category_text = re.sub(r'\binterest rate swaps?\b', '', title, flags=re.I)
    categories = [key for key, (pattern, _, _) in RULES.items() if re.search(pattern, category_text, re.I)]
    # Structured official provenance may supply context; GDELT themes never admit a record.
    if row['evidence_type'] == 'official evidence' and row.get('source_code') in SOURCE_CATEGORY:
        categories.append(SOURCE_CATEGORY[row['source_code']])
    return sorted(set(categories)), None if categories else 'no_financial_rule_match'


def claim(title):
    """Exact conservative claim key, not semantic similarity or GDELT clustering."""
    text = normalized(title)
    stance = 'denied' if re.search(r'\b(denies|denied|not|false|untrue)\b|\bno (indication|evidence) of\b', text) else 'asserted'
    uncertain = bool(re.search(r'\b(may|might|could|rumou?r|reportedly|alleged|expected|forecast|if)\b|可能|预计|传闻|展望|拟', text))
    # Finite equivalents retain all numbers, actors and objects. Unknown variants do not merge.
    replacements = [(r'\bfed\b', 'federal reserve'), (r'\becb\b', 'european central bank'),
                    (r'\b(hikes|increases)\b', 'raises'), (r'\bbps\b', 'basis points'),
                    (r'\binterest rates\b', 'rates'), (r'\bby (?=\d+(?: \d+)? basis points\b)', ''),
                    (r'\b(confirms|confirmed|denies|denied|reports|says) (that |it )?', ''),
                    (r'\bno (indication|evidence) of (a |an )?', ''), (r'\b(not|false|untrue)\b', '')]
    for pattern, replacement in replacements:
        text = re.sub(pattern, replacement, text)
    return ' '.join(text.split()), stance, uncertain


def origin_hint(row):
    # Explicit attribution is only a grouping hint, never proof of independent reporting.
    match = re.search(r'\b(?:according to|via|source:)\s+([\w.-]+)', row.get('title') or '', re.I)
    return normalized(match.group(1)) if match else None


def evidence(row):
    host = (urlsplit(row['url']).hostname or '').lower().removeprefix('www.')
    result = {'record_id':row['id'], 'input_table':row['input_table'], 'evidence_type':row['evidence_type'],
            'title':row['title'], 'url':row['url'], 'source_code':row.get('source_code'),
            'language':row.get('language'),
            'source_name':row.get('source_name'), 'media_domain':host,
            'published_at':row.get('published_at'), 'first_seen_at':row.get('first_seen_at'),
            'filing_metadata':{key:row.get(key) for key in ('company_name','cik','form_type','accession_number','filing_date')} if row.get('source_code') == 'SEC' else None,
            'last_seen_at':row.get('last_seen_at'), 'record_status':row.get('record_status','active'),
            'stance':claim(row['title'])[1], 'uncertain_claim':claim(row['title'])[2],
            'origin_hint':origin_hint(row), 'references':row.get('references',[])}
    if row.get('source_code') == 'GDELT':
        from .gdelt_time import provenance
        result['gdelt_time'] = provenance(row)
        from .gdelt_precise_time import from_snapshot
        result.update(from_snapshot(row))
    if row.get('source_code') == 'OFAC' and row.get('ofac_evidence'):
        for key in ('ofac_evidence','ofac_evidence_input_hash','ofac_evidence_version','ofac_parse_status','ofac_warnings'):
            result[key] = row.get(key)
    if row.get('ofac_evidence_error'):
        result['ofac_evidence_error'] = row['ofac_evidence_error']
    if row.get('source_code')=='FED' and row.get('fed_document_status'):
        for field in ('fed_document_status','fed_evidence','fed_evidence_version','fed_evidence_input_hash','fed_warnings'):
            if field in row:result[field]=row[field]
        if row.get('fed_evidence'):
            result['fed_enhanced_references']=[dict(c,evidence_version=row['fed_evidence_version'],evidence_input_hash=row['fed_evidence_input_hash']) for c in row['fed_evidence']['citations']]
    if row.get('ecb_discovery_status'):result['ecb_discovery_status']=row['ecb_discovery_status']
    if row.get('ecb_discovery_reference'):result['ecb_discovery_reference']=row['ecb_discovery_reference']
    if row.get('source_code')=='ECB_MPD':result['discovery_url']=row.get('discovery_url');result['publication_date']=row.get('publication_date');result['listing_fragment_url']=row.get('listing_fragment_url')
    if row.get('source_code') in ('ECB','ECB_MPD') and row.get('ecb_document_status'):
        for field in ('ecb_document_status','ecb_evidence','ecb_evidence_version','ecb_evidence_input_hash','ecb_warnings'):
            if field in row:result[field]=row[field]
        if row.get('ecb_evidence'):
            result['ecb_enhanced_references']=[dict(c,evidence_version=row['ecb_evidence_version'],evidence_input_hash=row['ecb_evidence_input_hash']) for c in row['ecb_evidence']['citations']]
    if row.get('source_code')=='BOJ':
        for field in ('boj_document_status','boj_discovery_reference','boj_evidence','boj_evidence_version','boj_evidence_input_hash','boj_warnings'):
            if field in row:result[field]=row[field]
        if row.get('boj_evidence'):
            result['boj_enhanced_references']=[dict(c,evidence_version=row['boj_evidence_version'],evidence_input_hash=row['boj_evidence_input_hash']) for c in row['boj_evidence']['citations']]
    return result


def report_families(refs):
    """Collapse same domain, attribution and close titles transitively, including reposts."""
    parent = list(range(len(refs)))
    def root(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]; i = parent[i]
        return i
    for i, left in enumerate(refs):
        for j in range(i):
            right = refs[j]
            same = left['media_domain'] == right['media_domain'] or (
                left['origin_hint'] and left['origin_hint'] == right['origin_hint'])
            similar = SequenceMatcher(None, normalized(left['title']), normalized(right['title']), autojunk=False).ratio() >= .80
            if same or similar:
                parent[root(i)] = root(j)
    return len({root(i) for i in range(len(refs))})


def make_candidate(rows, key, as_of):
    refs = [evidence(row) for row in rows]
    categories = sorted({category for row in rows for category in row['_categories']})
    assets = sorted({asset for category in categories for asset in RULES[category][1]})
    active = [ref for ref in refs if ref['record_status'] != 'withdrawn']
    official = [ref for ref in active if ref['evidence_type'] == 'official evidence' and not ref['uncertain_claim']]
    conflict = len({ref['stance'] for ref in active}) > 1
    families = report_families(active)
    has_time = any(timestamp(ref['published_at']) for ref in active)
    state = ('conflicting' if conflict else 'confirmed' if official else
             'corroborated' if families >= 2 else
             'single_source' if families == 1 and has_time and not any(ref['uncertain_claim'] for ref in active) else 'unverified')
    if refs and all(ref.get('source_code') == 'GDELT' for ref in refs):
        state = 'unverified'  # Dates and repost counts cannot confirm discovery evidence.
    institutions = sorted({code for row in rows for code, pattern in INSTITUTIONS.items()
                           if re.search(pattern, row['title'], re.I)} |
                          {row['source_code'] for row in rows if row['evidence_type'] == 'official evidence'})
    countries = sorted({code for row in rows for code, pattern in COUNTRIES.items() if re.search(pattern, row['title'], re.I)} |
                       {row['country_region'] for row in rows if row['evidence_type'] == 'official evidence' and row.get('country_region')})
    official_issuers = {ref['source_code'] for ref in official}
    # SEC is a distribution system; CIK is the reporting entity, not SEC itself.
    official_issuers.discard('SEC')
    official_ids = {ref['record_id'] for ref in official}
    official_issuers.update('CIK:'+row['cik'] for row in rows if row.get('source_code') == 'SEC' and row.get('cik') and row['id'] in official_ids)
    dates = [date for ref in active for date in [timestamp(ref['published_at'])] if date and date <= as_of]
    age = (as_of-max(dates)).total_seconds()/3600 if dates else None
    recency = 15 if age is not None and age <= 24 else 8 if age is not None and age <= 72 else 3 if age is not None and age <= 168 else 0
    parts = {'source_tier':30 if official else 5,
             'publication_recency':recency, 'country_scope':5 if set(countries) & {'US','CN','JP','EU','EURO_AREA'} else 0,
             'institution':5 if institutions else 0, 'independent_official_issuers':min(10, max(0,len(official_issuers)-1)*5),
             'official_confirmation':15 if state == 'confirmed' else 0,
             'event_category':max(RULES[c][2] for c in categories), 'conflict_penalty':-15 if conflict else 0,
             'stale_publication_penalty':-20 if age is not None and age > 720 else -10 if age is not None and age > 168 else 0}
    warnings = ['Metadata-only rules; not a fact check or trading signal']
    if any(ref['evidence_type'] == 'discovery evidence' for ref in refs):
        warnings.append('Media independence is unknown; report families are not verified independent evidence')
    if any(not timestamp(ref['published_at']) for ref in refs): warnings.append('Missing publication time; discovery time never earns recency points')
    if any(timestamp(ref['published_at']) and timestamp(ref['published_at']) > as_of for ref in refs): warnings.append('Future publication timestamp excluded from recency')
    result = {'candidate_id':digest([RULE_VERSION,key]), 'record_type':'Market Event Candidate',
            'rule_version':RULE_VERSION, 'title':rows[0]['title'], 'categories':categories, 'asset_classes':assets,
            'evidence_status':state, 'confirmation_scope':'Official published metadata only; not independent verification of every claim' if official else None,
            'claim_stance':'mixed' if conflict else active[0]['stance'] if active else 'unknown',
            'priority':max(0,min(100,sum(parts.values()))), 'priority_components':parts,
            'countries_regions':countries, 'institutions':institutions,
            'gdelt_location_codes_unverified':sorted({code for row in rows for code in row.get('countries_regions',[])}),
            'reference_count':len(refs), 'corroboration_count':families,
            'corroboration_basis':'Distinct metadata report families; media independence is not established',
            'independent_source_count':len(official_issuers), 'discovery_independence':'unknown',
            'first_seen_at':min((row.get('first_seen_at') for row in rows if row.get('first_seen_at')),default=None),
            'last_seen_at':max((row.get('last_seen_at') for row in rows if row.get('last_seen_at')),default=None),
            'grouping_basis':key, 'evidence':refs, 'warnings':warnings}
    if any(ref.get('source_code') == 'OFAC' for ref in refs):
        result['evidence_input_hash'] = digest(sorted([
            {field:ref.get(field) for field in ('record_id','url','title','published_at','record_status','ofac_evidence_input_hash')}
            for ref in refs], key=encoded))
        result['warnings'].append('OFAC evidence records official statements, not independent verification of allegations')
    if any(ref.get('fed_evidence') for ref in refs):
        result['evidence_input_hash']=digest([result.get('evidence_input_hash'),sorted([
            {k:ref.get(k) for k in ('record_id','fed_evidence_version','fed_evidence_input_hash')}
            for ref in refs if ref.get('fed_evidence')],key=encoded)])
        result['warnings'].append('FED confirmation means official publication, not verified market impact; evidence is not sent to AI')
    if any(ref.get('ecb_evidence') for ref in refs):
        result['evidence_input_hash']=digest([result.get('evidence_input_hash'),sorted([
            {k:ref.get(k) for k in ('record_id','ecb_evidence_version','ecb_evidence_input_hash')}
            for ref in refs if ref.get('ecb_evidence')],key=encoded)])
        result['warnings'].append('ECB confirmation means official publication, not verified economic outcomes or market impact')
    if any(ref.get('boj_evidence') for ref in refs):
        result['evidence_input_hash']=digest([result.get('evidence_input_hash'),sorted([
            {k:ref.get(k) for k in ('record_id','boj_evidence_version','boj_evidence_input_hash')}
            for ref in refs if ref.get('boj_evidence')],key=encoded)])
        result['warnings'].append('BOJ confirmation means official publication, not verified market impact; enhanced text is not sent to AI')
    return result


def build(records, as_of):
    when = timestamp(as_of)
    if when is None: raise ValueError('An aware evaluation time is required')
    groups = defaultdict(list)
    excluded = Counter()
    eligible = []
    # Never trust a caller-provided label on a GDELT record.
    for original in records:
        row = dict(original)
        row['evidence_type'] = 'official evidence' if row.get('input_table') in ('news','sec_filings') and row.get('source_code') in SOURCES and row.get('source_code') != 'GDELT' else 'discovery evidence'
        if row.get('input_table')=='ecb_mpd' and row.get('source_code')=='ECB_MPD':
            from .ecb_evidence import supported
            if supported(row):row['evidence_type']='official evidence'
        if row.get('input_table')=='boj_mpd' and row.get('source_code')=='BOJ':
            from .boj_evidence import supported
            if supported(row):row['evidence_type']='official evidence'
        categories, reason = classify(row)
        if reason:
            excluded[reason] += 1; continue
        row['_categories'] = categories
        eligible.append(row)
    # Same URL may connect an official record and its discovery copy. Missing dates
    # otherwise remain record-specific, avoiding speculative confirmation upgrades.
    url_keys = {}
    for row in sorted(eligible,key=lambda r:(r['evidence_type'] != 'official evidence',r['id'])):
        date = timestamp(row.get('published_at'))
        core = claim(row['title'])[0]
        key = [core, date.date().isoformat() if date else 'unknown:'+row['id']]
        if row.get('input_table') == 'sec_filings':
            # A company may submit several distinct forms on the same day.
            key = ['SEC_FILING',row.get('accession_number') or row['id']]
        # Recurring links with explicit different publication dates must stay separate.
        url_key = (row['url'], date.date().isoformat() if date else None)
        if date: url_keys[url_key] = key
        elif row.get('input_table') != 'sec_filings':
            known = [v for (url, _),v in url_keys.items() if url == row['url'] and v[0] == core]
            if len(known) == 1: key = known[0]
        groups[encoded(key)].append(row)
    candidates = [make_candidate(rows,json.loads(key),when) for key,rows in sorted(groups.items())]
    candidates.sort(key=lambda item:(-item['priority'],item['candidate_id']))
    stats = {'raw_count':len(records), 'financial_relevant_count':len(eligible), 'candidate_count':len(candidates),
             'filtered_count':sum(excluded.values()), 'filtered_reasons':dict(sorted(excluded.items())),
             'asset_counts':{asset:sum(asset in c['asset_classes'] for c in candidates) for asset in ASSETS},
             'evidence_status_counts':{state:sum(c['evidence_status']==state for c in candidates) for state in STATES}}
    return candidates, stats


def generate(path, output_path=None, limit=20, category=None, asset=None, evidence_status=None, min_priority=0, as_of=None):
    if not 1 <= limit <= 1000 or not 0 <= min_priority <= 100: raise ValueError('Invalid limit or priority')
    if category and category not in RULES or asset and asset not in ASSETS or evidence_status and evidence_status not in STATES:
        raise ValueError('Invalid candidate filter')
    source = Path(path).resolve()
    target = Path(output_path).resolve() if output_path else source.with_name(source.stem+'.candidates.sqlite3')
    if target == source or target.exists() and source.samefile(target): raise ValueError('Candidate database must be separate')
    as_of = as_of or datetime.now(timezone.utc).isoformat()
    records = read_records(source)
    results, stats = build(records,as_of)
    input_digest = digest(records)
    batch_id = digest([RULE_VERSION,as_of,input_digest])
    target.parent.mkdir(parents=True,exist_ok=True)
    conn = sqlite3.connect(str(target),timeout=30)
    try:
        with conn:
            conn.execute('CREATE TABLE IF NOT EXISTS candidate_batches (batch_id TEXT PRIMARY KEY, rule_version TEXT, evaluated_at TEXT, input_digest TEXT, statistics TEXT)')
            conn.execute('CREATE TABLE IF NOT EXISTS candidate_results (batch_id TEXT, candidate_id TEXT, snapshot TEXT, PRIMARY KEY(batch_id,candidate_id))')
            conn.execute('INSERT OR IGNORE INTO candidate_batches VALUES (?,?,?,?,?)',(batch_id,RULE_VERSION,as_of,input_digest,encoded(stats)))
            conn.executemany('INSERT OR IGNORE INTO candidate_results VALUES (?,?,?)',[(batch_id,c['candidate_id'],encoded(c)) for c in results])
    finally:
        conn.close()
    selected = [c for c in results if c['priority'] >= min_priority and
                (not category or category in c['categories']) and (not asset or asset in c['asset_classes']) and
                (not evidence_status or c['evidence_status'] == evidence_status)]
    return {'batch_id':batch_id,'rule_version':RULE_VERSION,'evaluated_at':as_of,'input_digest':input_digest,
            'statistics':stats,'matching_count':len(selected),'returned_count':min(limit,len(selected)),
            'candidates':selected[:limit]}
