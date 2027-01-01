"""Opt-in OFAC detail evidence; independent storage, conservative explicit fields."""
import hashlib
import http.client
import json
import re
import sqlite3
import ssl
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request

from .list_pages import Tree
from .news import utc_now
from .ofac_transport import open_response as urlopen, classify, NetworkFailure
from .runner import collector_lock

PARSER_VERSION = 'ofac-detail-v2'
MAX_BYTES = 5 * 1024 * 1024
INTERVAL = 1800
SPACING = 10


class UpstreamRestriction(ValueError):
    pass


def encoded(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


def digest(value):
    return hashlib.sha256(encoded(value).encode('utf-8')).hexdigest()


def clean(value):
    return ' '.join(value.split())


def valid_url(url):
    try:
        p = urlsplit(url)
        return (p.scheme == 'https' and p.netloc == 'ofac.treasury.gov' and
                not p.query and not p.fragment and
                re.fullmatch(r'/recent-actions/\d{8}(?:-\d+)?', p.path) is not None)
    except ValueError:
        return False


def date_only(text):
    text = clean(text)
    for fmt in ('%Y-%m-%d', '%m/%d/%Y', '%B %d, %Y'):
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            pass
    return None


def paragraphs(node):
    """Keep only article blocks; never navigation, scripts, styles or hidden UI."""
    if node.tag in ('script', 'style', 'nav', 'footer', 'aside', 'form') or 'hidden' in node.attrs:
        return []
    blocks = ('p', 'li', 'h2', 'h3', 'h4', 'pre')
    if node.tag in blocks and not any(n.tag in blocks for n in list(node.walk())[1:]):
        def render(child):
            if isinstance(child, str): return child
            if child.tag in ('script','style','nav','footer','aside','form') or 'hidden' in child.attrs: return ''
            if child.tag == 'br': return '\n'
            return ''.join(render(c) for c in child.children)
        # SDN paragraphs use double BR between objects, single BR within an entry.
        return [clean(text) for text in re.split(r'\n\s*\n', render(node)) if clean(text)]
    result = []
    for child in node.children:
        if hasattr(child, 'tag'):
            result.extend(paragraphs(child))
    return result


def object_entry(text, action, kind, url):
    # OFAC entries give the primary name before aliases, address or semicolon fields.
    # A paragraph is only an entry inside an explicit action section.
    name = re.split(r'\s+\(|;', text, maxsplit=1)[0]
    if kind == 'individual':
        # Personal names use SURNAME, Given name; preserve both parts.
        pieces = name.split(',')
        name = ','.join(pieces[:2]) if len(pieces) > 1 else name
    else:
        name = name.split(',')[0]
    name = re.sub(r'\s*\[(?:[A-Z0-9-]+)\].*$', '', name).strip(' .') or None
    aliases = re.findall(r'(?:a\.k\.a\.|f\.k\.a\.)\s*([^;)]+)', text, re.I)
    countries = re.findall(r'(?:nationality|citizen(?:ship)?|Country|Flag)\s+([^;()]+)', text, re.I)
    addresses = re.findall(r'(?:Address|Location):\s*([^;]+)', text, re.I)
    # Explicit comma-delimited location after the personal name in an SDN entry.
    # Retain the raw location; never turn it into nationality or incorporation.
    if not addresses and kind == 'individual':
        head = text.split(';',1)[0]
        for _ in range(3): head = re.sub(r'\([^()]*\)', '', head)
        parts = head.split(',',2)
        if len(parts) == 3 and clean(parts[2]): addresses = [clean(parts[2])]
    identifiers = []
    for match in re.finditer(r'\b(Passport|National ID No\.?|Registration (?:Number|ID)|Tax ID No\.?|IMO|MMSI|Aircraft Registration|Serial Number)\s*[:#]?\s+([^;]+)', text, re.I):
        value = re.split(r'\s+\[|\s+\(individual\)|\s+\(Linked To:',match.group(2),maxsplit=1,flags=re.I)[0]
        identifiers.append({'label':match.group(1), 'value':value.strip(), 'source_url':url})
    return {'action':action, 'name':name, 'object_type':kind, 'countries_regions':sorted(set(countries)) or None,
            'aliases':sorted(set(aliases)) or None, 'addresses':addresses or None,
            'identifiers':identifiers or None, 'programs':sorted(set(re.findall(r'\[([A-Z][A-Z0-9-]+)\]', text))) or None,
            'source_url':url, 'official_excerpt':text}


def parse(payload, url):
    if not valid_url(url):
        raise ValueError('invalid_ofac_url')
    if len(payload) > MAX_BYTES or b'\x00' in payload:
        raise ValueError('invalid_page')
    tree = Tree()
    tree.feed(payload.decode('utf-8-sig'))
    nodes = list(tree.root.walk())
    titles = [clean(n.text()) for n in nodes if n.tag == 'h1']
    if any(re.search(r'access denied|too many requests|verify you are human|request blocked', title, re.I) for title in titles):
        raise UpstreamRestriction('blocked_by_upstream')
    bodies = [n for n in nodes if n.has_class('field--name-field-body')]
    if not bodies:
        bodies = [n for n in nodes if n.has_class('field--name-body')]
    if len(titles) != 1 or not titles[0] or len(bodies) != 1:
        raise ValueError('page_structure_unknown')
    blocks = paragraphs(bodies[0])
    if not blocks:
        raise ValueError('empty_official_body')
    dates = []
    for n in nodes:
        if n.has_class('field--name-field-release-date') or n.has_class('field--name-field-date'):
            dates.extend(filter(None, [date_only(clean(n.text()).removeprefix('Release Date '))]))
        if n.tag == 'time':
            dates.extend(filter(None, [date_only(n.attrs.get('datetime', '').split('T')[0])]))
    action_date = dates[0] if dates and len(set(dates)) == 1 else None
    warnings, objects = [], []
    action, kind, phase = None, 'unknown', None
    for text in blocks:
        if re.search(r'^(?:The )?following\b', text, re.I):
            phase = None
            action = ('modified' if re.search(r'^The following language\b',text,re.I) else
                      'added' if re.search(r'\badded\b', text, re.I) else
                      'removed' if re.search(r'\b(?:removed|deleted)\b', text, re.I) else
                      'modified' if re.search(r'\b(?:changes|changed|updated|amended)\b', text, re.I) else None)
            kinds = [value for pattern,value in ((r'\bindividuals?\b','individual'),
                        (r'\bentit(?:y|ies)\b','entity'), (r'\bvessels?\b','vessel'),
                        (r'\baircraft\b','aircraft')) if re.search(pattern,text,re.I)]
            kind = kinds[0] if len(kinds) == 1 else 'unknown'
            continue
        if action == 'modified' and re.match(r'^(?:to|from):?$', text, re.I):
            phase = 'prior' if text.lower().startswith('from') else 'current'
            continue
        if text.endswith(':') and ';' not in text:
            action, kind, phase = None, 'unknown', None
            continue
        if action and (re.search(r'\[[A-Z][A-Z0-9-]+\]', text) or
                       re.search(r'\((?:individual|entity|vessel|aircraft)\)',text,re.I)):
            explicit = re.findall(r'\((individual|entity|vessel|aircraft)\)',text,re.I)
            explicit_kind = explicit[0].lower() if len(set(x.lower() for x in explicit)) == 1 else kind
            split = re.split(r'\s+-to-\s+',text,maxsplit=1,flags=re.I)
            if len(split) == 2:
                # OFAC inline before/after entries: adding wording is NOT a designation.
                item = object_entry(split[1], 'modified', explicit_kind, url)
                item['record_phase'] = 'current'
                item['previous_entry'] = object_entry(split[0], 'modified', explicit_kind, url)
                item['previous_entry']['record_phase'] = 'prior'
                item['official_excerpt'] = text
            else:
                item = object_entry(text, action, explicit_kind, url)
                item['record_phase'] = phase
            objects.append(item)
        elif action:
            warnings.append('unparsed_action_paragraph')
    # Order is not evidence. Preserve exact normalized excerpts and explicit labels.
    objects = sorted({encoded(o):o for o in objects}.values(), key=encoded)
    if action_date is None: warnings.append('action_date_unknown')
    if not objects: warnings.append('no_structured_objects')
    if any(o['object_type'] == 'unknown' for o in objects): warnings.append('object_type_unknown')
    evidence = {'official_title':titles[0], 'official_url':url, 'action_date':action_date,
                'sanctions_programs':sorted({p for o in objects for p in ((o['programs'] or [])+(o.get('previous_entry',{}).get('programs') or []))}) or None,
                'sanctions_program_names':sorted(set(re.findall(r'\bSanctions Program:\s*([^;\n]+)', '\n'.join(blocks)))) or None,
                'objects':objects, 'official_explanation':sorted(set(blocks)),
                'source_code':'OFAC', 'evidence_type':'official evidence',
                'confirmation_scope':'OFAC publication only; allegations not independently verified'}
    return {'evidence':evidence, 'body_content_hash':digest(sorted(set(blocks))),
            'evidence_input_hash':digest(evidence), 'parser_version':PARSER_VERSION,
            'parse_status':'PARTIAL' if warnings else 'PARSED', 'warnings':sorted(set(warnings))}


def db_path(path):
    source = Path(path).resolve()
    target = source.with_name(source.stem+'.ofac-evidence.sqlite3')
    if target.exists() and source.exists() and source.samefile(target):
        raise ValueError('Evidence database must be separate')
    return target


def connect(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=30)
    conn.row_factory = sqlite3.Row
    with conn:
        conn.execute('''CREATE TABLE IF NOT EXISTS evidence_versions (
            url TEXT, version INTEGER, record_id TEXT, first_fetched_at TEXT,
            last_fetched_at TEXT, snapshot TEXT, PRIMARY KEY(url,version))''')
        conn.execute('''CREATE TABLE IF NOT EXISTS page_state (
            url TEXT PRIMARY KEY, last_attempt_at TEXT, last_success_at TEXT,
            status TEXT, error_type TEXT, failures INTEGER, next_attempt_at TEXT)''')
        conn.execute('''CREATE TABLE IF NOT EXISTS requests (
            id INTEGER PRIMARY KEY, url TEXT, attempted_at TEXT, completed_at TEXT,
            http_status INTEGER, status TEXT, error_type TEXT)''')
        conn.execute('CREATE TABLE IF NOT EXISTS gate (id INTEGER PRIMARY KEY, next_request_at TEXT, blocked_reason TEXT)')
        conn.execute('''CREATE TABLE IF NOT EXISTS reparses (
            id INTEGER PRIMARY KEY, request_id INTEGER, parsed_at TEXT, payload_sha256 TEXT,
            parser_version TEXT, evidence_input_hash TEXT, change TEXT)''')
        conn.execute('''CREATE TABLE IF NOT EXISTS evidence_corrections (
            id INTEGER PRIMARY KEY, url TEXT, version INTEGER, parsed_at TEXT,
            evidence_input_hash TEXT, snapshot TEXT)''')
    return conn


def save(conn, record, parsed, when):
    old = conn.execute('SELECT * FROM evidence_versions WHERE url=? ORDER BY version DESC LIMIT 1', (record['url'],)).fetchone()
    if old:
        previous = json.loads(old['snapshot'])
        if (previous['body_content_hash'] == parsed['body_content_hash'] and
                previous['evidence']['official_title'] == parsed['evidence']['official_title'] and
                previous['evidence']['action_date'] == parsed['evidence']['action_date']):
            # Preserve the official version and original parser audit. A semantic
            # parser correction is separately append-only, not an upstream revision.
            prior=conn.execute('SELECT snapshot FROM evidence_corrections WHERE url=? AND version=? ORDER BY id DESC LIMIT 1',
                               (record['url'],old['version'])).fetchone()
            effective=json.loads(prior[0]) if prior else previous
            if effective['evidence_input_hash'] != parsed['evidence_input_hash']:
                conn.execute('INSERT INTO evidence_corrections(url,version,parsed_at,evidence_input_hash,snapshot) VALUES (?,?,?,?,?)',
                    (record['url'],old['version'],utc_now(),parsed['evidence_input_hash'],encoded(parsed)))
            conn.execute('UPDATE evidence_versions SET last_fetched_at=MAX(last_fetched_at,?) WHERE url=? AND version=?',
                         (when,record['url'],old['version']))
            return 'duplicates'
    changed = not old or json.loads(old['snapshot'])['evidence_input_hash'] != parsed['evidence_input_hash']
    version = old['version']+1 if old and changed else old['version'] if old else 1
    first = old['first_fetched_at'] if old else when
    if changed:
        conn.execute('INSERT INTO evidence_versions VALUES (?,?,?,?,?,?)',
                     (record['url'],version,record['id'],first,when,encoded(parsed)))
    else:
        conn.execute('UPDATE evidence_versions SET last_fetched_at=? WHERE url=? AND version=?', (when,record['url'],version))
    return 'inserted' if not old else 'revised' if changed else 'duplicates'


def read(path, url=None):
    target = db_path(path)
    if not target.exists(): return {'versions':[], 'effective_versions':[], 'corrections':[], 'states':[], 'requests':[], 'gate':None, 'reparses':[]}
    conn = sqlite3.connect(target.as_uri()+'?mode=ro', uri=True)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute('BEGIN')
        versions = [dict(r, snapshot=json.loads(r['snapshot'])) for r in conn.execute(
            'SELECT * FROM evidence_versions WHERE (? IS NULL OR url=?) ORDER BY url,version', (url,url))]
        has_reparses = conn.execute("SELECT 1 FROM sqlite_master WHERE name='reparses'").fetchone()
        has_diagnostics = conn.execute("SELECT 1 FROM sqlite_master WHERE name='request_diagnostics'").fetchone()
        has_corrections = conn.execute("SELECT 1 FROM sqlite_master WHERE name='evidence_corrections'").fetchone()
        corrections=[dict(r,snapshot=json.loads(r['snapshot'])) for r in conn.execute(
            'SELECT * FROM evidence_corrections WHERE (? IS NULL OR url=?) ORDER BY id',(url,url))] if has_corrections else []
        correction_by_version={(r['url'],r['version']):r for r in corrections}
        effective=[]
        for row in versions:
            corrected=correction_by_version.get((row['url'],row['version']))
            effective.append(dict(row,snapshot=corrected['snapshot'],parser_correction_id=corrected['id']) if corrected else row)
        return {'versions':versions, 'effective_versions':effective,'corrections':corrections,
                'states':[dict(r) for r in conn.execute('SELECT * FROM page_state')],
                'diagnostics':[dict(r) for r in conn.execute('SELECT * FROM request_diagnostics ORDER BY request_id DESC LIMIT 100')] if has_diagnostics else [],
                'reparses':[dict(r) for r in conn.execute('SELECT * FROM reparses ORDER BY id')] if has_reparses else [],
                'requests':[dict(r) for r in conn.execute('SELECT * FROM requests ORDER BY id DESC LIMIT 30')],
                'gate':next((dict(r) for r in conn.execute('SELECT * FROM gate')),None)}
    finally:
        conn.close()


def current(path):
    result = {}
    for row in read(path)['effective_versions']:
        result[row['url']] = row
    return result


def existing(path, limit=3, record_ids=None):
    conn = sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True)
    conn.row_factory = sqlite3.Row
    try:
        rows = [dict(r) for r in conn.execute("SELECT id,title,url FROM news WHERE source_code='OFAC' ORDER BY url DESC")]
        return [r for r in rows if valid_url(r['url']) and (not record_ids or r['id'] in record_ids)][:limit]
    finally:
        conn.close()


def upstream_restriction(path):
    conn = sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True)
    try:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='source_state'").fetchone(): return None
        columns = {r[1] for r in conn.execute('PRAGMA table_info(source_state)')}
        if 'http_status' not in columns: return None
        row = conn.execute("SELECT http_status FROM source_state WHERE source_code='OFAC'").fetchone()
        return 'existing_ofac_upstream_restriction' if row and row[0] in (401,403,429) else None
    finally:
        conn.close()


def fetch(url):
    if not valid_url(url): raise ValueError('invalid_ofac_url')
    request = Request(url, headers={'User-Agent':'GlobalMarketIntelligence/1.0 (OFAC public evidence pilot)', 'Accept':'text/html'})
    with urlopen(request, timeout=30) as response:
        if response.geturl() != url or response.status != 200:
            raise ValueError('unexpected_response')
        if 'text/html' not in response.headers.get('Content-Type', '').lower():
            raise ValueError('unexpected_content_type')
        try:
            payload = response.read(MAX_BYTES+1)
        except (OSError,http.client.HTTPException) as error:
            failure=classify(error,'read')
            raise NetworkFailure(failure.kind,failure.phase,200) from None
        if len(payload) > MAX_BYTES: raise ValueError('response_too_large')
        if any(marker in payload.lower() for marker in (b'access denied',b'too many requests',b'verify you are human',b'request blocked')):
            raise UpstreamRestriction('blocked_by_upstream')
        return payload


def reparse_saved(path, url, payload):
    """Local cached successful page, anchored to a recorded HTTP 200; no HTTP."""
    rows = [r for r in existing(path,limit=1000) if r['url'] == url]
    if len(rows) != 1: raise ValueError('Existing OFAC record required')
    parsed = parse(payload,url)
    with collector_lock(db_path(path)):
        conn = connect(db_path(path))
        try:
            request = conn.execute('SELECT * FROM requests WHERE url=? AND http_status=200 ORDER BY id DESC LIMIT 1',(url,)).fetchone()
            if not request or not request['completed_at']: raise ValueError('Successful HTTP audit required')
            with conn:
                change = save(conn,rows[0],parsed,request['completed_at'])
                conn.execute('INSERT INTO reparses(request_id,parsed_at,payload_sha256,parser_version,evidence_input_hash,change) VALUES (?,?,?,?,?,?)',
                    (request['id'],utc_now(),hashlib.sha256(payload).hexdigest(),PARSER_VERSION,parsed['evidence_input_hash'],change))
                # Operational state may recover; the original request audit remains immutable.
                conn.execute('UPDATE page_state SET status=?,error_type=NULL,last_success_at=?,failures=0 WHERE url=?',
                             (parsed['parse_status'],request['completed_at'],url))
            return {'url':url,'status':parsed['parse_status'],'object_count':len(parsed['evidence']['objects']),
                    'warnings':parsed['warnings'],'change':change,'request_count':0,'evidence_input_hash':parsed['evidence_input_hash']}
        finally:
            conn.close()


def collect(path, limit=3, record_ids=None, fetcher=None, clock=None, sleeper=None):
    """Compatibility entry: same three-request cap, shared persistent retry rules."""
    if not 1 <= limit <= 3: raise ValueError('OFAC pilot limit must be 1..3')
    from .ofac_refresh import refresh
    return refresh(path,limit,record_ids,fetcher,clock,sleeper,max_requests=limit)
