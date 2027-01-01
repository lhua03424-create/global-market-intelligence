"""Unverified discovery metadata, deterministic tags and non-destructive clusters."""
import hashlib
import html
import io
import json
import re
import unicodedata
import zipfile
from difflib import SequenceMatcher
from datetime import datetime, timezone
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode
from .revisions import Counts

FEEDS = {'GDELT_EN': 'https://data.gdeltproject.org/gdeltv2/lastupdate.txt',
         'GDELT_TRANSLATION': 'https://data.gdeltproject.org/gdeltv2/lastupdate-translation.txt'}
BLOCKED = ('bloomberg.com','bloomberg.co.jp','bloomberg.co.kr','bloombergquint.com','reuters.com',
           'reutersconnect.com','thomsonreuters.com','lseg.com','twitter.com','x.com','facebook.com',
           'instagram.com','youtube.com','youtu.be','tiktok.com','reddit.com','weibo.com','linkedin.com','t.me','telegram.org')
RULES = {
 'conflict': (r'\b(war|conflict|missile|military|ceasefire|invasion)\b|战争|冲突', ('stocks','gold','crude_oil')),
 'sanctions': (r'\b(sanction\w*|embargo)\b|制裁', ('stocks','gold','crude_oil')),
 'central_banks': (r'\b(central bank|federal reserve|ecb|bank of japan|interest rate\w*)\b|央行', ('stocks','gold','crypto')),
 'inflation': (r'\b(inflation|consumer price\w*|cpi)\b|通胀', ('stocks','gold')),
 'energy': (r'\b(oil|petroleum|energy|opec|natural gas)\b|能源|石油', ('stocks','crude_oil')),
 'shipping': (r'\b(shipping|maritime|tanker\w*|suez|red sea|freight)\b|航运', ('stocks','crude_oil')),
 'semiconductors': (r'\b(semiconductor\w*|microchip\w*|chipmaker\w*|tsmc|nvidia)\b|半导体', ('stocks',)),
 'artificial_intelligence': (r'\b(artificial intelligence|ai|openai|machine learning)\b|人工智能', ('stocks',)),
 'cybersecurity': (r'\b(cyber\w*|ransomware|data breach|hack\w*)\b|网络安全', ('stocks','crypto')),
 'crypto_regulation': (r'\b(crypto\w*|bitcoin|stablecoin\w*|digital asset\w*)\b.*\b(regulat\w*|ban\w*|sec|law\w*)\b|\b(regulat\w*|ban\w*)\b.*\b(crypto\w*|bitcoin|stablecoin\w*)\b|加密货币监管', ('crypto','stocks')),
 'company_events': (r'\b(bankrupt\w*|merger\w*|acquisition\w*|earnings|ceo|layoff\w*|recall\w*)\b|破产|裁员|并购', ('stocks',)),
}


def tags(title, themes):
    text = (title or '') + ' ' + ' '.join(themes).replace('_',' ')
    topics = [name for name,(pattern,_) in RULES.items() if re.search(pattern,text,re.I)]
    assets = sorted({asset for name in topics for asset in RULES[name][1]})
    return topics, assets


def canonical_url(value):
    try:
        p = urlsplit(value)
        if p.scheme not in ('http','https') or not p.hostname or p.username or p.password or p.port not in (None,80,443):
            return None
        host = p.hostname.lower()
        if any(host == blocked or host.endswith('.'+blocked) for blocked in BLOCKED):
            return None
        query = [(k,v) for k,v in parse_qsl(p.query,keep_blank_values=True) if not k.lower().startswith('utm_') and k.lower() not in ('fbclid','gclid')]
        return urlunsplit((p.scheme, p.netloc.lower(), p.path or '/', urlencode(query), ''))
    except ValueError:
        return None


class BatchRecords(list):
    def __init__(self, values=(), batch_url=None, rows_received=0):
        super().__init__(values)
        self.batch_url, self.rows_received = batch_url, rows_received


class Payload:
    http_status = 200
    def __init__(self, data, batch_url=None, stream='GDELT_EN'):
        self.data, self.batch_url, self.stream = data, batch_url, stream


def parse(payload, fetched_at):
    if not isinstance(payload, Payload):
        raise ValueError('Expected GKG archive payload')
    records = BatchRecords(batch_url=payload.batch_url)
    if payload.data is None:  # Latest batch already committed.
        return records, ['Latest batch already committed; no duplicate ZIP download']
    skipped = missing_titles = valid_rows = 0
    try:
        with zipfile.ZipFile(io.BytesIO(payload.data)) as archive:
            files = archive.infolist()
            if len(files)!=1 or files[0].is_dir() or files[0].file_size > 256*1024*1024:
                raise ValueError('Unexpected GKG archive')
            with archive.open(files[0]) as handle:
                for line in io.TextIOWrapper(handle,encoding='utf-8'):
                    records.rows_received += 1
                    if records.rows_received > 200000 or len(line)>2*1024*1024:
                        raise ValueError('GKG size limit')
                    fields=line.rstrip('\r\n').split('\t')
                    if len(fields)!=27 or not re.fullmatch(r'\d{14}-T?\d+',fields[0]):
                        skipped+=1; continue
                    valid_rows += 1
                    if fields[2]!='1':
                        skipped+=1; continue
                    original=fields[4]
                    url=canonical_url(original)
                    match=re.search(r'<PAGE_TITLE>(.*?)</PAGE_TITLE>',fields[26],re.S)
                    title=html.unescape(match.group(1)).strip() if match else None
                    if not url or (title and re.search(r'\b(reuters|bloomberg)\b',title,re.I)):
                        skipped+=1; continue
                    if not title: missing_titles+=1
                    language=re.search(r'(?:^|;)\s*srclc:([^;]+)',fields[25])
                    themes=sorted(set(filter(None,fields[7].split(';'))))
                    locations=[loc.split('#') for loc in fields[9].split(';') if loc]
                    topics,assets=tags(title,themes)
                    records.append(dict(id=hashlib.sha256(url.encode()).hexdigest(),url=url,original_url=original,
                        title=title,media_domain=urlsplit(url).hostname,language=language.group(1) if language else None,
                        language_basis='gdelt_translation_info' if language else 'not_explicitly_provided',
                        gdelt_id=fields[0],gdelt_seen_raw=fields[1],published_at=None,
                        countries_regions=sorted({loc[2] for loc in locations if len(loc)>2 and loc[2]}),
                        locations=[loc[1] for loc in locations if len(loc)>1],
                        people=list(filter(None,fields[11].split(';'))),organizations=list(filter(None,fields[13].split(';'))),
                        gdelt_themes=themes,topics=topics,possible_asset_classes=assets,tag_rule_version='1',
                        source_code='GDELT',source_name='GDELT 2.0 GKG',source_kind='discovery',verification_status='unverified',
                        stream=payload.stream,batch_url=payload.batch_url,fetched_at=fetched_at))
                    from .gdelt_precise_time import extract
                    records[-1].update(extract(fields[26]))
    except (zipfile.BadZipFile, UnicodeError) as error:
        raise ValueError('Invalid GKG archive') from error
    if records.rows_received and not valid_rows:
        raise ValueError('No valid GKG rows')
    warnings=[]
    if skipped: warnings.append('{} rows filtered (blocked domains, non-web or malformed metadata)'.format(skipped))
    if missing_titles: warnings.append('{} titles missing; kept null and excluded from title clustering'.format(missing_titles))
    return records,warnings


def schema(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS gdelt_batches (
        url TEXT PRIMARY KEY, stream TEXT NOT NULL, size INTEGER NOT NULL, checksum TEXT NOT NULL,
        status TEXT NOT NULL, discovered_at TEXT NOT NULL, completed_at TEXT)''')
    conn.execute('''CREATE TABLE IF NOT EXISTS gdelt_requests (
        request_id INTEGER PRIMARY KEY, stream TEXT NOT NULL, attempted_at TEXT NOT NULL,
        url TEXT NOT NULL, http_status INTEGER, error TEXT)''')
    conn.execute('''CREATE TABLE IF NOT EXISTS discovery_clusters (
        cluster_id TEXT PRIMARY KEY, title TEXT NOT NULL, language TEXT NOT NULL, created_at TEXT NOT NULL)''')
    conn.execute('CREATE TABLE IF NOT EXISTS discovery_cluster_keys (key TEXT NOT NULL, cluster_id TEXT NOT NULL, PRIMARY KEY(key,cluster_id))')
    conn.execute('''CREATE TABLE IF NOT EXISTS discovery_articles (
        id TEXT PRIMARY KEY, url TEXT NOT NULL UNIQUE, cluster_id TEXT NOT NULL,
        first_seen_at TEXT NOT NULL, last_seen_at TEXT NOT NULL, fingerprint TEXT NOT NULL,
        revision_count INTEGER NOT NULL, snapshot TEXT NOT NULL)''')
    conn.execute('''CREATE TABLE IF NOT EXISTS discovery_references (
        reference_id INTEGER PRIMARY KEY, article_id TEXT NOT NULL, gdelt_id TEXT NOT NULL,
        batch_url TEXT NOT NULL, fingerprint TEXT NOT NULL, first_seen_at TEXT NOT NULL,
        last_seen_at TEXT NOT NULL, snapshot TEXT NOT NULL,
        UNIQUE(article_id,gdelt_id,batch_url,fingerprint))''')


def normalized(title):
    return ' '.join(re.findall(r'\w+',unicodedata.normalize('NFKC',title or '').casefold()))


def cluster(conn,row):
    title=normalized(row['title'])
    if len(title)<20: return row['id']
    language=row['language'] or 'unknown'
    # Representative comparison avoids transitive chains; all member reports remain stored.
    keys=sorted({hashlib.sha256(word.encode()).hexdigest()[:12] for word in title.split() if len(word)>2})[:8]
    if not keys: keys=[hashlib.sha256(title.encode()).hexdigest()[:12]]
    candidates=conn.execute('''SELECT c.* FROM discovery_clusters c JOIN discovery_cluster_keys k ON c.cluster_id=k.cluster_id
        WHERE c.language=? AND datetime(c.created_at)>=datetime(?, '-3 days') AND k.key IN ('''+','.join('?' for _ in keys)+''')
        GROUP BY c.cluster_id ORDER BY count(*) DESC,c.cluster_id LIMIT 100''',(language,row['fetched_at'],*keys))
    for candidate in candidates:
        if SequenceMatcher(None,title,candidate['title'],autojunk=False).ratio()>=0.94:
            return candidate['cluster_id']
    conn.execute('INSERT OR IGNORE INTO discovery_clusters VALUES (?,?,?,?)',(row['id'],title,language,row['fetched_at']))
    conn.executemany('INSERT OR IGNORE INTO discovery_cluster_keys VALUES (?,?)',[(key,row['id']) for key in keys])
    return row['id']


def insert(conn,records):
    inserted=revised=0
    from .gdelt_precise_time import semantic
    for row in sorted(records,key=lambda r:(r['id'],r.get('gdelt_precise_publication_raw') or '',r.get('gdelt_id') or '',json.dumps(semantic(r),sort_keys=True))):
        fingerprint=hashlib.sha256(json.dumps(semantic(row),sort_keys=True,ensure_ascii=False).encode()).hexdigest()
        snapshot=json.dumps(row,ensure_ascii=False)
        old=conn.execute('SELECT * FROM discovery_articles WHERE id=?',(row['id'],)).fetchone()
        if old is None:
            inserted+=1
            conn.execute('INSERT INTO discovery_articles VALUES (?,?,?,?,?,?,?,?)',
                (row['id'],row['url'],cluster(conn,row),row['fetched_at'],row['fetched_at'],fingerprint,0,snapshot))
        else:
            # Compare actual facts, not a hash from a previous parser's format.
            previous=json.loads(old['snapshot'])
            changed=semantic(previous)!=semantic(row)
            revised+=int(changed)
            conn.execute('UPDATE discovery_articles SET last_seen_at=?,fingerprint=?,revision_count=revision_count+?,snapshot=? WHERE id=?',
                (row['fetched_at'],fingerprint,int(changed),snapshot,row['id']))
        conn.execute('''INSERT INTO discovery_references(article_id,gdelt_id,batch_url,fingerprint,first_seen_at,last_seen_at,snapshot)
            VALUES (?,?,?,?,?,?,?) ON CONFLICT(article_id,gdelt_id,batch_url,fingerprint) DO UPDATE SET last_seen_at=excluded.last_seen_at''',
            (row['id'],row['gdelt_id'],row['batch_url'] or '',fingerprint,row['fetched_at'],row['fetched_at'],snapshot))
    if records.batch_url:
        conn.execute("UPDATE gdelt_batches SET status='complete', completed_at=? WHERE url=?",(datetime.now(timezone.utc).isoformat(),records.batch_url))
    return Counts(inserted,revised)


def latest(conn,limit=20,cluster_id=None):
    if not 1<=limit<=1000: raise ValueError('Invalid limit')
    rows=conn.execute('SELECT * FROM discovery_articles WHERE (? IS NULL OR cluster_id=?) ORDER BY last_seen_at DESC,id LIMIT ?', (cluster_id,cluster_id,limit))
    result=[]
    for row in rows:
        item=json.loads(row['snapshot'])
        item.update(first_seen_at=row['first_seen_at'],last_seen_at=row['last_seen_at'],cluster_id=row['cluster_id'],revision_count=row['revision_count'])
        item['references']=[dict(ref,snapshot=json.loads(ref['snapshot'])) for ref in conn.execute('SELECT * FROM discovery_references WHERE article_id=? ORDER BY reference_id',(row['id'],))]
        result.append(item)
    return result
