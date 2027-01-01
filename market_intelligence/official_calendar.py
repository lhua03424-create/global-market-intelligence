"""Explicit, bounded official calendars. No scheduler and no model client."""
import hashlib
import json
import re
import sqlite3
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from http.client import HTTPException
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from zoneinfo import ZoneInfo

DATA = Path(__file__).resolve().parent.parent / 'data'
VERSION = 'official-calendar-v1'
URLS = {
    'FED': 'https://www.federalreserve.gov/newsevents/calendar.htm',
    'ECB': 'https://www.ecb.europa.eu/press/calendars/weekly/html/index.en.html',
    'EIA': 'https://www.eia.gov/petroleum/supply/weekly/schedule.php',
}
LIMIT = 2 * 1024 * 1024
EMPTY = '在本次已验证的FED、ECB及EIA官方日程范围内未发现确定事件。'
MONTHS = {name.lower(): i for i, name in enumerate(
    ('January','February','March','April','May','June','July','August','September','October','November','December'), 1)}

def pack(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)

def sha(value):
    return hashlib.sha256(value if isinstance(value, bytes) else pack(value).encode()).hexdigest()

def now():
    return datetime.now(timezone.utc).isoformat()

def cutoff(value):
    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError('calendar_cutoff_requires_timezone')
    return dt.astimezone(timezone.utc)

def path(root=None):
    return Path(root or DATA) / 'official-calendar.sqlite3'

def plan(root=None):
    return {'network_requests': 0, 'pages': URLS, 'maximum_requests': 3,
            'requests_per_page': 1, 'retries': 0, 'redirects': 0,
            'database': str(path(root)), 'automatic_refresh': False}

class Node:
    def __init__(self, tag='', attrs=(), parent=None):
        self.tag, self.attrs, self.parent, self.children = tag, dict(attrs), parent, []
    def text(self):
        return re.sub(r'\s+', ' ', ' '.join(x.text() if isinstance(x, Node) else x for x in self.children)).strip()
    def walk(self):
        yield self
        for x in self.children:
            if isinstance(x, Node):
                yield from x.walk()

class DOM(HTMLParser):
    def __init__(self, text):
        super().__init__(convert_charrefs=True)
        self.root = self.current = Node('root')
        self.count = 0
        self.feed(text)
    def handle_starttag(self, tag, attrs):
        self.count += 1
        if self.count > 50000:
            raise ValueError('calendar_html_node_limit')
        node = Node(tag, attrs, self.current)
        self.current.children.append(node)
        if tag not in ('area','base','br','col','embed','hr','img','input','link','meta','param','source','track','wbr'):
            self.current = node
    def handle_endtag(self, tag):
        node = self.current
        while node.parent:
            if node.tag == tag:
                self.current = node.parent
                break
            node = node.parent
    def handle_data(self, text):
        if not any(n.tag in ('script','style','noscript') for n in ancestors(self.current)):
            self.current.children.append(text)

def ancestors(node):
    while node:
        yield node
        node = node.parent

def date_value(text):
    """A full explicit date only; never infer a year from the computer clock."""
    m = re.search(r'\b(20\d{2})-(\d{2})-(\d{2})\b', text)
    if m:
        try: return datetime(*map(int, m.groups())).date().isoformat()
        except ValueError: return None
    month = '|'.join(MONTHS)
    m = re.search(r'\b(' + month + r')\s+(\d{1,2}),?\s+(20\d{2})\b', text, re.I)
    if m:
        try: return datetime(int(m[3]), MONTHS[m[1].lower()], int(m[2])).date().isoformat()
        except ValueError: return None
    m = re.search(r'\b(\d{1,2})\s+(' + month + r')\s+(20\d{2})\b', text, re.I)
    if m:
        try: return datetime(int(m[3]), MONTHS[m[2].lower()], int(m[1])).date().isoformat()
        except ValueError: return None
    return None

def clock_value(text):
    m = re.search(r'\b(\d{1,2})(?::(\d{2}))?\s*([ap])\.?m\.?(?!\w)', text, re.I)
    if m:
        hour, minute = int(m[1]), int(m[2] or 0)
        if not 1 <= hour <= 12 or minute > 59: return None
        return '%02d:%02d' % (hour % 12 + (12 if m[3].lower() == 'p' else 0), minute)
    m = re.search(r'(?<![\d:])(\d{2}):(\d{2})(?![\d:])', text)
    if m and int(m[1]) < 24 and int(m[2]) < 60: return m[0]
    return None

def normalize(day, clock, zone_raw, source):
    result = {'local_time': None, 'utc': None, 'beijing': None, 'warnings': []}
    if not day or not clock or not zone_raw:
        result['warnings'] = ['time_incomplete']; return result
    zone = 'Europe/Berlin' if source == 'ECB' else 'America/New_York'
    allowed = ('CET', 'CEST') if source == 'ECB' else ('Eastern Time','EST','EDT')
    if zone_raw not in allowed:
        result['warnings'] = ['timezone_unconfirmed']; return result
    naive = datetime.fromisoformat(day + 'T' + clock)
    tz = ZoneInfo(zone)
    possibilities = {}
    for fold in (0, 1):
        aware = naive.replace(tzinfo=tz, fold=fold)
        utc = aware.astimezone(timezone.utc)
        if utc.astimezone(tz).replace(tzinfo=None) == naive:
            possibilities[utc] = aware
    if len(possibilities) != 1:
        result['warnings'] = ['ambiguous_local_time' if possibilities else 'nonexistent_local_time']; return result
    utc, aware = next(iter(possibilities.items()))
    if zone_raw != 'Eastern Time' and aware.tzname() != zone_raw:
        result['warnings'] = ['timezone_conflict']; return result
    result.update(local_time=aware.isoformat(), utc=utc.isoformat(),
                  beijing=utc.astimezone(ZoneInfo('Asia/Shanghai')).isoformat(), timezone=zone)
    return result

def classify(source, title):
    t = title.casefold()
    if source == 'EIA':
        return ('WPSR', 'high', True) if 'weekly petroleum status report' in t else ('unsupported', 'standard', False)
    if re.search(r'fomc.*minutes|minutes.*fomc', t): return 'minutes', 'critical', True
    if re.search(r'(interest rate|monetary policy).*decision|fomc.*(decision|statement)', t): return 'rate_decision', 'critical', True
    if re.search(r'fomc.*meeting|monetary policy.*meeting', t): return 'policy_meeting', 'high', True
    if source == 'ECB' and 'press conference' in t: return 'press_conference', 'high', True
    role = r'chair|governor|board member' if source == 'FED' else r'executive board|ecb president|ecb vice-president|president of the ecb'
    if re.search(r'speech|testimony|hearing|discussion|remarks|statement', t) and re.search(role, t):
        return 'official_appearance', 'high' if re.search(r'chair|president|testimony', t) else 'standard', True
    if re.search(r'industrial production|capacity utilization|consumer credit|financial accounts|economic bulletin', t):
        return 'economic_release', 'standard', True
    return 'unsupported_or_routine', 'standard', False

def channels(source):
    return ['原油和能源股'] if source == 'EIA' else ['利率与美元','美债收益率','美股风险偏好','黄金','加密货币流动性环境']

def parse(source, raw):
    started = time.monotonic()
    if source not in URLS or len(raw) > LIMIT: raise ValueError('calendar_input_invalid')
    text = raw.decode('utf-8-sig', errors='strict')
    dom = DOM(text).root
    # Only event-shaped containers, not prose/navigation or script strings.
    nodes = [n for n in dom.walk() if n.tag == 'tr' or
             n.attrs.get('class', '') in ('calendar-event','calendar__event','event')]
    page = dom.text()
    zone = None
    if source in ('FED','EIA') and re.search(r'(all\s+times?.{0,60}Eastern|times?\s+(?:shown|listed|displayed)?\s*(?:in|are|is).{0,15}Eastern)', page, re.I):
        zone = 'Eastern Time'
    if source == 'ECB':
        m = re.search(r'(?:all times|times are|time zone|timezone).{0,25}\b(CEST|CET)\b', page, re.I)
        if m: zone = m[1].upper()
    events, seen, ambiguous = [], set(), set()
    for n in nodes:
        if time.monotonic() - started > 5: raise ValueError('calendar_parse_time_limit')
        row = n.text()
        if len(row) > 12000: continue
        day = date_value(row)
        if not day: continue
        clock = clock_value(row)
        explicit_zones = set(re.findall(r'\b(?:CEST|CET|EST|EDT)\b', row))
        explicit = next(iter(explicit_zones)) if len(explicit_zones) == 1 else None
        zone_conflict = len(explicit_zones) > 1 or (source == 'ECB' and explicit and zone and explicit != zone)
        zr = None if zone_conflict else explicit or ('Eastern Time' if source != 'ECB' and 'Eastern Time' in row else zone)
        titles = [x.text() for x in n.walk() if x.tag in ('h2','h3','h4') or x.attrs.get('class') in ('title','event-title')]
        # Table event cells: header text must explicitly identify the event column.
        if not titles and n.tag == 'tr':
            table = next((x for x in ancestors(n) if x.tag == 'table'), None)
            headers = [x.text().lower() for x in table.walk() if x.tag == 'th'] if table else []
            cells = [x for x in n.children if isinstance(x, Node) and x.tag == 'td']
            idx = next((i for i,h in enumerate(headers) if h in ('event','event title','release','release name','description')), None)
            if idx is not None and idx < len(cells): titles = [cells[idx].text()]
        if not titles: continue
        title = titles[0][:1000]
        kind, importance, visible = classify(source, title)
        links = []
        for a in n.walk():
            if a.tag == 'a' and a.attrs.get('href'):
                url = urljoin(URLS[source], a.attrs['href']); p = urlsplit(url)
                if p.scheme == 'https' and p.hostname == urlsplit(URLS[source]).hostname and not p.query and not p.username:
                    links.append(url.split('#')[0])
        detail = sorted(set(links))[0] if len(set(links)) == 1 else None
        # Without a persistent official ID, date+type+speaker identity is conservative.
        speaker = next((x.text() for x in n.walk() if x.attrs.get('class') == 'speaker'), None)
        location = next((x.text() for x in n.walk() if x.attrs.get('class') == 'location'), None)
        identity_basis = n.attrs.get('id') or detail or pack([day, kind, speaker])
        identity = sha([source, identity_basis])
        if identity in seen:
            # Two distinct entries with no unique official identity cannot be merged.
            prior = next((x for x in events if x['event_id'] == identity), None)
            if prior and prior['local_date_time_raw'] != row[:4000]: ambiguous.add(identity)
            continue
        seen.add(identity)
        norm = normalize(day, clock, zr, source)
        if zone_conflict: norm['warnings'] = ['timezone_conflict']
        event = dict(event_id=identity, identity_basis=identity_basis, source_code=source,
                     identity_quality='official_identifier' if n.attrs.get('id') or detail else 'date_type_speaker_fallback',
                     official_url=URLS[source], official_title=title, event_type=kind,
                     local_date=day, local_date_time_raw=row[:4000], local_clock_raw=clock,
                     timezone_raw=zr, location=location, speaker=speaker,
                     data_name='Weekly Petroleum Status Report' if kind == 'WPSR' else None,
                     detail_url=detail, importance=importance, display_eligible=visible,
                     country_region={'FED':'US','ECB':'EU','EIA':'US'}[source],
                     channels=channels(source), rule_version=VERSION, **norm)
        event['schedule_status'] = ('cancelled' if re.search(r'\bcancell?ed\b', row, re.I) else
                                    'postponed' if re.search(r'\bpostponed\b',row,re.I) else 'scheduled')
        event['parse_status'] = 'PARSED' if norm['utc'] else 'PARTIAL'
        event['evidence_status'] = 'official_schedule_not_event_confirmation'
        events.append(event)
    events = [e for e in events if e['event_id'] not in ambiguous]
    return {'status': 'PARSED' if events and all(x['utc'] for x in events) and not ambiguous else 'PARTIAL' if events else 'UNAVAILABLE',
            'events': events, 'warnings': (['ambiguous_event_identity'] if ambiguous else []) + ([] if events else ['unsupported_calendar_template']),
            'rule_version': VERSION}

def connect(root=None):
    p = path(root); p.parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(p)
    c.executescript('''CREATE TABLE IF NOT EXISTS requests(id INTEGER PRIMARY KEY, source TEXT, started TEXT);
    CREATE TABLE IF NOT EXISTS responses(request_id INTEGER PRIMARY KEY, snapshot TEXT, body BLOB);
    CREATE TABLE IF NOT EXISTS parses(id INTEGER PRIMARY KEY, request_id INTEGER, kind TEXT, result TEXT);
    CREATE TABLE IF NOT EXISTS versions(event_id TEXT, version INTEGER, content_hash TEXT, snapshot TEXT,
      request_id INTEGER, PRIMARY KEY(event_id,version));
    CREATE TABLE IF NOT EXISTS observations(request_id INTEGER, event_id TEXT, version INTEGER, confirmed_at TEXT,
      PRIMARY KEY(request_id,event_id));''')
    return c

def save_parse(c, request_id, parsed, confirmed_at, kind='first_parse'):
    counts = {'inserted': 0, 'duplicates': 0, 'revised': 0}
    with c:
        c.execute('INSERT INTO parses(request_id,kind,result) VALUES(?,?,?)', (request_id,kind,pack(parsed)))
        for e in parsed['events']:
            old = c.execute('SELECT version,content_hash FROM versions WHERE event_id=? ORDER BY version DESC LIMIT 1', (e['event_id'],)).fetchone()
            h = sha(e)
            version = old[0] if old and old[1] == h else (old[0] + 1 if old else 1)
            counts['duplicates' if old and old[1] == h else 'revised' if old else 'inserted'] += 1
            if not old or old[1] != h:
                c.execute('INSERT INTO versions VALUES(?,?,?,?,?)', (e['event_id'],version,h,pack(e),request_id))
            c.execute('INSERT OR IGNORE INTO observations VALUES(?,?,?,?)', (request_id,e['event_id'],version,confirmed_at))
    return counts

def exchange(source, network_mode=None):
    from .news import NoRedirect
    from . import calendar_network as network
    context, policy = network.policy(network_mode)
    url = URLS[source]
    result = dict(url=url, source_code=source, started_at=now(), http_status=None,
                  content_type=None, byte_count=0, sha256=None, redirects=0, error=None,
                  failure_stage=None, exception_class=None, safe_error_code=None,
                  response_received=False, **policy)
    body = None
    started = time.monotonic()
    try:
        proxy = urllib.request.ProxyHandler() if policy['network_mode'] == 'system' else urllib.request.ProxyHandler({})
        opener = urllib.request.build_opener(proxy, NoRedirect(), network.Handler(context=context))
        req = urllib.request.Request(url, headers={'User-Agent':'GlobalMarketIntelligence/1.0', 'Accept':'text/html'})
        with opener.open(req, timeout=20) as response:
            result['http_status'] = response.status
            result['response_received'] = True
            result['content_type'] = response.headers.get_content_type()
            if response.geturl() != url: raise ValueError('unexpected_final_url')
            if response.status != 200: raise ValueError('unexpected_http_status')
            if result['content_type'] not in ('text/html','application/xhtml+xml'): raise ValueError('unsupported_content_type')
            if response.headers.get('Content-Disposition'): raise ValueError('download_rejected')
            length = response.headers.get('Content-Length')
            if length and int(length) > LIMIT: raise ValueError('file_too_large')
            chunks, size = [], 0
            while True:
                if time.monotonic() - started > 45: raise TimeoutError()
                chunk = response.read(min(65536,LIMIT + 1 - size))
                if not chunk: break
                size += len(chunk)
                if size > LIMIT: raise ValueError('file_too_large')
                chunks.append(chunk)
            body = b''.join(chunks)
            result.update(byte_count=len(body), sha256=sha(body))
    except urllib.error.HTTPError as exc:
        result.update(network.failure(exc,result['response_received']))
        result.update(http_status=exc.code, error='redirect_rejected' if 300 <= exc.code < 400 else 'http_error',
                      redirects=1 if 300 <= exc.code < 400 else 0)
    except (OSError, urllib.error.URLError, HTTPException) as exc:
        diagnostic = network.failure(exc,result['response_received'])
        if diagnostic['http_status'] is None: diagnostic['http_status'] = result['http_status']
        result.update(diagnostic)
        result['error'] = result['safe_error_code']
    except ValueError as exc:
        result['error'] = str(exc) if str(exc) in ('unexpected_final_url','unexpected_http_status','unsupported_content_type','download_rejected','file_too_large') else 'invalid_response'
        diagnostic = network.failure(exc,result['response_received'])
        diagnostic.update(http_status=result['http_status'],safe_error_code=result['error'])
        result.update(diagnostic)
    result.update(finished_at=now(), elapsed_seconds=round(time.monotonic()-started,3))
    return result, body

def record_request(c, source, fetch=None, network_mode='system'):
    """Append one normal evidence request; also used by bounded diagnostics."""
    if source not in URLS: raise ValueError('calendar_source_not_allowed')
    with c:
        rid = c.execute('INSERT INTO requests(source,started) VALUES(?,?)',(source,now())).lastrowid
    response, raw = fetch(source) if fetch else exchange(source,network_mode)
    with c:
        c.execute('INSERT INTO responses VALUES(?,?,?)',(rid,pack(response),raw))
    try:
        parsed = parse(source,raw) if raw is not None and not response['error'] else {
            'status':'UNAVAILABLE','events':[],'warnings':[response['error'] or 'empty_response']}
    except (ValueError,UnicodeError,RecursionError):
        parsed = {'status':'UNAVAILABLE','events':[],'warnings':['calendar_parse_failed']}
    counts = save_parse(c,rid,parsed,response['finished_at'])
    return dict(request_id=rid,request_count=1,response=response,parsed=parsed,**counts)

def refresh(value, root=None, fetch=None):
    cutoff(value)
    from .calendar_network import mode
    selected_mode = mode()  # Freeze one explicit mode for the entire invocation; no fallback.
    from .runner import _os_collector_lock
    results = {}
    with _os_collector_lock(path(root)):
        c = connect(root)
        try:
            for source in URLS:
                results[source] = record_request(c,source,fetch,selected_mode)
        finally: c.close()
    return {'sources':results,'http_requests':3,'openai_requests':0,'cutoff':value}

def view(root=None):
    p = path(root)
    if not p.exists(): return {'status':'NOT_CONFIGURED','events':[],'sources':{},'versions':[]}
    try:
        c = sqlite3.connect(p.resolve().as_uri()+'?mode=ro',uri=True)
        try:
            c.execute('PRAGMA query_only=ON'); c.execute('BEGIN')
            if c.execute('PRAGMA quick_check').fetchone()[0] != 'ok': raise ValueError('database_corrupt')
            sources = {}
            for source in URLS:
                r = c.execute('SELECT id,started FROM requests WHERE source=? ORDER BY id DESC LIMIT 1',(source,)).fetchone()
                if not r: sources[source] = {'status':'NOT_CONFIGURED'}; continue
                resp = c.execute('SELECT snapshot FROM responses WHERE request_id=?',(r[0],)).fetchone()
                parsed = c.execute('SELECT result FROM parses WHERE request_id=? ORDER BY id DESC LIMIT 1',(r[0],)).fetchone()
                from .calendar_network import legacy_view
                sources[source] = {'status':json.loads(parsed[0])['status'] if parsed else 'UNKNOWN_OUTCOME',
                                   'request_id':r[0], 'response':legacy_view(json.loads(resp[0])) if resp else None,
                                   'warnings':json.loads(parsed[0])['warnings'] if parsed else ['interrupted_request']}
            rows = c.execute('SELECT event_id,version,content_hash,snapshot,request_id FROM versions ORDER BY event_id,version').fetchall()
            if len(rows) > 10000: raise ValueError('calendar_record_limit')
            versions, latest = [], {}
            for identity,version,h,snapshot,rid in rows:
                e = json.loads(snapshot)
                if sha(e) != h: raise ValueError('calendar_hash_mismatch')
                times = c.execute('SELECT MIN(confirmed_at),MAX(confirmed_at) FROM observations WHERE event_id=?',(identity,)).fetchone()
                e.update(version=version,content_hash=h,request_id=rid,first_discovered_at=times[0],latest_confirmed_at=times[1])
                versions.append(e);latest[identity]=e
            return {'status':'AVAILABLE','events':list(latest.values()),'sources':sources,'versions':versions}
        finally: c.close()
    except (sqlite3.Error,ValueError,KeyError,TypeError,OSError):
        return {'status':'UNAVAILABLE','events':[],'sources':{},'versions':[],'warnings':['calendar_database_unavailable']}

def upcoming(value, hours=24, root=None, saved=None):
    if hours != 24: raise ValueError('calendar_window_must_be_24_hours')
    start = cutoff(value); end = start + timedelta(hours=24)
    data = view(root) if saved is None else saved
    selected, pending = [], []
    excluded = {'scope':0,'window':0,'time_incomplete':0,'cancelled_or_postponed':0}
    for e in data['events']:
        e = dict(e)
        if not e['display_eligible']: excluded['scope'] += 1;continue
        if e.get('schedule_status') in ('cancelled','postponed'): excluded['cancelled_or_postponed'] += 1;continue
        e['source_health'] = data['sources'].get(e['source_code'],{}).get('status','UNKNOWN')
        if not e['utc']:
            excluded['time_incomplete'] += 1
            # Do not show known historical dates as future pending events.
            zone = ZoneInfo('Europe/Berlin' if e['source_code']=='ECB' else 'America/New_York')
            if e['local_date'] and start.astimezone(zone).date().isoformat() <= e['local_date'] <= end.astimezone(zone).date().isoformat(): pending.append(e)
            continue
        if start <= cutoff(e['utc']) < end: selected.append(e)
        else: excluded['window'] += 1
    rank = {'critical':0,'high':1,'standard':2}
    key = lambda e: (e['utc'] or '9999',rank[e['importance']],e['source_code'],e['event_id'])
    selected.sort(key=key); pending.sort(key=key)
    sources = {k:{'status':v['status'],'warnings':v.get('warnings',[])} for k,v in data['sources'].items()}
    statuses = [v['status'] for v in sources.values()]
    health = ('UNAVAILABLE' if not any(s in ('PARSED','PARTIAL') for s in statuses) else
              'AVAILABLE' if len(statuses) == 3 and all(s == 'PARSED' for s in statuses) else 'PARTIAL')
    result = {'rule_version':VERSION,'cutoff':start.isoformat(),'end':end.isoformat(),
              'status':health,'database_status':data['status'],'sources':sources,'events':selected[:100],'pending':pending[:100],
              'counts':{'parsed':len(data['events']),'in_window':len(selected),'pending':len(pending),
                        'excluded':excluded,'omitted':max(0,len(selected)-100)+max(0,len(pending)-100)},
              'empty_message':EMPTY,'notice':'仅覆盖FED、ECB和EIA WPSR官方日程；可能修订，不代表完整全球日历。重要性不表示行情方向。'}
    if health == 'UNAVAILABLE':
        result['notice'] += ' 未取得日程数据，不能据此判断没有日程。'
    return result

def markdown(data):
    from .report_builder import md
    lines = ['','## 未来24小时重要日程','',data['notice'],'',
             '窗口：'+md(data['cutoff'])+' 至 '+md(data['end'])+'（左闭右开）','',
             '来源状态：'+md(data['sources']),'',
             '| 北京时间 | 当地时间及时区 | 地区 | 来源 | 事件 | 重要性 | 潜在渠道 | 官方链接 | 证据状态 |',
             '|---|---|---|---|---|---|---|---|---|']
    for e in data['events']:
        url = e['detail_url'] or e['official_url']
        lines.append('| '+' | '.join(md(x) for x in (e['beijing'],str(e['local_time'])+' '+str(e['timezone_raw']),e['country_region'],e['source_code'],e['official_title'],e['importance'],e['channels']))+' | [官方页面]('+url.replace(')','%29')+') | '+md(e['evidence_status'])+' |')
    if not data['events']: lines += ['',EMPTY]
    lines += ['','## 时间待定日程','','不计入确定时间窗口；日期只是可能与窗口重叠，时刻或时区尚不能确认。','']
    for e in data['pending']:
        lines += ['- '+md(e['official_title'])+'：'+md(e['local_date_time_raw'])+'；'+md(e['warnings'])+' [官方页面]('+e['official_url']+')']
    if not data['pending']:lines += ['无可展示的时间待定项目。']
    lines += ['','日程统计：'+md(data['counts'])]
    return '\n'.join(lines)
