"""Bounded directory-gated Employment Situation metadata; never fetch article URLs."""
import hashlib
import http.client
import ssl
import sqlite3
from contextlib import contextmanager, closing
from contextvars import ContextVar
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from urllib.request import Request

DIRECTORY = 'https://blsmon1.bls.gov/feed/'
RSS = DIRECTORY + 'empsit.rss'
CODE = 'BLS_EMPLOYMENT'
MAX_BYTES = 5 * 1024 * 1024
_audit = ContextVar('bls_request_audit', default=None)


class EntryError(ValueError):
    def __init__(self, code):
        self.error_code = code
        super().__init__(code)


def allowed(url):
    p = urlsplit(url)
    return (url in (DIRECTORY, RSS) and p.scheme == 'https'
            and p.hostname == 'blsmon1.bls.gov' and not p.username and not p.password)


class Links(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.found = False
        self.has_base = False

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        self.has_base = self.has_base or tag == 'base'
        style = (attrs.get('style') or '').replace(' ', '').lower()
        blocked = (any(value for _,value in self.stack) or tag in ('script', 'style', 'template', 'noscript', 'textarea', 'title')
                   or 'hidden' in attrs or attrs.get('aria-hidden') == 'true'
                   or 'display:none' in style or 'visibility:hidden' in style)
        if tag == 'a' and not blocked and urljoin(DIRECTORY, attrs.get('href') or '') == RSS:
            self.found = True
        if tag not in ('area','base','br','col','embed','hr','img','input','link','meta','param','source','track','wbr'):
            self.stack.append((tag,blocked))

    def handle_endtag(self, tag):
        for index in range(len(self.stack)-1,-1,-1):
            if self.stack[index][0] == tag:
                del self.stack[index:]
                break


def active_link(payload):
    parser = Links()
    parser.feed(payload.decode('utf-8-sig', errors='strict'))
    return parser.found and not parser.has_base


@contextmanager
def audit_scope(connection, now):
    from .bls_validation import initialize
    initialize(connection)
    connection.execute('''CREATE TABLE IF NOT EXISTS bls_employment_requests (
        id INTEGER PRIMARY KEY, kind TEXT NOT NULL, url TEXT NOT NULL,
        started_at TEXT NOT NULL, completed_at TEXT, http_status INTEGER,
        redirected INTEGER NOT NULL DEFAULT 0, error_type TEXT,
        content_type TEXT, bytes INTEGER, sha256 TEXT)''')
    connection.commit()

    trace=[]
    def record(event, identity=None):
        with connection:
            if identity is None:
                return connection.execute('INSERT INTO bls_employment_requests(kind,url,started_at) VALUES (?,?,?)',
                                          (event['kind'],event['url'],now())).lastrowid
            connection.execute('''UPDATE bls_employment_requests SET completed_at=?,http_status=?,
                redirected=?,error_type=?,content_type=?,bytes=?,sha256=? WHERE id=?''',
                (now(),event.get('http_status'),event.get('redirected',False),event.get('error_type'),
                 event.get('content_type'),event.get('bytes'),event.get('sha256'),identity))
            trace.append(dict(event,id=identity))
    token = _audit.set(record)
    try:
        yield trace
    finally:
        _audit.reset(token)


def request(url, kind):
    from . import news, runner
    if not allowed(url):
        raise EntryError('unapproved_endpoint')
    audit = _audit.get()
    identity = audit({'kind':kind,'url':url}) if audit else None
    event = {}
    try:
        # Existing TLS roots, timeout, User-Agent, no proxy changes and no redirects.
        with news.urlopen(Request(url, headers={'User-Agent':'GlobalMarketIntelligence/0.6 official metadata collector'}), timeout=30) as response:
            sock=getattr(getattr(getattr(response,'fp',None),'raw',None),'_sock',None)
            event['live_transport']=(isinstance(response,http.client.HTTPResponse)
                and isinstance(sock,ssl.SSLSocket) and sock.context.verify_mode==ssl.CERT_REQUIRED
                and sock.context.check_hostname and bool(sock.getpeercert()))
            event['http_status'] = response.status
            event['redirected'] = response.geturl() != url
            if response.status != 200 or event['redirected']:
                raise EntryError('unexpected_response_or_redirect')
            mime = response.headers.get_content_type()
            accepted = ('text/html','application/xhtml+xml') if kind == 'directory' else ('application/rss+xml','application/xml','text/xml')
            # Persist only recognized MIME tokens, never an arbitrary header value.
            event['content_type'] = mime if mime in accepted else 'unrecognized'
            if mime not in accepted:
                raise EntryError('unexpected_content_type')
            payload = response.read(MAX_BYTES + 1)
            if len(payload) > MAX_BYTES:
                raise EntryError('file_too_large')
            event.update(bytes=len(payload), sha256=hashlib.sha256(payload).hexdigest())
        return payload
    except Exception as error:
        event['error_type'] = runner.safe_error(error)
        if isinstance(error, news.HTTPError):
            event['http_status'] = error.code
            event['redirected'] = 300 <= error.code < 400
            if error.fp is not None:
                error.fp.close()  # Do not read or retain upstream error pages.
        raise
    finally:
        if audit:
            audit(event, identity)


def fetch():
    from .news import FeedPayload
    if not active_link(request(DIRECTORY, 'directory')):
        raise EntryError('directory_link_not_verified')
    return FeedPayload(request(RSS, 'rss'))


def view(path):
    result = {'source_code':CODE,'status':'NOT_VERIFIED','legacy_policy':'blocked_by_upstream',
              'legacy_state':None,'state':None,'requests':[],'latest':[], 'http_request_count':0,
              'gate':{'automatic_allowed':False,'reason':'manual_validation_required','validation_id':None}}
    path = Path(path)
    if not path.exists():
        return result
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as connection:
        connection.row_factory = sqlite3.Row
        from .bls_validation import gate
        result['gate']=gate(connection,path)
        tables = {r[0] for r in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if 'source_state' in tables:
            for code,key in (('BLS','legacy_state'),(CODE,'state')):
                row=connection.execute('SELECT * FROM source_state WHERE source_code=?',(code,)).fetchone()
                result[key]=dict(row) if row else None
        if 'bls_employment_requests' in tables:
            result['requests']=[dict(r) for r in connection.execute('SELECT * FROM bls_employment_requests ORDER BY id DESC LIMIT 20')]
            result['http_request_count']=connection.execute('SELECT COUNT(*) FROM bls_employment_requests').fetchone()[0]
        if 'news' in tables:
            result['latest']=[dict(r) for r in connection.execute('SELECT * FROM news WHERE source_code=? ORDER BY published_at DESC,id LIMIT 20',(CODE,))]
    state=result['state'] or {}
    result['status']='UNAVAILABLE' if state.get('last_error') else 'AVAILABLE' if state.get('last_success_at') else 'NOT_VERIFIED'
    if not result['gate']['automatic_allowed']:
        result.update(status='UNAVAILABLE',skipped='manual_validation_required')
    return result


def refresh(path, plan=False):
    from . import runner, news
    if plan:
        return {'plan':True,'directory':DIRECTORY,'rss':RSS,'maximum_http_requests':2,
                'state':view(path),'network_requests':0}
    with runner.collector_lock(path), runner.active_sources(path,(CODE,)):
        runner.recover_interrupted(path,runner.interval_from_env(),source_code=CODE)
        result={'sources':{CODE:runner.attempt(path,runner.interval_from_env(),
                 fetch=lambda:news.fetch_feed(CODE),source_code=CODE,manual_bls=True)}}
    return dict(result, verification=view(path))
