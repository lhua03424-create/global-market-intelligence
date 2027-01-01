"""Bounded official GKG transport with durable batch checkpoints and request audit."""
import hashlib
import re
import time
from threading import Lock
from urllib.request import Request
from . import discovery

_lock = Lock()
_last_request = 0.0
MAX_ZIP = 32 * 1024 * 1024


def request(path,stream,url,limit):
    from .news import connect, urlopen, utc_now
    from .runner import safe_error
    global _last_request
    conn=connect(path)
    try:
        with _lock:
            time.sleep(max(0,1-(time.monotonic()-_last_request)))
            with conn:
                identity=conn.execute('INSERT INTO gdelt_requests(stream,attempted_at,url) VALUES (?,?,?)',(stream,utc_now(),url)).lastrowid
            _last_request=time.monotonic()
            try:
                with urlopen(Request(url,headers={'User-Agent':'GlobalMarketIntelligence/0.7 metadata collector'}),timeout=30) as response:
                    if response.geturl()!=url: raise ValueError('Unexpected GDELT redirect')
                    payload=response.read(limit+1)
                if len(payload)>limit: raise ValueError('Response size exceeded')
                with conn: conn.execute('UPDATE gdelt_requests SET http_status=200 WHERE request_id=?',(identity,))
                return payload
            except (OSError,ValueError) as error:
                with conn: conn.execute('UPDATE gdelt_requests SET http_status=?,error=? WHERE request_id=?',(getattr(error,'code',None),safe_error(error),identity))
                raise
    finally:
        conn.close()


def manifest(payload,stream):
    suffix = '.translation.gkg.csv.zip' if stream=='GDELT_TRANSLATION' else '.gkg.csv.zip'
    for line in payload.decode('ascii').splitlines():
        parts=line.split()
        if len(parts)!=3: continue
        size,checksum,url=parts
        pattern=r'https?://data\.gdeltproject\.org/gdeltv2/\d{14}'+re.escape(suffix)
        if re.fullmatch(pattern,url) and re.fullmatch(r'[0-9a-f]{32}',checksum) and size.isdigit():
            if not 0<int(size)<=MAX_ZIP: raise ValueError('GKG archive exceeds budget')
            # Official manifests advertise HTTP; upgrade the same exact host/path to TLS.
            return url.replace('http://','https://',1),int(size),checksum
    raise ValueError('No valid GKG entry in official manifest')


def fetch(path,stream):
    from .news import connect,utc_now
    conn=connect(path)
    try:
        pending=conn.execute("SELECT * FROM gdelt_batches WHERE stream=? AND status='pending' ORDER BY discovered_at LIMIT 1",(stream,)).fetchone()
        if pending:
            url,size,checksum=pending['url'],pending['size'],pending['checksum']
        else:
            url,size,checksum=manifest(request(path,stream,discovery.FEEDS[stream],8192),stream)
            old=conn.execute('SELECT * FROM gdelt_batches WHERE url=?',(url,)).fetchone()
            if old and old['status']=='complete': return discovery.Payload(None,stream=stream)
            with conn:
                conn.execute("INSERT OR IGNORE INTO gdelt_batches VALUES (?,?,?,?,'pending',?,NULL)",(url,stream,size,checksum,utc_now()))
        payload=request(path,stream,url,MAX_ZIP)
        if len(payload)!=size or hashlib.md5(payload).hexdigest()!=checksum:
            raise ValueError('Official manifest integrity check failed')
        return discovery.Payload(payload,url,stream)
    finally:
        conn.close()
