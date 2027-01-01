"""Official RSS reader and local SQLite storage; no third-party dependencies."""
import hashlib
import json
import sqlite3
import time
import ssl
from threading import Lock
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler, HTTPSHandler
from urllib.error import HTTPError
import xml.etree.ElementTree as ET
from .sources import get_source, VERSIONED_SOURCES
from . import sec, revisions, discovery

FEED_URL = "https://www.federalreserve.gov/feeds/press_all.xml"
SOURCE = "Board of Governors of the Federal Reserve System"
MAX_BYTES = 5 * 1024 * 1024
_sec_request_lock = Lock()
_sec_last_request = 0.0


class FeedPayload(bytes):
    http_status = 200


class BlockedSource(ValueError):
    """A source the registry has already disabled; not a feed or config fault."""
    code = 'blocked_by_upstream'

    def __init__(self, source_code=''):
        super().__init__('Source blocked by upstream')
        self.source_code = source_code


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        raise HTTPError(request.full_url, code, "redirect_not_followed", {}, None)


def tls_context():
    context = ssl.create_default_context()
    # Supplement Windows roots with an installed Mozilla CA bundle. Never trust
    # a server-supplied certificate or disable certificate/hostname verification.
    try:
        import certifi
    except ImportError:
        pass
    else:
        context.load_verify_locations(cafile=certifi.where())
    return context


def urlopen(request, timeout):
    # Do not use environment/Windows proxies or follow redirects to bypass a denial.
    return build_opener(ProxyHandler({}), NoRedirect(), HTTPSHandler(context=tls_context())).open(request, timeout=timeout)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def official_url(url, source_code="FED", feed=False):
    try:
        parts = urlsplit(url)
        schemes = ("https",) if feed or source_code in ("FED", "BLS_EMPLOYMENT") else ("https", "http")
        hosts = get_source(source_code).hosts
        if source_code == 'BLS_EMPLOYMENT' and not feed:
            hosts = ('blsmon1.bls.gov', 'www.bls.gov', 'bls.gov')
        return (parts.scheme in schemes and parts.hostname in hosts
                and parts.port in (None, 443 if parts.scheme == "https" else 80)
                and not parts.username and not parts.password)
    except ValueError:
        return False


def fetch_feed(source_code="FED"):
    global _sec_last_request
    if source_code == 'BLS_EMPLOYMENT':
        from .bls_employment import fetch
        return fetch()
    if source_code in sec.FEEDS:
        agent = sec.user_agent()
        with _sec_request_lock:
            time.sleep(max(0, 1 - (time.monotonic() - _sec_last_request)))
            _sec_last_request = time.monotonic()
            request = Request(sec.FEEDS[source_code], headers={"User-Agent": agent})
            with urlopen(request, timeout=30) as response:
                if response.geturl() != sec.FEEDS[source_code]:
                    raise ValueError("Unexpected SEC response URL")
                payload = response.read(MAX_BYTES + 1)
            if len(payload) > MAX_BYTES:
                raise ValueError("Feed exceeds limit")
            return payload
    if get_source(source_code).disabled_reason:
        raise ValueError("Source disabled by access policy")
    agent = sec.user_agent() if source_code == "SEC" else "GlobalMarketIntelligence/0.6 official metadata collector"
    request = Request(get_source(source_code).feed_url, headers={"User-Agent": agent})
    with urlopen(request, timeout=30) as response:
        if not official_url(response.geturl(), source_code, feed=True):
            raise ValueError("Feed redirected outside official HTTPS source")
        payload = response.read(MAX_BYTES + 1)
    if len(payload) > MAX_BYTES:
        raise ValueError("Feed exceeds 5 MiB limit")
    return FeedPayload(payload)


def parse_feed(payload, fetched_at, source_code="FED"):
    if source_code in discovery.FEEDS:
        return discovery.parse(payload,fetched_at)
    if source_code == "SEC_CURRENT":
        return sec.parse_current(payload, fetched_at)
    if source_code == "SEC_XBRL":
        return sec.parse(payload, fetched_at)
    if source_code == "SEC":
        return sec.parse(payload, fetched_at)
    if get_source(source_code).disabled_reason:
        raise BlockedSource(source_code)
    if get_source(source_code).format == "html":
        from .list_pages import parse
        return parse(payload, fetched_at, get_source(source_code))
    # EIA declares ISO-8859-1. Let XML honor its declaration; never guess an encoding.
    # NUL rejection excludes UTF-16/32 that could hide DTD declarations from this check.
    if len(payload) > MAX_BYTES or b"<!DOCTYPE" in payload.upper() or b"<!ENTITY" in payload.upper() or b"\x00" in payload:
        raise ValueError("Unsafe or oversized XML")
    try:
        root = ET.fromstring(payload)
    except LookupError:
        raise ValueError("Unsupported XML encoding") from None
    atom = "{http://www.w3.org/2005/Atom}"
    is_atom = root.tag == atom + "feed"
    if not is_atom and (root.tag != "rss" or root.find("channel") is None):
        raise ValueError("Expected RSS channel or Atom feed")
    source = get_source(source_code)
    items = root.findall(atom + "entry") if is_atom else root.findall("./channel/item")
    records, warnings = [], []
    for index, item in enumerate(items, 1):
        prefix = atom if is_atom else ""
        title_node = item.find(prefix + "title")
        title = "".join(title_node.itertext()).strip() if title_node is not None else ""
        if is_atom:
            link = next((element.get("href", "").strip() for element in item.findall(atom + "link")
                         if element.get("rel", "alternate") == "alternate"), "")
        else:
            link = (item.findtext("link") or "").strip()
        if not title or not official_url(link, source_code):
            warnings.append("Item {} skipped: missing title or invalid official link".format(index))
            continue
        # Atom updated is not a publication date. Never substitute it or fetch time.
        raw_date = (item.findtext(atom + "published" if is_atom else "pubDate") or "").strip() or None
        published_at = None
        try:
            if is_atom:
                date = datetime.fromisoformat(raw_date.replace("Z", "+00:00")) if raw_date else None
            else:
                date = parsedate_to_datetime(raw_date) if raw_date else None
            if date is not None and date.tzinfo is not None:
                published_at = date.astimezone(timezone.utc).isoformat()
        except (ValueError, TypeError, OverflowError):
            pass
        if published_at is None:
            warnings.append("Item {}: publication time unknown; stored as null".format(index))
        guid = (item.findtext(atom + "id" if is_atom else "guid") or "").strip() or None
        # Preserve existing FED IDs. BLS can reuse the same link for monthly releases.
        identity = source_code + '\n' + link if source_code in VERSIONED_SOURCES else link
        if source.recurring_link:
            identity = json.dumps([source_code, link, published_at or raw_date or guid or title], ensure_ascii=False)
        records.append({
            "id": hashlib.sha256(identity.encode("utf-8")).hexdigest(),
            "title": title, "url": link, "source_name": source.name,
            "source_feed_url": source.feed_url,
            "source_guid": guid,
            "published_at": published_at, "published_at_raw": raw_date,
            "fetched_at": fetched_at,
            "source_code": source.code, "country_region": source.country_region,
            "category": source.category,
        })
        if source_code in VERSIONED_SOURCES:
            records[-1]['source_updated_raw'] = item.findtext(atom + 'updated') if is_atom else None
            # Explicit label on this entry only; never infer withdrawal from absence.
            records[-1]['withdrawal_evidence'] = '[WITHDRAWN]' if title.upper().startswith('[WITHDRAWN]') else None
            summary = item.findtext(atom + 'summary' if is_atom else 'description') or ''
            records[-1]['metadata_content_hash'] = hashlib.sha256(summary.encode('utf-8')).hexdigest()
    return records, warnings


def connect(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(path), timeout=10)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA synchronous=FULL")
    # Atomic, idempotent migration; retain all legacy values and stable FED IDs.
    connection.execute("BEGIN IMMEDIATE")
    try:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(news)")}
        if columns and "source_code" not in columns:
            connection.execute("ALTER TABLE news RENAME TO news_phase2")
        connection.execute("""CREATE TABLE IF NOT EXISTS news (
        id TEXT PRIMARY KEY, title TEXT NOT NULL, url TEXT NOT NULL,
        source_name TEXT NOT NULL, source_feed_url TEXT NOT NULL,
        source_guid TEXT, published_at TEXT, published_at_raw TEXT,
        fetched_at TEXT NOT NULL, source_code TEXT NOT NULL,
        country_region TEXT NOT NULL, category TEXT NOT NULL
        )""")
        if columns and "source_code" not in columns:
            connection.execute("""INSERT INTO news SELECT *, 'FED', 'US', 'central_bank' FROM news_phase2""")
            connection.execute("DROP TABLE news_phase2")
        sec.create_table(connection)
        revisions.schema(connection)
        discovery.schema(connection)
        connection.commit()
    except BaseException:
        connection.rollback()
        connection.close()
        raise
    return connection


def insert_news(connection, records):
    """Caller owns the transaction so news and status can commit together."""
    if isinstance(records,discovery.BatchRecords):
        return discovery.insert(connection,records)
    if records and records[0]["source_code"] == "SEC":
        return sec.insert(connection, records)
    if records and records[0]["source_code"] in VERSIONED_SOURCES:
        return revisions.insert(connection, records)
    before = connection.total_changes
    connection.executemany("""INSERT INTO news (
        id, title, url, source_name, source_feed_url, source_guid, published_at,
        published_at_raw, fetched_at, source_code, country_region, category
    ) VALUES (
        :id, :title, :url, :source_name, :source_feed_url, :source_guid,
        :published_at, :published_at_raw, :fetched_at, :source_code, :country_region, :category
    ) ON CONFLICT(id) DO NOTHING""", records)
    return connection.total_changes - before


def save_news(path, records):
    connection = connect(path)
    try:
        with connection:
            return insert_news(connection, records)
    finally:
        connection.close()


def latest_news(path, limit=20, source_code=None):
    if not 1 <= limit <= 1000:
        raise ValueError("limit must be between 1 and 1000")
    connection = connect(path)
    try:
        news = [dict(row) for row in connection.execute(
            "SELECT * FROM news WHERE (? IS NULL OR source_code=?) ORDER BY published_at DESC, fetched_at DESC, id ASC LIMIT ?",
            (source_code, source_code, limit))]
        filings = []
        for row in news:
            tracked = connection.execute('SELECT * FROM news_tracking WHERE id=?', (row['id'],)).fetchone()
            if tracked:
                row.update(dict(tracked))
        if source_code in (None, "SEC"):
            filings = [dict(row) for row in connection.execute(
                "SELECT * FROM sec_filings ORDER BY COALESCE(published_at, filing_date, '') DESC, fetched_at DESC LIMIT ?", (limit,))]
            for filing in filings:
                filing["discovered_feeds"] = [row[0] for row in connection.execute(
                    "SELECT feed_code FROM sec_discoveries WHERE accession_number=? ORDER BY feed_code",
                    (filing["accession_number"],))]
        ordered = sorted(news + filings, key=lambda row: row["id"])
        for row in ordered:
            row['source_kind']='official'
            row['verification_status']='official_publication'
        return sorted(ordered, key=lambda row: (row.get("published_at") or row.get("filing_date") or "", row["fetched_at"]), reverse=True)[:limit]
    finally:
        connection.close()
