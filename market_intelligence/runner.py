"""Persistent scheduling, safe status and OS-owned single-writer lock."""
import errno
import json
import os
import re
import sqlite3
import time
import ssl
import socket
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Event, Lock
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
import xml.etree.ElementTree as ET

from .news import connect, fetch_feed, insert_news, parse_feed, utc_now
from .sources import SOURCES
from . import sec, discovery

EXPECTED_ERRORS = (OSError, ValueError, sqlite3.Error, ET.ParseError)


class AlreadyRunning(Exception):
    pass


def interval_from_env():
    # Deliberate lower bound protects the upstream even if misconfigured.
    interval = int(os.environ.get("GMI_INTERVAL_SECONDS", "900"))
    if not 300 <= interval <= 86400:
        raise ValueError("Invalid interval")
    return interval


@contextmanager
def collector_lock(db_path):
    # One project-wide writer gate prevents alternate --db paths bypassing a pipeline.
    gate = Path(__file__).resolve().parent.parent / 'data' / 'pipeline' / 'writer'
    with _os_collector_lock(gate), _os_collector_lock(db_path):
        yield


@contextmanager
def _os_collector_lock(db_path):
    path = Path(str(Path(db_path).resolve()) + ".collector.lock")
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("a+b")
    acquired = False
    try:
        handle.seek(0, 2)
        if handle.tell() == 0:
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            if error.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise AlreadyRunning("Collector already running for this database") from None
            raise
        acquired = True
        yield
    finally:
        if acquired:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()
    # Never unlink a lock file: another process may already have opened it.


def state_connection(path):
    connection = connect(path)
    try:
        # Serialize first-time schema migration with concurrent status/start commands.
        connection.execute("BEGIN IMMEDIATE")
        connection.execute("""CREATE TABLE IF NOT EXISTS source_state (
        source_code TEXT PRIMARY KEY,
        last_attempt_at TEXT, last_success_at TEXT,
        received INTEGER NOT NULL DEFAULT 0, inserted INTEGER NOT NULL DEFAULT 0,
        duplicates INTEGER NOT NULL DEFAULT 0, warning_count INTEGER NOT NULL DEFAULT 0,
        last_error TEXT, consecutive_failures INTEGER NOT NULL DEFAULT 0,
        next_attempt_at TEXT, in_progress INTEGER NOT NULL DEFAULT 0
        )""")
        columns = {row[1] for row in connection.execute("PRAGMA table_info(source_state)")}
        if "active" not in columns:
            connection.execute("ALTER TABLE source_state ADD COLUMN active INTEGER NOT NULL DEFAULT 0")
        if "request_count" not in columns:
            connection.execute("ALTER TABLE source_state ADD COLUMN request_count INTEGER NOT NULL DEFAULT 0")
        for name in ('revised', 'withdrawn'):
            if name not in columns:
                connection.execute('ALTER TABLE source_state ADD COLUMN ' + name + ' INTEGER NOT NULL DEFAULT 0')
        if 'http_status' not in columns:
            connection.execute('ALTER TABLE source_state ADD COLUMN http_status INTEGER')
        legacy = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='collector_state'").fetchone()
        if legacy:
            connection.execute("""INSERT OR IGNORE INTO source_state
                (source_code, last_attempt_at, last_success_at, received, inserted, duplicates,
                 warning_count, last_error, consecutive_failures, next_attempt_at, in_progress, active)
                SELECT 'FED',
                last_attempt_at, last_success_at, received, inserted, duplicates,
                warning_count, last_error, consecutive_failures, next_attempt_at, in_progress, 0
                FROM collector_state WHERE singleton=1""")
        for code in (*SOURCES, *sec.FEEDS, *discovery.FEEDS):
            connection.execute("INSERT OR IGNORE INTO source_state(source_code) VALUES (?)", (code,))
        connection.execute("CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY)")
        if not connection.execute("SELECT 1 FROM schema_migrations WHERE name='sec_dual_feed'").fetchone():
            columns = [row[1] for row in connection.execute("PRAGMA table_info(source_state)") if row[1] not in ('source_code', 'active')]
            assignment = ', '.join(name + '=(SELECT ' + name + " FROM source_state WHERE source_code='SEC')" for name in columns)
            connection.execute("UPDATE source_state SET " + assignment + " WHERE source_code='SEC_XBRL'")
            connection.execute("INSERT INTO schema_migrations VALUES ('sec_dual_feed')")
        # Upgrade existing 403 state too: no immediate retry after a restart/migration.
        for row in connection.execute("SELECT source_code,last_attempt_at,next_attempt_at FROM source_state WHERE source_code IN ('BLS_EMPLOYMENT','SEC') AND last_error='http_error_403' AND last_attempt_at IS NOT NULL").fetchall():
            due = max(row["next_attempt_at"] or "", after(row["last_attempt_at"], 86400))
            connection.execute("UPDATE source_state SET next_attempt_at=? WHERE source_code=?", (due, row["source_code"]))
        connection.commit()
    except BaseException:
        connection.rollback()
        connection.close()
        raise
    return connection


def read_state(path, source_code="FED"):
    connection = state_connection(path)
    try:
        result = dict(connection.execute("SELECT * FROM source_state WHERE source_code=?", (source_code,)).fetchone())
        return result
    finally:
        connection.close()


def after(timestamp, seconds):
    return (datetime.fromisoformat(timestamp) + timedelta(seconds=seconds)).isoformat()


def retry_delay(interval, failures):
    return min(interval * 2 ** min(max(failures - 1, 0), 16), max(interval, 21600))


def safe_error(error):
    # Never persist exception text, response bodies, URLs or proxy credentials.
    from .bls_employment import EntryError
    from .list_pages import ListingError
    from .news import BlockedSource
    if isinstance(error, (EntryError, ListingError, BlockedSource)):
        code = getattr(error, 'error_code', None) or getattr(error, 'code', '')
        # Only a lowercase code shape is ever persisted; anything else stays generic.
        if isinstance(code, str) and re.fullmatch(r'[a-z0-9_]{1,64}', code):
            return code
    if isinstance(error, HTTPError):
        return "http_error_{}".format(error.code) if isinstance(error.code, int) else "http_error"
    reason = error.reason if isinstance(error, URLError) else error
    if isinstance(reason, ssl.SSLCertVerificationError):
        return 'tls_certificate_verification_failed'
    if isinstance(reason, (TimeoutError, socket.timeout)):
        return 'request_timeout'
    if isinstance(error, sqlite3.Error):
        return "storage_error"
    if isinstance(error, (ValueError, ET.ParseError)):
        return "invalid_feed_or_configuration"
    return "network_or_io_error"


def retry_after(error, now):
    if not isinstance(error, HTTPError) or not error.headers:
        return 0
    raw = error.headers.get("Retry-After", "")
    try:
        seconds = int(raw)
        # Limit malformed values to a representable duration, still very conservative.
        return min(max(seconds, 0), 31536000)
    except (ValueError, TypeError):
        try:
            date = parsedate_to_datetime(raw)
            if date.tzinfo is None:
                return 0
            return min(max((date - datetime.fromisoformat(now)).total_seconds(), 0), 31536000)
        except (ValueError, TypeError, OverflowError):
            return 0


def attempt(path, interval, fetch=fetch_feed, now=utc_now, source_code="FED", manual_bls=False):
    """Called only while holding collector_lock. No immediate retry loop."""
    connection = state_connection(path)
    try:
        state = dict(connection.execute("SELECT * FROM source_state WHERE source_code=?", (source_code,)).fetchone())
        started = now()
        if source_code == 'BLS_EMPLOYMENT' and not manual_bls:
            from .bls_validation import gate
            if not gate(connection,path)['automatic_allowed']:
                return {'status':'UNAVAILABLE','skipped':'manual_validation_required','request_count':0,
                        'next_attempt_at':state['next_attempt_at'],'wake_up_at':after(started,900)}
        source = SOURCES.get(source_code)
        if source:
            interval = max(interval, source.min_interval)
            if source.disabled_reason:
                if source_code != 'BLS':
                    connection.execute("UPDATE source_state SET last_error=? WHERE source_code=?", (source.disabled_reason, source_code))
                    connection.commit()
                return {'status': 'UNAVAILABLE', 'error': source.disabled_reason,
                        'skipped': 'blocked_by_upstream', 'next_attempt_at': state['next_attempt_at'],
                        'request_count': 0,
                        'wake_up_at': after(started, 86400)}
            if source.retry_limit and state['consecutive_failures'] >= source.retry_limit:
                with connection:
                    connection.execute('UPDATE source_state SET next_attempt_at=NULL WHERE source_code=?', (source_code,))
                return {'status':'UNAVAILABLE', 'error':state['last_error'], 'skipped':'retry_exhausted',
                        'next_attempt_at':None, 'wake_up_at':after(started,86400)}
        if source_code == "SEC" or source_code in sec.FEEDS:
            interval = max(interval, 900)
            if not sec.configured():
                return {"status": "NOT_CONFIGURED", "skipped": "not_configured",
                        "next_attempt_at": after(started, interval)}
        if state["next_attempt_at"] and started < state["next_attempt_at"]:
            return {"skipped": "waiting", "next_attempt_at": state["next_attempt_at"]}
        # Reserve the next request before network I/O, including across forced restarts.
        with connection:
            connection.execute("""UPDATE source_state SET last_attempt_at=?,
                in_progress=1, received=0, inserted=0, duplicates=0, warning_count=0, revised=0, withdrawn=0, http_status=NULL,
                next_attempt_at=?, request_count=request_count+1 WHERE source_code=?""", (started, after(started, interval), source_code))
        try:
            if source_code == 'BLS_EMPLOYMENT':
                from .bls_employment import audit_scope
                with audit_scope(connection, now) as bls_trace:
                    payload = fetch()
            else:
                payload = fetch()
            http_status = getattr(payload, 'http_status', None)
            with connection:
                connection.execute('UPDATE source_state SET http_status=? WHERE source_code=?', (http_status, source_code))
            records, warnings = parse_feed(payload, now(), source_code)
            if source_code == 'BLS_EMPLOYMENT':
                with connection:
                    connection.execute('UPDATE source_state SET warning_count=? WHERE source_code=?',
                                       (len(warnings), source_code))
            if not records and source_code != "SEC" and source_code not in sec.FEEDS and source_code not in discovery.FEEDS:
                raise ValueError("No valid news")
            finished = now()
            with connection:
                inserted = insert_news(connection, records)
                revised, withdrawn = getattr(inserted, 'revised', 0), getattr(inserted, 'withdrawn', 0)
                duplicates = len(records) - int(inserted) - revised - withdrawn
                connection.execute("""UPDATE source_state SET last_success_at=?,
                    received=?, inserted=?, duplicates=?, warning_count=?, revised=?, withdrawn=?, last_error=NULL,
                    consecutive_failures=0, next_attempt_at=?, in_progress=0 WHERE source_code=?""",
                    (finished, len(records), int(inserted), duplicates, len(warnings), revised, withdrawn, after(finished, interval), source_code))
                if source_code == 'BLS_EMPLOYMENT' and manual_bls:
                    from .bls_validation import certify
                    certify(connection,path,bls_trace,finished,records)
            return {"received": len(records), "inserted": inserted,
                    "rows_received": getattr(records,'rows_received',len(records)),
                    "duplicates": duplicates, "revised": revised, "withdrawn": withdrawn,
                    "http_status": http_status, "warnings": warnings,
                    "next_attempt_at": after(finished, interval)}
        except EXPECTED_ERRORS as error:
            failed = now()
            failures = state["consecutive_failures"] + 1
            delay = max(retry_delay(interval, failures), retry_after(error, failed))
            if isinstance(error, HTTPError) and error.code in (401, 403):
                delay = max(delay, 86400)
            if isinstance(error, HTTPError) and error.code == 429:
                delay = max(delay, 3600)
            due = None if source and source.retry_limit and failures >= source.retry_limit else after(failed, delay)
            with connection:
                connection.execute("""UPDATE source_state SET last_error=?,
                    consecutive_failures=?, next_attempt_at=?, in_progress=0 WHERE source_code=?""",
                    (safe_error(error), failures, due, source_code))
                if isinstance(error, HTTPError):
                    connection.execute('UPDATE source_state SET http_status=? WHERE source_code=?', (error.code, source_code))
            return {"error": safe_error(error), "consecutive_failures": failures,
                    "next_attempt_at": due, 'wake_up_at': due or after(failed,86400)}
    finally:
        connection.close()


def recover_interrupted(path, interval, now=utc_now, source_code="FED"):
    """Only the lock owner may declare a previous attempt interrupted."""
    if source_code == 'BLS':
        return
    if source_code == 'BLS_EMPLOYMENT':
        from .bls_employment import view
        if not view(path)['gate']['automatic_allowed']:
            return
    connection = state_connection(path)
    try:
        state = dict(connection.execute("SELECT * FROM source_state WHERE source_code=?", (source_code,)).fetchone())
        if state["in_progress"]:
            failures = state["consecutive_failures"] + 1
            due = max(state["next_attempt_at"] or now(), after(now(), retry_delay(interval, failures)))
            with connection:
                connection.execute("""UPDATE source_state SET in_progress=0,
                    last_error='interrupted', consecutive_failures=?, next_attempt_at=? WHERE source_code=?""",
                    (failures, due, source_code))
    finally:
        connection.close()


def collect(path, interval, fetch=fetch_feed):
    with collector_lock(path):
        recover_interrupted(path, interval)
        return attempt(path, interval, fetch=fetch)


def run(path, interval, fetch=fetch_feed, sleep=time.sleep, now=utc_now, emit=None):
    if emit is None:
        emit = lambda value: print(json.dumps(value, ensure_ascii=False), flush=True)
    with collector_lock(path):
        recover_interrupted(path, interval, now)
        emit({"status": "running", "interval_seconds": interval})
        while True:
            result = attempt(path, interval, fetch, now)
            if "skipped" not in result:
                emit(result)
            due = datetime.fromisoformat(result.get('wake_up_at') or result["next_attempt_at"])
            # Short sleeps allow prompt Ctrl+C; waiting does not contact the website.
            while True:
                remaining = (due - datetime.fromisoformat(now())).total_seconds()
                if remaining <= 0:
                    break
                sleep(min(remaining, 30))


def source_health(state, running, now):
    overdue = bool(state["next_attempt_at"] and now() > after(state["next_attempt_at"], 120))
    if not running:
        return "interrupted" if state["in_progress"] else "stopped"
    if overdue:
        return "overdue"
    if state["in_progress"]:
        return "collecting"
    if state["consecutive_failures"]:
        return "retry_wait"
    return "ok" if state["last_success_at"] else "starting"


def status(path, now=utc_now, source_code="FED"):
    try:
        with collector_lock(path):
            state = read_state(path, source_code)
        running = False
    except AlreadyRunning:
        state = read_state(path, source_code)
        running = True
    return {"running": running, "health": source_health(state, running, now), **state}


def source_attempt(path, interval, code, fetch, now=utc_now):
    if code == 'GDELT':
        from . import gdelt_transport
        results={}
        for feed in discovery.FEEDS:
            recover_interrupted(path,max(interval,900),now,feed)
            reader=(lambda feed=feed: gdelt_transport.fetch(path,feed)) if fetch is fetch_feed else (lambda feed=feed: fetch(feed))
            results[feed]=attempt(path,max(interval,900),reader,now,feed)
        states={feed:read_state(path,feed) for feed in discovery.FEEDS}
        good=sum(bool(s['last_success_at']) and not s['last_error'] for s in states.values())
        result={'source_code':code,'status':'AVAILABLE' if good==2 else 'PARTIAL' if good else 'UNAVAILABLE',
                'feeds':results,'next_attempt_at':min(r['next_attempt_at'] for r in results.values())}
        for field in ('received','rows_received','inserted','duplicates','revised'):
            result[field]=sum(r.get(field,0) for r in results.values())
        if good!=2: result['error']='incomplete_discovery_feeds'
        if all('skipped' in r for r in results.values()): result['skipped']='waiting'
        return result
    if code == "SEC":
        results = {}
        for feed in sec.FEEDS:
            recover_interrupted(path, max(interval, 900), now, feed)
            results[feed] = attempt(path, interval, lambda feed=feed: fetch(feed), now, feed)
        states = {feed: read_state(path, feed) for feed in sec.FEEDS}
        result = sec_summary(states)
        result.update(source_code="SEC", feeds=results,
                      next_attempt_at=min(value["next_attempt_at"] for value in results.values()))
        for field in ("received", "inserted", "duplicates"):
            result[field] = sum(value.get(field, 0) for value in results.values())
        if all("skipped" in value for value in results.values()):
            result["skipped"] = "waiting" if sec.configured() else "not_configured"
        if result["status"] in ("PARTIAL", "UNAVAILABLE"):
            result["error"] = next((state["last_error"] for state in states.values() if state["last_error"]), "incomplete_feed_coverage")
        return result
    return {"source_code": code, **attempt(path, interval, lambda: fetch(code), now, code)}


@contextmanager
def active_sources(path, codes):
    def mark(selected):
        connection = state_connection(path)
        try:
            with connection:
                connection.execute("UPDATE source_state SET active=0 WHERE source_code!='BLS'")
                connection.executemany("UPDATE source_state SET active=1 WHERE source_code=?", [(code,) for code in selected if code != 'BLS'])
        finally:
            connection.close()
    mark(codes)
    try:
        yield
    finally:
        mark(())


def collect_sources(path, interval, codes=tuple(SOURCES), fetch=fetch_feed, now=utc_now):
    with collector_lock(path), active_sources(path, codes):
        for code in codes:
            recover_interrupted(path, interval, now, code)
        results = {}
        # Each source owns its connection/transaction. Never hold a DB write lock during HTTP.
        with ThreadPoolExecutor(max_workers=len(codes)) as pool:
            futures = {pool.submit(source_attempt, path, interval, code, fetch, now): code for code in codes}
            for future in as_completed(futures):
                results[futures[future]] = future.result()
        return {"sources": {code: results[code] for code in codes}}


def run_sources(path, interval, codes=tuple(SOURCES), fetch=fetch_feed, now=utc_now, emit=None, stop=None):
    stop = stop if stop is not None else Event()
    output_lock = Lock()
    if emit is None:
        emit = lambda value: print(json.dumps(value, ensure_ascii=False), flush=True)

    def output(value):
        with output_lock:
            emit(value)

    def worker(code):
        while not stop.is_set():
            result = source_attempt(path, interval, code, fetch, now)
            if "skipped" not in result:
                output(result)
            due = datetime.fromisoformat(result.get('wake_up_at') or result["next_attempt_at"])
            while not stop.is_set():
                remaining = (due - datetime.fromisoformat(now())).total_seconds()
                if remaining <= 0:
                    break
                stop.wait(min(remaining, 30))

    with collector_lock(path), active_sources(path, codes):
        for code in codes:
            recover_interrupted(path, interval, now, code)
        output({"status": "running", "sources": list(codes), "interval_seconds": interval})
        with ThreadPoolExecutor(max_workers=len(codes)) as pool:
            futures = [pool.submit(worker, code) for code in codes]
            try:
                while not stop.wait(0.2):
                    for future in futures:
                        if future.done():
                            future.result()  # Unexpected/shared storage failure must be visible.
            finally:
                stop.set()


def sec_summary(states):
    good = sum(bool(state["last_success_at"]) and not state["last_error"] and not state["in_progress"] for state in states.values())
    return {"status": ("NOT_CONFIGURED" if not sec.configured() else
                       "AVAILABLE" if good == len(states) else "PARTIAL" if good else
                       "UNAVAILABLE" if any(state["last_error"] for state in states.values()) else "NOT_YET_CHECKED")}


def status_sources(path, now=utc_now):
    states = {code: status(path, now, code) for code in SOURCES}
    connection = connect(path)
    try:
        counts = dict(connection.execute("SELECT source_code, COUNT(*) FROM news GROUP BY source_code"))
        counts["SEC"] = connection.execute("SELECT COUNT(*) FROM sec_filings").fetchone()[0]
    finally:
        connection.close()
    for code, state in states.items():
        state["running"] = bool(state["running"] and state["active"])
        state["health"] = source_health(state, state["running"], now)
        state["news_count"] = counts.get(code, 0)
        state['interface'] = SOURCES[code].format
        state['availability_note'] = SOURCES[code].availability_note
        state['minimum_interval_seconds'] = SOURCES[code].min_interval
        if code == "SEC" and not sec.configured():
            state["status"] = "NOT_CONFIGURED"
        elif state["last_error"]:
            state["status"] = "UNAVAILABLE"
        else:
            state["status"] = "AVAILABLE" if state["last_success_at"] else "NOT_YET_CHECKED"
        if SOURCES[code].disabled_reason:
            state.update(status='UNAVAILABLE', health='blocked_by_upstream',
                         disabled_reason=SOURCES[code].disabled_reason)
        elif code == 'BLS_EMPLOYMENT':
            from .bls_employment import view
            state['gate']=view(path)['gate']
            if not state['gate']['automatic_allowed']:
                state.update(status='UNAVAILABLE',skipped='manual_validation_required',health='manual_validation_required')
        elif SOURCES[code].retry_limit and state['consecutive_failures'] >= SOURCES[code].retry_limit:
            state.update(status='UNAVAILABLE', health='retry_exhausted', next_attempt_at=None)
    feeds = {feed: read_state(path, feed) for feed in sec.FEEDS}
    for feed, value in feeds.items():
        value.update(sec_summary({feed: value}))
    aggregate = states["SEC"]
    aggregate.update(sec_summary(feeds))
    aggregate["feeds"] = feeds
    for field in ("received", "inserted", "duplicates", "request_count", "consecutive_failures"):
        aggregate[field] = sum(value[field] for value in feeds.values())
    aggregate["last_attempt_at"] = max((value["last_attempt_at"] for value in feeds.values() if value["last_attempt_at"]), default=None)
    aggregate["last_success_at"] = min(value["last_success_at"] for value in feeds.values()) if all(value["last_success_at"] for value in feeds.values()) else None
    aggregate["last_error"] = next((value["last_error"] for value in feeds.values() if value["last_error"]), None)
    aggregate["next_attempt_at"] = min((value["next_attempt_at"] for value in feeds.values() if value["next_attempt_at"]), default=None)
    aggregate["in_progress"] = any(value["in_progress"] for value in feeds.values())
    aggregate["health"] = source_health(aggregate, aggregate["running"], now)
    aggregate = states['GDELT']
    feeds = {feed: read_state(path, feed) for feed in discovery.FEEDS}
    good = sum(bool(s['last_success_at']) and not s['last_error'] for s in feeds.values())
    aggregate.update(source_kind='discovery', verification_status='unverified', feeds=feeds,
                     status='AVAILABLE' if good == 2 else 'PARTIAL' if good else
                     'UNAVAILABLE' if any(s['last_error'] for s in feeds.values()) else 'NOT_YET_CHECKED')
    for field in ('received','inserted','duplicates','revised','warning_count','consecutive_failures'):
        aggregate[field] = sum(s[field] for s in feeds.values())
    aggregate['last_attempt_at'] = max((s['last_attempt_at'] for s in feeds.values() if s['last_attempt_at']), default=None)
    aggregate['last_success_at'] = min(s['last_success_at'] for s in feeds.values()) if good == 2 else None
    aggregate['next_attempt_at'] = min((s['next_attempt_at'] for s in feeds.values() if s['next_attempt_at']), default=None)
    aggregate['last_error'] = next((s['last_error'] for s in feeds.values() if s['last_error']), None)
    aggregate['in_progress'] = any(s['in_progress'] for s in feeds.values())
    aggregate['health'] = source_health(aggregate, aggregate['running'], now)
    connection = connect(path)
    try:
        aggregate['news_count'] = connection.execute('SELECT COUNT(*) FROM discovery_articles').fetchone()[0]
        aggregate['request_count'] = connection.execute('SELECT COUNT(*) FROM gdelt_requests').fetchone()[0]
        aggregate['pending_batches'] = connection.execute("SELECT COUNT(*) FROM gdelt_batches WHERE status='pending'").fetchone()[0]
        for feed, state in feeds.items():
            state['request_count'] = connection.execute('SELECT COUNT(*) FROM gdelt_requests WHERE stream=?',(feed,)).fetchone()[0]
            state['status'] = 'UNAVAILABLE' if state['last_error'] else 'AVAILABLE' if state['last_success_at'] else 'NOT_YET_CHECKED'
            state['health'] = source_health(state, aggregate['running'], now)
    finally:
        connection.close()
    return {"running": any(state["running"] for state in states.values()), "sources": states}
