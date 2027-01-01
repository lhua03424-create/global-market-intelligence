"""Atomic metadata versions; absence from a rolling list is never withdrawal."""
import hashlib
import json


class Counts(int):
    def __new__(cls, inserted, revised=0, withdrawn=0):
        obj = super().__new__(cls, inserted)
        obj.revised, obj.withdrawn = revised, withdrawn
        return obj


def schema(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS news_tracking (
        id TEXT PRIMARY KEY, first_seen_at TEXT NOT NULL, last_seen_at TEXT NOT NULL,
        fingerprint TEXT NOT NULL, revision_count INTEGER NOT NULL,
        record_status TEXT NOT NULL, last_change TEXT NOT NULL)''')
    conn.execute('''CREATE TABLE IF NOT EXISTS news_versions (
        id TEXT NOT NULL, version INTEGER NOT NULL, observed_at TEXT NOT NULL,
        change_type TEXT NOT NULL, snapshot TEXT NOT NULL, PRIMARY KEY(id,version))''')


def insert(conn, records):
    inserted = revised = withdrawn = 0
    seen = set()
    for row in records:
        # A rolling feed can repeat the same URL. Its first entry wins within
        # one snapshot; do not oscillate versions on every subsequent poll.
        if row['id'] in seen:
            continue
        seen.add(row['id'])
        old = conn.execute('SELECT * FROM news WHERE id=?', (row['id'],)).fetchone()
        tracked = conn.execute('SELECT * FROM news_tracking WHERE id=?', (row['id'],)).fetchone()
        snapshot = {k: v for k, v in row.items() if k not in ('fetched_at',)}
        encoded = json.dumps(snapshot, ensure_ascii=False, sort_keys=True)
        fingerprint = hashlib.sha256(encoded.encode('utf-8')).hexdigest()
        status = 'withdrawn' if row.get('withdrawal_evidence') else 'active'
        changed = not tracked or tracked['fingerprint'] != fingerprint
        version = (tracked['revision_count'] + 1) if tracked and changed else (tracked['revision_count'] if tracked else 0)
        change = ('withdrawn' if status == 'withdrawn' else 'updated') if old else 'first_seen'
        if old and not changed:
            change = 'duplicate'
        if not old:
            inserted += 1
        elif changed:
            if status == 'withdrawn' and tracked and tracked['record_status'] != 'withdrawn':
                withdrawn += 1
            else:
                revised += 1
        if changed:
            conn.execute('INSERT INTO news_versions VALUES (?,?,?,?,?)',
                         (row['id'], version, row['fetched_at'], change, encoded))
        conn.execute('''INSERT INTO news_tracking VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET last_seen_at=excluded.last_seen_at,
            fingerprint=excluded.fingerprint, revision_count=excluded.revision_count,
            record_status=excluded.record_status, last_change=excluded.last_change''',
            (row['id'], old['fetched_at'] if old else row['fetched_at'], row['fetched_at'],
             fingerprint, version, status, change))
        fields = ('id','title','url','source_name','source_feed_url','source_guid','published_at',
                  'published_at_raw','fetched_at','source_code','country_region','category')
        conn.execute('INSERT INTO news (' + ','.join(fields) + ') VALUES (' + ','.join(':'+f for f in fields)
                     + ') ON CONFLICT(id) DO UPDATE SET ' + ','.join(f+'=excluded.'+f for f in fields if f != 'id'), row)
    return Counts(inserted, revised, withdrawn)


def history(conn, identity):
    return [dict(row, snapshot=json.loads(row['snapshot'])) for row in conn.execute(
        'SELECT * FROM news_versions WHERE id=? ORDER BY version', (identity,))]
