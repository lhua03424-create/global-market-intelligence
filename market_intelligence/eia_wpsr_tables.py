"""Bounded Table 1/9 transport; cached official discovery, no arbitrary URL input."""
from contextlib import closing
import json
import sqlite3
import ssl
import time
import csv
import io
import re
from datetime import datetime, timedelta
from decimal import Decimal
from urllib.error import HTTPError
from urllib.parse import urljoin, urlsplit
from urllib.request import Request, ProxyHandler, build_opener
from . import eia_wpsr as w, eia_wpsr_json as j
from .list_pages import Tree
from .news import tls_context, utc_now
from .ofac_transport import Handler, classify
from .runner import collector_lock

URLS = ('https://ir.eia.gov/wpsr/table1.csv', 'https://ir.eia.gov/wpsr/table9.csv')


def cached_index(path, metadata=False):
    target = w.db_path(path)
    if not target.exists():
        raise w.ParseError('cached_index_required')
    with closing(sqlite3.connect(target.as_uri() + '?mode=ro', uri=True)) as c, c:
        row = c.execute('SELECT id,payload,content_type FROM requests WHERE url=? AND http_status=200 ORDER BY id DESC LIMIT 1', (w.INDEX,)).fetchone()
    if not row or not row[1] or row[2].split(';')[0] != 'text/html':
        raise w.ParseError('cached_index_required')
    tree = Tree(); tree.feed(row[1].decode('utf-8-sig'))
    links = {urljoin(w.INDEX, n.attrs.get('href', '')) for n in tree.root.walk() if n.tag == 'a'}
    if w.TITLE not in tree.root.text() or not set(URLS).issubset(links):
        raise w.ParseError('table_links_not_in_cached_index')
    titles = {}
    for url in URLS:
        names = {' '.join(n.attrs.get('title', '').split()) for n in tree.root.walk()
                 if n.tag == 'a' and urljoin(w.INDEX, n.attrs.get('href', '')) == url}
        if len(names) == 1 and next(iter(names)): titles[url] = next(iter(names))
    return {'request_id': row[0], 'titles': titles} if metadata else row[0]


def plan(path):
    index_id = cached_index(path)
    with closing(sqlite3.connect(w.db_path(path).as_uri() + '?mode=ro', uri=True)) as c, c:
        states = []
        for url in URLS:
            row = c.execute('SELECT status,next_attempt_at,http_status,error_type FROM requests WHERE url=? ORDER BY id DESC LIMIT 1', (url,)).fetchone()
            states.append({'url': url, 'last_status': row[0] if row else None, 'next_attempt_at': row[1] if row else None,
                           'blocked': bool(row and (row[2] in (403, 429) or row[3] in j.TERMINAL))})
    return {'mode': 'PLAN', 'request_count': 0, 'index_requests': 0, 'openai_requests': 0,
            'cached_index_request_id': index_id, 'files': states, 'max_http_exchanges': 4, 'max_redirects_per_file': 2}


def exchange(url):
    if url not in URLS:
        j.redirect_target(url)
    ctx = tls_context()
    if ctx.verify_mode != ssl.CERT_REQUIRED or not ctx.check_hostname:
        raise w.ParseError('tls_required')
    opener = build_opener(ProxyHandler(), j.AuditedRedirect(), Handler(context=ctx))
    req = Request(url, headers={'User-Agent': 'GlobalMarketIntelligence/1.0 official-evidence', 'Accept': 'text/csv'})
    try:
        response = opener.open(req, timeout=25)
    except HTTPError as error:
        try:
            return error.code, error.headers.get('Content-Type', '').split(';')[0], None, error.headers.get('Location') if error.code in j.REDIRECTS else None
        finally:
            if error.fp is not None: error.close()
    with response:
        if response.geturl() != url: raise w.ParseError('redirect_rejected')
        try:
            data = response.read(w.MAX_BYTES + 1) if response.status == 200 else None
        except OSError as error:
            raise classify(error, 'read') from None
        return response.status, response.headers.get_content_type(), data, None


STOCK_ROWS = {'Commercial (Excluding SPR)': 'commercial_crude_oil',
              'Strategic Petroleum Reserve (SPR)': 'spr', 'Total Motor Gasoline': 'gasoline',
              'Distillate Fuel Oil': 'distillate'}
FLOW_ROWS = {('Crude Oil Supply', 'Domestic Production'): 'production',
             ('Crude Oil Supply', 'Net Imports (Including SPR)'): 'net_imports',
             ('Crude Oil Supply', 'Imports'): 'imports', ('Crude Oil Supply', 'Exports'): 'exports',
             ('Crude Oil Supply', 'Crude Oil Input to Refineries'): 'refinery_inputs',
             ('Products Supplied', 'Total'): 'product_supplied'}
UNITS = {'million barrels', 'thousand barrels', 'thousand barrels per day', 'percent'}


def csv_date(raw):
    # Only the exact observed date grammar; two-digit year has no sliding clock window.
    if not re.fullmatch(r'\d{2}/\d{2}/\d{2}', raw): return None
    try:
        month, day, year = map(int, raw.split('/'))
        return datetime(2000 + year, month, day).date().isoformat()
    except ValueError:
        raise w.ParseError('invalid_data_week') from None


def decimal_cell(raw, unit):
    text = raw.strip()
    if text in ('', 'NA', 'N/A', '--', '\u2013', '\u2013 \u2013'):
        return {'raw': raw, 'value': None, 'missing': True, 'revision_marker': None}
    if text.endswith('%'):
        if unit != 'percent': raise w.ParseError('percent_unit_unconfirmed')
        text = text[:-1]
    result = w.numeric(text); result['raw'] = raw
    return result


def parse_saved(data, mime, url):
    if url not in URLS: raise w.ParseError('unapproved_table_url')
    if len(data) > w.MAX_BYTES: raise w.ParseError('file_too_large')
    if mime.split(';')[0].lower() not in ('text/csv', 'application/csv', 'text/plain'):
        raise w.ParseError('invalid_content_type')
    if url == URLS[1]: return parse_table9(data,mime,url)
    started = time.monotonic()
    try:
        text = data.decode('utf-8-sig'); encoding = 'utf-8'
    except UnicodeDecodeError:
        # Observed legacy EIA CSV contains Windows-1252 en-dash missing markers.
        # Never replace undecodable bytes or accept other arbitrary code pages.
        try: text = data.decode('cp1252'); encoding = 'windows-1252'
        except UnicodeDecodeError: raise w.ParseError('invalid_csv_encoding') from None
    if '\ufffd' in text: raise w.ParseError('invalid_csv_encoding')
    reader = csv.reader(io.StringIO(text, newline=''), strict=True)
    fields = {}; pending = {}; warnings = []; headers = []; header = None; week = None
    unit = None; units_raw = None; next_unit = None; next_units_raw = None; footnotes = []
    for line, row in enumerate(reader, 1):
        if time.monotonic() - started > 2: raise w.ParseError('parse_timeout')
        if line > w.MAX_ROWS or len(row) > w.MAX_FIELDS or any(len(v) > w.MAX_CELL for v in row):
            raise w.ParseError('table_limits')
        if not row or all(not v.strip() for v in row) or row == ['\x1a']: continue
        if len(row) == 1 and row[0].startswith('TEST ONLY'): continue
        # An explicit unit row, if supplied, applies only to the following block.
        # No unit is supplied by the retained live Table 1; never use FIELDS defaults.
        if len(row) == 2 and row[0] == 'Units':
            if row[1] not in UNITS: raise w.ParseError('unit_unconfirmed')
            next_unit = row[1]; next_units_raw = list(row); continue
        if len(row) == 1 and row[0].startswith(('Note:', 'Source:', 'Footnote:')):
            footnotes.append(row[0]); continue
        if row[0] == 'STUB_1':
            unit, units_raw = next_unit, next_units_raw
            next_unit = next_units_raw = None
            stub_count = 2 if len(row) > 1 and row[1] == 'STUB_2' else 1
            matches = []
            for i in range(stub_count, len(row) - 2):
                current = csv_date(row[i]); previous = csv_date(row[i+1])
                if current and previous and row[i+2] == 'Difference' and datetime.fromisoformat(current) - datetime.fromisoformat(previous) == timedelta(days=7):
                    matches.append((i, i+1, i+2, current, previous))
            if len(matches) != 1: raise w.ParseError('ambiguous_weekly_columns')
            cur, prev, diff, found_week, previous_week = matches[0]
            if week and found_week != week: raise w.ParseError('mixed_data_weeks')
            week = found_week; header = (row, stub_count, cur, prev, diff, previous_week)
            headers.append(list(row)); continue
        if header is None: raise w.ParseError('unconfirmed_csv_structure')
        columns, stubs, cur, prev, diff, prior_week = header
        if len(row) != len(columns): raise w.ParseError('column_count_mismatch')
        if stubs == 1:
            key = STOCK_ROWS.get(row[0].strip()); section = None; name = row[0]
        else:
            section = row[0].strip(); name = row[1]
            # Parenthesized line identifiers are retained but not used as identity.
            normalized = re.sub(r'^\(\d+\)\s*', '', name.strip())
            key = FLOW_ROWS.get((section, normalized))
        if key is None: continue
        if key in fields or key in pending: raise w.ParseError('duplicate_indicator_row')
        cells = {}
        for role, column, date in (('Current', cur, week), ('Previous', prev, prior_week), ('Change', diff, week)):
            cell = decimal_cell(row[column], unit)
            cell.update(column=columns[column], column_number=column+1, row=name, section=section,
                        table='Table 1', table_number=1, csv_line=line, unit=unit, unit_evidence=units_raw,
                        url=url, data_week=date, file_sha256=w.sha(data))
            cells[role] = cell
        current = cells['Current']['value']; previous = cells['Previous']['value']; change = cells['Change']['value']
        calculated = str(Decimal(current)-Decimal(previous)) if current is not None and previous is not None else None
        check = {'recomputed': calculated, 'official_change': change, 'unit': unit,
                 'matches_official': Decimal(calculated)==Decimal(change) if calculated is not None and change is not None else None,
                 'basis': 'numeric_current_minus_previous; not a substitute for official Difference'}
        entry = {'official_name': name, 'cells': cells, 'recomputation_check': check, 'measurement_verified': unit is not None}
        if check['matches_official'] is False: warnings.append(key+':change_mismatch')
        if change is None: warnings.append(key+':official_change_unavailable')
        if any(c['missing'] for c in cells.values()): warnings.append(key+':missing_value')
        if unit is None:
            # Lexically parsed decimal strings are not unit-validated measurements.
            pending[key] = entry; warnings.append(key+':unit_unconfirmed')
        else: fields[key] = entry
    if not headers or not (fields or pending): raise w.ParseError('no_supported_fields')
    missing = sorted(set(w.FIELDS) - set(fields))
    warnings.extend('field_unavailable:'+key for key in missing)
    warnings.extend(['publication_date_unknown', 'publication_time_unknown'])
    return dict(parser_version='wpsr-table1-csv-v1', data_url=url, official_page=w.INDEX, table_number=1,
                table_name=None, data_week=week, publication_date=None, official_time=w.release_time(None,None),
                fields=fields, unconfirmed_fields=pending, missing_fields=missing, warnings=sorted(set(warnings)),
                parse_status='PARTIAL', csv_encoding=encoding, headers=headers, footnotes=footnotes)


def parse_table9(data,mime,url):
    """Observed two-stub Table 9 layout; exact aggregate labels, never PAD rows."""
    mapping={('Crude Oil Production','Domestic Production'):('production',None),
             ('Refiner Inputs and Utilization','Crude Oil Inputs'):('refinery_inputs',None),
             ('Refiner Inputs and Utilization','Percent Utilization'):('refinery_utilization','percent'),
             ('Stocks (Million Barrels)','Commercial'):('commercial_crude_oil','million barrels'),
             ('Stocks (Million Barrels)','SPR'):('spr','million barrels'),
             ('Stocks (Million Barrels)','Total Motor Gasoline'):('gasoline','million barrels'),
             ('Stocks (Million Barrels)','Distillate Fuel Oil'):('distillate','million barrels'),
             ('Imports','Total Crude Oil Incl SPR'):('imports',None),
             ('Exports','Crude Oil'):('exports',None),
             ('Net Imports (Incl SPR)','Crude Oil'):('net_imports',None),
             ('Product Supplied','Total Product Supplied'):('product_supplied',None)}
    try: text=data.decode('utf-8-sig');encoding='utf-8'
    except UnicodeDecodeError: text=data.decode('cp1252');encoding='windows-1252'
    started=time.monotonic();header=None;week=None;fields={};pending={};warnings=[]
    for line,row in enumerate(csv.reader(io.StringIO(text,newline=''),strict=True),1):
        if time.monotonic()-started>2:raise w.ParseError('parse_timeout')
        if line>w.MAX_ROWS or len(row)>w.MAX_FIELDS or any(len(v)>w.MAX_CELL for v in row):raise w.ParseError('table_limits')
        if not row or not any(v.strip() for v in row) or row==['\x1a']:continue
        if len(row)==1 and row[0].startswith('TEST ONLY'):continue
        if row[:2]==['STUB_1','STUB_2']:
            if header:raise w.ParseError('ambiguous_table9_header')
            pairs=[]
            for i in range(2,len(row)-1):
                a=csv_date(row[i]);b=csv_date(row[i+1])
                if a and b and datetime.fromisoformat(a)-datetime.fromisoformat(b)==timedelta(days=7):pairs.append((i,i+1,a,b))
            if len(pairs)!=1:raise w.ParseError('ambiguous_weekly_columns')
            cur,prev,week,previous=pairs[0];header=row
            if week!=max(csv_date(x) for x in row[2:] if csv_date(x)):raise w.ParseError('latest_week_unconfirmed')
            continue
        if not header:raise w.ParseError('table9_structure_unverified')
        if len(row)!=len(header):raise w.ParseError('column_count_mismatch')
        section,name=row[0].strip(),row[1].strip()
        match=mapping.get((section,name))
        if not match:continue
        key,unit=match
        if key in fields or key in pending:raise w.ParseError('duplicate_indicator_row')
        cells={}
        for role,index,date in [('Current',cur,week),('Previous',prev,previous),('Change',None,week)]:
            cell=decimal_cell(row[index] if index is not None else '',unit)
            if index is None:cell['raw']=None
            cell.update(column=header[index] if index is not None else None,column_number=index+1 if index is not None else None,
                        row=row[1],section=row[0],csv_line=line,table='Table 9',table_number=9,unit=unit,
                        unit_evidence_url=url if unit else None,unit_evidence_page=None,
                        unit_evidence_quote=row[0] if unit=='million barrels' else row[1] if unit else None,
                        unit_evidence_kind='csv_explicit_label' if unit else None,
                        file_sha256=w.sha(data),url=url,data_week=date)
            cells[role]=cell
        a,b=cells['Current']['value'],cells['Previous']['value']
        entry={'official_name':row[1],'cells':cells,'measurement_verified':unit is not None,
               'geographic_scope':'US aggregate row; PAD/subregional rows excluded by exact section and row labels',
               'recomputation_check':{'recomputed':str(Decimal(a)-Decimal(b)) if a is not None and b is not None else None,
                                     'matches_official':None,'unit':unit,'basis':'current_minus_previous; no official Difference column'}}
        if unit:fields[key]=entry
        else:pending[key]=entry;warnings.append(key+':unit_unconfirmed')
        warnings.append(key+':official_change_unavailable')
        if a is None or b is None:warnings.append(key+':missing_value')
    if not header or not (fields or pending):raise w.ParseError('no_supported_fields')
    missing=sorted(set(w.FIELDS)-set(fields));warnings.extend('field_unavailable:'+k for k in missing)
    warnings.extend(['publication_date_unknown','publication_time_unknown','regional_rows_not_ingested','pdf_unit_evidence_unavailable'])
    return dict(parser_version='wpsr-table9-csv-v1',data_url=url,official_page=w.INDEX,table_number=9,table_name=None,
                data_week=week,previous_week=previous,publication_date=None,official_time=w.release_time(None,None),
                fields=fields,unconfirmed_fields=pending,missing_fields=missing,warnings=sorted(set(warnings)),parse_status='PARTIAL',
                csv_encoding=encoding,headers=[header])


def refresh(path, fetcher=None, clock=utc_now, sleeper=time.sleep):
    proof = plan(path)
    report = dict(request_count=0, index_requests=0, openai_requests=0, redirect_count=0,
                  inserted=0, duplicate=0, revision=0, results=[], status='UNAVAILABLE',
                  cached_index_request_id=proof['cached_index_request_id'])
    with collector_lock(w.db_path(path)):
        # Re-read persisted state under the lock; another process cannot bypass it.
        proof = plan(path)
        for state in proof['files']:
            if state['blocked']: return dict(report, status='BLOCKED_BY_UPSTREAM')
            if state['next_attempt_at'] and state['next_attempt_at'] > clock():
                return dict(report, status='BACKOFF', next_attempt_at=state['next_attempt_at'])
        c = w.connect(w.db_path(path))
        try:
            for stable in URLS:
                url = stable; redirects = 0
                while report['request_count'] < 4:
                    if report['request_count']: sleeper(10)
                    when = clock(); due = w.later(when, 1800)
                    http = mime = data = location = parsed = error = fetch_completed_at = None
                    with c:
                        rid = c.execute("INSERT INTO requests(url,attempted_at,status,next_attempt_at) VALUES (?,?,'UNKNOWN_OUTCOME',?)", (stable, when, due)).lastrowid
                    report['request_count'] += 1
                    try:
                        http, mime, data, location = (fetcher or exchange)(url)
                        fetch_completed_at = clock()
                        if http == 200:
                            # This transaction precedes parsing, including parser failures/crashes.
                            with c:
                                c.execute('UPDATE requests SET payload=?,content_type=?,bytes=?,sha256=?,http_status=?,completed_at=? WHERE id=?',
                                          (data, mime, len(data), w.sha(data), http, fetch_completed_at, rid))
                            parsed = parse_saved(data, mime, stable)
                            annotate(parsed, path, when, mime, data)
                            report[store(c, parsed, rid, data, when)] += 1
                        elif http in j.REDIRECTS:
                            redirects += 1; report['redirect_count'] += 1
                            if redirects > 2 or not location or report['request_count'] == 4:
                                raise w.ParseError('redirect_rejected')
                            location = j.redirect_target(urljoin(url, location))
                        else:
                            raise w.ParseError('http_error')
                    except w.ParseError as exc:
                        error = str(exc)
                    except OSError as exc:
                        failure = classify(exc); error = failure.kind; http = failure.http_status
                    except Exception:
                        error = 'parse_or_client_error'
                    result = dict(request_id=rid, url=stable, clean_path=urlsplit(url).path, host='ir.eia.gov',
                                  exchange_number=report['request_count'], redirect_number=redirects,
                                  attempted_at=when, completed_at=clock(), http_status=http,
                                  fetch_completed_at=fetch_completed_at,
                                  status='FAILED' if error else 'REDIRECT' if http in j.REDIRECTS else parsed['parse_status'],
                                  error_type=error, content_type=mime, bytes=len(data) if data is not None else None,
                                  sha256=w.sha(data) if data is not None else None, next_attempt_at=due)
                    if parsed: result['evidence'] = parsed
                    with c:
                        c.execute('UPDATE requests SET completed_at=?,http_status=?,status=?,error_type=?,content_type=?,report=? WHERE id=?',
                                  (result['completed_at'], http, result['status'], error, mime, w.encoded(result), rid))
                    report['results'].append(result)
                    # Parse failures are retained offline; network/security failures end the run.
                    if error and (http != 200 or error in ('file_too_large', 'invalid_content_type')):
                        return report
                    if http == 200: break
                    url = location
                if report['request_count'] >= 4: break
            evidence = [r['evidence'] for r in report['results'] if 'evidence' in r]
            report['combined'] = combine(evidence)
            report['status'] = report['combined']['parse_status']
            return report
        finally:
            c.close()


def store(c, parsed, rid, data, when):
    identity = w.sha(w.encoded([parsed['data_week'], parsed['table_number'], parsed['data_url']]).encode())
    previous = c.execute('SELECT * FROM versions WHERE identity=? ORDER BY version DESC LIMIT 1', (identity,)).fetchone()
    if previous and previous['sha256'] == w.sha(data): return 'duplicate'
    with c:
        c.execute('INSERT INTO versions(identity,version,request_id,first_seen_at,fetched_at,sha256,snapshot) VALUES (?,?,?,?,?,?,?)',
                  (identity, previous['version'] + 1 if previous else 1, rid, previous['first_seen_at'] if previous else when, when, w.sha(data), w.encoded(parsed)))
    return 'revision' if previous else 'inserted'


def annotate(parsed, path, when, mime, data):
    index = cached_index(path, metadata=True)
    title = index['titles'].get(parsed['data_url'])
    parsed.update(fetched_at=when, file_content_type=mime, file_bytes=len(data), file_sha256=w.sha(data),
                  table_name=title, table_name_source={'url':w.INDEX, 'request_id':index['request_id']})
    for group in ('fields', 'unconfirmed_fields'):
        for field in parsed.get(group, {}).values():
            for cell in field['cells'].values(): cell['table_name'] = title
    if not title: parsed['warnings'].append('table_name_unconfirmed')


def combine(evidence):
    warnings = []; grouped = {}; selected = {}
    if not evidence: return {'parse_status': 'UNAVAILABLE', 'warnings': ['no_parsed_tables'], 'fields': {}, 'tables': []}
    weeks = {e['data_week'] for e in evidence}
    if len(weeks) != 1 or None in weeks:
        return {'parse_status': 'PARTIAL', 'warnings': ['mixed_data_weeks'], 'fields': {}, 'tables': evidence}
    if {e['table_number'] for e in evidence} != {1,9}: warnings.append('table_unavailable')
    for e in evidence:
        for key, value in e['fields'].items():
            grouped.setdefault(key, []).append({'table_number':e['table_number'], 'data_url':e['data_url'], 'evidence':value})
    for key, refs in grouped.items():
        # Keep unconfirmed observations alongside confirmed ones; an absent unit
        # or absent official Difference is not proof of agreement or conflict.
        for e in evidence:
            if key in e.get('unconfirmed_fields',{}):
                refs.append({'table_number':e['table_number'],'data_url':e['data_url'],'evidence':e['unconfirmed_fields'][key]})
        # Table 9 is preferred for refinery indicators, Table 1 for all others,
        # but only after exact unit and decimal-value agreement of every role.
        signatures = {tuple((r['evidence']['cells'][role]['unit'], str(Decimal(r['evidence']['cells'][role]['value'])) if r['evidence']['cells'][role]['value'] is not None else None)
                            for role in ('Current','Previous','Change')) for r in refs}
        # Decimal equality ignores presentation precision without changing raw strings.
        signatures = {tuple((unit, Decimal(value) if value is not None else None) for unit,value in sig) for sig in signatures}
        complete = all(unit is not None and value is not None for sig in signatures for unit,value in sig)
        conflict = False
        for a in refs:
            for b in refs:
                for role in ('Current','Previous','Change'):
                    left=a['evidence']['cells'][role];right=b['evidence']['cells'][role]
                    if left['unit'] is not None and right['unit'] is not None:
                        if left['unit']!=right['unit']: conflict=True
                        elif left['value'] is not None and right['value'] is not None and Decimal(left['value'])!=Decimal(right['value']): conflict=True
        comparable = len(refs)==1 or complete
        preferred = 9 if key in ('refinery_inputs','refinery_utilization') else 1
        refs.sort(key=lambda r:(r['table_number']!=preferred,r['table_number'],r['data_url']))
        selected[key] = {'references':refs, 'primary':None if conflict or not comparable else refs[0], 'conflict':conflict}
        if conflict: warnings.append('conflicting_official_tables:'+key)
        if not comparable: warnings.append('comparison_incomplete:'+key)
    warnings.extend('field_unavailable:'+key for key in sorted(set(w.FIELDS)-set(grouped)))
    warnings.extend(warn for e in evidence for warn in e.get('warnings',[]))
    return {'parse_status':'PARTIAL' if warnings else 'PARSED', 'data_week':next(iter(weeks)),
            'fields':selected, 'warnings':sorted(set(warnings)), 'tables':evidence}


def review(path):
    """Read-only comparisons; never infer or convert an unconfirmed unit."""
    saved = w.read(path); latest = {}
    for version in saved['versions']:
        evidence = version['snapshot']
        if evidence['data_url'] in URLS: latest[evidence['data_url']] = evidence
    combined = combine(list(latest.values())); comparisons = []
    for version in saved['versions']:
        old = version['snapshot']
        if old['data_url'] != j.DATA_URL: continue
        for evidence in latest.values():
            if old['data_week'] != evidence['data_week']: continue
            for key, original in old['fields'].items():
                entry = evidence['fields'].get(key) or evidence.get('unconfirmed_fields', {}).get(key)
                if not entry: continue
                a = original['cells']['Current']; b = entry['cells']['Current']
                status = 'unit_unconfirmed' if not b['unit'] or not a['unit'] else 'different_units_not_converted' if a['unit'] != b['unit'] else 'missing_value' if a['value'] is None or b['value'] is None else 'consistent' if Decimal(a['value']) == Decimal(b['value']) else 'conflicting_official_tables'
                comparisons.append({'field':key,'json_version_id':version['id'],'json_cell':a,'csv_cell':b,'status':status})
    return {'request_count':0,'openai_requests':0,'combined':combined,'json_comparisons':comparisons,
            'requests':[r for r in saved['requests'] if r['url'] in URLS]}


def reparse(path, request_id, clock=utc_now):
    with collector_lock(w.db_path(path)):
        c = w.connect(w.db_path(path))
        try:
            row = c.execute('SELECT * FROM requests WHERE id=? AND http_status=200', (request_id,)).fetchone()
            if not row or row['url'] not in URLS or row['payload'] is None: raise w.ParseError('retained_csv_required')
            parsed = parse_saved(row['payload'], row['content_type'], row['url'])
            annotate(parsed, path, row['completed_at'], row['content_type'], row['payload'])
            j.correction_table(c)
            existing = c.execute('SELECT report FROM parser_corrections WHERE request_id=? AND parser_version=?', (request_id, parsed['parser_version'])).fetchone()
            if existing: return json.loads(existing[0])
            outcome = store(c, parsed, request_id, row['payload'], row['attempted_at'])
            report = dict(storage_outcome=outcome, request_id=request_id, request_count=0, parser_version=parsed['parser_version'],
                          status=parsed['parse_status'], created_at=clock(), evidence=parsed, kind='parser_correction_not_official_revision')
            with c:
                c.execute('INSERT INTO parser_corrections(request_id,parser_version,created_at,status,report) VALUES (?,?,?,?,?)',
                          (request_id, parsed['parser_version'], report['created_at'], parsed['parse_status'], w.encoded(report)))
            return report
        finally:
            c.close()
