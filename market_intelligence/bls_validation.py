"""DPAPI-protected, database-bound acceptance receipts; no secrets or RSS bodies."""
import ctypes
from ctypes import wintypes
import json
import os
import re
import sqlite3
from pathlib import Path

VERSION = 'bls-manual-validation-v1'


def protect(data, decrypt=False):
    if os.name != 'nt':
        raise ValueError('validation_protection_unavailable')
    class Blob(ctypes.Structure):
        _fields_ = [('size', wintypes.DWORD), ('data', ctypes.POINTER(ctypes.c_ubyte))]
    buffer = ctypes.create_string_buffer(data)
    source = Blob(len(data), ctypes.cast(buffer, ctypes.POINTER(ctypes.c_ubyte)))
    target = Blob()
    crypt = ctypes.WinDLL('crypt32', use_last_error=True)
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    function = crypt.CryptUnprotectData if decrypt else crypt.CryptProtectData
    function.argtypes = [ctypes.POINTER(Blob), ctypes.c_void_p, ctypes.c_void_p,
                         ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(Blob)]
    function.restype = wintypes.BOOL
    kernel.LocalFree.argtypes = [ctypes.c_void_p]
    kernel.LocalFree.restype = ctypes.c_void_p
    if not function(ctypes.byref(source), None, None, None, None, 1, ctypes.byref(target)):
        raise ValueError('validation_protection_failed')
    try:
        return ctypes.string_at(target.data, target.size)
    finally:
        kernel.LocalFree(target.data)


def initialize(connection):
    connection.execute('''CREATE TABLE IF NOT EXISTS bls_employment_validations (
        id INTEGER PRIMARY KEY, document TEXT NOT NULL, protected_receipt BLOB NOT NULL)''')


def identity(path):
    return str(Path(path).resolve()).casefold()


def encode(document):
    return json.dumps(document, sort_keys=True, separators=(',',':')).encode('utf-8')


def certify(connection, path, trace, completed_at, records):
    from .bls_employment import DIRECTORY, RSS
    # Only live TLS-verified responses from this call can issue a receipt.
    if len(trace) != 2 or not all(e.get('live_transport') for e in trace) or not records:
        return False
    entries=[]
    for event in trace:
        row=connection.execute('SELECT * FROM bls_employment_requests WHERE id=?',(event['id'],)).fetchone()
        entries.append(dict(row))
    document={'version':VERSION,'database':identity(path),'directory_url':DIRECTORY,
              'rss_url':RSS,'completed_at':completed_at,'rss_sha256':entries[1]['sha256'],
              'record_count':len(records),'requests':entries,'provenance':'LIVE_TLS',
              'directory_confirmed':True,'rss_parse_status':'PARSED'}
    blob=protect(encode(document))
    connection.execute('INSERT INTO bls_employment_validations(document,protected_receipt) VALUES (?,?)',
                       (encode(document).decode('utf-8'),blob))
    return True


def gate(connection, path):
    from .bls_employment import DIRECTORY, RSS, MAX_BYTES
    closed={'automatic_allowed':False,'reason':'manual_validation_required','validation_id':None}
    try:
        if not connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='bls_employment_validations'").fetchone():
            return closed
        row=connection.execute('SELECT * FROM bls_employment_validations ORDER BY id DESC LIMIT 1').fetchone()
        if row is None:
            return closed
        document=json.loads(row['document'])
        if protect(bytes(row['protected_receipt']),decrypt=True) != encode(document):
            return closed
        if (document['version'] != VERSION or document['database'] != identity(path)
                or document['directory_url'] != DIRECTORY or document['rss_url'] != RSS
                or document['provenance'] != 'LIVE_TLS' or document['record_count'] < 1
                or document['directory_confirmed'] is not True or document['rss_parse_status'] != 'PARSED'
                or not document['completed_at'] or len(document['requests']) != 2):
            return closed
        for saved,kind,url,mimes in zip(document['requests'],('directory','rss'),(DIRECTORY,RSS),
                (('text/html','application/xhtml+xml'),('application/rss+xml','application/xml','text/xml'))):
            actual=connection.execute('SELECT * FROM bls_employment_requests WHERE id=?',(saved['id'],)).fetchone()
            if (actual is None or dict(actual)!=saved or saved['kind']!=kind or saved['url']!=url
                    or saved['http_status']!=200 or saved['redirected'] or saved['error_type']
                    or saved['content_type'] not in mimes or not 0 < saved['bytes'] <= MAX_BYTES
                    or not re.fullmatch('[0-9a-f]{64}',saved['sha256'] or '')
                    or not saved['started_at'] or not saved['completed_at']):
                return closed
        if document['rss_sha256'] != document['requests'][1]['sha256']:
            return closed
        return {'automatic_allowed':True,'reason':'validated_live_directory_and_rss',
                'validation_id':row['id'],'completed_at':document['completed_at'],
                'directory_url':DIRECTORY,'rss_url':RSS,'rss_sha256':document['rss_sha256']}
    except (ValueError,KeyError,TypeError,OverflowError,sqlite3.Error):
        return closed
