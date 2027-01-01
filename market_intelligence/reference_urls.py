"""Offline official reference identity policy; never dereference a URL."""
import hashlib
import re
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode, unquote
from .sources import SOURCES

VERSION = 'official-reference-url-v1'
TRACKING = {'fbclid', 'gclid', 'dclid', 'msclkid'}
SENSITIVE = {'signature', 'sig', 'token', 'expires', 'authorization', 'auth', 'key', 'api_key', 'access_token'}


def source_for_host(host):
    codes = [code for code, source in SOURCES.items() if code != 'GDELT' and host in source.hosts]
    return sorted(codes)[0] if codes else None


def inspect(value, source_code=None, official=False):
    result = {'canonical_url': None, 'status': 'invalid', 'rule_version': VERSION,
              'original_sha256': hashlib.sha256(str(value).encode('utf-8')).hexdigest(),
              'original_url': None, 'query_keys': [], 'removed_tracking_keys': []}
    def reject(reason):
        result['status'] = reason
        return result
    if not isinstance(value, str) or not value or len(value) > 4096:
        return reject('missing_or_oversized')
    if any(ord(c) < 33 or ord(c) == 127 for c in value):return reject('control_or_whitespace')
    if re.search(r'%(?![0-9a-fA-F]{2})', value):return reject('invalid_encoding')
    try:
        decoded = unquote(value, encoding='utf-8', errors='strict')
        if any(ord(c) < 32 or ord(c) == 127 for c in decoded):return reject('encoded_control')
        u = urlsplit(value)
        if u.username is not None or u.password is not None:return reject('credentials_forbidden')
        if u.scheme != 'https':return reject('non_https')
        if not u.hostname or u.port not in (None,443):return reject('invalid_host_port')
        code = 'ECB' if source_code == 'ECB_MPD' else source_code
        code = code or source_for_host(u.hostname)
        source = SOURCES.get(code)
        if official and (not source or code == 'GDELT' or u.hostname not in source.hosts):
            return reject('non_official_host')
        pairs = (parse_qsl(u.query, keep_blank_values=True, strict_parsing=True,
                          encoding='utf-8', errors='strict', max_num_fields=16) if u.query else [])
        result['query_keys'] = sorted(k for k,v in pairs)
        if any('%' in part.split('=',1)[0] for part in u.query.split('&')):return reject('encoded_parameter_key')
        if any(not re.fullmatch(r'[A-Za-z0-9_.-]{1,64}',k) or len(v)>256 for k,v in pairs):
            return reject('parameter_limit_or_encoding')
        identity=[]
        for k,v in pairs:
            low=k.lower()
            if low in SENSITIVE or low.startswith(('x-amz-', 'x-goog-')):return reject('sensitive_parameter')
            if low.startswith('utm_') or low in TRACKING:
                result['removed_tracking_keys'].append(k)
            else:identity.append((k,v))
        eia = code == 'EIA' and u.hostname in SOURCES['EIA'].hosts and u.path == '/todayinenergy/detail.php'
        if eia:
            if len(identity)!=1 or identity[0][0]!='id':return reject('missing_duplicate_or_unknown_identity')
            # Observed immutable local official records: five ASCII decimal digits.
            if not re.fullmatch(r'[0-9]{5}',identity[0][1]):return reject('invalid_eia_id')
            # Reject encoded identity syntax instead of accepting alternative spellings.
            if any('%' in part for part in u.query.split('&') if part.startswith('id=')):
                return reject('encoded_identity')
        elif identity:return reject('unknown_parameter')
        query=urlencode(identity)
        result.update(canonical_url=urlunsplit(('https',u.hostname,u.path or '/',query,'')),
                      status='https_unchecked_offline',original_url=value,
                      removed_tracking_keys=sorted(set(result['removed_tracking_keys'])))
        return result
    except (ValueError, UnicodeError):return reject('invalid_encoding_or_url')


def canonical(value, source_code=None, official=False):
    return inspect(value, source_code, official)['canonical_url']


def delivery_text(value):
    """Do not turn rejected signed/unknown URLs into apparently valid base URLs."""
    def replace(match):
        return canonical(match.group(0)) or '[URL_REJECTED]'
    return re.sub(r'https?://[^\s"<>]+', replace, value)
