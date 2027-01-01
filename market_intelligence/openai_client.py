"""One fixed HTTPS Responses request; verified TLS and no automatic retry."""
import json
import os
import socket
import ssl
import hashlib
import re
from http.client import IncompleteRead, RemoteDisconnected
from urllib.error import HTTPError, URLError
from urllib.request import Request, HTTPSHandler, HTTPRedirectHandler, ProxyHandler, build_opener

from .news import tls_context

ENDPOINT = 'https://api.openai.com/v1/responses'


class APIError(Exception):
    def __init__(self, kind, diagnostics=None):
        self.kind = kind
        self.diagnostics = diagnostics or {}
        super().__init__(kind)


MAX_RESPONSE_BYTES = 2 * 1024 * 1024


def response_metadata(response):
    """Closed metadata allowlist. No arbitrary headers, URLs or body excerpts."""
    headers = getattr(response, 'headers', {}) or {}
    content_type = headers.get('Content-Type', '').split(';', 1)[0].strip().lower()
    encoding = headers.get('Content-Encoding', '').strip().lower()
    lengths = headers.get_all('Content-Length') if hasattr(headers,'get_all') else ([headers['Content-Length']] if 'Content-Length' in headers else [])
    lengths = lengths or []
    length = lengths[0] if lengths else ''
    length_state = 'absent' if not lengths else 'valid'
    if any(not isinstance(v,str) or not re.fullmatch(r'[0-9]{1,12}',v) for v in lengths):
        length_state = 'invalid'
    elif len(set(lengths))>1:
        length_state = 'conflicting'
    trace = headers.get('x-request-id', '')
    trace = trace if isinstance(trace,str) and re.fullmatch(r'req_[0-9a-f]{32}',trace) else None
    return {'http_status': getattr(response, 'status', getattr(response, 'code', None)),
            'content_type': content_type if re.fullmatch(r'[a-z0-9.+-]+/[a-z0-9.+-]+', content_type) else None,
            'content_encoding': encoding if encoding in ('','identity','gzip','br','deflate') else 'unsupported',
            'content_length': int(length) if re.fullmatch(r'[0-9]{1,12}', str(length)) else None,
            'content_length_status': length_state,
            'bytes_read': 0, 'raw_sha256': None, 'size_limit_exceeded': False,
            'hash_scope': 'not_read', 'tracking_id': trace, 'parse_stage': 'HTTP_HEADERS'}


def safe_diagnostics(value):
    """Revalidate at persistence boundary, including injected/custom client errors."""
    if not isinstance(value,dict): return {}
    result={}
    for name,maximum in (('http_status',599),('content_length',999999999999),('bytes_read',MAX_RESPONSE_BYTES+1)):
        v=value.get(name)
        result[name]=v if type(v) is int and 0<=v<=maximum else None
    for name,pattern in (('content_type',r'[a-z0-9.+-]{1,64}/[a-z0-9.+-]{1,64}'),
                         ('raw_sha256',r'[a-f0-9]{64}'),('tracking_id',r'req_[a-f0-9]{32}')):
        v=value.get(name);result[name]=v if isinstance(v,str) and re.fullmatch(pattern,v) else None
    for name,allowed in (('content_encoding',('','identity','gzip','br','deflate','unsupported')),
                         ('hash_scope',('not_read','read_prefix','received_bytes_only','complete')),
                         ('content_length_status',('absent','valid','invalid','conflicting')),
                         ('parse_stage',('HTTP_HEADERS','BODY_READ','BODY_INTEGRITY','UTF8_DECODE','JSON_PARSE','RESPONSE_SHAPE','JSON_OBJECT_READY'))):
        result[name]=value.get(name) if value.get(name) in allowed else 'unknown'
    result['size_limit_exceeded']=value.get('size_limit_exceeded') is True
    return result


def decode_response(response, diagnostics):
    # Compressed bodies are rejected, never decompressed; both wire and decoded
    # content are therefore bounded by the same limit. Hash may cover a prefix.
    length_state=diagnostics.get('content_length_status','absent')
    if length_state in ('invalid','conflicting'):
        raise APIError('invalid_content_length' if length_state=='invalid' else 'conflicting_content_length',diagnostics)
    if (diagnostics['content_length'] or 0)>MAX_RESPONSE_BYTES:
        diagnostics['size_limit_exceeded']=True
        raise APIError('content_length_too_large', diagnostics)
    interrupted=False
    try:
        raw = response.read(MAX_RESPONSE_BYTES + 1)
    except IncompleteRead as error:
        raw=error.partial[:MAX_RESPONSE_BYTES+1]
        interrupted=True
    except (TimeoutError, socket.timeout):
        # Transport fault during body read: fail closed in the body-integrity
        # layer, never advance to UTF8_DECODE / JSON_PARSE.
        diagnostics.update(parse_stage='BODY_READ', hash_scope='not_read')
        raise APIError('timeout', diagnostics) from None
    except (RemoteDisconnected, ConnectionResetError, BrokenPipeError, OSError):
        diagnostics.update(parse_stage='BODY_READ', hash_scope='not_read')
        raise APIError('network_error', diagnostics) from None
    diagnostics.update(bytes_read=len(raw), raw_sha256=hashlib.sha256(raw).hexdigest(),
                       hash_scope='read_prefix' if len(raw)>MAX_RESPONSE_BYTES else 'complete',
                       parse_stage='BODY_READ')
    if len(raw)>MAX_RESPONSE_BYTES or (diagnostics['content_length'] or 0)>MAX_RESPONSE_BYTES:
        diagnostics['size_limit_exceeded']=True
        raise APIError('response_too_large', diagnostics)
    diagnostics['parse_stage']='BODY_INTEGRITY'
    if interrupted or (diagnostics['content_length'] is not None and len(raw)<diagnostics['content_length']):
        diagnostics['hash_scope']='received_bytes_only'
        raise APIError('truncated_response_body',diagnostics)
    if diagnostics['content_length'] is not None and len(raw)>diagnostics['content_length']:
        diagnostics['hash_scope']='received_bytes_only'
        raise APIError('content_length_mismatch',diagnostics)
    if diagnostics['content_type'] != 'application/json':
        raise APIError('invalid_content_type', diagnostics)
    if diagnostics['content_encoding'] not in ('','identity'):
        raise APIError('unsupported_content_encoding', diagnostics)
    diagnostics['parse_stage']='UTF8_DECODE'
    try: text=raw.decode('utf-8', errors='strict')
    except UnicodeError: raise APIError('invalid_utf8', diagnostics) from None
    diagnostics['parse_stage']='JSON_PARSE'
    def pairs(items):
        result={}
        for key,value in items:
            if key in result: raise ValueError('duplicate')
            result[key]=value
        return result
    try:
        result=json.loads(text, object_pairs_hook=pairs,
                          parse_constant=lambda _: (_ for _ in ()).throw(ValueError('nonfinite')))
    except (ValueError, RecursionError): raise APIError('invalid_json', diagnostics) from None
    diagnostics['parse_stage']='RESPONSE_SHAPE'
    if not isinstance(result,dict): raise APIError('invalid_response_shape', diagnostics)
    diagnostics['parse_stage']='JSON_OBJECT_READY'
    return result


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None


def network_config():
    mode = os.environ.get('GMI_OPENAI_NETWORK', 'system').strip().lower()
    if mode not in ('system', 'direct'):
        raise ValueError('Invalid GMI_OPENAI_NETWORK: use system or direct')
    try:
        timeout = int(os.environ.get('GMI_OPENAI_TIMEOUT_SECONDS', '60'))
    except ValueError:
        raise ValueError('Invalid GMI_OPENAI_TIMEOUT_SECONDS: use 10..600') from None
    if not 10 <= timeout <= 600:
        raise ValueError('Invalid GMI_OPENAI_TIMEOUT_SECONDS: use 10..600')
    return {'network': mode, 'timeout_seconds': timeout}


class ResponsesClient:
    def create(self, body):
        self.last_diagnostics = {}
        settings = network_config()
        key = os.environ.get('OPENAI_API_KEY','').strip()
        if not key: raise APIError('not_configured')
        request = Request(ENDPOINT,data=json.dumps(body,ensure_ascii=False).encode('utf-8'),
                          headers={'Authorization':'Bearer '+key,'Content-Type':'application/json',
                                   'Accept':'application/json','Accept-Encoding':'identity'},method='POST')
        proxy = ProxyHandler() if settings['network'] == 'system' else ProxyHandler({})
        opener = build_opener(proxy,NoRedirect(),HTTPSHandler(context=tls_context()))
        try:
            with opener.open(request,timeout=settings['timeout_seconds']) as response:
                if response.geturl() != ENDPOINT: raise APIError('unexpected_endpoint')
                self.last_diagnostics = response_metadata(response)
                return decode_response(response, self.last_diagnostics)
        except HTTPError as error:
            # Never read or log error bodies, authentication headers or exception text.
            code = error.code
            self.last_diagnostics = response_metadata(error)
            error.close()
            raise APIError({401:'authentication_error',403:'permission_denied',404:'model_or_endpoint_unavailable',
                            429:'rate_limited'}.get(code,'api_http_error'), self.last_diagnostics) from None
        except (TimeoutError,socket.timeout):
            self.last_diagnostics.setdefault('parse_stage','HTTP_HEADERS')
            raise APIError('timeout', self.last_diagnostics) from None
        except URLError as error:
            kind = 'timeout' if isinstance(error.reason,(TimeoutError,socket.timeout)) else 'tls_error' if isinstance(error.reason,ssl.SSLError) else 'network_error'
            self.last_diagnostics.setdefault('parse_stage','HTTP_HEADERS')
            raise APIError(kind, self.last_diagnostics) from None
        except (ValueError,UnicodeError):
            raise APIError('invalid_response') from None
        except OSError:
            # A mid-body RemoteDisconnected is already normalised by
            # decode_response(); this branch covers a pre-header connection close.
            self.last_diagnostics.setdefault('parse_stage','HTTP_HEADERS')
            raise APIError('network_error', self.last_diagnostics) from None
