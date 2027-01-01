"""Calendar diagnostics only. Reuse existing validated transport and CA policy."""
import importlib.util
import os
import socket
import ssl
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from .ofac_transport import NetworkFailure, Handler
from .news import tls_context

FIELDS = ('failure_stage','exception_class','safe_error_code','network_mode',
          'tls_verification','ca_source','http_status','response_received')

def mode():
    value = os.environ.get('GMI_CALENDAR_NETWORK','system').strip().lower()
    if value not in ('system','direct'):
        raise ValueError('invalid_calendar_network_mode')
    return value

def policy(selected=None):
    selected = mode() if selected is None else selected
    if selected not in ('system','direct'): raise ValueError('invalid_calendar_network_mode')
    # Exactly the pre-existing calendar/ECB CA implementation; no new trust source.
    context = tls_context()
    if context.verify_mode != ssl.CERT_REQUIRED or not context.check_hostname:
        raise ValueError('calendar_tls_verification_required')
    ca = 'system_default'
    if os.environ.get('SSL_CERT_FILE') or os.environ.get('SSL_CERT_DIR'):
        ca += '+explicit_ca_configuration'
    if importlib.util.find_spec('certifi') is not None: ca += '+installed_certifi'
    return context, {'network_mode':selected, 'tls_verification':'enabled','ca_source':ca}

def failure(error, response_received=False):
    """Only fixed types/codes. Never inspect or persist arbitrary exception text."""
    while isinstance(error, URLError) and not isinstance(error, HTTPError) and isinstance(error.reason, BaseException):
        error = error.reason
    stage, code, status = 'UNKNOWN','network_error',None
    classes = (NetworkFailure, HTTPError, URLError, ssl.SSLCertVerificationError,
               ssl.SSLError, socket.gaierror, TimeoutError, ConnectionRefusedError,
               ConnectionResetError, HTTPException, OSError, ValueError)
    name = next((cls.__name__ for cls in classes if isinstance(error,cls)),'Exception')
    if isinstance(error, NetworkFailure):
        stage = {'dns':'DNS','connect':'TCP','proxy':'PROXY','tls_handshake':'TLS',
                 'read':'HTTP','http':'HTTP'}.get(error.phase,'UNKNOWN')
        code, status = error.kind, error.http_status
    elif isinstance(error, HTTPError):
        stage,code,status = 'HTTP', 'redirect_rejected' if 300 <= error.code < 400 else 'http_error',error.code
    elif isinstance(error, socket.gaierror):stage,code = 'DNS','dns_failure'
    elif isinstance(error, ssl.SSLCertVerificationError):stage,code = 'TLS','tls_certificate_error'
    elif isinstance(error, ssl.SSLError):stage,code = 'TLS','tls_handshake_error'
    elif isinstance(error, ConnectionRefusedError):stage,code = 'TCP','connection_refused'
    elif isinstance(error, TimeoutError):stage,code = ('HTTP' if response_received else 'UNKNOWN'),'timeout'
    elif isinstance(error, HTTPException):stage,code = 'HTTP','http_protocol_error'
    elif isinstance(error, ValueError):stage,code = ('HTTP' if response_received else 'UNKNOWN'),'invalid_response'
    return {'failure_stage':stage,'exception_class':name,'safe_error_code':code,
            'http_status':status,'response_received':bool(response_received or status is not None)}

def legacy_view(response):
    """Read projection only; absence is not evidence about a historical connection."""
    result = dict(response)
    for key in FIELDS:
        if key not in result: result[key] = 'unknown'
    return result
