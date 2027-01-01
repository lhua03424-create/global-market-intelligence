"""OFAC-only HTTPS transport: system proxy/CA, phase-aware sanitized failures."""
import hashlib
import http.client
import re
import socket
import ssl
from urllib.error import HTTPError, URLError
from urllib.request import HTTPSHandler, ProxyHandler, build_opener, getproxies, proxy_bypass

from .news import NoRedirect

RETRYABLE = frozenset(('connect_timeout', 'read_timeout', 'tls_handshake_temporary'))
KINDS = RETRYABLE | frozenset(('dns_failure','connection_error','proxy_error','certificate_chain_error',
    'certificate_hostname_mismatch','certificate_invalid','tls_handshake_error','http_error',
    'read_error','network_error','page_parse_error','blocked_by_upstream'))
PHASES = frozenset(('dns','connect','proxy','tls_handshake','read','http','parse','unknown'))


class NetworkFailure(OSError):
    def __init__(self, kind, phase='unknown', http_status=None):
        self.kind = kind if kind in KINDS else 'network_error'
        self.phase = phase if phase in PHASES else 'unknown'
        self.http_status = http_status if type(http_status) is int and 100 <= http_status <= 599 else None
        super().__init__(self.kind)


def classify(error, phase='unknown', proxy=False):
    if isinstance(error,NetworkFailure): return error
    if isinstance(error,HTTPError): return NetworkFailure('http_error','http',error.code)
    if isinstance(error,URLError): return classify(error.reason,phase,proxy)
    if isinstance(error,ssl.SSLCertVerificationError):
        code = getattr(error,'verify_code',None)
        kind = 'certificate_hostname_mismatch' if code in (62,64) else 'certificate_chain_error' if code in (2,18,19,20,21) else 'certificate_invalid'
        return NetworkFailure(kind,'tls_handshake')
    if isinstance(error,socket.gaierror): return NetworkFailure('dns_failure','dns')
    if proxy and phase in ('connect','proxy'): return NetworkFailure('proxy_error','proxy')
    if phase == 'tls_handshake':
        temporary = isinstance(error,(TimeoutError,ssl.SSLEOFError,ConnectionResetError))
        return NetworkFailure('tls_handshake_temporary' if temporary else 'tls_handshake_error',phase)
    if isinstance(error,TimeoutError) and phase in ('connect','read'):
        return NetworkFailure(phase+'_timeout',phase)
    if isinstance(error,ssl.SSLError): return NetworkFailure('tls_handshake_error',phase)
    return NetworkFailure('connection_error' if phase=='connect' else 'read_error' if phase=='read' else 'network_error',phase)


def context_and_policy():
    context = ssl.create_default_context()
    # Never retry with validation disabled or trust a downloaded server certificate.
    if context.verify_mode != ssl.CERT_REQUIRED or not context.check_hostname:
        raise ValueError('Verified TLS required')
    certificates = sorted(context.get_ca_certs(binary_form=True))
    policy = {'network':'system','proxy_configured':bool(getproxies().get('https')),
              'proxy_bypass_ofac':bool(proxy_bypass('ofac.treasury.gov')),
              'ca_method':'ssl.create_default_context/system_default',
              'ca_count':len(certificates), 'ca_set_sha256':hashlib.sha256(b''.join(certificates)).hexdigest(),
              'hostname_check':True,'certificate_verification':'CERT_REQUIRED','additional_ca_loaded':False}
    return context, policy


class Connection(http.client.HTTPSConnection):
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.phase='connect'
        self._create_connection=self.create_socket

    def create_socket(self,address,timeout=30,source_address=None):
        self.phase='connect'
        try:
            return socket.create_connection(address,timeout,source_address)
        except OSError as error:
            raise classify(error,'connect',bool(self._tunnel_host)) from None

    def _tunnel(self):
        self.phase='proxy'
        try:
            super()._tunnel()
        except OSError as error:
            # CPython exposes CONNECT status only in this exception; extract digits,
            # never store the proxy URL, headers, reason phrase or exception text.
            match=re.match(r'Tunnel connection failed: (\d{3})\b',str(error))
            raise NetworkFailure('proxy_error','proxy',int(match.group(1)) if match else None) from None

    def connect(self):
        try:
            http.client.HTTPConnection.connect(self)
            self.phase='tls_handshake'
            self.sock=self._context.wrap_socket(self.sock,server_hostname=self._tunnel_host or self.host)
            self.phase='read'
        except OSError as error:
            self.close()
            raise classify(error,self.phase) from None


class Handler(HTTPSHandler):
    def https_open(self,request):
        try:
            return self.do_open(Connection,request,context=self._context,check_hostname=self._check_hostname)
        except (OSError,URLError,http.client.HTTPException) as error:
            raise classify(error,'read') from None


def open_response(request,timeout=30):
    context,_=context_and_policy()
    opener=build_opener(ProxyHandler(),NoRedirect(),Handler(context=context))
    return opener.open(request,timeout=timeout)
