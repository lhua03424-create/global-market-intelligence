"""Stage four/five (task 5): WeChat channel adapter and controlled send.

Scope and hard rules (from the project book and task package 5):

* This stage implements ONLY the WeCom (企业微信群机器人) group-robot webhook.
  The webhook URL is the sole credential; the corp-application mode is NOT
  implemented and is never accepted as a valid configuration.
* Credentials are read ONLY from ``os.environ`` at call time, via a module-level
  getter. The instance stores no env snapshot, no closure over credentials, and
  no credential value -- only non-sensitive policy, transport, ledger, timeout.
* The real wire contract is built by the adapter: POST to the webhook URL with
  JSON ``{"msgtype": "text", "text": {"content": <text>}}``. Text is validated
  non-empty and bounded by UTF-8 byte length before any transport call.
* Success is HTTP 200 + JSON ``errcode == 0``; the group robot returns no
  per-message provider id. Non-zero errcodes are retryable / permanent / unknown,
  and raw ``errmsg`` never enters diagnostics.
* Default behaviour is deny/dry-run. A send reaches the injected transport only
  when ALL THREE hold: REAL_SEND_ENABLED is explicitly on, the target is in the
  whitelist, and the payload carries the TEST ONLY marker.
* The default transport performs ZERO network requests. A controlled production
  HTTPS transport is available via ``use_https_transport=True``: it only contacts
  the exact WeCom group-robot webhook, always verifies TLS, never follows
  redirects, caps the response size, and returns only status + JSON -- never the
  URL, headers, body, raw response or exception text. It is selected only by
  explicit construction (never implicitly by environment variables), and the
  three gates in ``send()`` are checked before it is called. Offline acceptance
  injects a mock that never touches the network.
* message_id is the idempotency key. The idempotency ledger caches ONLY a
  confirmed success, so a retry of the same message_id after a timeout, 429,
  5xx, network error, unknown outcome or transport exception re-invokes the
  transport instead of replaying a cached failure. Without a persistent ledger
  the guarantee is at-least-once within one process, stated explicitly.
* Redacted diagnostics are built from a SAFE-FIELD WHITELIST. Raw URLs, headers,
  bodies and credentials never enter diagnostics or logs.
* UNKNOWN_OUTCOME is never reported as SUCCESS and never moves a message to a
  success state.
"""
import http.client
import json
import os
import re
import socket
import ssl
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import urlsplit

from market_intelligence import realtime as rt

CHANNEL_NAME = 'wechat'
MARKER = 'TEST ONLY'

# Credential / policy environment variable names. Names only -- never values.
ENV_REAL_SEND = 'REAL_SEND_ENABLED'
ENV_WEBHOOK = 'GMI_WECHAT_WEBHOOK_URL'
# Documented only: the corp-application mode is NOT implemented in this stage.
# A value here alone never makes validate_configuration() true and never sends.
ENV_CORP_SECRET = 'GMI_WECHAT_CORP_SECRET'
ENV_ALLOWED_TARGETS = 'GMI_WECHAT_ALLOWED_TARGETS'
ENV_DEDUPE_DB = 'GMI_WECHAT_DEDUPE_DB'

_TRUE_VALUES = frozenset(('1', 'true', 'yes', 'on'))
# Conservative UTF-8 byte bound for a group-robot text message body.
MAX_TEXT_BYTES = 2048
# The ONLY destination the production HTTPS transport may contact.
_WECHAT_HTTPS_HOST = 'qyapi.weixin.qq.com'
_WECHAT_HTTPS_PATH = '/cgi-bin/webhook/send'
# Hard cap on the bytes read from a provider response.
_HTTPS_MAX_RESPONSE_BYTES = 65536
# Transport result outcome vocabulary. Mirrors rt.DELIVERY_OUTCOMES where possible.
_SEND_OUTCOMES = frozenset(('SUCCESS', 'FAILURE', 'UNKNOWN_OUTCOME'))
_CLASSIFICATIONS = frozenset(('SUCCESS', 'RETRYABLE', 'PERMANENT', 'UNKNOWN_OUTCOME'))
# SAFE-FIELD WHITELIST for diagnostics. Nothing else is ever emitted.
# ``errcode`` is a small provider integer, safe to emit; ``errmsg`` is NOT.
_DIAG_FIELDS = frozenset((
    'status', 'error_type', 'classification', 'network_requests',
    'provider_message_id_present', 'marker', 'elapsed_bucket', 'transport',
    'errcode',
))

# WeCom group-robot errcodes whose meaning is well established. Anything not in
# these sets is reported as UNKNOWN rather than guessed.
_WECHAT_RETRYABLE_ERRCODES = frozenset((-1, 45009, 42001))
_WECHAT_PERMANENT_ERRCODES = frozenset((40001, 40014, 40058, 40063, 93000))

_SECRET_KEY_HINTS = (
    'webhook', 'token', 'secret', 'password', 'passwd', 'authorization',
    'auth', 'api_key', 'apikey', 'cookie', 'signature', 'sign', 'access_key',
    'private_key', 'credential', 'sckey', 'corpsecret', 'key',
)
_SECRET_VALUE_RE = re.compile(
    r'(https?://[^\s"?#]+)[^\s]*'              # URL with any query/fragment
    r'|\b[A-Za-z0-9_-]{24,}\b'                 # long opaque token
    r'|\b[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}\b'     # email
    r'|(?<!\d)1[3-9]\d{9}(?!\d)',              # CN mobile number
    re.IGNORECASE,
)
# Real Chinese trading-advice phrases that must never appear in a message.
_FORBIDDEN_PHRASES = ('必涨', '必跌', '稳赚', '必赚', '包赚', '保证收益')


class WeChatChannelError(Exception):
    """Local, non-network configuration or contract error."""


def _os_getenv(name: str, default: str = '') -> str:
    """Production policy: read one environment value at call time.

    A plain module-level function: no closure, no captured mapping, no state.
    """
    return os.environ.get(name, default)


def redact(value: Any) -> Any:
    """Defense-in-depth scrubber for any free-form text placed in diagnostics.

    The adapter only emits SAFE fields, but this helper guarantees that even a
    caller-supplied string cannot carry a webhook URL, token, key, email or phone
    into an audit record.
    """
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, dict):
        out = {}
        for key, item in value.items():
            name = str(key).lower()
            if any(hint in name for hint in _SECRET_KEY_HINTS):
                out[key] = '***REDACTED***'
            else:
                out[key] = redact(item)
        return out
    if isinstance(value, (list, tuple)):
        return [redact(item) for item in value]
    if isinstance(value, str):
        def _mask(match):
            text = match.group(0)
            if '://' in text:
                return text.split('?', 1)[0].split('#', 1)[0]
            return '[REDACTED]'
        return _SECRET_VALUE_RE.sub(_mask, value)
    return value


def _env_bool(name: str) -> bool:
    return str(_os_getenv(name, '')).strip().lower() in _TRUE_VALUES


def _allowed_targets() -> List[str]:
    raw = _os_getenv(ENV_ALLOWED_TARGETS, '')
    return [item.strip() for item in raw.split(',') if item.strip()]


def build_wire_body(text: Any) -> Dict[str, Any]:
    """Build and validate the exact WeCom group-robot request body.

    Raises ``WeChatChannelError`` with a stable code for missing or oversized
    text, before any transport is called.
    """
    if not isinstance(text, str) or not text.strip():
        raise WeChatChannelError('TEXT_MISSING')
    if len(text.encode('utf-8')) > MAX_TEXT_BYTES:
        raise WeChatChannelError('TEXT_TOO_LONG')
    return {'msgtype': 'text', 'text': {'content': text}}


def beijing_time(official_published_at: Optional[str]) -> str:
    """Best-effort conversion of an ISO-8601 UTC/offset timestamp to UTC+8."""
    if not official_published_at:
        return 'unknown'
    try:
        value = official_published_at.replace('Z', '+00:00')
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone(timedelta(hours=8))).isoformat()
    except (ValueError, TypeError):
        return 'unknown'


def _is_cacheable(result: Dict[str, Any]) -> bool:
    """True only for a confirmed success, the sole zero-network replay state.

    Retryable failures (TIMEOUT / 429 / 5xx / NETWORK_ERROR), permanent failures,
    UNKNOWN_OUTCOME and transport exceptions are deliberately NOT cacheable: a
    later send of the same message_id must reach the transport again, otherwise
    an Outbox retry would replay the stale failure until it dead-letters.
    """
    return isinstance(result, dict) and result.get('outcome') == 'SUCCESS'


class IdempotencyLedger:
    """In-process idempotency ledger keyed by message_id, success-only.

    Only confirmed successes are recorded, so a retry after a failure or an
    unknown outcome re-invokes the transport. A persistent ledger may be
    supplied as an injected object exposing ``check(message_id)`` and
    ``record(message_id, result)``; callers MUST apply the same success-only
    policy at the call site (``send()`` does). With the in-memory default the
    guarantee is at-least-once within one process only: after a restart a
    replayed message_id may be sent again. This limitation is part of the
    documented design, not an accident.
    """

    def __init__(self):
        self._seen: Dict[str, Dict[str, Any]] = {}

    def check(self, message_id: str) -> Optional[Dict[str, Any]]:
        return self._seen.get(message_id)

    def record(self, message_id: str, result: Dict[str, Any]) -> None:
        self._seen[message_id] = dict(result)


def _no_network_transport(url: str, payload: Dict[str, Any],
                          headers: Dict[str, str], timeout: float) -> Dict[str, Any]:
    """Default transport: refuse to touch the network, always."""
    return {'status': None, 'body': None, 'headers': {}, 'network_requests': 0,
            'error_type': 'TRANSPORT_UNAVAILABLE', 'transport': 'none'}


def _new_https_connection(host: str, port: int, timeout: float,
                          context: ssl.SSLContext):
    """Factory seam for the HTTPS transport; the test suite patches this."""
    return http.client.HTTPSConnection(host, port, timeout=timeout, context=context)


def _validate_wecom_url(url: Any) -> Optional[str]:
    """Return the request target only for the exact WeCom group-robot webhook.

    Anything else -- http scheme, a different host, a different path, a missing
    or extra query parameter, an embedded credential, a fragment -- is rejected
    before any connection is opened. The returned target contains the webhook
    key because the HTTP request needs it, but it is never copied into a result
    or diagnostic.
    """
    if not isinstance(url, str) or not url:
        return None
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    if parts.scheme != 'https' or parts.hostname != _WECHAT_HTTPS_HOST:
        return None
    if parts.port not in (None, 443):
        return None
    if parts.path != _WECHAT_HTTPS_PATH:
        return None
    if not parts.query.startswith('key=') or '&' in parts.query or len(parts.query) <= 4:
        return None
    if parts.username or parts.password or parts.fragment:
        return None
    return parts.path + '?' + parts.query


def wecom_https_transport(url: str, payload: Dict[str, Any],
                          headers: Dict[str, str], timeout: float) -> Dict[str, Any]:
    """Controlled HTTPS POST to the WeCom group-robot webhook.

    Hard rules: only the exact ``https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=...``
    destination is accepted; TLS verification is always on; redirects are never
    followed (``http.client`` does not follow them); the response is read under a
    hard byte cap; and ONLY the status plus a parsed JSON body are returned. The
    URL, headers, request body, raw response and exception text never enter the
    result, which is the sole input to redacted diagnostics. No test in this
    repository performs a real network call -- all of them patch
    ``_new_https_connection``.
    """
    target = _validate_wecom_url(url)
    if target is None:
        return {'status': None, 'error_type': 'URL_REJECTED', 'network_requests': 0,
                'transport': 'https'}
    try:
        body = json.dumps(payload, ensure_ascii=False,
                          separators=(',', ':')).encode('utf-8')
    except (TypeError, ValueError):
        return {'status': None, 'error_type': 'PAYLOAD_INVALID', 'network_requests': 0,
                'transport': 'https'}

    context = ssl.create_default_context()  # CERT_REQUIRED + check_hostname=True
    conn = None
    try:
        conn = _new_https_connection(_WECHAT_HTTPS_HOST, 443,
                                     timeout=timeout, context=context)
        conn.request('POST', target, body=body, headers=dict(headers))
        response = conn.getresponse()
        status = getattr(response, 'status', None)
        if not isinstance(status, int):
            status = getattr(response, 'code', None)
        declared = response.getheader('Content-Length')
        if declared is not None:
            try:
                if int(declared) > _HTTPS_MAX_RESPONSE_BYTES:
                    return {'status': status, 'error_type': 'BODY_TOO_LARGE',
                            'network_requests': 1, 'transport': 'https'}
            except (TypeError, ValueError):
                pass
        raw = response.read(_HTTPS_MAX_RESPONSE_BYTES + 1)
        if len(raw) > _HTTPS_MAX_RESPONSE_BYTES:
            return {'status': status, 'error_type': 'BODY_TOO_LARGE',
                    'network_requests': 1, 'transport': 'https'}
        parsed = None
        if raw:
            try:
                parsed = json.loads(raw.decode('utf-8'))
            except (ValueError, UnicodeDecodeError):
                parsed = None
        return {'status': status, 'body': parsed, 'network_requests': 1,
                'transport': 'https'}
    except (socket.timeout, TimeoutError):
        return {'status': None, 'error_type': 'timeout', 'network_requests': 1,
                'transport': 'https'}
    except OSError:
        return {'status': None, 'error_type': 'network_error', 'network_requests': 1,
                'transport': 'https'}
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001 - close must never leak or mask
                pass


class WeChatChannelAdapter(rt.ChannelAdapter):
    """Unified ChannelAdapter implementation for a WeCom group-robot webhook.

    ``transport`` is a callable ``(url, wire_body, headers, timeout) -> dict``.
    It is injected by the caller; the default is a no-network stub. With
    ``use_https_transport=True`` the controlled ``wecom_https_transport`` is
    selected instead -- never implicitly from environment variables. Either way
    the three gates in ``send()`` are checked before the transport is called,
    so a denied payload can never reach a network connection. There is no
    ``env`` injection path: production and tests both read ``os.environ`` (tests
    patch it). The instance holds no environment snapshot and no callable that
    closes over a credential.
    """

    name = CHANNEL_NAME
    MARKER = MARKER

    def __init__(self, *, transport: Optional[Callable[..., Dict[str, Any]]] = None,
                 ledger: Optional[IdempotencyLedger] = None,
                 timeout_seconds: float = 10.0,
                 use_https_transport: bool = False):
        if transport is not None and not callable(transport):
            raise WeChatChannelError('transport_not_callable')
        if not isinstance(use_https_transport, bool):
            raise WeChatChannelError('use_https_transport_invalid')
        if transport is not None and use_https_transport:
            raise WeChatChannelError('transport_conflict')
        self._use_https = use_https_transport
        self._transport = transport or (
            wecom_https_transport if use_https_transport else _no_network_transport)
        self._ledger = ledger if ledger is not None else IdempotencyLedger()
        if not isinstance(timeout_seconds, (int, float)) or isinstance(timeout_seconds, bool) or timeout_seconds <= 0:
            raise WeChatChannelError('timeout_invalid')
        self._timeout = float(timeout_seconds)

    # -- configuration ----------------------------------------------------
    def _credential(self) -> Optional[str]:
        """Read the webhook URL at call time. Corp secret is never accepted."""
        value = _os_getenv(ENV_WEBHOOK, '')
        if value and str(value).strip():
            return str(value)
        return None

    def validate_configuration(self) -> bool:
        """True only when a group-robot real send is fully authorized.

        When REAL_SEND_ENABLED is off the adapter is in dry-run mode and returns
        False, so the Outbox consumer's ``adapter_config_invalid`` gate keeps it
        out. A corp secret alone never validates. No value is logged or returned.
        """
        if not _env_bool(ENV_REAL_SEND):
            return False
        if not self._credential():
            return False
        if not _allowed_targets():
            return False
        return True

    # -- rendering --------------------------------------------------------
    def render_message(self, event: rt.RealtimeEvent,
                       config: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        event.validate()
        config = dict(config or {})
        target = config.get('target')
        if not isinstance(target, str) or not target.strip():
            raise WeChatChannelError('target_missing')
        facts = list(event.known_facts) or ['无（unknown）']
        facts_text = '\n'.join('- ' + str(item) for item in facts)
        impacts = list(config.get('impact_lines') or event.unknowns) or ['机制或unknown']
        impacts_text = '\n'.join('- ' + str(item) for item in impacts)
        missing = ', '.join(event.missing_fields) if event.missing_fields else '无'
        source = event.canonical_url or event.source_url or 'unknown'
        text = (
            '[{marker}][{level}][{source_id}][{evidence}]\n\n'
            '事件：{title}\n'
            '官方时间：{official} {tz}\n'
            '北京时间：{beijing}\n'
            '系统发现：{discovered}\n\n'
            '确认事实：\n{facts}\n\n'
            '可能影响：\n{impacts}\n\n'
            '核验状态：{verification}；独立核验状态另列\n'
            '数据缺失：{missing}\n'
            '来源：{source}\n'
            '事件ID：{event_id}\n'
        ).format(
            marker=self.MARKER, level=event.importance_level, source_id=event.source_id,
            evidence=event.evidence_status, title=event.title,
            official=event.official_published_at or 'unknown',
            tz=event.official_timezone or 'unknown',
            beijing=beijing_time(event.official_published_at),
            discovered=event.discovered_at or 'unknown',
            facts=facts_text, impacts=impacts_text,
            verification=event.verification_status, missing=missing,
            source=source, event_id=event.event_id,
        )
        if any(phrase in text for phrase in _FORBIDDEN_PHRASES):
            raise WeChatChannelError('investment_advice_blocked')
        return {
            'marker': self.MARKER, 'channel': self.name,
            'event_id': event.event_id, 'dedupe_key': event.dedupe_key,
            'importance_level': event.importance_level, 'target': target,
            'message_id': config.get('message_id'), 'text': text,
            'network_requests': 0,
        }

    # -- send -------------------------------------------------------------
    def _deny(self, error_type: str) -> Dict[str, Any]:
        return {
            'outcome': 'FAILURE', 'error_type': error_type,
            'classification': 'PERMANENT', 'permanent': True,
            'provider_message_id': None, 'marker': self.MARKER,
            'network_requests': 0, 'transport': 'none',
            'response_diagnostics': {'error_type': error_type, 'classification': 'PERMANENT',
                                     'network_requests': 0, 'marker': self.MARKER,
                                     'transport': 'none'},
        }

    def send(self, message: Dict[str, Any]) -> Dict[str, Any]:
        """Send only if all three gates pass; otherwise deny with zero network."""
        if not isinstance(message, dict):
            return self._deny('INVALID_PAYLOAD')
        if message.get('marker') != self.MARKER:
            return self._deny('NON_TEST_PAYLOAD')
        # Default deny: the explicit enable flag is the first gate.
        if not _env_bool(ENV_REAL_SEND):
            return self._deny('SEND_DISABLED')
        target = message.get('target')
        if not isinstance(target, str) or not target.strip():
            return self._deny('TARGET_NOT_ALLOWED')
        if target not in _allowed_targets():
            return self._deny('TARGET_NOT_ALLOWED')
        credential = self._credential()  # local variable only, never stored
        if not credential:
            return self._deny('CREDENTIAL_MISSING')
        message_id = message.get('message_id')
        if not isinstance(message_id, str) or not message_id.strip():
            return self._deny('MESSAGE_ID_MISSING')

        try:
            wire_body = build_wire_body(message.get('text'))
        except WeChatChannelError as exc:
            return self._deny(str(exc))

        replay = self._ledger.check(message_id)
        if replay is not None:
            replayed = dict(replay)
            replayed['idempotent_replay'] = True
            replayed['network_requests'] = 0
            return replayed

        headers = {'Content-Type': 'application/json', 'Idempotency-Key': message_id}
        try:
            response = self._transport(credential, wire_body, headers, self._timeout)
        except Exception as exc:  # noqa: BLE001 - classified, never leaked
            exc_name = type(exc).__name__
            kind = 'timeout' if 'timeout' in exc_name.lower() else 'network_error'
            return self._from_transport({'error_type': kind, 'transport': 'injected'})
        if not isinstance(response, dict):
            return self._from_transport({'error_type': 'INVALID_RESPONSE'})
        result = self._from_transport(response)
        # Only a confirmed success is safe to replay with zero network calls.
        # Caching TIMEOUT/429/5xx/NETWORK_ERROR/UNKNOWN would turn every Outbox
        # retry into a stale-failure replay until dead-letter (Codex #85).
        if _is_cacheable(result):
            self._ledger.record(message_id, result)
        return result

    # -- receipt / classification ----------------------------------------
    def _from_transport(self, response: Dict[str, Any]) -> Dict[str, Any]:
        """Map a transport response to the result vocabulary. Never leaks secrets.

        WeCom group-robot success is HTTP 200 + JSON ``errcode == 0``; a provider
        message id is optional and NEVER required for SUCCESS.
        """
        status = response.get('status')
        kind = response.get('error_type')
        body = response.get('body')
        errcode = None
        if isinstance(body, dict):
            raw_code = body.get('errcode')
            if isinstance(raw_code, int) and not isinstance(raw_code, bool):
                errcode = raw_code
        provider_id = None
        if isinstance(body, dict):
            pid = body.get('provider_message_id') or body.get('msgid') or body.get('id')
            if isinstance(pid, (str, int)) and not isinstance(pid, bool) and str(pid).strip():
                # Provider message ids are receipts, not credentials: store as-is
                # (bounded length) so the audit trail stays traceable.
                provider_id = str(pid).strip()[:80]

        requests = response.get('network_requests', 1)
        if not isinstance(requests, int) or isinstance(requests, bool) or requests < 0:
            requests = 1

        if kind == 'TRANSPORT_UNAVAILABLE':
            outcome, error_type, classification, permanent = 'FAILURE', 'TRANSPORT_UNAVAILABLE', 'PERMANENT', True
        elif kind in ('URL_REJECTED', 'PAYLOAD_INVALID', 'BODY_TOO_LARGE'):
            # Local transport-contract failures: permanent, never guessed as success.
            outcome, error_type, classification, permanent = 'FAILURE', kind, 'PERMANENT', True
        elif status == 200 and isinstance(body, dict) and errcode == 0:
            # WeCom webhook: no provider id is returned or required.
            outcome, error_type, classification, permanent = 'SUCCESS', '', 'SUCCESS', False
        elif status == 200 and isinstance(body, dict) and errcode is not None and errcode != 0:
            if errcode in _WECHAT_RETRYABLE_ERRCODES:
                code_type = 'RATE_LIMITED' if errcode == 45009 else 'WECHAT_API_RETRYABLE'
                outcome, error_type, classification, permanent = 'FAILURE', code_type, 'RETRYABLE', False
            elif errcode in _WECHAT_PERMANENT_ERRCODES:
                outcome = 'FAILURE'
                error_type = 'WECHAT_CREDENTIAL_INVALID' if errcode in (40001, 40014, 93000) else 'WECHAT_API_PERMANENT'
                classification, permanent = 'PERMANENT', True
            else:
                # Unrecognised errcode: never guess success or a retry policy.
                outcome, error_type, classification, permanent = 'UNKNOWN_OUTCOME', 'WECHAT_API_UNKNOWN', 'UNKNOWN_OUTCOME', False
        elif status == 200:
            # HTTP 200 but no usable errcode: integrity failure, never success.
            outcome, error_type, classification, permanent = 'UNKNOWN_OUTCOME', 'BODY_INTEGRITY', 'UNKNOWN_OUTCOME', False
        elif kind in ('timeout', 'connect_timeout', 'read_timeout'):
            outcome, error_type, classification, permanent = 'FAILURE', 'TIMEOUT', 'RETRYABLE', False
        elif status == 429 or kind == 'rate_limited':
            outcome, error_type, classification, permanent = 'FAILURE', 'RATE_LIMITED', 'RETRYABLE', False
        elif isinstance(status, int) and 500 <= status <= 599:
            outcome, error_type, classification, permanent = 'FAILURE', 'SERVER_ERROR', 'RETRYABLE', False
        elif isinstance(status, int) and status in (400, 401, 403, 404, 410):
            outcome, error_type, classification, permanent = 'FAILURE', 'PERMANENT_FAILURE', 'PERMANENT', True
        elif kind in ('network_error', 'connection_error', 'dns_failure', 'proxy_error', 'tls_error'):
            outcome, error_type, classification, permanent = 'FAILURE', 'NETWORK_ERROR', 'RETRYABLE', False
        else:
            outcome, error_type, classification, permanent = 'UNKNOWN_OUTCOME', 'UNKNOWN_OUTCOME', 'UNKNOWN_OUTCOME', False

        diagnostics = {
            'status': status,
            'error_type': error_type,
            'classification': classification,
            'network_requests': requests,
            'provider_message_id_present': provider_id is not None,
            'marker': self.MARKER,
            'transport': str(response.get('transport', 'injected'))[:20],
        }
        if errcode is not None:
            diagnostics['errcode'] = errcode
        diagnostics = {key: redact(value) for key, value in diagnostics.items() if key in _DIAG_FIELDS}
        return {
            'outcome': outcome, 'error_type': error_type,
            'classification': classification, 'permanent': permanent,
            'provider_message_id': provider_id, 'marker': self.MARKER,
            'network_requests': requests, 'response_diagnostics': diagnostics,
        }

    def parse_receipt(self, raw: Any) -> Dict[str, Any]:
        if not isinstance(raw, dict):
            return {'outcome': 'UNKNOWN_OUTCOME', 'provider_message_id': None,
                    'marker': self.MARKER, 'network_requests': 0}
        return self._from_transport(raw)

    def classify_failure(self, raw: Any) -> str:
        return self._from_transport(raw if isinstance(raw, dict) else {})['classification']

    def next_retry_at(self, attempt_number: int, now: Optional[str] = None) -> str:
        if not isinstance(attempt_number, int) or isinstance(attempt_number, bool) or attempt_number < 1:
            raise WeChatChannelError('attempt_number_invalid')
        base = datetime.fromisoformat((now or rt.utc_now()).replace('Z', '+00:00'))
        if base.tzinfo is None:
            base = base.replace(tzinfo=timezone.utc)
        return (base + timedelta(seconds=min(3600, 60 * (2 ** min(attempt_number - 1, 6))))).isoformat()


def record_wechat_delivery(connection, message_id: str, result: Dict[str, Any],
                           *, dead_letter_after: int = 5) -> str:
    """Append the adapter result to the EXISTING delivery audit in one transaction.

    Redacted diagnostics only. UNKNOWN_OUTCOME can never be recorded as SUCCESS.
    Returns the resulting outbox status.
    """
    outcome = result.get('outcome', 'UNKNOWN_OUTCOME')
    if outcome not in _SEND_OUTCOMES:
        outcome = 'UNKNOWN_OUTCOME'
    diagnostics = redact(result.get('response_diagnostics') or {})
    return rt.record_delivery_outcome(
        connection, message_id, outcome,
        provider_message_id=result.get('provider_message_id'),
        response_diagnostics=diagnostics, dead_letter_after=dead_letter_after,
    )
