"""Stage eight (controlled online verification): limited, authorized source probes.

Scope and hard rules (project book, stage-eight "受控在线验收"):

* Offline-first and default-deny. A probe reaches the injected transport ONLY
  when ALL hold: an explicit ``OnlineAuthorization`` is active, the source is
  in that authorization's scope, and a transport was injected. The default
  transport is ``None``, so constructing a runner and calling ``probe()``
  performs ZERO network requests. No environment variable implicitly enables
  live access.
* Each new endpoint gets at most ONE request in the first round, with NO
  automatic retry. 403 / 429 / TLS failure / timeout / template anomaly are
  recorded and immediately stop that source; success is never chased by
  repeated trial-and-error.
* Unknown outcomes are never reported as success. A non-200 status, a failed
  template check or a transport exception is classified honestly.
* Observations capture the eight plan metrics: per-source request count and
  success rate, consecutive failures and backoff, publish/discovery/push
  times, P0/P1 false positives / misses / duplicates, template changes,
  outbox backlog, process-restart recovery, and database growth / backup.
  The observation log is append-only (JSONL) so a process restart cannot
  lose completed records.
* Diagnostics are redacted. URLs, webhook keys, headers, raw bodies and
  exception text never enter results or the observation log. No credential
  value is stored on the instance or on disk.

This module does NOT perform any real network request, call OpenAI, or send
any external message by itself. Live requests require the operator to pass an
active authorization AND a real transport explicitly; all offline acceptance
tests inject a mock transport that never touches the network.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, FrozenSet, Optional, Tuple

MARKER = 'TEST ONLY'

# Classifications that immediately stop a source (no retry this round).
STOP_CLASSIFICATIONS = frozenset({
    'FORBIDDEN_403', 'RATE_LIMITED_429', 'TLS_ERROR',
    'TIMEOUT', 'TEMPLATE_ANOMALY',
})
SUCCESS = 'SUCCESS'
UNKNOWN = 'UNKNOWN'
BLOCKED = 'BLOCKED'
TRANSPORT_UNAVAILABLE = 'TRANSPORT_UNAVAILABLE'
BUDGET_EXHAUSTED = 'BUDGET_EXHAUSTED'
SOURCE_STOPPED = 'SOURCE_STOPPED'
STATE_UNAVAILABLE = 'STATE_UNAVAILABLE'

_REDACT_KEYS = frozenset({
    'url', 'uri', 'endpoint', 'webhook', 'key', 'token', 'secret', 'authorization',
    'header', 'headers', 'body', 'raw', 'raw_body', 'errmsg',
    'cookie', 'credential', 'password', 'response_text', 'exception',
})

# Any URL-shaped string is masked down to its scheme: hosts, paths (which can
# carry bot tokens) and query strings are never persisted.
_URL_PATTERN = re.compile(r'[A-Za-z][A-Za-z0-9+.\-]*://\S*')
# Case-insensitive so an upper-case KEY= / TOKEN= is masked too.
_SECRET_PAIR_PATTERN = re.compile(
    r'(?i)\b(key|token|secret|password|passwd|pwd|code|sig|signature'
    r'|access_token|api_key|apikey|auth)\s*=\s*[^&\s,;]+')


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _fsync_dir(directory: Path) -> Optional[bool]:
    """Make the rename in ``_persist_state`` survive a power loss.

    ``os.replace`` is atomic, but the rename itself may still sit in the page
    cache: without flushing the directory a crash can leave the old state on
    disk while the request already left. Returns True when the directory was
    flushed, False when the flush itself failed (durability unknown, so the
    caller must not send), and None where the platform cannot fsync a
    directory at all (Windows) -- there it is best-effort by design.
    """
    try:
        handle = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return None
    try:
        os.fsync(handle)
    except OSError:
        return False
    finally:
        os.close(handle)
    return True


def _endpoint_ref(endpoint: Any) -> str:
    """Stable, non-reversible reference for an endpoint (never the URL itself)."""
    if not isinstance(endpoint, str) or not endpoint:
        return ''
    return hashlib.sha256(endpoint.encode('utf-8')).hexdigest()[:12]


@dataclass(frozen=True)
class OnlineAuthorization:
    """Explicit, serializable authorization to probe a set of sources.

    ``enabled`` plus a non-empty ``ref`` is required for any live request.
    ``scope`` is an allow-list of source ids; an empty scope means "no source".
    """

    enabled: bool = False
    ref: str = ''
    scope: FrozenSet[str] = frozenset()

    @property
    def active(self) -> bool:
        return bool(self.enabled and self.ref.strip())

    def covers(self, source_id: Any) -> bool:
        return bool(self.active and isinstance(source_id, str)
                    and source_id in self.scope)


def authorization_from_env(*, scope: FrozenSet[str],
                           getenv: Callable[[str, str], str] = None) -> OnlineAuthorization:
    """Build an authorization from process environment at CALL time.

    This helper is never invoked implicitly by the runner; the operator must
    call it and pass the result in. Only a boolean flag and a non-secret ref
    are read -- no credential value is read, stored or returned here.
    """
    getter = getenv or os.environ.get
    raw = str(getter('ONLINE_VERIFICATION_ENABLED', '') or '').strip().lower()
    enabled = raw in ('1', 'true', 'yes', 'on')
    ref = str(getter('ONLINE_VERIFICATION_REF', '') or '').strip()
    return OnlineAuthorization(enabled=enabled, ref=ref, scope=frozenset(scope))


@dataclass
class Observation:
    """The eight stage-eight observation metrics, all honest defaults."""

    source_id: str = ''
    endpoint: str = ''
    observed_at: str = ''
    request_count: int = 0
    success_count: int = 0
    success_rate: Optional[float] = None
    consecutive_failures: int = 0
    backoff: str = 'none'
    publish_time: Optional[str] = None
    discovery_time: Optional[str] = None
    push_time: Optional[str] = None
    p0_p1_false_positives: int = 0
    p0_p1_missed: int = 0
    p0_p1_duplicates: int = 0
    template_changes: int = 0
    outbox_backlog: Optional[int] = None
    restart_recovery: str = 'not_observed'
    db_growth: str = 'not_observed'
    backup_recovery: str = 'not_observed'
    classification: str = UNKNOWN
    marker: str = MARKER

    def to_record(self) -> Dict[str, Any]:
        data = dict(self.__dict__)
        data.pop('endpoint', None)
        data['endpoint_ref'] = _endpoint_ref(self.endpoint)
        if self.request_count:
            data['success_rate'] = round(self.success_count / self.request_count, 6)
        else:
            data['success_rate'] = None
        return data


def redact(value: Any) -> Any:
    """Remove sensitive keys and mask credentials, recursively.

    Strings that look like URLs collapse to ``scheme://***`` (hosts, paths and
    query strings may all carry credentials), and ``key=``/``token=`` pairs are
    masked case-insensitively so an upper-case ``KEY=`` cannot slip through.
    """
    if isinstance(value, dict):
        cleaned = {}
        for k, v in value.items():
            if str(k).lower() in _REDACT_KEYS:
                continue
            cleaned[k] = redact(v)
        return cleaned
    if isinstance(value, (list, tuple)):
        return [redact(item) for item in value]
    if isinstance(value, str):
        masked = _URL_PATTERN.sub(
            lambda m: m.group(0).split('://', 1)[0] + '://***', value)
        masked = _SECRET_PAIR_PATTERN.sub(
            lambda m: m.group(1) + '=***REDACTED***', masked)
        return masked
    return value


class ControlledOnlineRunner:
    """Runs at most one authorized probe per endpoint, with no auto-retry."""

    def __init__(self, *, authorization: Optional[OnlineAuthorization] = None,
                 transport: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None,
                 store_path: Any = None,
                 test_only: bool = False,
                 clock: Callable[[], str] = None) -> None:
        self._authorization = authorization or OnlineAuthorization()
        self._transport = transport
        self._clock = clock or _utc_now
        self._store_path = Path(store_path) if store_path is not None else None
        # Production probes must have durable state: without a store path the
        # budget cannot survive a restart, so sending is refused. Only an
        # explicitly marked TEST ONLY runner may keep the budget in memory.
        self._test_only = bool(test_only)
        # The request budget and the stopped sources survive a restart; the
        # file holds only source ids and endpoint hashes, never a URL.
        self._state_path = (self._store_path.with_name(self._store_path.name + '.state.json')
                            if self._store_path is not None else None)
        self._calls: Dict[Tuple[str, str], int] = {}
        self._stopped: set = set()
        # A source with a request in flight and no recorded outcome. Persisted
        # before the send and cleared only after the result is durable, so a
        # crash cannot leave a stopped-but-revived source behind.
        self._pending: Dict[str, str] = {}
        self._sent = 0
        self._events: Dict[str, int] = {}
        self._observations: Dict[Tuple[str, str], Observation] = {}
        self._state_error: Optional[str] = None
        self._append_failures = 0
        # Reentrant: _finish()/persist() are reached from guarded sections.
        self._lock = threading.RLock()
        self._load_state()

    @property
    def transport_calls(self) -> int:
        """Requests actually sent by THIS runner (restored budget is not a call)."""
        return self._sent

    @property
    def append_failures(self) -> int:
        """Observation-log writes that failed; probes already sent are not undone."""
        return self._append_failures

    def is_stopped(self, source_id: str) -> bool:
        return source_id in self._stopped

    def call_count(self, source_id: str, endpoint: str) -> int:
        return self._calls.get((source_id, _endpoint_ref(endpoint)), 0)

    def confirm_pending(self, source_id: str, *, stop: bool) -> bool:
        """Release a source left in flight by a crash, after human review.

        ``stop=True`` records it as stopped; ``stop=False`` lets its remaining
        endpoints be probed again (the spent endpoint stays spent). Returns
        False when there is nothing to release or the write did not land.
        """
        if not isinstance(source_id, str):
            return False
        with self._lock:
            if source_id not in self._pending:
                return False
            mark = self._pending.pop(source_id)
            was_stopped = source_id in self._stopped
            if stop:
                self._stopped.add(source_id)
            if not self._persist_state():
                self._pending[source_id] = mark
                if not was_stopped:
                    self._stopped.discard(source_id)
                return False
            return True

    def _load_state(self) -> None:
        """Restore the request budget, stopped sources and in-flight marks.

        A state file that exists but cannot be read, or whose shape is not
        exactly what this module writes, is treated as unusable: the runner
        refuses to send anything rather than restarting from an empty budget
        (which would repeat a request the first round already spent). An
        observation log without a state file means the budget was lost the
        same way, so that is refused too.
        """
        if self._state_path is None:
            return
        if not self._state_path.exists():
            if self._store_path is not None and self._store_path.exists() \
                    and self._store_path.stat().st_size > 0:
                # Records exist but the budget they belong to does not.
                self._state_error = 'state_missing'
            return
        try:
            data = json.loads(self._state_path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            self._state_error = 'state_corrupt'
            return
        if not isinstance(data, dict):
            self._state_error = 'state_corrupt'
            return
        calls = data.get('calls')
        stopped = data.get('stopped')
        pending = data.get('pending')
        if (not isinstance(calls, dict) or not isinstance(stopped, list)
                or not isinstance(pending, dict)):
            self._state_error = 'state_corrupt'
            return
        restored: Dict[Tuple[str, str], int] = {}
        for source_id, per_source in calls.items():
            if not isinstance(source_id, str) or not isinstance(per_source, dict):
                self._state_error = 'state_corrupt'
                return
            for ref, count in per_source.items():
                if (not isinstance(ref, str)
                        or not isinstance(count, int) or isinstance(count, bool)
                        or count < 1):
                    self._state_error = 'state_corrupt'
                    return
                restored[(source_id, ref)] = count
        if not all(isinstance(item, str) for item in stopped):
            self._state_error = 'state_corrupt'
            return
        if not all(isinstance(k, str) and isinstance(v, str)
                   for k, v in pending.items()):
            self._state_error = 'state_corrupt'
            return
        self._calls = restored
        self._stopped = set(stopped)
        self._pending = dict(pending)

    def _persist_state(self) -> bool:
        """Atomically persist budget/stop state (ids and hashes only).

        Returns False when the write did not land; the caller must then refuse
        to send, because an unpersisted budget cannot survive a restart.
        """
        if self._state_path is None:
            return True
        payload: Dict[str, Any] = {'calls': {}, 'stopped': sorted(self._stopped),
                                   'pending': dict(sorted(self._pending.items()))}
        for (source_id, ref), count in self._calls.items():
            payload['calls'].setdefault(source_id, {})[ref] = count
        temporary = self._state_path.with_name(
            '.' + self._state_path.name + '.' + uuid.uuid4().hex + '.tmp')
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            with open(temporary, 'w', encoding='utf-8') as handle:
                json.dump(payload, handle, ensure_ascii=False, sort_keys=True)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(str(temporary), str(self._state_path))
            if _fsync_dir(self._state_path.parent) is False:
                # The rename may not be durable; an unconfirmed budget must not
                # authorise a request, so report the write as failed.
                return False
        except OSError:
            try:
                os.unlink(str(temporary))
            except OSError:
                pass
            return False
        return True

    def probe(self, source_id: Any, endpoint: Any, *,
              template_validator: Optional[Callable[[Any], bool]] = None) -> Dict[str, Any]:
        """Probe one endpoint at most once; never retry; always redact."""
        stamp = self._clock()
        if not isinstance(source_id, str) or not isinstance(endpoint, str):
            return self._finish(source_id, endpoint, stamp, BLOCKED, 'invalid_target')
        if not self._authorization.covers(source_id):
            return self._finish(source_id, endpoint, stamp, BLOCKED, 'not_authorized')
        if self._transport is None:
            return self._finish(source_id, endpoint, stamp, TRANSPORT_UNAVAILABLE,
                                'no_transport')
        # Durable state is a precondition, not an option: no store path (and no
        # explicit TEST ONLY marker) or an unusable state file means the budget
        # cannot be trusted across restarts, so nothing is sent.
        if not self._test_only and self._state_path is None:
            return self._finish(source_id, endpoint, stamp, STATE_UNAVAILABLE,
                                'durable_state_required')
        if self._state_error is not None:
            return self._finish(source_id, endpoint, stamp, STATE_UNAVAILABLE,
                                self._state_error)
        key = (source_id, _endpoint_ref(endpoint))
        with self._lock:
            if source_id in self._stopped:
                return self._finish(source_id, endpoint, stamp, SOURCE_STOPPED,
                                    'source_stopped')
            if source_id in self._pending:
                # An earlier request for this source never recorded an outcome
                # (crash or failed write). Only a human may release it.
                return self._finish(source_id, endpoint, stamp, STATE_UNAVAILABLE,
                                    'source_pending')
            if self._calls.get(key, 0) >= 1:
                return self._finish(source_id, endpoint, stamp, BUDGET_EXHAUSTED,
                                    'first_round_budget')
            self._calls[key] = self._calls.get(key, 0) + 1
            self._pending[source_id] = key[1]
            if not self._persist_state():
                self._state_error = 'state_write_failed'
                return self._finish(source_id, endpoint, stamp, STATE_UNAVAILABLE,
                                    'state_write_failed')

        request = {
            'method': 'GET', 'url': endpoint, 'source_id': source_id,
            'marker': MARKER,
        }
        with self._lock:
            self._sent += 1
        try:
            response = self._transport(request)
        except Exception as exc:  # exception text is used only to classify, never returned
            name = type(exc).__name__.lower()
            detail = str(exc).lower()
            if ('ssl' in name or 'cert' in name
                    or 'ssl' in detail or 'certificate' in detail or 'tls' in detail):
                classification, reason = 'TLS_ERROR', 'tls_error'
            elif 'timeout' in name or 'timeout' in detail or 'timed out' in detail:
                classification, reason = 'TIMEOUT', 'timeout'
            else:
                classification, reason = UNKNOWN, 'transport_error'
            return self._finish(source_id, endpoint, stamp, classification, reason,
                                stop=classification in STOP_CLASSIFICATIONS,
                                settle=True)

        if not isinstance(response, dict):
            return self._finish(source_id, endpoint, stamp, UNKNOWN, 'bad_response',
                                settle=True)
        status = response.get('status_code')
        if status == 403:
            classification, reason = 'FORBIDDEN_403', 'http_403'
        elif status == 429:
            classification, reason = 'RATE_LIMITED_429', 'http_429'
        elif status in ('TLS_ERROR', 'tls_error'):
            classification, reason = 'TLS_ERROR', 'tls_error'
        elif status in ('TIMEOUT', 'timeout'):
            classification, reason = 'TIMEOUT', 'timeout'
        elif status == 200:
            body = response.get('body')
            valid = True
            if template_validator is not None:
                try:
                    valid = bool(template_validator(body))
                except Exception:
                    valid = False
            if response.get('template_changed') is True:
                # A changed template is an anomaly, not a success: stop at once.
                classification, reason = 'TEMPLATE_ANOMALY', 'template_changed'
            elif valid:
                classification, reason = SUCCESS, 'http_200_template_ok'
            else:
                classification, reason = 'TEMPLATE_ANOMALY', 'template_anomaly'
        else:
            classification, reason = UNKNOWN, 'http_other'

        stop = classification in STOP_CLASSIFICATIONS
        return self._finish(source_id, endpoint, stamp, classification, reason,
                            stop=stop, settle=True,
                            publish_time=response.get('publish_time'),
                            template_changed=(response.get('template_changed') is True))

    def record_observation(self, observation: Observation) -> Dict[str, Any]:
        """Append an externally-computed observation (all 8 metrics)."""
        if not isinstance(observation, Observation):
            raise TypeError('observation_required')
        record = redact(observation.to_record())
        if not self._append(record):
            # Say so instead of returning a record that never reached the disk.
            record = dict(record, audit_error='audit_write_failed')
        return record

    def observations(self) -> Tuple[Dict[str, Any], ...]:
        """Read back the append-only observation log (restart-safe).

        When a log path is configured it is the single source of truth, so a
        mid-run read cannot double-count records that are already on disk.
        """
        if self._store_path is not None:
            records = []
            if not self._store_path.exists():
                return ()
            for line in self._store_path.read_text(encoding='utf-8').splitlines():
                if not line.strip():
                    continue
                try:
                    records.append(redact(json.loads(line)))
                except (ValueError, TypeError):
                    continue
            return tuple(records)
        with self._lock:
            return tuple(redact(obs.to_record()) for obs in self._observations.values())

    # -- internals --------------------------------------------------------
    def _finish(self, source_id: Any, endpoint: Any, stamp: str,
                classification: str, reason: str, *, stop: bool = False,
                settle: bool = False,
                publish_time: Optional[str] = None,
                template_changed: bool = False) -> Dict[str, Any]:
        sid = source_id if isinstance(source_id, str) else ''
        ep = endpoint if isinstance(endpoint, str) else ''
        with self._lock:
            obs = self._observations.setdefault((sid, _endpoint_ref(ep)), Observation(
                source_id=sid, endpoint=ep, observed_at=stamp))
            obs.observed_at = stamp
            obs.request_count = self._calls.get((sid, _endpoint_ref(ep)), 0)
            if classification == SUCCESS:
                obs.success_count += 1
            else:
                obs.consecutive_failures += 1
            obs.classification = classification
            obs.publish_time = publish_time
            if template_changed:
                obs.template_changes += 1
            record = obs.to_record()
            result = {
                'source_id': sid, 'classification': classification,
                'reason': reason, 'stopped': stop,
                'request_count': obs.request_count, 'marker': MARKER,
                'observed_at': stamp,
            }
        if settle:
            # The audit record must be durable BEFORE the outcome is committed.
            # Otherwise a crash in between leaves "settled" state on disk with
            # no trace of the request that actually left, and the source could
            # be probed again on restart.
            if not self._append(record):
                with self._lock:
                    # Keep the in-flight mark (and the disk copy) so the source
                    # stays blocked; refuse everything until a restart.
                    self._state_error = 'audit_write_failed'
                result['stopped'] = False
                result['audit_error'] = 'audit_write_failed'
                return redact(result)
            # Second phase: the outcome is now auditable, so the in-flight mark
            # can go and a stop becomes durable in the same atomic write.
            with self._lock:
                if stop:
                    self._stopped.add(sid)
                self._pending.pop(sid, None)
                if not self._persist_state():
                    # Outcome is not durable; no further request may leave and
                    # the on-disk pending mark keeps the source blocked.
                    self._state_error = 'state_write_failed'
                    # The stop did not reach the disk, so do not report one.
                    result['stopped'] = False
                    result['state_error'] = 'state_write_failed'
        else:
            self._append(record)
        return redact(result)

    def _append(self, record: Dict[str, Any]) -> bool:
        """Append one observation record; True when it is durable (fsynced)."""
        if self._store_path is None:
            return True
        with self._lock:
            try:
                self._store_path.parent.mkdir(parents=True, exist_ok=True)
                with open(self._store_path, 'a', encoding='utf-8') as handle:
                    handle.write(json.dumps(redact(record), ensure_ascii=False) + '\n')
                    handle.flush()
                    os.fsync(handle.fileno())
            except OSError:
                # The request (if any) already left; crashing the caller would
                # only invite a retry. Count the loss and let the caller decide.
                self._append_failures += 1
                return False
        return True
