"""Stage seven (task 8, second rework): background service lifecycle and health status.

Hard rules:

* The service state lives in a caller-supplied ``state_dir`` (tests use a
  temporary directory). This module reads no credentials and never enables a
  network client, OpenAI or a real channel. Outbox lease recovery is delegated
  to an injected ``recover_fn``; without one nothing is recovered implicitly.
* Single instance: an exclusively created lock DIRECTORY holding an immutable
  lease stamped with a unique generation and the owner token. A second live
  start raises ``ServiceAlreadyRunning``. A dead/stale instance is recovered
  by claiming its lease (atomic rename) and then removing the now-empty
  directory -- a later owner's lease can never be moved or deleted, because a
  later owner can only create a new directory after the old one is gone.
* Fencing: neither the lease nor the state is ever overwritten in place. State
  is a sequence of immutable, generation-stamped files; a write is bound to
  the current generation and re-verified after writing, so an owner that lost
  the lock can only leave an ignored orphan -- it can never overwrite a later
  owner's lease or state. Every mutating operation re-checks ownership.
* Background mode uses an explicit, serializable handoff. ``spawn`` receives a
  plain-data credential (no callables) containing the shared token, the lock
  generation, the state location and a one-time nonce; it returns the child
  PID. The parent writes that PID into state before the child starts. The child
  adopts the parent's identity ONLY through ``ServiceController.attach``: a
  factory that validates the credential's pid/token/generation and the
  persisted lease/state, then atomically consumes the one-time nonce before
  adopting the identity. On any mismatch it fails closed and adopts nothing.
  A failed/interrupted handoff releases the lock.
* Status is READ-ONLY: the database is opened with ``mode=ro`` and no statement
  writes. Only whitelisted, typed values are emitted -- no raw rows, URLs,
  webhooks, headers, bodies or diagnostics.
* Every rate and latency has an explicit time window and denominator. An empty
  set yields ``None``/zero, never a fabricated success. Malformed or future
  timestamps are skipped or clamped, never guessed.
"""
import json
import os
import shutil
import sqlite3
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

DEFAULT_HEARTBEAT_TIMEOUT_SECONDS = 90
DEFAULT_WINDOW_SECONDS = 3600
VALID_MODES = ('foreground', 'background')
BACKLOG_STATUSES = ('PENDING', 'RETRY_WAIT', 'SENDING')
_FORBIDDEN_KEYS = frozenset((
    'webhook', 'token', 'secret', 'password', 'authorization', 'api_key',
    'cookie', 'signature', 'body', 'payload', 'raw_response', 'response_diagnostics',
    'url', 'headers', 'errmsg', 'last_error',
))


class ServiceStateError(ValueError):
    """Local lifecycle or contract error; never a network failure."""


class ServiceAlreadyRunning(ServiceStateError):
    """Another live instance holds the lock."""


def _parse_time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except (ValueError, TypeError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _age_seconds(value: Any, now: datetime) -> Optional[float]:
    """Non-negative age in seconds; None when the timestamp is unusable."""
    parsed = _parse_time(value)
    if parsed is None:
        return None
    return max(0.0, (now - parsed).total_seconds())


def _default_pid_alive(pid: Any) -> bool:
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except (OSError, ValueError):
        return False


_UNSET = object()  # sentinel: "no snapshot supplied" differs from "expected no state"


def _epoch_of(record: Any) -> int:
    """Owner epoch of a state record; malformed values are treated as epoch 0."""
    if not isinstance(record, dict):
        return 0
    value = record.get('owner_epoch', 0)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        return 0
    return value


def _percentile(values: List[float], fraction: float) -> Optional[float]:
    """Nearest-rank percentile over an already sorted non-empty list."""
    if not values:
        return None
    import math
    rank = max(1, math.ceil(fraction * len(values)))
    return round(values[rank - 1], 3)


class ServiceController:
    """Owns one service instance: lock, heartbeat, stop and recovery.

    ``clock``, ``pid_alive``, ``sleep`` and ``recover_fn`` are injected so tests
    are deterministic and perform no process control, sleeping or network I/O.
    """

    def __init__(self, *, state_dir: Any, name: str = 'gmi-service',
                 clock: Optional[Callable[[], str]] = None,
                 pid_alive: Optional[Callable[[int], bool]] = None,
                 sleep: Optional[Callable[[float], None]] = None,
                 heartbeat_timeout_seconds: int = DEFAULT_HEARTBEAT_TIMEOUT_SECONDS,
                 recover_fn: Optional[Callable[..., Any]] = None):
        self._state_dir = Path(str(state_dir))
        if not isinstance(name, str) or not name.strip() or '/' in name or '\\' in name:
            raise ServiceStateError('name_invalid')
        self._name = name
        self._clock = clock or (lambda: _iso(datetime.now(timezone.utc)))
        self._pid_alive = pid_alive or _default_pid_alive
        self._sleep = sleep or time.sleep
        if not isinstance(heartbeat_timeout_seconds, int) or isinstance(heartbeat_timeout_seconds, bool) or heartbeat_timeout_seconds < 1:
            raise ServiceStateError('heartbeat_timeout_invalid')
        self._heartbeat_timeout = heartbeat_timeout_seconds
        if recover_fn is not None and not callable(recover_fn):
            raise ServiceStateError('recover_fn_invalid')
        self._recover_fn = recover_fn
        # The token is shared with the background child (one service instance);
        # the generation is unique to ONE lock acquisition and fences writes.
        self._instance_id = os.urandom(8).hex()
        self._generation = uuid.uuid4().hex
        # Mutating ownership is fenced by the PID that actually owns the lease.
        # A parent and its background child share token/generation; this PID is
        # what makes the handoff a real transfer instead of a shared alias.
        self._local_owner_pid = os.getpid()
        # The owner epoch fences writes within ONE generation. A background
        # handoff bumps it, so a parent write already in flight cannot become
        # current after the child starts.
        self._owner_epoch = 0

    @classmethod
    def attach(cls, credential: Any, *, pid: Optional[int] = None,
               clock: Optional[Callable[[], str]] = None,
               pid_alive: Optional[Callable[[int], bool]] = None,
               sleep: Optional[Callable[[float], None]] = None,
               heartbeat_timeout_seconds: int = DEFAULT_HEARTBEAT_TIMEOUT_SECONDS,
               recover_fn: Optional[Callable[..., Any]] = None,
               _test_pid_override: bool = False) -> 'ServiceController':
        """Adopt the background parent's identity from a one-time credential.

        This is the ONLY way a fresh child controller may take over a live
        background lease. ``credential`` must be the plain-data dict that the
        parent passed to ``spawn``. The child's own PID is checked against the
        persisted state, together with the token, generation, one-time nonce
        and handoff flags. Any mismatch, missing field or replayed nonce fails
        closed: no identity is adopted and no file is written.
        """
        if not isinstance(credential, dict) or isinstance(credential, bool):
            raise ServiceStateError('credential_invalid')
        # A Windows-safe handoff carries only JSON primitives -- never a bound
        # method, callable or other non-serializable object.
        if any(not isinstance(v, (str, int, float, bool, type(None)))
               for v in credential.values()):
            raise ServiceStateError('credential_invalid')
        token = credential.get('token')
        generation = credential.get('generation')
        state_dir = credential.get('state_dir')
        name = credential.get('name')
        nonce = credential.get('nonce')
        for value in (token, generation, state_dir, name, nonce):
            if not isinstance(value, str) or not value:
                raise ServiceStateError('credential_invalid')
        if not isinstance(name, str) or '/' in name or '\\' in name:
            raise ServiceStateError('credential_invalid')
        # In production the child's owner PID is ALWAYS its real process PID;
        # an explicit pid is accepted only under an explicit test override, so
        # a forged pid cannot make another process adopt the child identity.
        if pid is None:
            child_pid = os.getpid()
        elif _test_pid_override:
            child_pid = pid
        else:
            raise ServiceStateError('pid_override_forbidden')
        if (not isinstance(child_pid, int) or isinstance(child_pid, bool)
                or child_pid <= 0):
            raise ServiceStateError('credential_invalid')
        if (not isinstance(heartbeat_timeout_seconds, int)
                or isinstance(heartbeat_timeout_seconds, bool)
                or heartbeat_timeout_seconds < 1):
            raise ServiceStateError('heartbeat_timeout_invalid')
        if recover_fn is not None and not callable(recover_fn):
            raise ServiceStateError('recover_fn_invalid')

        self = cls.__new__(cls)
        self._state_dir = Path(state_dir)
        self._name = name
        self._clock = clock or (lambda: _iso(datetime.now(timezone.utc)))
        self._pid_alive = pid_alive or _default_pid_alive
        self._sleep = sleep or time.sleep
        self._heartbeat_timeout = heartbeat_timeout_seconds
        self._recover_fn = recover_fn
        self._instance_id = token
        self._generation = generation
        self._local_owner_pid = child_pid

        lease = self._read_lock()
        state = self._read_state()
        # The child adopts the epoch created by the parent's handoff. It must
        # be a strictly newer epoch than the parent's initial one.
        epoch = state.get('owner_epoch') if state else None
        if (not isinstance(epoch, int) or isinstance(epoch, bool) or epoch < 1):
            raise ServiceStateError('handoff_invalid')
        self._owner_epoch = epoch
        valid = bool(
            lease and state
            and lease.get('token') == token
            and lease.get('generation') == generation
            and state.get('generation') == generation
            and state.get('instance_id') == token
            and state.get('pid') == child_pid
            and state.get('handoff_pending') is False
            and state.get('running') is True
            and state.get('handoff_nonce') == nonce)
        if not valid or not self._owns(state):
            raise ServiceStateError('handoff_invalid')
        if state.get('handoff_consumed') is True or not self._claim_handoff(nonce):
            raise ServiceStateError('handoff_consumed')
        consumed = dict(state)
        consumed['handoff_consumed'] = True
        self._write_state(consumed)
        return self

    # -- paths and immutable file helpers --------------------------------
    def _lock_dir(self) -> Path:
        return self._state_dir / (self._name + '.lock')

    def _unique_temp(self, suffix: str) -> Path:
        return self._state_dir / (
            '.' + self._name + '.' + self._instance_id + '.'
            + uuid.uuid4().hex + '.' + suffix)

    def _lease_filename(self, lease: Dict[str, Any]) -> str:
        return 'lease-%s-%s.json' % (lease.get('generation', ''), lease.get('token', ''))

    @staticmethod
    def _write_json_file(path: Path, value: Dict[str, Any], *, create_parent: bool = False) -> None:
        """Exclusive, durable write; never overwrites an existing object."""
        if create_parent:
            path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('x', encoding='utf-8') as handle:
            json.dump(value, handle, ensure_ascii=False, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())

    @staticmethod
    def _read_json_file(path: Any) -> Optional[Dict[str, Any]]:
        try:
            with Path(str(path)).open('r', encoding='utf-8') as handle:
                value = json.load(handle)
        except (OSError, ValueError):
            return None
        return value if isinstance(value, dict) else None

    @staticmethod
    def _unlink_quiet(path: Any) -> None:
        try:
            Path(str(path)).unlink()
        except FileNotFoundError:
            pass

    # -- lock: immutable lease inside an exclusive directory -------------
    def _read_lock_entry(self) -> Optional[Tuple[Path, Dict[str, Any]]]:
        """Find the current lease (path, record) in the lock directory."""
        try:
            entries = sorted(self._lock_dir().iterdir())
        except (OSError, ValueError):
            return None
        best = None
        for path in entries:
            if not (path.name.startswith('lease-') and path.name.endswith('.json')):
                continue
            data = self._read_json_file(path)
            if data is None:
                continue
            key = (str(data.get('generation', '')), path.name)
            if best is None or key > best[0]:
                best = (key, path, data)
        return (best[1], best[2]) if best else None

    def _read_lock(self) -> Optional[Dict[str, Any]]:
        entry = self._read_lock_entry()
        return entry[1] if entry else None

    def _leases_equal(self, left: Optional[Dict[str, Any]], right: Optional[Dict[str, Any]]) -> bool:
        if not isinstance(left, dict) or not isinstance(right, dict):
            return False
        return all(left.get(key) == right.get(key)
                   for key in ('token', 'generation', 'pid', 'created_at'))

    def _create_lock(self, lease: Dict[str, Any]) -> bool:
        """Atomically create the lock directory with one immutable lease."""
        lock_dir = self._lock_dir()
        lock_dir.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._unique_temp('lockdir')
        temporary.mkdir()
        try:
            self._write_json_file(temporary / self._lease_filename(lease), lease)
            try:
                os.rename(str(temporary), str(lock_dir))
            except (FileExistsError, OSError):
                shutil.rmtree(str(temporary), ignore_errors=True)
                return False
        except Exception:
            shutil.rmtree(str(temporary), ignore_errors=True)
            raise
        return True

    def _clear_stale_lock(self, expected: Optional[Dict[str, Any]], *,
                          owner_epoch: Optional[int] = None,
                          owner_pid: Optional[int] = None,
                          expected_state: Any = _UNSET,
                          now: Optional[str] = None) -> bool:
        """Claim a lease and remove only that generation's directory.

        The lease is renamed to a private claim before the directory is
        removed. A later owner can only create a new directory after the old
        one is gone, so this routine can never move or delete a later lease.

        After the claim is secured but before removal, the claimed lease's
        generation is re-read from its state files to re-check the deleter's
        entitlement. Every clear-lock path uses one of two guards:

        * release supplies ``owner_epoch``/``owner_pid``: a handoff that landed
          between the ownership check and the claim bumped the epoch, so a stale
          owner restores the claim and never deletes the new owner's directory;
        * stale recovery supplies ``expected_state`` (the snapshot it judged
          stale, or ``None`` when it judged the bare lease because no state file
          existed yet): if the owner wrote a newer heartbeat, or a child handoff
          completed, the current state no longer equals the judged snapshot (or
          is no longer stale), so the recoverer restores the claim and returns
          ``lock_changed`` instead of deleting a live owner's directory. An
          explicit ``None`` therefore means "no state may appear": any state
          written before the removal voids the judgment the same way.
        """
        lock_dir = self._lock_dir()
        if lock_dir.exists() and not lock_dir.is_dir():
            # Legacy empty lock file (e1ac103): no owner, safe to remove.
            self._unlink_quiet(lock_dir)
            return expected is None
        entry = self._read_lock_entry()
        if entry is None:
            return False
        path, data = entry
        if expected is not None and not self._leases_equal(data, expected):
            return False
        claim = self._unique_temp('lease.claim')
        try:
            os.rename(str(path), str(claim))
        except FileNotFoundError:
            return False  # another recoverer already claimed it
        claimed = self._read_json_file(claim)
        if expected is not None and not self._leases_equal(claimed, expected):
            try:
                os.rename(str(claim), str(path))
            except OSError:
                pass  # keep the claim as an orphan; never touch a newer lease
            return False
        # The lease is now a private claim, so _read_state() would return None.
        # Read the claimed lease's generation state directly to re-check the
        # deleter's entitlement before deleting the directory.
        generation = claimed.get('generation') if isinstance(claimed, dict) else None
        candidates = self._state_files(str(generation)) if generation is not None else []
        current = max(candidates, key=lambda item: (
            _epoch_of(item[2]), item[0], item[1]))[2] if candidates else None
        if expected_state is not _UNSET:
            if expected_state is None:
                # The judgment rested on the bare lease: any state appearing
                # now means an owner (typically a starting or handoff child)
                # took over after that judgment.
                stale_judgment_changed = current is not None
            else:
                stale_judgment_changed = (current != expected_state
                                          or not self._is_stale(current, now))
        else:
            stale_judgment_changed = False
        epoch_changed = (owner_epoch is not None and (
            current is None or _epoch_of(current) != owner_epoch
            or (owner_pid is not None and current.get('pid') != owner_pid)))
        if stale_judgment_changed or epoch_changed:
            try:
                os.rename(str(claim), str(path))
            except OSError:
                pass  # keep the claim as an orphan; never touch a newer lease
            return False
        try:
            for child in list(lock_dir.iterdir()):
                try:
                    child.unlink()
                except OSError:
                    pass
            os.rmdir(str(lock_dir))
        except OSError:
            try:
                os.rename(str(claim), str(path))
            except OSError:
                pass
            return False
        self._unlink_quiet(claim)
        return True

    def _release_lock(self) -> bool:
        """Compare-and-delete: only release a lease we locally own."""
        lease = self._read_lock()
        state = self._read_state()
        if (lease is None or lease.get('token') != self._instance_id
                or lease.get('generation') != self._generation
                or state is None or state.get('pid') != self._local_owner_pid
                or _epoch_of(state) != self._owner_epoch):
            return False
        return self._clear_stale_lock(
            lease, owner_epoch=self._owner_epoch,
            owner_pid=self._local_owner_pid)

    def _claim_handoff(self, nonce: Any) -> bool:
        """Atomically consume a one-time handoff nonce.

        The exclusive-create marker lives inside the lock directory, so a
        replayed credential can never adopt the identity twice; a clean stop
        removes it together with the lease. No parent directory is created.
        """
        if not isinstance(nonce, str) or not nonce:
            return False
        marker = self._lock_dir() / ('handoff-consumed-' + nonce)
        try:
            with marker.open('x', encoding='utf-8') as handle:
                handle.write(nonce)
                handle.flush()
                os.fsync(handle.fileno())
        except (FileExistsError, OSError):
            return False
        return True

    # -- state: immutable, generation-scoped files -----------------------
    def _state_files(self, generation: Optional[str] = None):
        files = []
        try:
            entries = list(self._lock_dir().iterdir())
        except OSError:
            return files
        for path in entries:
            if not (path.name.startswith('state-') and path.name.endswith('.json')):
                continue
            data = self._read_json_file(path)
            if data is None:
                continue
            if generation is not None and data.get('generation') != generation:
                continue
            files.append((int(data.get('_seq', 0)), path.name, data))
        return files

    def _read_state(self) -> Optional[Dict[str, Any]]:
        lease = self._read_lock()
        if lease is None:
            return None
        candidates = self._state_files(str(lease.get('generation', '')))
        if not candidates:
            return None
        return max(candidates, key=lambda item: (
            _epoch_of(item[2]), item[0], item[1]))[2]

    def _write_state(self, state: Dict[str, Any], *, owner_epoch: Optional[int] = None) -> None:
        """Write an immutable state object fenced by generation/PID/owner epoch.

        Owner epoch orders ownership within ONE generation: a handoff bumps it.
        The current state must belong to this controller's PID and epoch before
        the write, and the just-written epoch must still be current afterwards.
        A late parent write whose epoch was superseded by a handoff therefore
        fails (or, at worst, becomes an ignored orphan of an older epoch).
        """
        epoch = self._owner_epoch if owner_epoch is None else owner_epoch
        lease = self._read_lock()
        if (lease is None or lease.get('token') != self._instance_id
                or lease.get('generation') != self._generation):
            raise ServiceStateError('generation_changed')
        current = self._read_state()
        if current is not None and (
                current.get('pid') != self._local_owner_pid
                or _epoch_of(current) != self._owner_epoch):
            raise ServiceStateError('owner_pid_changed')
        seq = max([item[0] for item in self._state_files(self._generation)
                   if _epoch_of(item[2]) == epoch], default=-1) + 1
        payload = dict(state)
        payload['generation'] = self._generation
        payload['owner_epoch'] = epoch
        payload['_seq'] = seq
        filename = 'state-%s-%012d-%s.json' % (self._generation, seq, uuid.uuid4().hex)
        # No parent creation: a stale owner must never recreate a removed lock.
        self._write_json_file(self._lock_dir() / filename, payload)
        after = self._read_lock()
        if (after is None or after.get('token') != self._instance_id
                or after.get('generation') != self._generation):
            raise ServiceStateError('generation_changed')
        after_state = self._read_state()
        if after_state is None or _epoch_of(after_state) != epoch:
            raise ServiceStateError('owner_epoch_changed')

    def _owns(self, state: Optional[Dict[str, Any]] = None) -> bool:
        lease = self._read_lock()
        if (lease is None or lease.get('token') != self._instance_id
                or lease.get('generation') != self._generation):
            return False
        if state is None:
            state = self._read_state()
        return bool(state and state.get('generation') == self._generation
                    and state.get('instance_id') == self._instance_id
                    and state.get('pid') == self._local_owner_pid
                    and _epoch_of(state) == self._owner_epoch)

    def _now(self, now: Optional[str] = None) -> str:
        return now if now is not None else self._clock()

    def _is_stale(self, record: Any, now: Optional[str] = None) -> bool:
        """Stale when the PID is gone, or no heartbeat within the timeout.

        A lease that exists but has no heartbeat yet (a ``start()`` still in
        flight) is aged from its ``created_at`` instead, so a live starter keeps
        a full startup grace period rather than being judged stale the instant
        the lease appears. A dead PID is still stale immediately.
        """
        if not isinstance(record, dict) or not record:
            return True
        if not self._pid_alive(record.get('pid')):
            return True
        reference = record.get('heartbeat_at')
        if reference is None:
            reference = record.get('created_at')
        age = _age_seconds(reference,
                           _parse_time(self._now(now)) or datetime.now(timezone.utc))
        return age is None or age > self._heartbeat_timeout

    def _acquire_lock(self, *, now: Optional[str] = None) -> bool:
        """Acquire the lease; return True iff a stale lease was recovered."""
        stamp = self._now(now)
        lease = {
            'instance_id': self._instance_id,
            'token': self._instance_id,
            'generation': self._generation,
            'pid': os.getpid(),
            'created_at': stamp,
        }
        if self._create_lock(lease):
            return False
        entry = self._read_lock_entry()
        if entry is None:
            raise ServiceAlreadyRunning('service_already_running') from None
        current = entry[1]
        state = self._read_state()
        record = state or current
        if not self._is_stale(record, stamp):
            raise ServiceAlreadyRunning('service_already_running') from None
        if not self._clear_stale_lock(current, expected_state=state, now=stamp):
            raise ServiceAlreadyRunning('service_already_running') from None
        if not self._create_lock(lease):
            raise ServiceAlreadyRunning('service_already_running') from None
        return True

    # -- lifecycle --------------------------------------------------------
    def start(self, mode: str = 'foreground', *, spawn: Optional[Callable[[Dict[str, Any]], Any]] = None,
              now: Optional[str] = None) -> Dict[str, Any]:
        """Acquire the single-instance lease and record a fresh instance."""
        if mode not in VALID_MODES:
            raise ServiceStateError('mode_invalid')
        if mode == 'background' and not callable(spawn):
            raise ServiceStateError('spawn_required')
        stamp = self._now(now)
        stale = self._acquire_lock(now=stamp)
        state = {
            'instance_id': self._instance_id,
            'pid': os.getpid(),
            'mode': mode,
            'started_at': stamp,
            'heartbeat_at': stamp,
            'heartbeat_count': 0,
            'stop_requested': False,
            'stop_requested_at': None,
            'stopped_at': None,
            'running': True,
            'recovered_stale': stale,
            'lease_recovery_count': 0,
            'handoff_pending': mode == 'background',
            'handoff_completed_at': None,
        }
        self._write_state(state)
        if stale:
            self.recover_leases(now=stamp, reason='stale_instance')
        if mode == 'background':
            self._handoff_background(spawn, stamp)
        return self.status()

    def _parse_handoff(self, result: Any) -> Optional[tuple]:
        if not isinstance(result, dict) or isinstance(result, bool):
            return None
        pid = result.get('pid')
        token = result.get('token')
        if (not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0
                or not isinstance(token, str) or token != self._instance_id):
            return None
        return pid, token

    def _rollback_start(self, stamp: str) -> None:
        state = self._read_state() or {}
        state.update({
            'running': False,
            'stopped_at': stamp,
            'handoff_pending': True,
            'handoff_completed_at': None,
            'heartbeat_at': None,
        })
        if self._owns(state):
            self._write_state(state)
        self._release_lock()

    def _handoff_background(self, spawn: Callable[[Dict[str, Any]], Any], stamp: str) -> None:
        """Move ownership to the child PID in state before the child may run.

        The credential handed to ``spawn`` is plain serializable data only:
        no bound methods, no callables. The child later adopts the identity
        via ``attach`` using the same credential plus its own PID.
        """
        nonce = uuid.uuid4().hex
        credential = {
            'token': self._instance_id,
            'generation': self._generation,
            'state_dir': str(self._state_dir),
            'name': self._name,
            'nonce': nonce,
        }
        try:
            result = spawn(credential)
        except Exception:
            self._rollback_start(stamp)
            raise ServiceStateError('handoff_failed') from None
        parsed = self._parse_handoff(result)
        if parsed is None:
            self._rollback_start(stamp)
            raise ServiceStateError('handoff_invalid')
        child_pid, _ = parsed
        self._write_handoff_state(child_pid, stamp, nonce)

    def _write_handoff_state(self, child_pid: int, stamp: str, nonce: str) -> int:
        """Atomically publish a NEW owner epoch for the child.

        The write is fenced like any other state write, but its epoch is one
        greater than the current one. Once it lands, the parent's epoch is no
        longer current, so any in-flight parent write is rejected by the
        post-write epoch check.
        """
        state = self._read_state()
        if not self._owns(state):
            raise ServiceStateError('not_owner')
        new_epoch = _epoch_of(state) + 1
        state['pid'] = child_pid
        state['handoff_pending'] = False
        state['handoff_completed_at'] = stamp
        state['heartbeat_at'] = stamp
        state['handoff_nonce'] = nonce
        state['handoff_consumed'] = False
        state['owner_epoch'] = new_epoch
        self._write_state(state, owner_epoch=new_epoch)
        return new_epoch

    def verify_handoff(self, pid: Any, token: Any) -> bool:
        """Child start gate: validates only persisted lease/state + handed token."""
        lease = self._read_lock()
        state = self._read_state()
        return bool(
            isinstance(token, str) and token
            and isinstance(pid, int) and not isinstance(pid, bool) and pid > 0
            and lease and lease.get('token') == token
            and state and state.get('generation') == lease.get('generation')
            and state.get('instance_id') == token and state.get('pid') == pid
            and state.get('handoff_pending') is False
            and state.get('running') is True)

    def heartbeat(self, *, now: Optional[str] = None) -> Dict[str, Any]:
        """Refresh this generation's heartbeat; denied after a stop request."""
        state = self._read_state()
        if not self._owns(state):
            raise ServiceStateError('not_owner')
        if state.get('stop_requested') or not state.get('running'):
            raise ServiceStateError('stop_requested')
        stamp = self._now(now)
        state['heartbeat_at'] = stamp
        state['heartbeat_count'] = int(state.get('heartbeat_count', 0)) + 1
        self._write_state(state)
        return dict(state)

    def request_stop(self, *, now: Optional[str] = None) -> Dict[str, Any]:
        """Idempotent graceful-stop request; no lease is released here."""
        state = self._read_state()
        if state is None:
            return {'stopped': True, 'already_stopped': True, 'stop_requested_at': None}
        if state.get('stop_requested'):
            return {'stopped': False, 'already_stopped': True,
                    'stop_requested_at': state.get('stop_requested_at')}
        if not self._owns(state):
            raise ServiceStateError('not_owner')
        stamp = self._now(now)
        state['stop_requested'] = True
        state['stop_requested_at'] = stamp
        self._write_state(state)
        return {'stopped': True, 'already_stopped': False, 'stop_requested_at': stamp}

    def finish_stop(self, *, now: Optional[str] = None) -> Dict[str, Any]:
        """Release the lease; idempotent when already stopped, denied on lost owner."""
        state = self._read_state()
        if state is None:
            return {'stopped': True, 'already_stopped': True}
        if not self._owns(state):
            raise ServiceStateError('not_owner')
        if state.get('running') is False and state.get('stopped_at'):
            return {'stopped': True, 'already_stopped': True}
        stamp = self._now(now)
        state['running'] = False
        state['stopped_at'] = stamp
        self._write_state(state)
        self._release_lock()
        return {'stopped': True, 'already_stopped': False}

    def recover_stale(self, *, now: Optional[str] = None) -> Dict[str, Any]:
        """Recover a dead/stale instance via a generation-scoped claim."""
        stamp = self._now(now)
        lease = self._read_lock()
        state = self._read_state()
        record = state or lease
        if record is None:
            return {'recovered': False, 'reason': 'no_state'}
        if not self._is_stale(record, stamp):
            return {'recovered': False,
                    'reason': 'fresh' if self._owns(state) else 'live_other'}
        if not self._clear_stale_lock(lease, expected_state=state, now=stamp):
            return {'recovered': False, 'reason': 'lock_changed'}
        leases = self.recover_leases(now=stamp, reason='stale_heartbeat')
        return {'recovered': True, 'reason': 'stale', 'leases': leases}

    def recover_leases(self, *, now: Optional[str] = None, reason: str = 'manual') -> Dict[str, Any]:
        """Delegate expired-lease recovery to the injected Fake-only callback."""
        if self._recover_fn is None:
            return {'recovered': 0, 'reason': reason, 'skipped': 'no_recover_fn'}
        result = self._recover_fn(now=self._now(now), reason=reason)
        count = result.get('recovered') if isinstance(result, dict) else None
        if not isinstance(count, int) or isinstance(count, bool) or count < 0:
            count = 0
        state = self._read_state()
        if self._owns(state):
            state['lease_recovery_count'] = int(state.get('lease_recovery_count', 0)) + 1
            self._write_state(state)
        return {'recovered': count, 'reason': reason}

    def run_forever(self, *, should_stop: Optional[Callable[[], bool]] = None,
                    tick_seconds: float = 1.0, max_ticks: Optional[int] = None,
                    now: Optional[str] = None) -> Dict[str, Any]:
        """Foreground loop: heartbeat each tick, stop on request or callback."""
        if max_ticks is not None and (not isinstance(max_ticks, int) or isinstance(max_ticks, bool) or max_ticks < 0):
            raise ServiceStateError('max_ticks_invalid')
        ticks = 0
        while True:
            state = self._read_state()
            if state is None or not self._owns(state) or state.get('stop_requested') or not state.get('running'):
                break
            if should_stop is not None and should_stop():
                break
            self.heartbeat(now=now)
            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                break
            self._sleep(tick_seconds)
        return {'ticks': ticks, 'running': False}

    # -- read-only status -------------------------------------------------
    def status(self) -> Dict[str, Any]:
        """Read-only snapshot of this instance's persisted state."""
        state = self._read_state() or {}
        lease = self._read_lock()
        lock_dir = self._lock_dir()
        same_generation = bool(lease and state.get('generation') == lease.get('generation'))
        return {
            'instance_id': str(state.get('instance_id', ''))[:40],
            'running': bool(state.get('running') and lock_dir.is_dir() and same_generation),
            'mode': state.get('mode') if state.get('mode') in VALID_MODES else None,
            'heartbeat_at': state.get('heartbeat_at') if _parse_time(state.get('heartbeat_at')) else None,
            'started_at': state.get('started_at') if _parse_time(state.get('started_at')) else None,
            'stop_requested': bool(state.get('stop_requested')),
            'owns_lock': bool(lease and lease.get('token') == self._instance_id
                              and lease.get('generation') == self._generation
                              and state.get('pid') == self._local_owner_pid),
            'handoff_complete': bool(state.get('handoff_pending') is False
                                     and state.get('running') is True),
        }


def _readonly_connection(db_path: Any):
    path = Path(str(db_path))
    if not path.exists():
        return None
    return sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)


def _table_names(connection) -> set:
    return {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def build_health_status(db_path: Any, *, now: Optional[str] = None,
                        window_seconds: int = DEFAULT_WINDOW_SECONDS,
                        service_state: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Read-only, redacted health summary with explicit windows and denominators."""
    moment = _parse_time(now) if now is not None else datetime.now(timezone.utc)
    if moment is None:
        raise ServiceStateError('now_invalid')
    if not isinstance(window_seconds, int) or isinstance(window_seconds, bool) or window_seconds < 1:
        raise ServiceStateError('window_invalid')
    window_start = moment - timedelta(seconds=window_seconds)

    result: Dict[str, Any] = {
        'generated_at': _iso(moment),
        'window_seconds': window_seconds,
        'window_start': _iso(window_start),
        'service': {
            'running': bool(service_state.get('running')) if service_state else False,
            'mode': service_state.get('mode') if service_state and service_state.get('mode') in VALID_MODES else None,
            'heartbeat_age_seconds': _age_seconds(service_state.get('heartbeat_at'), moment) if service_state else None,
        },
        'sources': {},
        'outbox': {
            'backlog': 0,
            'oldest_pending_age_seconds': None,
            'attempts_in_window': 0,
            'denominator': 0,
            'successes_in_window': 0,
            'success_rate': None,
            'latency': {'samples': 0, 'p50_seconds': None, 'p95_seconds': None},
        },
    }

    connection = _readonly_connection(db_path)
    if connection is None:
        return redact_status(result)
    try:
        tables = _table_names(connection)
        if 'source_state' in tables:
            for row in connection.execute('''SELECT source_code, last_success_at, next_attempt_at,
                    consecutive_failures, in_progress, last_error FROM source_state'''):
                code = str(row[0])[:80]
                failures = row[3] if isinstance(row[3], int) and not isinstance(row[3], bool) and row[3] >= 0 else 0
                in_progress = bool(row[4])
                has_error = bool(row[5])
                if has_error:
                    health = 'unavailable'
                elif in_progress:
                    health = 'collecting'
                elif failures:
                    health = 'retry_wait'
                elif _parse_time(row[1]):
                    health = 'ok'
                else:
                    health = 'not_yet_checked'
                result['sources'][code] = {
                    'health': health,
                    'last_success_at': row[1] if _parse_time(row[1]) else None,
                    'next_request_at': row[2] if _parse_time(row[2]) else None,
                    'consecutive_failures': failures,
                    'has_last_error': has_error,
                }
        if 'realtime_outbox' in tables:
            placeholders = ','.join('?' for _ in BACKLOG_STATUSES)
            result['outbox']['backlog'] = int(connection.execute(
                'SELECT COUNT(*) FROM realtime_outbox WHERE status IN (' + placeholders + ')',
                BACKLOG_STATUSES).fetchone()[0])
            oldest = None
            for (created,) in connection.execute(
                    'SELECT created_at FROM realtime_outbox WHERE status IN (' + placeholders + ')',
                    BACKLOG_STATUSES):
                parsed = _parse_time(created)
                if parsed is None:
                    continue
                if oldest is None or parsed < oldest:
                    oldest = parsed
            if oldest is not None:
                result['outbox']['oldest_pending_age_seconds'] = round(
                    max(0.0, (moment - oldest).total_seconds()), 3)
        if 'realtime_delivery_attempts' in tables:
            samples: List[float] = []
            denominator = 0
            successes = 0
            for started_text, completed_text, outcome in connection.execute(
                    'SELECT started_at, completed_at, outcome FROM realtime_delivery_attempts'):
                started = _parse_time(started_text)
                if started is None or started < window_start or started > moment:
                    continue
                denominator += 1
                if outcome == 'SUCCESS':
                    successes += 1
                completed = _parse_time(completed_text)
                if completed is not None:
                    samples.append(max(0.0, (completed - started).total_seconds()))
            samples.sort()
            result['outbox'].update({
                'attempts_in_window': denominator,
                'denominator': denominator,
                'successes_in_window': successes,
                'success_rate': round(successes / denominator, 6) if denominator else None,
                'latency': {
                    'samples': len(samples),
                    'p50_seconds': _percentile(samples, 0.50),
                    'p95_seconds': _percentile(samples, 0.95),
                },
            })
    finally:
        connection.close()
    return redact_status(result)


def redact_status(status: Dict[str, Any]) -> Dict[str, Any]:
    """Defense-in-depth: drop forbidden keys and mask secret-like strings."""
    if not isinstance(status, dict):
        raise ServiceStateError('status_invalid')
    cleaned: Dict[str, Any] = {}
    for key, value in status.items():
        if str(key).lower() in _FORBIDDEN_KEYS:
            continue
        if isinstance(value, dict):
            cleaned[key] = redact_status(value)
        elif isinstance(value, list):
            cleaned[key] = [redact_status(item) if isinstance(item, dict) else _mask(item)
                            for item in value]
        else:
            cleaned[key] = _mask(value)
    return cleaned


def _mask(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    lowered = value.lower()
    if '://' in lowered or 'qyapi.weixin.qq.com' in lowered:
        return '[REDACTED_URL]'
    return value
