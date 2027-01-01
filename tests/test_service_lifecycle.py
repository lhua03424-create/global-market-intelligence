"""TEST ONLY: stage seven task 8 (second rework) service lifecycle and health status.

All lifecycle effects are in a temporary directory; clocks, process liveness,
sleeping and outbox recovery are injected. Health reads use temporary SQLite
databases opened read-only. No network, no OpenAI, no real channel is involved.
"""
import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import threading
import unittest
import uuid
from pathlib import Path
from unittest import mock

from market_intelligence import service_lifecycle as sl

NOW = '2026-12-08T12:00:00+00:00'
LATER = '2026-12-08T12:01:00+00:00'
OLD = '2026-12-08T10:00:00+00:00'
# Beyond the default 90s startup grace, so a heartbeat-less lease is stale.
STALE = '2026-12-08T12:30:00+00:00'
WEBHOOK = 'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=FAKE-TEST-KEY'
CHILD_PID = 7777


def _child_spawn(handoff):
    """Fake child: hands back its pid and the shared instance token."""
    return {'pid': CHILD_PID, 'token': handoff['token']}


CHILD_CLOCK = '2026-12-08T12:05:00+00:00'


def _alive_any(pid):
    """Picklable liveness predicate for the cross-process child test."""
    return True


def _child_clock():
    """Picklable fixed clock for the cross-process child test."""
    return CHILD_CLOCK


def _child_attach_worker(credential, ready, queue):
    """Real child: announce pid, wait for parent handoff, attach, run, stop."""
    try:
        queue.put(('pid', os.getpid()))
        if not ready.wait(timeout=20):
            queue.put(('error', 'ready_timeout', ''))
            return
        # Production child: no explicit pid -- attach uses its real os.getpid().
        child = sl.ServiceController.attach(
            credential, clock=_child_clock, pid_alive=_alive_any)
        beat = child.heartbeat(now=CHILD_CLOCK)
        child.request_stop(now=CHILD_CLOCK)
        stopped = child.finish_stop(now=CHILD_CLOCK)
        queue.put(('ok', beat['heartbeat_count'], stopped['stopped']))
    except Exception as exc:
        queue.put((type(exc).__name__, str(exc), ''))


def _process_start_once(state_dir, barrier, result_queue):
    """Top-level target for the dual-process mutual-exclusion test."""
    controller = sl.ServiceController(
        state_dir=state_dir, name='svc', clock=lambda: NOW,
        pid_alive=lambda pid: True)
    barrier.wait(timeout=15)
    try:
        controller.start(now=NOW)
        result_queue.put(('ok', controller._instance_id))
    except Exception as exc:
        result_queue.put((type(exc).__name__, ''))


class ServiceLifecycleTests(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.clock_values = iter([NOW, LATER, '2026-12-08T12:02:00+00:00',
                                  '2026-12-08T12:03:00+00:00'])
        self.sleep_calls = []
        self.recover = mock.Mock(return_value={'recovered': 2})
        self.controller = self.make_controller()

    def make_controller(self, **overrides):
        values = dict(
            state_dir=self.dir, name='svc', clock=lambda: next(self.clock_values),
            pid_alive=lambda pid: pid in (4242, os.getpid()),
            sleep=self.sleep_calls.append,
            recover_fn=self.recover,
        )
        values.update(overrides)
        return sl.ServiceController(**values)

    def lock_dir(self):
        return self.dir / 'svc.lock'

    def force_lock(self, lease, state=None):
        """Replace the lock directory with one immutable lease/state generation."""
        lock_dir = self.lock_dir()
        if lock_dir.is_dir():
            shutil.rmtree(lock_dir)
        elif lock_dir.exists():
            lock_dir.unlink()
        lock_dir.mkdir()
        generation = lease['generation']
        token = lease['token']
        (lock_dir / ('lease-%s-%s.json' % (generation, token))).write_text(
            json.dumps(lease, sort_keys=True), encoding='utf-8')
        if state is not None:
            payload = dict(state)
            payload['generation'] = generation
            payload['_seq'] = 0
            (lock_dir / ('state-%s-000000000000-%s.json'
                         % (generation, uuid.uuid4().hex))).write_text(
                json.dumps(payload, sort_keys=True), encoding='utf-8')

    def write_state(self, **values):
        generation = 'old-gen'
        lease = {
            'instance_id': 'old-instance', 'token': 'old-instance',
            'generation': generation, 'pid': 4242, 'created_at': NOW,
        }
        state = {
            'instance_id': 'old-instance', 'pid': 4242, 'mode': 'foreground',
            'started_at': NOW, 'heartbeat_at': NOW, 'heartbeat_count': 0,
            'stop_requested': False, 'stop_requested_at': None,
            'stopped_at': None, 'running': True,
            'recovered_stale': False, 'lease_recovery_count': 0,
            'handoff_pending': False, 'handoff_completed_at': None,
        }
        state.update(values)
        lease['pid'] = state['pid']
        self.force_lock(lease, state)
        return state

    def read_lock(self):
        entry = self.controller._read_lock_entry()
        return entry[1] if entry else None

    def read_state(self):
        lease = self.read_lock()
        if lease is None:
            return None
        candidates = []
        for path in self.lock_dir().glob('state-*.json'):
            data = json.loads(path.read_text(encoding='utf-8'))
            if data.get('generation') == lease.get('generation'):
                epoch = data.get('owner_epoch', 0)
                if not isinstance(epoch, int) or isinstance(epoch, bool) or epoch < 0:
                    epoch = 0
                candidates.append((epoch, data.get('_seq', 0), path.name, data))
        return max(candidates, key=lambda item: (item[0], item[1], item[2]))[3] if candidates else None

    def state_hash(self):
        blob = ''
        for path in sorted(self.lock_dir().glob('state-*.json')):
            blob += path.read_text(encoding='utf-8')
        return hashlib.sha256(blob.encode('utf-8')).hexdigest()

    # -- original 16 lifecycle tests ------------------------------------
    def test_start_records_foreground_instance(self):
        result = self.controller.start()
        self.assertTrue(result['running'])
        self.assertEqual(result['mode'], 'foreground')
        self.assertTrue(self.lock_dir().is_dir())
        self.assertEqual(self.recover.call_count, 0)

    def test_double_start_mutual_exclusion(self):
        self.controller.start(now=NOW)
        with self.assertRaises(sl.ServiceAlreadyRunning):
            self.controller.start(now=LATER)
        with self.assertRaises(sl.ServiceAlreadyRunning):
            self.make_controller().start(now=LATER)

    def test_background_start_requires_spawn_callback(self):
        with self.assertRaises(sl.ServiceStateError) as caught:
            self.controller.start('background')
        self.assertEqual(str(caught.exception), 'spawn_required')
        spawn = mock.Mock(side_effect=_child_spawn)
        result = self.make_controller(pid_alive=lambda pid: True).start(
            'background', spawn=spawn)
        self.assertEqual(result['mode'], 'background')
        self.assertTrue(result['handoff_complete'])
        spawn.assert_called_once()

    def test_start_recovers_stale_dead_pid(self):
        self.write_state(pid=9999, heartbeat_at='2026-12-08T11:00:00+00:00')
        result = self.make_controller().start()
        self.assertTrue(result['running'])
        self.recover.assert_called_once()
        self.assertEqual(self.recover.call_args.kwargs['reason'], 'stale_instance')

    def test_start_recovers_stale_heartbeat(self):
        self.write_state(pid=4242, heartbeat_at='2026-12-08T11:00:00+00:00')
        result = self.make_controller().start()
        self.assertTrue(result['running'])
        self.assertEqual(self.recover.call_count, 1)

    def test_heartbeat_updates_timestamp_and_count(self):
        self.controller.start()
        first = self.controller.heartbeat()
        self.assertEqual(first['heartbeat_at'], LATER)
        self.assertEqual(first['heartbeat_count'], 1)
        second = self.controller.heartbeat()
        self.assertEqual(second['heartbeat_count'], 2)

    def test_heartbeat_denied_after_stop_request(self):
        self.controller.start()
        self.controller.request_stop()
        with self.assertRaises(sl.ServiceStateError) as caught:
            self.controller.heartbeat()
        self.assertEqual(str(caught.exception), 'stop_requested')

    def test_request_stop_is_idempotent(self):
        self.controller.start()
        first = self.controller.request_stop()
        second = self.controller.request_stop()
        self.assertTrue(first['stopped'])
        self.assertFalse(second['stopped'])
        self.assertTrue(second['already_stopped'])

    def test_finish_stop_releases_lock_and_is_idempotent(self):
        self.controller.start()
        self.controller.request_stop()
        first = self.controller.finish_stop()
        second = self.controller.finish_stop()
        self.assertTrue(first['stopped'])
        self.assertTrue(second['already_stopped'])
        self.assertFalse(self.lock_dir().exists())
        self.make_controller().start()  # lease is reusable after a clean stop

    def test_run_forever_heartbeats_until_callback_stops(self):
        self.controller.start()
        gate = iter([False, False, False, True])
        summary = self.controller.run_forever(should_stop=lambda: next(gate),
                                              tick_seconds=0.01, max_ticks=9)
        self.assertEqual(summary['ticks'], 3)
        self.assertEqual(len(self.sleep_calls), 3)
        self.assertEqual(self.read_state()['heartbeat_count'], 3)

    def test_run_forever_stops_on_request(self):
        self.controller.start()
        self.controller.request_stop()
        summary = self.controller.run_forever(max_ticks=5)
        self.assertEqual(summary['ticks'], 0)

    def test_recover_stale_dead_process(self):
        self.write_state(pid=9999, heartbeat_at=NOW)
        controller = self.make_controller()
        result = controller.recover_stale()
        self.assertTrue(result['recovered'])
        self.assertEqual(result['reason'], 'stale')
        self.assertFalse(self.lock_dir().exists())
        self.recover.assert_called_once()
        self.assertEqual(self.recover.call_args.kwargs['reason'], 'stale_heartbeat')

    def test_recover_stale_live_other_is_noop(self):
        self.write_state(pid=4242, heartbeat_at=NOW)
        result = self.make_controller().recover_stale()
        self.assertFalse(result['recovered'])
        self.assertEqual(result['reason'], 'live_other')
        self.recover.assert_not_called()
        self.assertTrue(self.lock_dir().exists())

    def test_recover_leases_uses_injected_callback_only(self):
        self.controller.start()
        result = self.controller.recover_leases(now=NOW)
        self.assertEqual(result['recovered'], 2)
        self.recover.assert_called_once()
        self.recover.assert_called_with(now=NOW, reason='manual')
        self.assertEqual(self.read_state()['lease_recovery_count'], 1)
        without = self.make_controller(recover_fn=None)
        self.assertEqual(without.recover_leases()['skipped'], 'no_recover_fn')

    def test_status_is_read_only(self):
        self.controller.start()
        before = self.state_hash()
        mtime = self.lock_dir().stat().st_mtime_ns
        for _ in range(3):
            self.controller.status()
        self.assertEqual(self.state_hash(), before)
        self.assertEqual(self.lock_dir().stat().st_mtime_ns, mtime)

    def test_status_has_no_state_dir_or_pid(self):
        self.controller.start()
        status = self.controller.status()
        blob = json.dumps(status, ensure_ascii=False)
        self.assertNotIn(str(self.dir), blob)
        self.assertNotIn('"pid"', blob)
        self.assertNotIn(WEBHOOK, blob)

    # -- rework-1: lock ownership / compare-and-delete -------------------
    def test_lock_carries_owner_and_leaves_no_temporary_files(self):
        controller = self.make_controller(clock=lambda: NOW)
        controller.start(now=NOW)
        lease = self.read_lock()
        self.assertEqual(lease['instance_id'], controller._instance_id)
        self.assertEqual(lease['token'], controller._instance_id)
        self.assertEqual(lease['generation'], controller._generation)
        self.assertEqual(lease['pid'], os.getpid())
        controller.heartbeat(now=LATER)
        leftovers = [p.name for p in self.dir.iterdir()
                     if '.tmp' in p.name or '.claim' in p.name or 'lockdir' in p.name]
        self.assertEqual(leftovers, [])

    def test_release_lock_is_compare_and_delete(self):
        owner = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        owner.start(now=NOW)
        # A newer owner installs a different lease generation.
        self.force_lock({'instance_id': 'new-owner', 'token': 'new-owner',
                         'generation': 'new-gen', 'pid': os.getpid(),
                         'created_at': NOW},
                        {'instance_id': 'new-owner', 'pid': os.getpid(),
                         'mode': 'foreground', 'started_at': NOW,
                         'heartbeat_at': NOW, 'heartbeat_count': 0,
                         'stop_requested': False, 'stop_requested_at': None,
                         'stopped_at': None, 'running': True,
                         'recovered_stale': False, 'lease_recovery_count': 0,
                         'handoff_pending': False, 'handoff_completed_at': None})
        self.assertFalse(owner._release_lock())
        self.assertTrue(self.lock_dir().is_dir())
        self.assertEqual(self.read_lock()['token'], 'new-owner')

    def test_concurrent_start_barrier_single_owner(self):
        barrier = threading.Barrier(2)
        outcomes = []

        def attempt():
            controller = self.make_controller(clock=lambda: NOW,
                                              pid_alive=lambda pid: True)
            barrier.wait(timeout=5)
            try:
                controller.start(now=NOW)
                outcomes.append(('ok', controller._instance_id))
            except sl.ServiceAlreadyRunning:
                outcomes.append(('busy', None))

        threads = [threading.Thread(target=attempt) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        kinds = [item[0] for item in outcomes]
        self.assertEqual(kinds.count('ok'), 1)
        self.assertEqual(kinds.count('busy'), 1)
        winner = [item[1] for item in outcomes if item[0] == 'ok'][0]
        self.assertEqual(self.read_lock()['token'], winner)
        self.assertEqual(self.read_state()['instance_id'], winner)

    def test_stale_recoverer_cannot_delete_new_lock_barrier(self):
        ready = threading.Event()
        release = threading.Event()
        owner = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        owner.start(now=NOW)
        # Age the owner's heartbeat in a fresh immutable state object.
        aged = self.read_state()
        aged['heartbeat_at'] = OLD
        self.force_lock(self.read_lock(), aged)

        intruder = self.make_controller(clock=lambda: LATER,
                                        pid_alive=lambda pid: True)
        original = intruder._read_lock_entry
        calls = {'n': 0}

        def hooked():
            calls['n'] += 1
            value = original()
            # Call 3 is the re-read inside _clear_stale_lock.
            if calls['n'] == 3:
                ready.set()
                release.wait(timeout=5)
            return value

        intruder._read_lock_entry = hooked
        errors = []

        def attempt():
            try:
                intruder.start(now=LATER)
            except sl.ServiceAlreadyRunning:
                errors.append('busy')
            except Exception as exc:
                errors.append(type(exc).__name__)

        thread = threading.Thread(target=attempt)
        thread.start()
        self.assertTrue(ready.wait(timeout=5))
        # A newer owner takes over while the recoverer is paused.
        self.force_lock({'instance_id': 'new-owner', 'token': 'new-owner',
                         'generation': 'new-gen', 'pid': os.getpid(),
                         'created_at': LATER},
                        {'instance_id': 'new-owner', 'pid': os.getpid(),
                         'mode': 'foreground', 'started_at': LATER,
                         'heartbeat_at': LATER, 'heartbeat_count': 0,
                         'stop_requested': False, 'stop_requested_at': None,
                         'stopped_at': None, 'running': True,
                         'recovered_stale': False, 'lease_recovery_count': 0,
                         'handoff_pending': False, 'handoff_completed_at': None})
        release.set()
        thread.join(timeout=5)
        self.assertEqual(errors, ['busy'])
        self.assertEqual(self.read_lock()['token'], 'new-owner')
        self.assertFalse(owner._release_lock())
        self.assertEqual(self.read_lock()['token'], 'new-owner')

    def test_process_start_barrier_single_owner(self):
        import multiprocessing as mp
        context = mp.get_context('spawn')
        barrier = context.Barrier(2)
        queue = context.Queue()
        processes = [context.Process(target=_process_start_once,
                                     args=(str(self.dir), barrier, queue))
                     for _ in range(2)]
        for process in processes:
            process.start()
        results = [queue.get(timeout=20) for _ in range(2)]
        for process in processes:
            process.join(timeout=20)
        kinds = [item[0] for item in results]
        self.assertEqual(kinds.count('ok'), 1)
        self.assertEqual(kinds.count('ServiceAlreadyRunning'), 1)
        winner = [item[1] for item in results if item[0] == 'ok'][0]
        self.assertEqual(self.read_lock()['token'], winner)

    # -- rework-2: precise barrier tests for #168 ------------------------
    def test_barrier_rename_does_not_move_new_owner_lock(self):
        """#168-1: a replace between re-read and rename must not touch a new lease."""
        ready = threading.Event()
        release = threading.Event()
        owner = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        owner.start(now=NOW)
        aged = self.read_state()
        aged['heartbeat_at'] = OLD
        self.force_lock(self.read_lock(), aged)

        intruder = self.make_controller(clock=lambda: LATER,
                                        pid_alive=lambda pid: True)
        original = intruder._read_lock_entry
        calls = {'n': 0}

        def hooked():
            calls['n'] += 1
            value = original()
            if calls['n'] == 3:  # re-read inside _clear_stale_lock
                ready.set()
                release.wait(timeout=5)
            return value

        intruder._read_lock_entry = hooked
        errors = []

        def attempt():
            try:
                intruder.start(now=LATER)
            except sl.ServiceAlreadyRunning:
                errors.append('busy')
            except Exception as exc:
                errors.append(type(exc).__name__)

        thread = threading.Thread(target=attempt)
        thread.start()
        self.assertTrue(ready.wait(timeout=5))
        self.force_lock({'instance_id': 'new-owner', 'token': 'new-owner',
                         'generation': 'new-gen', 'pid': os.getpid(),
                         'created_at': LATER},
                        {'instance_id': 'new-owner', 'pid': os.getpid(),
                         'mode': 'foreground', 'started_at': LATER,
                         'heartbeat_at': LATER, 'heartbeat_count': 0,
                         'stop_requested': False, 'stop_requested_at': None,
                         'stopped_at': None, 'running': True,
                         'recovered_stale': False, 'lease_recovery_count': 0,
                         'handoff_pending': False, 'handoff_completed_at': None})
        release.set()
        thread.join(timeout=5)
        self.assertEqual(errors, ['busy'])
        # The new lease is intact and no claim/orphan of it was created.
        self.assertEqual(self.read_lock()['token'], 'new-owner')
        self.assertEqual(self.read_lock()['generation'], 'new-gen')
        leftovers = [p.name for p in self.dir.iterdir() if '.claim' in p.name]
        self.assertEqual(leftovers, [])

    def test_barrier_owns_passed_then_lost_before_state_write(self):
        """#168-2: losing ownership after owns-check cannot overwrite new state."""
        ready = threading.Event()
        release = threading.Event()
        owner = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        owner.start(now=NOW)
        errors = []

        def attempt():
            try:
                owner.heartbeat(now=LATER)
            except Exception as exc:
                errors.append(type(exc).__name__)

        original = owner._read_lock
        calls = {'n': 0}

        def hooked():
            calls['n'] += 1
            value = original()
            # Call 2 is the ownership check inside heartbeat -> _owns().
            if calls['n'] == 2:
                ready.set()
                release.wait(timeout=5)
            return value

        owner._read_lock = hooked
        thread = threading.Thread(target=attempt)
        thread.start()
        self.assertTrue(ready.wait(timeout=5))
        self.force_lock({'instance_id': 'new-owner', 'token': 'new-owner',
                         'generation': 'new-gen', 'pid': os.getpid(),
                         'created_at': LATER},
                        {'instance_id': 'new-owner', 'pid': os.getpid(),
                         'mode': 'foreground', 'started_at': LATER,
                         'heartbeat_at': LATER, 'heartbeat_count': 0,
                         'stop_requested': False, 'stop_requested_at': None,
                         'stopped_at': None, 'running': True,
                         'recovered_stale': False, 'lease_recovery_count': 0,
                         'handoff_pending': False, 'handoff_completed_at': None})
        new_hash = self.state_hash()
        release.set()
        thread.join(timeout=5)
        self.assertEqual(errors, ['ServiceStateError'])
        # The new generation's state is byte-for-byte unchanged.
        self.assertEqual(self.state_hash(), new_hash)
        self.assertEqual(self.read_state()['instance_id'], 'new-owner')
        self.assertEqual(self.read_state()['heartbeat_count'], 0)

    def test_barrier_late_parent_write_cannot_reclaim_after_handoff(self):
        """#193: a parent write in flight when handoff bumps epoch is fenced."""
        ready = threading.Event()
        release = threading.Event()
        parent = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        parent.start(now=NOW)
        self.assertEqual(parent._owner_epoch, 0)
        original_write = parent._write_json_file
        paused = {'done': False}

        def hooked(path, value, **kwargs):
            # Pause only the first epoch-0 write (the in-flight parent write),
            # never the handoff's epoch-1 write.
            if (not paused['done'] and isinstance(value, dict)
                    and value.get('owner_epoch') == 0):
                paused['done'] = True
                ready.set()
                release.wait(timeout=5)
            return original_write(path, value, **kwargs)

        parent._write_json_file = hooked
        errors = []

        def attempt():
            try:
                parent.heartbeat(now=LATER)
            except Exception as exc:
                errors.append((type(exc).__name__, str(exc)))

        thread = threading.Thread(target=attempt)
        thread.start()
        self.assertTrue(ready.wait(timeout=5))
        # Handoff happens while the parent's epoch-0 write is paused.
        epoch = parent._write_handoff_state(CHILD_PID, NOW, 'barrier-nonce')
        self.assertEqual(epoch, 1)
        child_state = self.read_state()
        self.assertEqual(child_state['pid'], CHILD_PID)
        self.assertEqual(child_state['owner_epoch'], 1)
        before_lock = self.read_lock().copy()
        release.set()
        thread.join(timeout=5)
        self.assertEqual(errors, [('ServiceStateError', 'owner_epoch_changed')])
        # The late parent write never became current; child state/lease intact.
        self.assertEqual(self.read_state(), child_state)
        self.assertEqual(self.read_lock(), before_lock)
        # The child can still attach, heartbeat and stop.
        credential = {
            'token': parent._instance_id,
            'generation': parent._generation,
            'state_dir': str(self.dir),
            'name': 'svc',
            'nonce': 'barrier-nonce',
        }
        child = sl.ServiceController.attach(
            credential, pid=CHILD_PID, clock=lambda: LATER,
            pid_alive=lambda pid: True, _test_pid_override=True)
        self.assertEqual(child.heartbeat(now=LATER)['heartbeat_count'], 1)
        child.request_stop(now=LATER)
        self.assertTrue(child.finish_stop(now=LATER)['stopped'])
        self.assertFalse(self.lock_dir().exists())

    def test_barrier_late_parent_release_cannot_delete_child_lock(self):
        """#207: a parent release cleared by the old state check must not
        delete the child lock directory after a handoff bumps the epoch."""
        ready = threading.Event()
        release = threading.Event()
        parent = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        parent.start(now=NOW)
        self.assertEqual(parent._owner_epoch, 0)
        before_lock = self.read_lock().copy()
        original_temp = parent._unique_temp
        paused = {'done': False}

        def hooked_temp(suffix):
            # Pause the release after it passed _release_lock's pre-check but
            # before it claims the lease, so the lease stays canonical and the
            # handoff can still publish the child's epoch-1 state.
            if not paused['done'] and suffix == 'lease.claim':
                paused['done'] = True
                ready.set()
                release.wait(timeout=5)
            return original_temp(suffix)

        parent._unique_temp = hooked_temp
        result = {}

        def attempt():
            result['released'] = parent._release_lock()

        thread = threading.Thread(target=attempt)
        thread.start()
        self.assertTrue(ready.wait(timeout=5))
        # Handoff lands while the parent release is paused.
        epoch = parent._write_handoff_state(CHILD_PID, NOW, 'release-nonce')
        self.assertEqual(epoch, 1)
        child_state = self.read_state()
        self.assertEqual(child_state['pid'], CHILD_PID)
        self.assertEqual(child_state['owner_epoch'], 1)
        release.set()
        thread.join(timeout=5)
        # The stale parent release is fenced; the child's lock and state stand.
        self.assertFalse(result['released'])
        self.assertTrue(self.lock_dir().is_dir())
        self.assertEqual(self.read_state(), child_state)
        self.assertEqual(self.read_lock(), before_lock)
        # The child can still attach, heartbeat and stop.
        credential = {
            'token': parent._instance_id,
            'generation': parent._generation,
            'state_dir': str(self.dir),
            'name': 'svc',
            'nonce': 'release-nonce',
        }
        child = sl.ServiceController.attach(
            credential, pid=CHILD_PID, clock=lambda: LATER,
            pid_alive=lambda pid: True, _test_pid_override=True)
        self.assertEqual(child.heartbeat(now=LATER)['heartbeat_count'], 1)
        child.request_stop(now=LATER)
        self.assertTrue(child.finish_stop(now=LATER)['stopped'])
        self.assertFalse(self.lock_dir().exists())

    def _pause_recoverer_before_claim(self, recoverer):
        """Hook a recoverer so it pauses after the stale judgment, pre-claim."""
        ready = threading.Event()
        release = threading.Event()
        original_temp = recoverer._unique_temp
        paused = {'done': False}

        def hooked_temp(suffix):
            if not paused['done'] and suffix == 'lease.claim':
                paused['done'] = True
                ready.set()
                release.wait(timeout=5)
            return original_temp(suffix)

        recoverer._unique_temp = hooked_temp
        return ready, release

    def test_barrier_stale_recoverer_respects_concurrent_heartbeat(self):
        """#217: a recoverer that judged an old heartbeat stale must not delete
        the lock if the owner writes a newer heartbeat before the claim."""
        owner = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        owner.start(now=NOW)
        # This recoverer sees the owner's process as dead, so it judges stale.
        recoverer = self.make_controller(clock=lambda: LATER, pid_alive=lambda pid: False)
        ready, release = self._pause_recoverer_before_claim(recoverer)
        result = {}

        def attempt():
            result['recovered'] = recoverer.recover_stale(now=LATER)

        thread = threading.Thread(target=attempt)
        thread.start()
        self.assertTrue(ready.wait(timeout=5))
        # Owner writes a newer heartbeat while the recoverer is paused pre-claim.
        beat = owner.heartbeat(now=LATER)
        self.assertEqual(beat['heartbeat_count'], 1)
        after_beat = self.read_state()
        self.assertEqual(after_beat['heartbeat_count'], 1)
        release.set()
        thread.join(timeout=5)
        # The stale judgment was invalidated; the recoverer deletes nothing.
        self.assertFalse(result['recovered']['recovered'])
        self.assertEqual(result['recovered']['reason'], 'lock_changed')
        self.assertTrue(self.lock_dir().is_dir())
        self.assertEqual(self.read_state(), after_beat)
        # The owner still owns the lease and can stop cleanly.
        owner.request_stop(now=LATER)
        self.assertTrue(owner.finish_stop(now=LATER)['stopped'])
        self.assertFalse(self.lock_dir().exists())

    def test_barrier_stale_recoverer_respects_concurrent_handoff(self):
        """#217: a recoverer that judged the old state stale must not delete the
        lock if a child handoff completes before the claim."""
        parent = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        parent.start(now=NOW)
        recoverer = self.make_controller(clock=lambda: LATER, pid_alive=lambda pid: False)
        ready, release = self._pause_recoverer_before_claim(recoverer)
        result = {}

        def attempt():
            result['recovered'] = recoverer.recover_stale(now=LATER)

        thread = threading.Thread(target=attempt)
        thread.start()
        self.assertTrue(ready.wait(timeout=5))
        # Parent completes a child handoff (epoch 1) while the recoverer pauses.
        epoch = parent._write_handoff_state(CHILD_PID, NOW, 'recover-nonce')
        self.assertEqual(epoch, 1)
        child_state = self.read_state()
        self.assertEqual(child_state['pid'], CHILD_PID)
        self.assertEqual(child_state['owner_epoch'], 1)
        release.set()
        thread.join(timeout=5)
        # The stale judgment was invalidated; the child lock directory stands.
        self.assertFalse(result['recovered']['recovered'])
        self.assertEqual(result['recovered']['reason'], 'lock_changed')
        self.assertTrue(self.lock_dir().is_dir())
        self.assertEqual(self.read_state(), child_state)
        # The child can still attach, heartbeat and stop.
        credential = {
            'token': parent._instance_id,
            'generation': parent._generation,
            'state_dir': str(self.dir),
            'name': 'svc',
            'nonce': 'recover-nonce',
        }
        child = sl.ServiceController.attach(
            credential, pid=CHILD_PID, clock=lambda: LATER,
            pid_alive=lambda pid: True, _test_pid_override=True)
        self.assertEqual(child.heartbeat(now=LATER)['heartbeat_count'], 1)
        child.request_stop(now=LATER)
        self.assertTrue(child.finish_stop(now=LATER)['stopped'])
        self.assertFalse(self.lock_dir().exists())

    # -- rework-1: background handoff protocol ---------------------------
    def test_barrier_stale_recoverer_respects_state_appearing_from_bare_lease(self):
        """Startup window: a recoverer that judged a bare lease (created, no
        state file yet, hence no heartbeat_at) stale must not delete the lock
        once the owner publishes its first state before the claim."""
        owner = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        owner.start(now=NOW)
        for path in self.lock_dir().glob('state-*.json'):
            path.unlink()
        self.assertIsNone(owner._read_state())
        # The lease is alive and past the startup grace, so it reads as stale.
        recoverer = self.make_controller(clock=lambda: STALE, pid_alive=lambda pid: True)
        ready, release = self._pause_recoverer_before_claim(recoverer)
        result = {}

        def attempt():
            result['recovered'] = recoverer.recover_stale(now=STALE)

        thread = threading.Thread(target=attempt)
        thread.start()
        self.assertTrue(ready.wait(timeout=5))
        # The owner publishes its first state while the recoverer is paused.
        owner._write_state({'instance_id': owner._instance_id, 'pid': os.getpid(),
                            'running': True, 'started_at': NOW, 'heartbeat_at': LATER,
                            'heartbeat_count': 1, 'stop_requested': False,
                            'handoff_pending': False})
        appeared = self.read_state()
        self.assertEqual(appeared['pid'], os.getpid())
        release.set()
        thread.join(timeout=5)
        # The judgment rested on the bare lease, so the new state voids it.
        self.assertFalse(result['recovered']['recovered'])
        self.assertEqual(result['recovered']['reason'], 'lock_changed')
        self.assertTrue(self.lock_dir().is_dir())
        self.assertEqual(self.read_state(), appeared)
        # The owner still owns the lease and can stop cleanly.
        owner.request_stop(now=LATER)
        self.assertTrue(owner.finish_stop(now=LATER)['stopped'])
        self.assertFalse(self.lock_dir().exists())

    def test_barrier_start_window_recoverer_loses_to_owner_first_state(self):
        """#229 verbatim: the owner is mid-start (lease created, first state not
        yet written) when a recoverer judges that bare lease stale. The owner's
        start must still succeed and the recoverer must delete nothing."""
        owner = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        owner_ready = threading.Event()
        owner_go = threading.Event()
        original_write = owner._write_state
        paused = {'done': False}

        def hooked_write(state, **kwargs):
            if not paused['done']:
                paused['done'] = True
                owner_ready.set()
                owner_go.wait(timeout=5)
            return original_write(state, **kwargs)

        owner._write_state = hooked_write
        started = {}

        def run_start():
            started['result'] = owner.start(now=NOW)

        start_thread = threading.Thread(target=run_start)
        start_thread.start()
        self.assertTrue(owner_ready.wait(timeout=5))
        # Lease exists, no state file yet: the recoverer sees a bare lease.
        self.assertTrue(self.lock_dir().is_dir())
        self.assertIsNone(self.read_state())
        recoverer = self.make_controller(clock=lambda: STALE, pid_alive=lambda pid: True)
        ready, release = self._pause_recoverer_before_claim(recoverer)
        result = {}

        def attempt():
            result['recovered'] = recoverer.recover_stale(now=STALE)

        recover_thread = threading.Thread(target=attempt)
        recover_thread.start()
        self.assertTrue(ready.wait(timeout=5))
        # Let the owner finish start() and publish its first state first.
        owner_go.set()
        start_thread.join(timeout=5)
        self.assertTrue(started['result']['running'])
        appeared = self.read_state()
        self.assertEqual(appeared['pid'], os.getpid())
        release.set()
        recover_thread.join(timeout=5)
        # The bare-lease judgment is void; the live lock and state stand.
        self.assertFalse(result['recovered']['recovered'])
        self.assertEqual(result['recovered']['reason'], 'lock_changed')
        self.assertTrue(self.lock_dir().is_dir())
        self.assertEqual(self.read_state(), appeared)
        # The owner can keep its lifecycle and stop cleanly.
        self.assertEqual(owner.heartbeat(now=LATER)['heartbeat_count'], 1)
        owner.request_stop(now=LATER)
        self.assertTrue(owner.finish_stop(now=LATER)['stopped'])
        self.assertFalse(self.lock_dir().exists())

    def test_start_window_fresh_lease_is_not_stolen_by_contender(self):
        """#234: a live starter's brand-new lease (no heartbeat yet) keeps a
        startup grace, so a concurrent starter gets busy instead of claiming
        it. Exactly one start succeeds and the winner keeps a usable lock."""
        winner = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        ready = threading.Event()
        go = threading.Event()
        original_write = winner._write_state
        paused = {'done': False}

        def hooked_write(state, **kwargs):
            if not paused['done']:
                paused['done'] = True
                ready.set()
                go.wait(timeout=5)
            return original_write(state, **kwargs)

        winner._write_state = hooked_write
        started = {}

        def run_winner():
            started['result'] = winner.start(now=NOW)

        thread = threading.Thread(target=run_winner)
        thread.start()
        self.assertTrue(ready.wait(timeout=5))
        # The winner holds a lease with created_at but no heartbeat yet.
        self.assertTrue(self.lock_dir().is_dir())
        self.assertIsNone(self.read_state())
        contender = self.make_controller(clock=lambda: LATER, pid_alive=lambda pid: True)
        with self.assertRaises(sl.ServiceAlreadyRunning):
            contender.start(now=LATER)
        go.set()
        thread.join(timeout=5)
        # The winner's start still completes and owns a usable lock.
        self.assertTrue(started['result']['running'])
        self.assertEqual(self.read_lock()['token'], winner._instance_id)
        self.assertEqual(self.read_state()['instance_id'], winner._instance_id)
        self.assertTrue(winner._owns())
        self.assertEqual(winner.heartbeat(now=LATER)['heartbeat_count'], 1)

    def test_start_recovers_bare_lease_with_dead_pid_immediately(self):
        """#234: the startup grace is for live PIDs only -- a dead PID's bare
        lease is still recoverable at once."""
        dead = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: True)
        dead.start(now=NOW)
        for path in self.lock_dir().glob('state-*.json'):
            path.unlink()
        self.assertIsNone(self.read_state())
        live = self.make_controller(clock=lambda: NOW, pid_alive=lambda pid: False)
        result = live.start(now=NOW)
        self.assertTrue(result['running'])
        self.assertEqual(self.read_lock()['token'], live._instance_id)
        self.assertEqual(self.read_state()['instance_id'], live._instance_id)

    def test_background_handoff_transfers_ownership_to_child(self):
        controller = self.make_controller(
            clock=lambda: NOW, pid_alive=lambda pid: pid in (CHILD_PID, os.getpid()))
        result = controller.start('background', spawn=_child_spawn, now=NOW)
        self.assertTrue(result['handoff_complete'])
        state = self.read_state()
        self.assertEqual(state['pid'], CHILD_PID)
        self.assertEqual(state['handoff_completed_at'], NOW)
        self.assertEqual(self.read_lock()['token'], controller._instance_id)
        self.assertTrue(controller.verify_handoff(CHILD_PID, controller._instance_id))
        self.assertFalse(controller.verify_handoff(os.getpid(),
                                                   controller._instance_id))

    def test_verify_handoff_gate_closed_before_handoff(self):
        controller = self.make_controller(clock=lambda: NOW,
                                          pid_alive=lambda pid: True)
        self.assertFalse(controller.verify_handoff(CHILD_PID,
                                                   controller._instance_id))
        controller.start(now=NOW)
        self.assertFalse(controller.verify_handoff(CHILD_PID,
                                                   controller._instance_id))

    def test_fresh_controller_can_verify_child_handoff(self):
        parent = self.make_controller(clock=lambda: NOW,
                                      pid_alive=lambda pid: True)
        parent.start('background', spawn=_child_spawn, now=NOW)
        token = parent._instance_id
        child_view = self.make_controller(clock=lambda: NOW,
                                          pid_alive=lambda pid: True)
        self.assertNotEqual(child_view._instance_id, token)
        self.assertTrue(child_view.verify_handoff(CHILD_PID, token))

    def test_parent_exit_child_alive_is_not_stale(self):
        controller = self.make_controller(clock=lambda: NOW,
                                          pid_alive=lambda pid: pid == CHILD_PID)
        controller.start('background', spawn=_child_spawn, now=NOW)
        result = controller.recover_stale(now=LATER)
        self.assertFalse(result['recovered'])
        self.assertTrue(self.lock_dir().exists())
        self.assertEqual(self.read_state()['pid'], CHILD_PID)

    def test_parent_alive_child_dead_is_stale(self):
        controller = self.make_controller(
            clock=lambda: NOW, pid_alive=lambda pid: pid == os.getpid())
        controller.start('background', spawn=_child_spawn, now=NOW)
        result = controller.recover_stale(now=LATER)
        self.assertTrue(result['recovered'])
        self.assertFalse(self.lock_dir().exists())

    def test_handoff_interrupted_invalid_token_fails_closed(self):
        controller = self.make_controller(clock=lambda: NOW,
                                          pid_alive=lambda pid: True)

        def bad_spawn(handoff):
            return {'pid': CHILD_PID, 'token': 'wrong-token'}

        with self.assertRaises(sl.ServiceStateError) as caught:
            controller.start('background', spawn=bad_spawn, now=NOW)
        self.assertEqual(str(caught.exception), 'handoff_invalid')
        self.assertFalse(self.lock_dir().exists())
        self.assertIsNone(self.read_state())
        self.assertFalse(controller.verify_handoff(CHILD_PID,
                                                   controller._instance_id))

    def test_handoff_raised_fails_closed(self):
        controller = self.make_controller(clock=lambda: NOW,
                                          pid_alive=lambda pid: True)

        def raising_spawn(handoff):
            raise RuntimeError('child unavailable')

        with self.assertRaises(sl.ServiceStateError) as caught:
            controller.start('background', spawn=raising_spawn, now=NOW)
        self.assertEqual(str(caught.exception), 'handoff_failed')
        self.assertFalse(self.lock_dir().exists())
        self.assertIsNone(self.read_state())

    # -- rework-3: child attach takeover (#176) --------------------------
    def start_with_captured_credential(self, **overrides):
        """Start a background parent and return (parent, credential)."""
        captured = {}

        def spawn(credential):
            captured['credential'] = credential
            return {'pid': CHILD_PID, 'token': credential['token']}

        values = dict(clock=lambda: NOW, pid_alive=lambda pid: True)
        values.update(overrides)
        parent = self.make_controller(**values)
        parent.start('background', spawn=spawn, now=NOW)
        return parent, captured['credential']

    def test_background_credential_is_serializable_plain_data(self):
        _, credential = self.start_with_captured_credential()
        self.assertEqual(set(credential), {
            'token', 'generation', 'state_dir', 'name', 'nonce'})
        self.assertNotIn('verify', credential)
        self.assertTrue(all(not callable(v) for v in credential.values()))
        # A Windows-safe envelope must survive a JSON round trip unchanged.
        self.assertEqual(json.loads(json.dumps(credential)), credential)

    def test_child_attach_then_heartbeat_then_finish_stop(self):
        parent, credential = self.start_with_captured_credential()
        child = sl.ServiceController.attach(
            credential, pid=CHILD_PID, clock=lambda: LATER,
            pid_alive=lambda pid: True, _test_pid_override=True)
        # The child adopted the parent's identity and owns the lock.
        self.assertEqual(child._instance_id, parent._instance_id)
        self.assertEqual(child._generation, parent._generation)
        self.assertTrue(child._owns())
        first = child.heartbeat(now=LATER)
        self.assertEqual(first['heartbeat_count'], 1)
        self.assertEqual(self.read_state()['heartbeat_at'], LATER)
        self.assertEqual(self.read_state()['pid'], CHILD_PID)
        second = child.heartbeat(now=LATER)
        self.assertEqual(second['heartbeat_count'], 2)
        child.request_stop(now=LATER)
        stopped = child.finish_stop(now=LATER)
        self.assertTrue(stopped['stopped'])
        self.assertFalse(self.lock_dir().exists())
        self.assertIsNone(child._read_state())

    def test_child_process_attach_heartbeat_finish_stop(self):
        """Real spawn child adopts identity, runs and releases the lease."""
        import multiprocessing as mp
        context = mp.get_context('spawn')
        queue = context.Queue()
        ready = context.Event()
        spawned = {}

        def spawn_child(credential):
            process = context.Process(
                target=_child_attach_worker, args=(credential, ready, queue))
            process.start()
            spawned['process'] = process
            message = queue.get(timeout=30)
            self.assertEqual(message[0], 'pid')
            return {'pid': message[1], 'token': credential['token']}

        parent = self.make_controller(clock=lambda: NOW,
                                      pid_alive=lambda pid: True)
        result = parent.start('background', spawn=spawn_child, now=NOW)
        self.assertTrue(result['handoff_complete'])
        self.assertEqual(self.read_state()['pid'], spawned['process'].pid)
        # Parent has persisted the handoff; now let the child take over.
        ready.set()
        done = queue.get(timeout=30)
        spawned['process'].join(timeout=30)
        self.assertEqual(done[0], 'ok', msg=str(done))
        self.assertEqual(done[1], 1)
        self.assertTrue(done[2])
        self.assertFalse(self.lock_dir().exists())
        self.assertEqual(spawned['process'].exitcode, 0)

    def test_attach_rejects_wrong_token(self):
        _, credential = self.start_with_captured_credential()
        bad = dict(credential, token='wrong-token')
        with self.assertRaises(sl.ServiceStateError) as caught:
            sl.ServiceController.attach(
                bad, pid=CHILD_PID, clock=lambda: NOW, pid_alive=lambda pid: True,
                _test_pid_override=True)
        self.assertEqual(str(caught.exception), 'handoff_invalid')
        self.assertEqual(self.read_state()['instance_id'], credential['token'])

    def test_attach_rejects_wrong_generation(self):
        _, credential = self.start_with_captured_credential()
        bad = dict(credential, generation='wrong-generation')
        with self.assertRaises(sl.ServiceStateError) as caught:
            sl.ServiceController.attach(
                bad, pid=CHILD_PID, clock=lambda: NOW, pid_alive=lambda pid: True,
                _test_pid_override=True)
        self.assertEqual(str(caught.exception), 'handoff_invalid')

    def test_attach_rejects_wrong_pid(self):
        _, credential = self.start_with_captured_credential()
        with self.assertRaises(sl.ServiceStateError) as caught:
            sl.ServiceController.attach(
                credential, pid=CHILD_PID + 1, clock=lambda: NOW,
                pid_alive=lambda pid: True, _test_pid_override=True)
        self.assertEqual(str(caught.exception), 'handoff_invalid')
        self.assertEqual(self.read_state()['pid'], CHILD_PID)

    def test_attach_rejects_replayed_credential(self):
        _, credential = self.start_with_captured_credential()
        first = sl.ServiceController.attach(
            credential, pid=CHILD_PID, clock=lambda: NOW, pid_alive=lambda pid: True,
            _test_pid_override=True)
        self.assertTrue(first._owns())
        with self.assertRaises(sl.ServiceStateError) as caught:
            sl.ServiceController.attach(
                credential, pid=CHILD_PID, clock=lambda: NOW,
                pid_alive=lambda pid: True, _test_pid_override=True)
        self.assertEqual(str(caught.exception), 'handoff_consumed')
        self.assertEqual(self.read_state()['handoff_consumed'], True)

    def test_attach_rejects_non_serializable_credential(self):
        _, credential = self.start_with_captured_credential()
        bad = dict(credential, verify=lambda: True)
        with self.assertRaises(sl.ServiceStateError) as caught:
            sl.ServiceController.attach(
                bad, pid=CHILD_PID, clock=lambda: NOW, pid_alive=lambda pid: True,
                _test_pid_override=True)
        self.assertEqual(str(caught.exception), 'credential_invalid')
        self.assertEqual(self.read_state()['handoff_consumed'], False)

    def test_handoff_parent_loses_ownership_and_cannot_release_child_lease(self):
        """#185: writing the child PID must immediately fence the parent."""
        parent, credential = self.start_with_captured_credential()
        before_hash = self.state_hash()
        before_lock = self.read_lock().copy()
        self.assertNotEqual(parent._local_owner_pid, CHILD_PID)
        self.assertFalse(parent._owns())
        self.assertFalse(parent.status()['owns_lock'])
        for method in ('heartbeat', 'request_stop', 'finish_stop'):
            with self.assertRaises(sl.ServiceStateError) as caught:
                getattr(parent, method)(now=LATER)
            self.assertEqual(str(caught.exception), 'not_owner')
        self.assertFalse(parent._release_lock())
        self.assertEqual(self.state_hash(), before_hash)
        self.assertEqual(self.read_lock(), before_lock)
        self.assertTrue(self.lock_dir().is_dir())
        # The child still takes over and finishes cleanly.
        child = sl.ServiceController.attach(
            credential, pid=CHILD_PID, clock=lambda: LATER,
            pid_alive=lambda pid: True, _test_pid_override=True)
        self.assertEqual(child.heartbeat(now=LATER)['heartbeat_count'], 1)
        child.request_stop(now=LATER)
        self.assertTrue(child.finish_stop(now=LATER)['stopped'])
        self.assertFalse(self.lock_dir().exists())

    def test_attach_rejects_forged_pid_without_override(self):
        """#185: a forged pid argument cannot bypass production attach."""
        _, credential = self.start_with_captured_credential()
        with self.assertRaises(sl.ServiceStateError) as caught:
            sl.ServiceController.attach(
                credential, pid=CHILD_PID, clock=lambda: NOW,
                pid_alive=lambda pid: True)
        self.assertEqual(str(caught.exception), 'pid_override_forbidden')
        state = self.read_state()
        self.assertEqual(state['handoff_consumed'], False)
        self.assertEqual(state['pid'], CHILD_PID)
        # Production attach uses the real os.getpid() and still works.
        with mock.patch.object(sl.os, 'getpid', return_value=CHILD_PID):
            child = sl.ServiceController.attach(
                credential, clock=lambda: NOW, pid_alive=lambda pid: True)
        self.assertTrue(child._owns())
        self.assertEqual(child._local_owner_pid, CHILD_PID)


class HealthStatusTests(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / 'health.sqlite3'
        self.create_db()

    def create_db(self):
        connection = sqlite3.connect(str(self.db))
        try:
            connection.executescript('''
                CREATE TABLE source_state (
                    source_code TEXT PRIMARY KEY, last_success_at TEXT,
                    next_attempt_at TEXT, consecutive_failures INTEGER,
                    in_progress INTEGER, last_error TEXT);
                CREATE TABLE realtime_outbox (
                    message_id TEXT PRIMARY KEY, status TEXT, created_at TEXT);
                CREATE TABLE realtime_delivery_attempts (
                    attempt_id INTEGER PRIMARY KEY, started_at TEXT,
                    completed_at TEXT, outcome TEXT);
            ''')
        finally:
            connection.commit()
            connection.close()

    def add_attempt(self, started, completed, outcome):
        connection = sqlite3.connect(str(self.db))
        try:
            connection.execute('INSERT INTO realtime_delivery_attempts '
                               '(started_at, completed_at, outcome) VALUES (?,?,?)',
                               (started, completed, outcome))
        finally:
            connection.commit()
            connection.close()

    def test_empty_database_has_none_rate_and_zero_denominator(self):
        status = sl.build_health_status(self.db, now=NOW)
        outbox = status['outbox']
        self.assertEqual(outbox['denominator'], 0)
        self.assertIsNone(outbox['success_rate'])
        self.assertIsNone(outbox['oldest_pending_age_seconds'])
        self.assertEqual(outbox['latency'], {'samples': 0, 'p50_seconds': None, 'p95_seconds': None})
        self.assertEqual(status['sources'], {})

    def test_missing_database_is_empty(self):
        status = sl.build_health_status(Path(self.tmp.name) / 'absent.sqlite3', now=NOW)
        self.assertEqual(status['outbox']['backlog'], 0)
        self.assertIsNone(status['outbox']['success_rate'])

    def test_success_rate_and_latency_have_denominator(self):
        self.add_attempt('2026-12-08T11:30:00+00:00', '2026-12-08T11:30:05+00:00', 'SUCCESS')
        self.add_attempt('2026-12-08T11:40:00+00:00', '2026-12-08T11:40:09+00:00', 'SUCCESS')
        self.add_attempt('2026-12-08T11:50:00+00:00', '2026-12-08T11:50:20+00:00', 'FAILURE')
        status = sl.build_health_status(self.db, now=NOW, window_seconds=3600)
        outbox = status['outbox']
        self.assertEqual(outbox['denominator'], 3)
        self.assertEqual(outbox['attempts_in_window'], 3)
        self.assertEqual(outbox['successes_in_window'], 2)
        self.assertEqual(outbox['success_rate'], 0.666667)
        self.assertEqual(outbox['latency']['samples'], 3)
        self.assertEqual(outbox['latency']['p50_seconds'], 9.0)
        self.assertEqual(outbox['latency']['p95_seconds'], 20.0)

    def test_window_boundaries_are_inclusive(self):
        self.add_attempt('2026-12-08T11:00:00+00:00', None, 'SUCCESS')  # exactly at start
        self.add_attempt(NOW, None, 'FAILURE')  # exactly at now
        self.add_attempt('2026-12-08T10:59:59+00:00', None, 'SUCCESS')  # outside
        status = sl.build_health_status(self.db, now=NOW, window_seconds=3600)
        self.assertEqual(status['outbox']['denominator'], 2)

    def test_future_and_malformed_timestamps_are_skipped(self):
        self.add_attempt('2026-12-08T13:00:00+00:00', None, 'SUCCESS')
        self.add_attempt('not-a-time', None, 'SUCCESS')
        self.add_attempt('2026-12-08T11:30:00+00:00', None, 'SUCCESS')
        status = sl.build_health_status(self.db, now=NOW)
        self.assertEqual(status['outbox']['denominator'], 1)

    def test_backlog_and_oldest_age(self):
        connection = sqlite3.connect(str(self.db))
        try:
            connection.executemany(
                'INSERT INTO realtime_outbox (message_id, status, created_at) VALUES (?,?,?)',
                [('m1', 'PENDING', '2026-12-08T11:30:00+00:00'),
                 ('m2', 'RETRY_WAIT', '2026-12-08T11:45:00+00:00'),
                 ('m3', 'SENT', '2026-12-08T10:00:00+00:00'),
                 ('m4', 'SENDING', 'bad-time')])
        finally:
            connection.commit()
            connection.close()
        outbox = sl.build_health_status(self.db, now=NOW)['outbox']
        self.assertEqual(outbox['backlog'], 3)
        self.assertEqual(outbox['oldest_pending_age_seconds'], 1800.0)

    def test_source_health_never_copies_raw_error(self):
        connection = sqlite3.connect(str(self.db))
        try:
            connection.execute('INSERT INTO source_state VALUES (?,?,?,?,?,?)',
                               ('FED', NOW, LATER, 2, 0, 'failed via ' + WEBHOOK))
        finally:
            connection.commit()
            connection.close()
        source = sl.build_health_status(self.db, now=NOW)['sources']['FED']
        self.assertEqual(source['health'], 'unavailable')
        self.assertTrue(source['has_last_error'])
        blob = json.dumps(source, ensure_ascii=False)
        self.assertNotIn(WEBHOOK, blob)
        self.assertNotIn('failed via', blob)

    def test_read_only_status_does_not_change_database(self):
        before = hashlib.sha256(self.db.read_bytes()).hexdigest()
        sl.build_health_status(self.db, now=NOW)
        self.assertEqual(hashlib.sha256(self.db.read_bytes()).hexdigest(), before)

    def test_completed_before_started_is_clamped_to_zero(self):
        self.add_attempt('2026-12-08T11:30:10+00:00', '2026-12-08T11:30:00+00:00', 'SUCCESS')
        latency = sl.build_health_status(self.db, now=NOW)['outbox']['latency']
        self.assertEqual(latency['samples'], 1)
        self.assertEqual(latency['p50_seconds'], 0.0)

    def test_invalid_window_rejected(self):
        with self.assertRaises(sl.ServiceStateError):
            sl.build_health_status(self.db, now=NOW, window_seconds=0)

    def test_future_heartbeat_age_is_clamped(self):
        status = sl.build_health_status(
            self.db, now=NOW,
            service_state={'running': True, 'mode': 'foreground',
                           'heartbeat_at': '2026-12-08T13:00:00+00:00'})
        self.assertEqual(status['service']['heartbeat_age_seconds'], 0)

    def test_redact_drops_forbidden_keys_and_masks_urls(self):
        value = sl.redact_status({
            'webhook': WEBHOOK,
            'token': 'opaque-secret',
            'safe': {'nested_secret': 'x', 'count': 2, 'note': 'see ' + WEBHOOK},
        })
        blob = json.dumps(value, ensure_ascii=False)
        self.assertNotIn('webhook', blob)
        self.assertNotIn('token', blob)
        self.assertNotIn('opaque-secret', blob)
        self.assertNotIn(WEBHOOK, blob)
        self.assertEqual(value['safe']['count'], 2)


if __name__ == '__main__':
    unittest.main()
