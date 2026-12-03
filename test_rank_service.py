"""End-to-end tests for rank_service.RankService.

Every case drives the real supervisor thread, the real spawned ranking
worker processes and real TCP sockets on 127.0.0.1 loopback.  Ordering is
awaited through observable service state (``status().partial_bytes``) and
response lines, never through fixed-length sleeps that manufacture order.

Run:
    python3 -B -m unittest test_rank_service -v
"""

import json
import os
import socket
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import RankCatalog, seal
from rank_service import MAX_CONNECTIONS, RankService, RotateResult


def wait_until(predicate, timeout=10.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def assert_pid_reaped(testcase, pid, timeout=5.0):
    """A child reaped by subprocess.wait() makes kill(pid, 0) fail ESRCH."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.02)
    testcase.fail(f'worker pid {pid} was not exited and reaped')


class Board:
    """The acceptance fixture: east.db lead:100 and west.db next:90/tail:80."""

    def __init__(self, root):
        self.root = Path(root)
        self.old_view = self.root / 'old_view'
        self.cand_view = self.root / 'cand_view'
        self.bad_view = self.root / 'bad_view'
        self.old_view.mkdir()
        self.cand_view.mkdir()
        self.bad_view.mkdir()
        # Seal directly under the old view so the registered basenames are
        # exactly east.db / west.db and the old view is the complete mount.
        self.east = seal(self.old_view / 'east.db', [('lead', 100)])
        self.west = seal(self.old_view / 'west.db',
                         [('next', 90), ('tail', 80)])
        self.catalog_path = self.root / 'catalog.db'
        catalog = RankCatalog.create(self.catalog_path, [self.east, self.west])
        catalog.close()
        # Candidate view mounts only the identity-identical west.db
        # (a hard link to the very same sealed inode).
        os.link(self.old_view / 'west.db', self.cand_view / 'west.db')
        # A same-name west.db with a different identity for mismatch checks.
        seal(self.bad_view / 'west.db', [('impostor', 1)])


class Client:
    """Minimal line-JSON TCP client with a bounded read timeout."""

    def __init__(self, address, timeout=10.0):
        self.sock = socket.create_connection(address, timeout=timeout)
        self.sock.settimeout(timeout)
        self.stream = self.sock.makefile('rb')

    def send(self, data):
        if isinstance(data, str):
            data = data.encode('ascii')
        self.sock.sendall(data)

    def read_line(self):
        line = self.stream.readline()
        if not line:
            raise EOFError('server closed the connection')
        return line

    def read_json(self):
        return json.loads(self.read_line().decode('utf-8'))

    def close(self):
        try:
            self.stream.close()
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


class ServiceCase(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.addCleanup(self._temp.cleanup)
        self.board = Board(self._temp.name)
        self.services = []
        self.clients = []

    def tearDown(self):
        for client in reversed(self.clients):
            client.close()
        for service in reversed(self.services):
            service.close()

    def start_service(self, view=None, page_size=1):
        service = RankService(self.board.catalog_path,
                              view or self.board.old_view, page_size)
        self.services.append(service)
        return service

    def connect(self, service):
        client = Client(service.address)
        self.clients.append(client)
        return client

    def open_reader(self, service, client):
        client.send('OPEN\n')
        response = client.read_json()
        self.assertEqual(response['ok'], True)
        self.assertEqual(response['pid'], service.status().pid)
        self.assertEqual(set(response), {'ok', 'pid'})
        return response


class ConstructionTests(ServiceCase):
    def test_address_is_loopback_system_port(self):
        service = self.start_service()
        host, port = service.address
        self.assertEqual(host, '127.0.0.1')
        self.assertIsInstance(port, int)
        self.assertGreater(port, 0)
        # The address is directly usable by socket.create_connection.
        with socket.create_connection(service.address, timeout=5):
            pass
        status = service.status()
        self.assertEqual((status.pid, status.partial_bytes),
                         (status.pid, 0))
        self.assertGreater(status.pid, 0)
        with self.assertRaises(AttributeError):
            status.pid = 999  # type: ignore[misc]

    def test_page_size_validation_rejects_bool_and_bounds(self):
        for bad in (0, 33, -1, True, False, 1.0, '1', None):
            with self.subTest(page_size=bad):
                with self.assertRaises(ValueError):
                    RankService(self.board.catalog_path,
                                self.board.old_view, bad)

    def test_views_must_be_absolute_directories(self):
        with self.assertRaises(ValueError):
            RankService(self.board.catalog_path, 'relative-view', 1)
        with self.assertRaises(ValueError):
            RankService(self.board.catalog_path, self.board.root / 'nope', 1)

    def test_context_manager_closes(self):
        with RankService(self.board.catalog_path, self.board.old_view, 1) as svc:
            pid = svc.status().pid
            client = Client(svc.address)
            self.clients.append(client)
            self.open_reader(svc, client)
        with self.assertRaises(OSError):
            socket.create_connection(svc.address, timeout=2)
        assert_pid_reaped(self, pid)
        # close() is idempotent.
        svc.close()


class ProtocolTests(ServiceCase):
    def test_open_next_empty_then_close_and_reopen(self):
        svc = self.start_service(page_size=1)
        a = self.connect(svc)
        self.open_reader(svc, a)

        a.send('NEXT\n')
        first = a.read_json()
        self.assertEqual(first, {
            'ok': True, 'pid': svc.status().pid,
            'rows': [['east.db', 'lead', 100]], 'done': False})

        a.send('NEXT\n')
        second = a.read_json()
        self.assertEqual(second['rows'], [['west.db', 'next', 90]])
        self.assertFalse(second['done'])

        a.send('NEXT\n')
        third = a.read_json()
        self.assertEqual(third['rows'], [['west.db', 'tail', 80]])
        self.assertTrue(third['done'])

        # Repeated NEXT after the last page keeps returning the empty page.
        a.send('NEXT\n')
        empty = a.read_json()
        self.assertEqual(empty, {'ok': True, 'pid': svc.status().pid,
                                 'rows': [], 'done': True})
        a.send('NEXT\n')
        self.assertEqual(a.read_json()['rows'], [])

        # CLOSE releases the reader; the connection stays usable.
        a.send('CLOSE\n')
        self.assertEqual(a.read_json(), {'ok': True, 'pid': svc.status().pid})
        a.send('NEXT\n')
        self.assertEqual(a.read_json(),
                         {'ok': False, 'pid': svc.status().pid,
                          'error': 'invalid'})
        a.send('CLOSE\n')
        self.assertEqual(a.read_json(),
                         {'ok': False, 'pid': svc.status().pid,
                          'error': 'invalid'})

        # A fresh OPEN on the same connection starts from the top.
        self.open_reader(svc, a)
        a.send('NEXT\n')
        self.assertEqual(a.read_json()['rows'], [['east.db', 'lead', 100]])

    def test_duplicate_open_and_unknown_commands_keep_position(self):
        svc = self.start_service(page_size=1)
        a = self.connect(svc)
        self.open_reader(svc, a)
        a.send('NEXT\n')
        self.assertEqual(a.read_json()['rows'], [['east.db', 'lead', 100]])

        # Duplicate OPEN is invalid and must not reset the cursor.
        a.send('OPEN\n')
        self.assertEqual(a.read_json(),
                         {'ok': False, 'pid': svc.status().pid,
                          'error': 'invalid'})
        # Unknown, lowercase and malformed commands are invalid too.
        for command in ('HELLO\n', 'next\n', 'OPEN extra\n', '\n',
                        'NEXT  \n'):
            a.send(command)
            self.assertEqual(a.read_json()['error'], 'invalid', command)

        # The preserved position still delivers west.db/next:90.
        a.send('NEXT\n')
        response = a.read_json()
        self.assertEqual(response['rows'], [['west.db', 'next', 90]])
        self.assertFalse(response['done'])

    def test_frames_split_arbitrarily_and_batched(self):
        svc = self.start_service(page_size=1)
        a = self.connect(svc)
        # OPEN split into three writes with no ordering sleep.
        a.send(b'OP')
        a.send(b'E')
        a.send(b'N\n')
        self.assertEqual(a.read_json()['ok'], True)

        # Two complete commands in one write; responses stay in order.
        a.send(b'NEXT\nNEXT\n')
        r1 = a.read_json()
        r2 = a.read_json()
        self.assertEqual(r1['rows'], [['east.db', 'lead', 100]])
        self.assertEqual(r2['rows'], [['west.db', 'next', 90]])

        # A command split byte-by-byte across writes.
        for byte in b'NEXT\n':
            a.send(bytes([byte]))
        r3 = a.read_json()
        self.assertEqual(r3['rows'], [['west.db', 'tail', 80]])
        self.assertTrue(r3['done'])

    def test_partial_bytes_tracks_incomplete_frame(self):
        svc = self.start_service()
        a = self.connect(svc)
        a.send(b'NE')
        self.assertTrue(wait_until(
            lambda: svc.status().partial_bytes == 2),
            msg=f'partial={svc.status().partial_bytes}')
        # Completing the frame executes the command (it is a valid prefix
        # completion: "NEXT"), and the partial counter returns to zero.
        a.send(b'XT\n')
        response = a.read_json()
        # No reader was OPENed on this connection, so NEXT is invalid.
        self.assertEqual(response['error'], 'invalid')
        self.assertTrue(wait_until(
            lambda: svc.status().partial_bytes == 0))

    def test_oversized_frame_without_newline_closes_and_releases_reader(self):
        svc = self.start_service()
        a = self.connect(svc)
        self.open_reader(svc, a)

        # Exactly 64 bytes without newline is still legal to accumulate;
        # terminating it yields one rejected complete frame and the conn lives.
        a.send(b'x' * 64)
        a.send(b'\n')
        self.assertEqual(a.read_json()['error'], 'invalid')

        # 65 bytes with no newline crosses the limit: connection closed and
        # the bound reader released server-side.
        a.send(b'y' * 65)
        with self.assertRaises(EOFError):
            a.read_line()

        catalog = RankCatalog(self.board.catalog_path)
        try:
            self.assertTrue(wait_until(
                lambda: catalog._db.execute(
                    'SELECT COUNT(*) FROM cursors').fetchone()[0] == 0))
        finally:
            catalog.close()

    def test_client_disconnect_releases_reader(self):
        svc = self.start_service()
        a = self.connect(svc)
        token_response = self.open_reader(svc, a)
        self.assertIsNotNone(token_response)
        a.close()
        self.clients.remove(a)
        catalog = RankCatalog(self.board.catalog_path)
        try:
            self.assertTrue(wait_until(
                lambda: catalog._db.execute(
                    'SELECT COUNT(*) FROM cursors').fetchone()[0] == 0))
        finally:
            catalog.close()

    def test_eight_connections_accepted_ninth_closed(self):
        svc = self.start_service()
        clients = [self.connect(svc) for _ in range(MAX_CONNECTIONS)]
        for client in clients:
            self.open_reader(svc, client)
        ninth = Client(svc.address, timeout=5)
        self.clients.append(ninth)
        # Over-capacity connection is accepted by the kernel but immediately
        # reclaimed by the service: it sees EOF (or a reset) quickly.
        deadline = time.monotonic() + 10
        closed = False
        while time.monotonic() < deadline:
            try:
                ninth.send(b'OPEN\n')
                line = ninth.read_line()
                if line == b'':
                    closed = True
                    break
            except (EOFError, OSError, socket.timeout):
                closed = True
                break
            time.sleep(0.02)
        self.assertTrue(closed, 'ninth connection was not reclaimed')


class RotationAcceptanceTests(ServiceCase):
    def test_acceptance_scenario_zero_downtime_takeover(self):
        root = self.board.root
        svc = self.start_service(view=self.board.old_view, page_size=1)
        old_pid = svc.status().pid

        a = self.connect(svc)
        b = self.connect(svc)
        self.open_reader(svc, a)
        self.open_reader(svc, b)

        # A reads the only east.db/lead page; its cursor now sits past east.
        a.send('NEXT\n')
        page_a0 = a.read_json()
        self.assertEqual(page_a0['rows'], [['east.db', 'lead', 100]])
        self.assertEqual(page_a0['pid'], old_pid)

        # A starts writing the prefix "NE" of a NEXT and the service exposes
        # exactly those two observed-but-incomplete bytes.
        a.send(b'NE')
        self.assertTrue(wait_until(
            lambda: svc.status().partial_bytes == 2),
            msg=f'partial_bytes={svc.status().partial_bytes}')

        # First rotation: B is still at the start and needs east.db, which the
        # candidate view does not mount.  Reject, name the shard, keep PID.
        first = svc.rotate(self.board.cand_view)
        self.assertIsInstance(first, RotateResult)
        self.assertEqual(first.switched, False)
        self.assertEqual(first.shard, 'east.db')
        self.assertEqual(first.pid, old_pid)
        self.assertEqual(svc.status().pid, old_pid)
        try:
            os.kill(old_pid, 0)
        except ProcessLookupError:
            self.fail('old worker must still be alive after a rejected rotate')

        # A's half frame is still incomplete; B pages on its original TCP
        # connection and the OLD worker delivers east.db/lead.
        b.send('NEXT\n')
        b_page = b.read_json()
        self.assertEqual(b_page['ok'], True)
        self.assertEqual(b_page['pid'], old_pid)
        self.assertEqual(b_page['rows'], [['east.db', 'lead', 100]])
        self.assertFalse(b_page['done'])

        # Both readers have now passed east.db; the same candidate view is
        # sufficient for every open reader's next page.  Retry succeeds.
        second = svc.rotate(self.board.cand_view)
        self.assertEqual(second.switched, True)
        self.assertIsNone(second.shard)
        new_pid = second.pid
        self.assertNotEqual(new_pid, old_pid)
        self.assertEqual(svc.status().pid, new_pid)
        assert_pid_reaped(self, old_pid)
        try:
            os.kill(new_pid, 0)
        except ProcessLookupError:
            self.fail('new worker must be alive after takeover')

        # A completes the held prefix plus a fresh NEXT in one write.  Both
        # commands are executed only by the new process on A's kept connection,
        # from A's preserved position past east.db.
        a.send(b'XT\nNEXT\n')
        a_page1 = a.read_json()
        a_page2 = a.read_json()
        self.assertEqual(a_page1['pid'], new_pid)
        self.assertEqual(a_page1['rows'], [['west.db', 'next', 90]])
        self.assertFalse(a_page1['done'])
        self.assertEqual(a_page2['pid'], new_pid)
        self.assertEqual(a_page2['rows'], [['west.db', 'tail', 80]])
        self.assertTrue(a_page2['done'])

        a.send('NEXT\n')
        a_empty = a.read_json()
        self.assertEqual(a_empty['pid'], new_pid)
        self.assertEqual(a_empty['rows'], [])
        self.assertTrue(a_empty['done'])

        # Operator temporarily removes the candidate view's west.db.  B's next
        # page fails with unavailable naming west.db; B's position is kept.
        west_in_candidate = self.board.cand_view / 'west.db'
        hidden = self.board.cand_view / 'west.db.away'
        west_in_candidate.rename(hidden)
        try:
            b.send('NEXT\n')
            blocked = b.read_json()
            self.assertEqual(blocked, {
                'ok': False, 'pid': new_pid,
                'error': 'unavailable', 'shard': 'west.db'})

            # Restoring the same file (same identity/inode) lets B retry the
            # very same page; the preflight did not consume it earlier.
            hidden.rename(west_in_candidate)
            b.send('NEXT\n')
            recovered = b.read_json()
            self.assertEqual(recovered['pid'], new_pid)
            self.assertEqual(recovered['rows'], [['west.db', 'next', 90]])
            self.assertFalse(recovered['done'])

            b.send('NEXT\n')
            tail = b.read_json()
            self.assertEqual(tail['rows'], [['west.db', 'tail', 80]])
            self.assertTrue(tail['done'])
        finally:
            if hidden.exists():
                hidden.rename(west_in_candidate)

        # Short Chinese acceptance summary with the observed runtime values.
        print('\n[验收] 第一次换代拒绝: 阻塞分片=%s, 旧工作进程 PID=%d'
              % (first.shard, old_pid))
        print('[验收] 保持 A/B 原连接接管成功: 新工作进程 PID=%d '
              '(旧 PID=%d 已退出并回收)' % (new_pid, old_pid))
        print('[验收] A 接管后在原连接依次收到两页: '
              '%s done=%s ; %s done=%s'
              % (a_page1['rows'][0], a_page1['done'],
                 a_page2['rows'][0], a_page2['done']))
        print('[验收] 移开候选视图 west.db 时 B 收到 unavailable(shard=west.db);'
              ' 放回同一文件后 B 重试得到行: %s'
              % (recovered['rows'][0],))

    def test_rejected_candidate_identity_mismatch_keeps_old_service(self):
        svc = self.start_service(view=self.board.old_view, page_size=1)
        old_pid = svc.status().pid
        a = self.connect(svc)
        self.open_reader(svc, a)
        a.send('NEXT\n')
        self.assertEqual(a.read_json()['rows'], [['east.db', 'lead', 100]])

        # Candidate directory has a same-basename west.db but a different
        # sealed identity: preflight must name west.db and reject.
        result = svc.rotate(self.board.bad_view)
        self.assertEqual(result.switched, False)
        self.assertEqual(result.shard, 'west.db')
        self.assertEqual(result.pid, old_pid)

        # The old worker still pages A's next row from the complete old view.
        a.send('NEXT\n')
        page = a.read_json()
        self.assertEqual(page['pid'], old_pid)
        self.assertEqual(page['rows'], [['west.db', 'next', 90]])

        # The same candidate view can be retried; swapping to the good view
        # now succeeds and the new worker serves the real west files.
        ok = svc.rotate(self.board.cand_view)
        self.assertTrue(ok.switched)
        self.assertIsNone(ok.shard)
        a.send('NEXT\n')
        page = a.read_json()
        self.assertEqual(page['pid'], ok.pid)
        self.assertEqual(page['rows'], [['west.db', 'tail', 80]])
        self.assertTrue(page['done'])

    def test_close_reclaims_listen_socket_and_worker(self):
        svc = self.start_service()
        pid = svc.status().pid
        client = self.connect(svc)
        self.open_reader(svc, client)
        svc.close()
        self.services.remove(svc)
        self.clients.remove(client)
        client.close()
        with self.assertRaises(OSError):
            socket.create_connection(svc.address, timeout=2)
        assert_pid_reaped(self, pid)
        # A second close is harmless.
        svc.close()

    def test_rotate_back_and_forth_keeps_connection_and_reaps(self):
        svc = self.start_service(view=self.board.old_view, page_size=1)
        p0 = svc.status().pid
        a = self.connect(svc)
        self.open_reader(svc, a)
        a.send('NEXT\n')
        self.assertEqual(a.read_json()['rows'], [['east.db', 'lead', 100]])

        to_cand = svc.rotate(self.board.cand_view)
        self.assertTrue(to_cand.switched)
        p1 = to_cand.pid
        self.assertNotEqual(p1, p0)
        assert_pid_reaped(self, p0)

        a.send('NEXT\n')
        page = a.read_json()
        self.assertEqual(page['pid'], p1)
        self.assertEqual(page['rows'], [['west.db', 'next', 90]])

        # Rotate back to the complete old view on the same connection.
        to_old = svc.rotate(self.board.old_view)
        self.assertTrue(to_old.switched)
        p2 = to_old.pid
        self.assertNotIn(p2, (p0, p1))
        assert_pid_reaped(self, p1)

        a.send('NEXT\n')
        page = a.read_json()
        self.assertEqual(page['pid'], p2)
        self.assertEqual(page['rows'], [['west.db', 'tail', 80]])
        self.assertTrue(page['done'])

    def test_concurrent_rotates_are_serialized(self):
        svc = self.start_service()
        p0 = svc.status().pid
        results, errors = [], []

        def do_rotate():
            try:
                results.append(svc.rotate(self.board.cand_view))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=do_rotate) for _ in range(3)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
            self.assertFalse(thread.is_alive())

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 3)
        self.assertTrue(all(result.switched for result in results))
        pids = [result.pid for result in results]
        self.assertEqual(len(set(pids)), 3)
        # The initial worker and every superseded candidate are reaped;
        # exactly the currently effective PID stays alive.
        final_pid = svc.status().pid
        self.assertIn(final_pid, pids)
        assert_pid_reaped(self, p0)
        for pid in pids:
            if pid != final_pid:
                assert_pid_reaped(self, pid)
        try:
            os.kill(final_pid, 0)
        except ProcessLookupError:
            self.fail('the final worker must stay alive until service close')


if __name__ == '__main__':
    unittest.main(verbosity=2)
