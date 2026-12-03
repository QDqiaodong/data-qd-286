"""Loopback rank service with connection-preserving worker rotation.

Architecture
------------
``RankService`` runs inside the operator/test process as a small supervisor:

* it owns the only listening socket (``127.0.0.1``, system-assigned port) and
  every accepted TCP client connection;
* a single selector thread frames the line protocol, keeps per-connection
  incomplete-frame buffers (the observable ``partial_bytes``) and the
  connection -> catalog cursor binding;
* all command execution happens in a *different, real worker process* running
  ``rank_service.py --worker``.  The worker opens the existing ``RankCatalog``
  and reads the physical shard files from the service's current view
  directory as ``view / descriptor basename``, reusing each catalog
  descriptor's identity and the stock :func:`read_fragment` semantics.

``rotate(view)`` marshals a rotation task onto the selector thread, so the
cutover happens at an explicit command boundary: every complete command
already parsed has completed its synchronous worker RPC (and therefore every
committed ``NEXT`` cursor position is durable in the catalog database),
while incomplete frames stay in the supervisor's per-connection buffers and
are never executed early.  A fresh candidate worker first runs a
non-advancing real read/identity preflight for every open reader's next
page against the new view.  Only when all of them succeed is the worker
handle swapped and the old worker gracefully shut down and reaped; a
failed preflight reaps the candidate and leaves the old worker, connections,
positions and buffered input exactly as they were.

Python 3.9+ standard library only.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import queue
import select
import selectors
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path
from typing import NamedTuple, Optional

# When this file is launched as ``python rank_service.py --worker`` under
# ``-I`` (which implies ``-P`` on Python 3.11+), the script directory is not
# automatically put on ``sys.path``; make the sibling ``ranking`` module
# importable in both the imported and the script-launched cases.
_PROJECT_DIR = str(Path(__file__).resolve().parent)
if _PROJECT_DIR not in sys.path:
    sys.path.insert(0, _PROJECT_DIR)

from ranking import RankCatalog, RankingUnavailable, read_fragment  # noqa: E402

HOST = '127.0.0.1'
MAX_CONNECTIONS = 8
# A line that keeps accumulating past this many bytes without a newline is
# a protocol abuse/desync: the connection is closed and its reader released.
MAX_FRAME_BYTES = 64
WORKER_START_TIMEOUT = 20.0
WORKER_RPC_TIMEOUT = 30.0
CLOSE_JOIN_TIMEOUT = 15.0


class RotateResult(NamedTuple):
    """Outcome of :meth:`RankService.rotate`.

    ``pid`` is always the OS PID of the worker effective after the call:
    the old worker when ``switched`` is false, the new candidate when true.
    ``shard`` names one blocking fragment basename on rejection and is
    ``None`` after a successful takeover.
    """

    switched: bool
    pid: int
    shard: Optional[str]


class ServiceStatus(NamedTuple):
    """Read-only diagnostic snapshot from :meth:`RankService.status`."""

    pid: int
    partial_bytes: int


def view_read_factory(view):
    """Build the ``read`` callback that pins physical reads to ``view``.

    Catalog descriptors carry the registered (possibly stale or foreign)
    absolute paths; every actual read is redirected to
    ``view / Path(descriptor.path).name`` while keeping the descriptor's
    bound identity (and shard ceiling / fragment row count), so
    :func:`read_fragment` performs exactly its normal identity verification
    against the file mounted in the given view directory.
    """

    view = Path(view)

    def read_view(descriptor, after, limit):
        redirected = dataclasses.replace(
            descriptor, path=view / Path(descriptor.path).name)
        return read_fragment(redirected, after, limit)

    return read_view


# --- Worker process ---------------------------------------------------------

def worker_main(catalog_path: str, view: str, page_size: int) -> None:
    """Executed inside the real ranking worker process.

    Speaks one JSON request/response line per command on stdin/stdout.
    Every response carries this process's own OS PID.
    """
    catalog = RankCatalog(catalog_path)
    read_view = view_read_factory(view)
    pid = os.getpid()
    stdout = sys.stdout

    def emit(payload):
        stdout.write(json.dumps(payload, ensure_ascii=False,
                                separators=(',', ':')) + '\n')
        stdout.flush()

    try:
        for raw_line in sys.stdin:
            try:
                request = json.loads(raw_line)
                op = request.get('op')
                if op == 'ping':
                    response = {'ok': True, 'pid': pid}
                elif op == 'open':
                    token = catalog.open_cursor()
                    # ``token`` is supervisor-private; the client-facing
                    # OPEN response is assembled by the supervisor.
                    response = {'ok': True, 'pid': pid, 'token': token}
                elif op == 'next':
                    page = catalog.next_page(
                        request['token'], page_size, read=read_view)
                    response = {
                        'ok': True,
                        'pid': pid,
                        'rows': [[origin, item, score]
                                 for origin, item, score in page.rows],
                        'done': bool(page.done),
                    }
                elif op == 'close':
                    try:
                        catalog.close_cursor(request['token'])
                    except ValueError:
                        # Already gone (e.g. cursor table rebuilt): idempotent.
                        pass
                    response = {'ok': True, 'pid': pid}
                elif op == 'preflight':
                    # Non-advancing real reads for every live reader.  Every
                    # token is checked even after one blocks; only the first
                    # blocking basename (in connection order) is reported.
                    blocked = None
                    checked = 0
                    for token in request.get('readers', ()):  # noqa: B007
                        checked += 1
                        try:
                            catalog.preview_next_page(
                                token, page_size, read=read_view)
                        except RankingUnavailable as error:
                            if blocked is None:
                                blocked = error.shard
                        except Exception:  # noqa: BLE001
                            traceback.print_exc()
                            if blocked is None:
                                blocked = 'catalog'
                    if blocked is not None:
                        response = {'ok': False, 'pid': pid,
                                    'error': 'unavailable', 'shard': blocked,
                                    'checked': checked}
                    else:
                        response = {'ok': True, 'pid': pid,
                                    'checked': checked}
                elif op == 'quit':
                    break
                else:
                    response = {'ok': False, 'pid': pid,
                                'error': 'invalid'}
            except RankingUnavailable as error:
                response = {'ok': False, 'pid': pid,
                            'error': 'unavailable', 'shard': error.shard}
            except Exception:  # noqa: BLE001 - never kill the worker on a command
                traceback.print_exc()
                response = {'ok': False, 'pid': pid, 'error': 'invalid'}
            emit(response)
    finally:
        catalog.close()


def _worker_entry(argv=None) -> None:
    parser = argparse.ArgumentParser(description='RankService worker process')
    parser.add_argument('--worker', action='store_true',
                        help='internal: run the worker loop')
    parser.add_argument('--catalog', required=True)
    parser.add_argument('--view', required=True)
    parser.add_argument('--page-size', type=int, required=True)
    args = parser.parse_args(argv)
    if not args.worker:
        parser.error('this entry point is only used as rank_service --worker')
    worker_main(args.catalog, args.view, args.page_size)


# --- Supervisor side --------------------------------------------------------

class _Worker:
    """A spawned ranking worker process plus its line JSON control pipes."""

    def __init__(self, proc, stdin, stdout, log_file, log_path):
        self.proc = proc
        self.stdin = stdin
        self.stdout = stdout
        self.log_file = log_file
        self.log_path = log_path
        self.pid = proc.pid

    @classmethod
    def start(cls, catalog_path, view, page_size, workdir, seq):
        log_path = Path(workdir) / f'worker-{seq}.log'
        log_file = open(log_path, 'wb')
        command = [
            sys.executable, '-I', '-B', str(Path(__file__).resolve()),
            '--worker', '--catalog', str(catalog_path),
            '--view', str(view), '--page-size', str(page_size),
        ]
        try:
            proc = subprocess.Popen(
                command,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=log_file,
                cwd=str(Path(__file__).resolve().parent),
            )
        except BaseException:
            log_file.close()
            raise
        worker = cls(proc, proc.stdin, proc.stdout, log_file, log_path)
        try:
            response = worker.request({'op': 'ping'},
                                     timeout=WORKER_START_TIMEOUT)
        except Exception:
            worker.shutdown()
            raise RuntimeError(
                f'rank worker process failed to initialize for view {view}; '
                f'see {log_path}: {worker.log_tail()}') from None
        if not response.get('ok') or type(response.get('pid')) is not int:
            worker.shutdown()
            raise RuntimeError(
                f'rank worker did not acknowledge startup for view {view}: '
                f'{response!r}')
        worker.pid = response['pid']
        return worker

    def _readline_timeout(self, timeout):
        """Read one response line, bounding the wait with select()."""
        deadline = time.monotonic() + timeout
        fd = self.stdout.fileno()
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            ready, _, _ = select.select([fd], [], [], remaining)
            if not ready:
                return None
            line = self.stdout.readline()
            if line == b'' or line.endswith(b'\n'):
                return line

    def request(self, payload, timeout=WORKER_RPC_TIMEOUT):
        data = (json.dumps(payload, ensure_ascii=False,
                           separators=(',', ':')) + '\n').encode('utf-8')
        self.stdin.write(data)
        self.stdin.flush()
        line = self._readline_timeout(timeout)
        if line is None:
            raise RuntimeError('rank worker response timed out')
        if not line:
            raise RuntimeError('rank worker closed its stdout')
        return json.loads(line.decode('utf-8'))

    def log_tail(self, limit=1200):
        try:
            raw = Path(self.log_path).read_bytes()[-limit:]
            return raw.decode('utf-8', 'replace').strip()[-600:]
        except OSError:
            return ''

    def shutdown(self):
        """Gracefully stop the worker (EOF on stdin) and reap it."""
        proc = self.proc
        if proc.poll() is None:
            try:
                self.stdin.close()
            except OSError:
                pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        for handle in (self.stdin, self.stdout):
            try:
                handle.close()
            except OSError:
                pass
        try:
            self.log_file.close()
        except OSError:
            pass


class _Conn:
    __slots__ = ('cid', 'sock', 'peer', 'buf', 'token')

    def __init__(self, cid, sock, peer):
        self.cid = cid
        self.sock = sock
        self.peer = peer
        self.buf = bytearray()
        self.token = None


class RankService:
    """Loopback JSON-line rank service with seamless :meth:`rotate`.

    Parameters
    ----------
    catalog_path:
        Path to an existing ``RankCatalog`` database (created by
        :meth:`RankCatalog.create` or reopened).
    view:
        Absolute path to a directory whose ``<fragment basename>`` files are
        the physical mount for the catalog's registered descriptors.  Actual
        paging reads only these files.
    page_size:
        1..32 plain ``int``; booleans are rejected.
    """

    def __init__(self, catalog_path, view, page_size):
        if type(page_size) is not int or not 1 <= page_size <= 32:
            raise ValueError(
                'page_size must be an integer from 1 to 32; booleans are rejected')
        catalog_path = Path(catalog_path).absolute()
        if not catalog_path.is_file():
            raise ValueError(f'no catalog database at {catalog_path}')
        view = Path(view)
        if not view.is_absolute():
            raise ValueError('view must be an absolute path directory')
        if not view.is_dir():
            raise ValueError(f'view directory does not exist: {view}')

        self._catalog_path = catalog_path
        self._page_size = page_size
        self._workdir = Path(tempfile.mkdtemp(prefix='rank-service-'))
        self._tasks = queue.Queue()
        self._stop = threading.Event()
        self._shutdown_done = threading.Event()
        self._close_lock = threading.Lock()
        self._close_started = False

        self._conns = {}
        self._next_cid = 1
        self._partial_bytes = 0
        self._seq = 0

        self._listen = None
        self._wake_r = self._wake_w = None
        self._selector = None
        self._thread = None
        self._worker = None
        try:
            # The first real worker serves the initial view.  Its ping also
            # proves the process came up and gives its authoritative PID.
            self._worker = _Worker.start(
                self._catalog_path, view, self._page_size,
                self._workdir, self._seq)
            self._current_view = view

            self._listen = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self._listen.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self._listen.bind((HOST, 0))
            self._listen.listen(16)
            self._listen.setblocking(False)
            self.address = self._listen.getsockname()

            self._wake_r, self._wake_w = os.pipe()
            os.set_blocking(self._wake_r, False)
            self._selector = selectors.DefaultSelector()
            self._selector.register(self._listen, selectors.EVENT_READ)
            self._selector.register(self._wake_r, selectors.EVENT_READ)

            self._thread = threading.Thread(
                target=self._run_loop, name='rank-service-io', daemon=True)
            self._thread.start()
        except BaseException:
            self._abort_init()
            raise

    def _abort_init(self):
        """Reclaim everything a failed ``__init__`` may have created."""
        if self._thread is not None:
            self._stop.set()
            try:
                self._thread.join(timeout=2)
            except Exception:  # noqa: BLE001
                pass
        if self._selector is not None:
            try:
                self._selector.close()
            except OSError:
                pass
        if self._listen is not None:
            try:
                self._listen.close()
            except OSError:
                pass
        for fd in (self._wake_r, self._wake_w):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
        if self._worker is not None:
            try:
                self._worker.shutdown()
            except Exception:  # noqa: BLE001
                pass
        shutil.rmtree(self._workdir, ignore_errors=True)

    # -- public API --------------------------------------------------------

    def status(self):
        """Read-only diagnostic snapshot (PID of the active worker)."""
        return ServiceStatus(pid=self._worker.pid,
                             partial_bytes=self._partial_bytes)

    def rotate(self, view):
        """Try to hand the service to a fresh worker mounted at ``view``.

        Returns a :class:`RotateResult`.  A missing/unreadable/identity-bad
        file for any open reader's next page yields ``switched=False`` with
        the blocking basename and leaves the current worker serving.  A
        candidate worker that cannot initialize raises ``RuntimeError`` and
        likewise leaves the old service intact.  Rotations are serialized
        through the single IO thread.
        """
        with self._close_lock:
            if self._close_started:
                raise RuntimeError('RankService is closed')
        view = Path(view)
        if not view.is_absolute():
            raise ValueError('rotate view must be an absolute path directory')
        if not view.is_dir():
            raise ValueError(f'candidate view directory does not exist: {view}')

        box = {}
        completed = threading.Event()
        self._tasks.put(('rotate', view, box, completed))
        self._wake_io()
        if not completed.wait(timeout=120):
            raise RuntimeError('rank service rotation did not finish in time')
        if 'error' in box:
            raise box['error']
        return box['result']

    def close(self):
        """Reclaim the listening socket, every client connection and workers."""
        with self._close_lock:
            if not self._close_started:
                self._close_started = True
                self._stop.set()
                self._wake_io()
        self._shutdown_done.wait(timeout=CLOSE_JOIN_TIMEOUT + 5)
        self._thread.join(timeout=CLOSE_JOIN_TIMEOUT)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    # -- IO thread ---------------------------------------------------------

    def _wake_io(self):
        try:
            os.write(self._wake_w, b'x')
        except OSError:
            pass

    def _run_loop(self):
        try:
            while not self._stop.is_set():
                try:
                    events = self._selector.select(timeout=0.5)
                except OSError:
                    break
                for key, _mask in events:
                    try:
                        if key.fileobj is self._listen:
                            self._accept_connections()
                        elif key.fileobj is self._wake_r:
                            self._drain_wake_pipe()
                        else:
                            self._read_client(key.data)
                    except Exception:  # noqa: BLE001 - keep serving
                        traceback.print_exc()
                # Control tasks run only after every currently ready socket
                # event has been framed and dispatched synchronously, which
                # defines the explicit command boundary for a rotation.
                self._drain_tasks()
        finally:
            self._shutdown_all()
            self._shutdown_done.set()

    def _drain_wake_pipe(self):
        try:
            while os.read(self._wake_r, 4096):
                pass
        except BlockingIOError:
            pass
        except OSError:
            pass

    def _drain_tasks(self):
        while True:
            try:
                task = self._tasks.get_nowait()
            except queue.Empty:
                return
            kind = task[0]
            if kind == 'rotate':
                _kind, view, box, completed = task
                try:
                    box['result'] = self._rotate_on_loop(view)
                except Exception as error:  # noqa: BLE001 - deliver to caller
                    box['error'] = error
                finally:
                    completed.set()

    def _accept_connections(self):
        while True:
            try:
                sock, peer = self._listen.accept()
            except BlockingIOError:
                return
            except OSError:
                return
            if len(self._conns) >= MAX_CONNECTIONS:
                # Capacity is eight live client connections; excess accepts
                # are closed immediately.
                try:
                    sock.close()
                except OSError:
                    pass
                continue
            conn = _Conn(self._next_cid, sock, peer)
            self._next_cid += 1
            self._conns[conn.cid] = conn
            self._selector.register(sock, selectors.EVENT_READ, data=conn)
            self._refresh_partial()

    def _read_client(self, conn):
        try:
            data = conn.sock.recv(65536)
        except OSError:
            self._drop_conn(conn, release_reader=True)
            return
        if not data:
            self._drop_conn(conn, release_reader=True)
            return
        conn.buf.extend(data)
        self._process_frames(conn)
        self._refresh_partial()

    def _process_frames(self, conn):
        while True:
            newline = conn.buf.find(b'\n')
            if newline < 0:
                if len(conn.buf) > MAX_FRAME_BYTES:
                    # No newline after more than 64 accumulated bytes:
                    # reject the connection and release its reader.
                    self._drop_conn(conn, release_reader=True)
                return
            line = bytes(conn.buf[:newline])
            del conn.buf[:newline + 1]
            if line.endswith(b'\r'):  # tolerate CRLF line endings
                line = line[:-1]
            self._handle_line(conn, line)
            if conn.cid not in self._conns:
                return

    def _handle_line(self, conn, line):
        try:
            command = line.decode('ascii')
        except UnicodeDecodeError:
            self._send_invalid(conn)
            return
        try:
            if command == 'OPEN':
                if conn.token is not None:
                    # Duplicate OPEN keeps the original reader position.
                    self._send_invalid(conn)
                    return
                response = self._worker.request({'op': 'open',
                                                 'cid': conn.cid})
                if not response.get('ok') or 'token' not in response:
                    self._send_invalid(conn)
                    return
                conn.token = response['token']
                self._send_json(conn, {'ok': True, 'pid': response['pid']})
            elif command == 'NEXT':
                if conn.token is None:
                    self._send_invalid(conn)
                    return
                response = self._worker.request(
                    {'op': 'next', 'token': conn.token})
                # The worker payload is already the exact client wire shape.
                self._send_json(conn, response)
            elif command == 'CLOSE':
                if conn.token is None:
                    self._send_invalid(conn)
                    return
                token = conn.token
                response = self._worker.request(
                    {'op': 'close', 'token': token})
                conn.token = None
                self._send_json(
                    conn, {'ok': True,
                           'pid': response.get('pid', self._worker.pid)})
            else:
                # Unknown / non-command complete frame: reject without
                # touching the reader position.
                self._send_invalid(conn)
        except Exception:  # noqa: BLE001
            traceback.print_exc()
            self._send_invalid(conn)

    def _send_json(self, conn, payload):
        data = (json.dumps(payload, ensure_ascii=False,
                           separators=(',', ':')) + '\n').encode('utf-8')
        try:
            conn.sock.sendall(data)
        except OSError:
            # A failed write means the client connection is gone; release
            # its bound reader exactly like a read-side disconnect.
            self._drop_conn(conn, release_reader=True)

    def _send_invalid(self, conn):
        self._send_json(conn, {'ok': False, 'pid': self._worker.pid,
                               'error': 'invalid'})

    def _drop_conn(self, conn, release_reader):
        if self._conns.pop(conn.cid, None) is None:
            return
        try:
            self._selector.unregister(conn.sock)
        except (KeyError, ValueError, OSError):
            pass
        try:
            conn.sock.close()
        except OSError:
            pass
        if release_reader and conn.token is not None:
            token = conn.token
            conn.token = None
            try:
                self._worker.request({'op': 'close', 'token': token},
                                     timeout=5)
            except Exception:  # noqa: BLE001 - best-effort reader release
                traceback.print_exc()
        self._refresh_partial()

    def _refresh_partial(self):
        self._partial_bytes = sum(len(conn.buf)
                                  for conn in self._conns.values())

    # -- rotation ----------------------------------------------------------

    def _rotate_on_loop(self, view):
        # Every command dispatched by this thread is a synchronous RPC that
        # completed before the task queue was drained, so the active worker
        # is quiescent and all committed cursor advances are visible in the
        # shared catalog database.  The connection buffers and token bindings
        # live in the supervisor and are untouched by the worker swap.
        readers = [(cid, conn.token)
                   for cid, conn in sorted(self._conns.items())
                   if conn.token is not None]

        self._seq += 1
        candidate = _Worker.start(
            self._catalog_path, view, self._page_size,
            self._workdir, self._seq)
        try:
            preflight = candidate.request(
                {'op': 'preflight',
                 'readers': [token for _cid, token in readers]},
                timeout=WORKER_RPC_TIMEOUT)
        except Exception:
            candidate.shutdown()
            raise RuntimeError('candidate view preflight failed') from None

        if not preflight.get('ok'):
            # Reject the takeover: recycle the candidate and keep the old
            # worker, every connection, cursor position and half frame.
            shard = preflight.get('shard') or 'unknown'
            candidate.shutdown()
            return RotateResult(switched=False, pid=self._worker.pid,
                                shard=str(shard))

        old_worker = self._worker
        self._worker = candidate
        self._current_view = view
        # Only now does the old process exit and get reaped; rotate() does
        # not return until that has happened.
        old_worker.shutdown()
        return RotateResult(switched=True, pid=candidate.pid, shard=None)

    # -- teardown ----------------------------------------------------------

    def _shutdown_all(self):
        for conn in list(self._conns.values()):
            try:
                self._selector.unregister(conn.sock)
            except (KeyError, ValueError, OSError):
                pass
            try:
                conn.sock.close()
            except OSError:
                pass
            conn.token = None
        self._conns.clear()
        self._partial_bytes = 0
        try:
            self._selector.close()
        except OSError:
            pass
        try:
            self._listen.close()
        except OSError:
            pass
        for fd in (self._wake_r, self._wake_w):
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            self._worker.shutdown()
        except Exception:  # noqa: BLE001
            traceback.print_exc()
        shutil.rmtree(self._workdir, ignore_errors=True)


if __name__ == '__main__':
    _worker_entry()
