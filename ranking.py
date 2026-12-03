"""Certify exact global rankings using sealed shard score bounds."""
import hashlib
import heapq
import os
import sqlite3
import threading
import uuid
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple


class RankingUnavailable(Exception):
    def __init__(self, shard):
        self.shard = shard
        super().__init__(f'ranking cannot be certified without {shard}')


class LayoutRejected(Exception):
    """A candidate layout failed verification and was not published."""

    def __init__(self, reason, fragment=None):
        self.reason = reason
        self.fragment = fragment
        if reason == 'unavailable':
            message = f'layout fragment {fragment} is unreadable or fails identity'
        else:
            message = 'candidate layout is not equivalent to the current layout'
        super().__init__(message)


class ScoreConflict(Exception):
    """Two different values were submitted for one identity at the same revision."""

    def __init__(self, origin, item, revision):
        self.origin = origin
        self.item = item
        self.revision = revision
        super().__init__(
            f'conflicting score for {(origin, item)!r} at revision {revision}')


@dataclass(frozen=True)
class Shard:
    path: Path
    identity: str
    ceiling: int


def seal(path, rows):
    path = Path(path).absolute()
    identity = uuid.uuid4().hex
    with TemporaryDirectory(dir=path.parent) as staging:
        staged = Path(staging) / 'shard.db'
        with closing(sqlite3.connect(staged)) as db, db:
            db.execute('CREATE TABLE scores (item TEXT PRIMARY KEY, score INTEGER NOT NULL)')
            db.execute('CREATE INDEX ranked ON scores(score DESC, item)')
            for item, score in rows:
                if not isinstance(item, str) or not item or type(score) is not int:
                    raise ValueError('expected a nonempty item and integer score')
                db.execute('INSERT INTO scores VALUES (?,?)', (item, score))
            ceiling, = db.execute('SELECT MAX(score) FROM scores').fetchone()
            if ceiling is None:
                raise ValueError('empty shard')
            db.execute('CREATE TABLE manifest (identity TEXT NOT NULL, ceiling INTEGER NOT NULL)')
            db.execute('INSERT INTO manifest VALUES (?,?)', (identity, ceiling))
        os.link(staged, path)
    return Shard(path, identity, ceiling)


@dataclass(frozen=True)
class Ranking:
    rows: tuple
    read: tuple
    skipped: tuple


def top(shards, count):
    if type(count) is not int or not 1 <= count <= 10000:
        raise ValueError('count must be an integer from 1 to 10000')
    shards = tuple(shards)
    if len({s.path for s in shards}) != len(shards) or len({s.path.name for s in shards}) != len(shards):
        raise ValueError('shard basenames must be distinct')
    leaders = []
    checked, skipped = [], []
    for shard in sorted(shards, key=lambda s: (-s.ceiling, s.path.name)):
        # Equal scores can still change the selected item through the tie-break.
        if len(leaders) == count and shard.ceiling < -leaders[-1][0]:
            skipped.append(shard.path.name)
            continue
        try:
            uri = shard.path.as_uri() + '?mode=ro'
            with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
                meta = db.execute('SELECT identity,ceiling FROM manifest').fetchone()
                if meta != (shard.identity, shard.ceiling):
                    raise RankingUnavailable(shard.path.name)
                incoming = [(-score, shard.path.name, item) for item, score in db.execute(
                    'SELECT item,score FROM scores ORDER BY score DESC,item LIMIT ?', (count,))]
        except sqlite3.DatabaseError as error:
            raise RankingUnavailable(shard.path.name) from error
        leaders = heapq.nsmallest(count, leaders + incoming)
        checked.append(shard.path.name)
    return Ranking(tuple((source, item, -score) for score, source, item in leaders), tuple(checked), tuple(skipped))


@dataclass(frozen=True)
class Fragment:
    """Descriptor of an immutable fragment file written by seal_fragment."""

    path: Path
    identity: str
    rows: int


@dataclass(frozen=True)
class Page:
    """One exact page of logical rows; done is true once nothing remains."""

    rows: tuple
    done: bool


class RepackResult(NamedTuple):
    """Outcome of one rolling repack step.

    ``retire`` lists absolute paths that still exist and are safe to delete
    (every row in them has another verified physical copy outside the list),
    sorted by path.  ``done`` is true only when every target is a complete
    readable fragment and all old/transit files have been reclaimed; then
    ``fragments`` holds the target descriptors in ``begin_repack`` input order.
    """

    retire: tuple
    done: bool
    fragments: tuple


MAX_LAYOUT_FRAGMENTS = 32
MAX_FRAGMENT_ROWS = 4096
MAX_OPEN_CURSORS = 16
MAX_NAME_BYTES = 256
MIN_SCORE = -(2 ** 63)
MAX_SCORE = 2 ** 63 - 1
MAX_SCORE_CHANGES = 256
MAX_QUEUES = 6
MAX_SEATS = 16
MAX_PREFIXES = 8
MAX_ORIGIN_CAP = 16
MAX_REPACK_TARGETS = 32
MAX_REPACK_TRANSIT_FILES = 1024
REPACK_WORKDIR_PREFIX = '.repack-'


def _check_name(value, field):
    if not isinstance(value, str) or not 1 <= len(value.encode('utf-8')) <= MAX_NAME_BYTES:
        raise ValueError(f'{field} must be a nonempty string of at most 256 UTF-8 bytes')


def _check_score(value):
    if type(value) is not int or not MIN_SCORE <= value <= MAX_SCORE:
        raise ValueError('score must be a signed 64-bit integer')


def _sort_key(row):
    origin, item, score = row
    return (-score, origin, item)


def seal_fragment(path, rows):
    """Publish an immutable fragment file of (origin, item, score) rows."""
    path = Path(path).absolute()
    identity = uuid.uuid4().hex
    with TemporaryDirectory(dir=path.parent) as staging:
        staged = Path(staging) / 'fragment.db'
        with closing(sqlite3.connect(staged)) as db, db:
            db.execute('CREATE TABLE fragment_rows (origin TEXT NOT NULL, item TEXT NOT NULL,'
                       ' score INTEGER NOT NULL, PRIMARY KEY (origin, item))')
            db.execute('CREATE INDEX ranked ON fragment_rows(score DESC, origin, item)')
            count = 0
            for row in rows:
                try:
                    origin, item, score = row
                except (TypeError, ValueError):
                    raise ValueError('expected (origin, item, score) rows') from None
                _check_name(origin, 'origin')
                _check_name(item, 'item')
                _check_score(score)
                try:
                    db.execute('INSERT INTO fragment_rows VALUES (?,?,?)', (origin, item, score))
                except sqlite3.IntegrityError:
                    raise ValueError(f'duplicate logical row {(origin, item)!r} in one fragment') from None
                count += 1
                if count > MAX_FRAGMENT_ROWS:
                    raise ValueError('a fragment holds at most 4096 rows')
            if not count:
                raise ValueError('empty fragment')
            db.execute('CREATE TABLE manifest (identity TEXT NOT NULL, rows INTEGER NOT NULL)')
            db.execute('INSERT INTO manifest VALUES (?,?)', (identity, count))
        os.link(staged, path)
    return Fragment(path, identity, count)


def read_fragment(fragment, after, limit):
    """Return up to limit logical rows of one layout file strictly after `after`.

    `after=None` starts from the beginning; otherwise `after` is a complete
    logical row (origin, item, score) and that row plus everything before it
    is excluded.  A missing, unreadable or identity-mismatched file raises
    RankingUnavailable naming the file basename.
    """
    if isinstance(fragment, Shard):
        kind = 'shard'
    elif isinstance(fragment, Fragment):
        kind = 'fragment'
    else:
        raise ValueError('expected a Shard or Fragment descriptor')
    if after is not None:
        try:
            after_origin, after_item, after_score = after
        except (TypeError, ValueError):
            raise ValueError('after must be None or a complete (origin, item, score) row') from None
        if (not isinstance(after_origin, str) or not isinstance(after_item, str)
                or type(after_score) is not int):
            raise ValueError('after must be None or a complete (origin, item, score) row')
    if type(limit) is not int or limit < 1:
        raise ValueError('limit must be a positive integer')
    path = Path(fragment.path).absolute()
    name = path.name
    try:
        uri = path.as_uri() + '?mode=ro'
        with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
            if kind == 'shard':
                meta = db.execute('SELECT identity,ceiling FROM manifest').fetchone()
                if meta != (fragment.identity, fragment.ceiling):
                    raise RankingUnavailable(name)
                if after is None:
                    found = db.execute('SELECT item,score FROM scores ORDER BY score DESC,item LIMIT ?',
                                       (limit,)).fetchall()
                else:
                    found = db.execute(
                        'SELECT item,score FROM scores WHERE score<?'
                        ' OR (score=? AND (?>? OR (?=? AND item>?)))'
                        ' ORDER BY score DESC,item LIMIT ?',
                        (after_score, after_score, name, after_origin,
                         name, after_origin, after_item, limit)).fetchall()
                return tuple((name, item, score) for item, score in found)
            meta = db.execute('SELECT identity,rows FROM manifest').fetchone()
            if meta != (fragment.identity, fragment.rows):
                raise RankingUnavailable(name)
            if after is None:
                found = db.execute('SELECT origin,item,score FROM fragment_rows'
                                   ' ORDER BY score DESC,origin,item LIMIT ?', (limit,)).fetchall()
            else:
                found = db.execute(
                    'SELECT origin,item,score FROM fragment_rows WHERE score<?'
                    ' OR (score=? AND origin>?) OR (score=? AND origin=? AND item>?)'
                    ' ORDER BY score DESC,origin,item LIMIT ?',
                    (after_score, after_score, after_origin,
                     after_score, after_origin, after_item, limit)).fetchall()
            return tuple(found)
    except sqlite3.DatabaseError as error:
        raise RankingUnavailable(name) from error


def _check_layout_paths(descriptors, catalog_path, retired_paths):
    if not 1 <= len(descriptors) <= MAX_LAYOUT_FRAGMENTS:
        raise ValueError('a layout holds between 1 and 32 nonempty fragments')
    paths = [Path(descriptor.path).absolute() for descriptor in descriptors]
    if len(set(paths)) != len(paths) or len({path.name for path in paths}) != len(paths):
        raise ValueError('fragment paths and basenames must be distinct within a layout')
    if catalog_path in paths:
        raise ValueError('fragment paths must differ from the catalog database')
    if set(paths) & set(retired_paths):
        raise ValueError('fragment paths must differ from the current layout')


def _verified_rows(descriptor):
    """Read one layout file in full, checking identity, shape and ranges."""
    try:
        rows = read_fragment(descriptor, None, MAX_FRAGMENT_ROWS + 1)
    except RankingUnavailable as error:
        raise LayoutRejected('unavailable', error.shard) from None
    name = Path(descriptor.path).name
    if not rows:
        raise ValueError(f'fragment {name} is empty')
    if len(rows) > MAX_FRAGMENT_ROWS:
        raise ValueError(f'fragment {name} holds more than 4096 rows')
    for origin, item, score in rows:
        _check_name(origin, 'origin')
        _check_name(item, 'item')
        _check_score(score)
    return rows


def _descriptor(entry):
    slot, kind, path, identity, ceiling, nrows = entry
    if kind == 'shard':
        return Shard(Path(path), identity, ceiling)
    return Fragment(Path(path), identity, nrows)


class _Dinic:
    """Small integer max-flow solver used by the allocation planner."""

    def __init__(self, nodes):
        self.nodes = nodes
        self.graph = [[] for _ in range(nodes)]

    def add(self, source, target, capacity):
        forward = [target, capacity, len(self.graph[target])]
        backward = [source, 0, len(self.graph[source])]
        self.graph[source].append(forward)
        self.graph[target].append(backward)

    def max_flow(self, source, sink):
        total = 0
        while True:
            level = [-1] * self.nodes
            level[source] = 0
            queue = [source]
            for node in queue:
                for target, capacity, _ in self.graph[node]:
                    if capacity > 0 and level[target] < 0:
                        level[target] = level[node] + 1
                        queue.append(target)
            if level[sink] < 0:
                return total
            position = [0] * self.nodes

            def push(node, limit):
                if node == sink:
                    return limit
                edges = self.graph[node]
                while position[node] < len(edges):
                    edge = edges[position[node]]
                    target, capacity, reverse = edge
                    if capacity > 0 and level[target] == level[node] + 1:
                        sent = push(target, min(limit, capacity))
                        if sent:
                            edge[1] -= sent
                            self.graph[target][reverse][1] += sent
                            return sent
                    position[node] += 1
                return 0

            while True:
                sent = push(source, 1 << 62)
                if not sent:
                    break
                total += sent


def _flow_edges(row_specs, seats, caps, forced=frozenset(), fixed=None):
    """Build (nodes, source, sink, edges) for rows -> queues/origins -> sink.

    Each row spec is (origin, allowed queues); a row may be used at most once,
    a queue holds at most its seats, and an origin at most its cap.  Duplicate
    specs model separate logical rows that may compete for the same limits.
    Rows in `forced` carry a lower bound of one on their origin edge.  When a
    row index appears in `fixed`, it may only use that one queue, with a lower
    bound of one, so the flow must place it there.
    """
    fixed = fixed or {}
    queue_count = len(seats)
    row_count = len(row_specs)
    origins = sorted({origin for origin, _ in row_specs})
    origin_node = {origin: 1 + queue_count + row_count + index
                   for index, origin in enumerate(origins)}
    source = 0
    sink = 1 + queue_count + row_count + len(origins)
    edges = []
    for queue_index, capacity in enumerate(seats):
        if capacity > 0:
            edges.append((source, 1 + queue_index, 0, capacity))
    for index, (origin, allowed) in enumerate(row_specs):
        row_node = 1 + queue_count + index
        if index in fixed:
            queue_index = fixed[index]
            edges.append((1 + queue_index, row_node, 1, 1))
        else:
            for queue_index in allowed:
                if seats[queue_index] > 0:
                    edges.append((1 + queue_index, row_node, 0, 1))
        lower = 1 if index in forced or index in fixed else 0
        edges.append((row_node, origin_node[origin], lower, 1))
    for origin, node in origin_node.items():
        capacity = caps.get(origin, 0)
        if capacity > 0:
            edges.append((node, sink, 0, capacity))
    return sink + 1, source, sink, edges


def _max_flow(row_specs, seats, caps):
    nodes, source, sink, edges = _flow_edges(row_specs, seats, caps)
    solver = _Dinic(nodes)
    for start, end, _, high in edges:
        solver.add(start, end, high)
    return solver.max_flow(source, sink)


def _has_feasible_flow(row_specs, seats, caps, forced, fixed, value):
    """True if exactly `value` rows can be selected given forced/fixed rows."""
    nodes, source, sink, edges = _flow_edges(row_specs, seats, caps, forced, fixed)
    balance = [0] * nodes
    solver = _Dinic(nodes + 2)
    super_source, super_sink = nodes, nodes + 1
    for start, end, low, high in edges:
        if low > high:
            return False
        if high > low:
            solver.add(start, end, high - low)
        balance[start] -= low
        balance[end] += low
    # A sink->source edge pinned at the target value turns the s-t flow into
    # a circulation, so satisfying all lower bounds also fixes the total.
    balance[sink] -= value
    balance[source] += value
    required = 0
    for node, amount in enumerate(balance):
        if amount > 0:
            solver.add(super_source, node, amount)
            required += amount
        else:
            solver.add(node, super_sink, -amount)
    return solver.max_flow(super_source, super_sink) == required



class RankCatalog:
    """Persistent catalog publishing equivalent fragment layouts to paged readers.

    The catalog database stores the current layout (fragment descriptors plus
    the verified logical rows, used only as proof and positioning records) and
    every open reader's position, so readers survive close/reopen and layout
    replacement.  Rows actually delivered are always read fresh from the
    current layout files.
    """

    def __init__(self, path):
        path = Path(path).absolute()
        if not path.is_file():
            raise ValueError(f'no catalog database at {path}')
        self.path = path
        self._lock = threading.RLock()
        self._db = sqlite3.connect(str(path))
        try:
            version, = self._db.execute("SELECT value FROM meta WHERE key='version'").fetchone()
        except (sqlite3.DatabaseError, TypeError):
            self._db.close()
            raise ValueError(f'{path} is not a catalog database') from None
        if version != '1':
            self._db.close()
            raise ValueError(f'unsupported catalog version {version!r}')
        # Older catalogs gain the revision table on first open; untouched
        # revisions then read as 0 and no effective score exists yet.
        with self._db:
            self._db.execute('CREATE TABLE IF NOT EXISTS revisions (origin TEXT NOT NULL,'
                             ' item TEXT NOT NULL, revision INTEGER NOT NULL,'
                             ' score INTEGER, PRIMARY KEY (origin, item))')
            self._create_repack_schema()
        # Cached sealed-board commitment; only layout replacement can change it.
        self._board = None

    def _create_repack_schema(self):
        """Persistent rolling-repack plan state (catalog metadata only)."""
        self._db.execute(
            'CREATE TABLE IF NOT EXISTS repack_plan ('
            'id INTEGER PRIMARY KEY CHECK (id = 1), token TEXT NOT NULL,'
            ' workdir TEXT NOT NULL, status TEXT NOT NULL)')
        self._db.execute(
            'CREATE TABLE IF NOT EXISTS repack_targets ('
            'slot INTEGER PRIMARY KEY, path TEXT NOT NULL UNIQUE, nrows INTEGER NOT NULL)')
        self._db.execute(
            'CREATE TABLE IF NOT EXISTS repack_target_rows ('
            'target_slot INTEGER NOT NULL, origin TEXT NOT NULL, item TEXT NOT NULL,'
            ' score INTEGER NOT NULL, PRIMARY KEY (target_slot, origin, item))')
        # One relay cell per (current source slot, target slot) intersection;
        # its transit file holds exactly the rows of that intersection.
        self._db.execute(
            'CREATE TABLE IF NOT EXISTS repack_cells ('
            'source_slot INTEGER NOT NULL, target_slot INTEGER NOT NULL,'
            ' path TEXT NOT NULL UNIQUE, PRIMARY KEY (source_slot, target_slot))')
        self._db.execute(
            'CREATE TABLE IF NOT EXISTS repack_files ('
            'file_id INTEGER PRIMARY KEY AUTOINCREMENT, role TEXT NOT NULL,'
            ' path TEXT NOT NULL UNIQUE, identity TEXT NOT NULL, nrows INTEGER NOT NULL,'
            ' target_slot INTEGER, cell_source_slot INTEGER, cell_target_slot INTEGER)')
        self._db.execute(
            'CREATE TABLE IF NOT EXISTS repack_retire (path TEXT PRIMARY KEY)')

    @classmethod
    def create(cls, path, shards):
        """Register existing sealed shards as the first layout of a new catalog."""
        path = Path(path).absolute()
        shards = tuple(shards)
        for shard in shards:
            if not isinstance(shard, Shard):
                raise ValueError('create expects descriptors produced by seal')
        _check_layout_paths(shards, path, ())
        if path.exists():
            raise ValueError(f'catalog already exists at {path}')
        entries, layout_rows = [], []
        for slot, shard in enumerate(shards):
            rows = _verified_rows(shard)
            entries.append(('shard', str(Path(shard.path).absolute()), shard.identity,
                            shard.ceiling, len(rows)))
            layout_rows.extend((origin, item, score, slot) for origin, item, score in rows)
        with TemporaryDirectory(dir=path.parent) as staging:
            staged = Path(staging) / 'catalog.db'
            with closing(sqlite3.connect(staged)) as db, db:
                db.execute('CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
                db.execute("INSERT INTO meta VALUES ('version', '1')")
                db.execute('CREATE TABLE fragments (slot INTEGER PRIMARY KEY, kind TEXT NOT NULL,'
                           ' path TEXT NOT NULL, identity TEXT NOT NULL, ceiling INTEGER,'
                           ' nrows INTEGER NOT NULL)')
                db.execute('CREATE TABLE layout_rows (origin TEXT NOT NULL, item TEXT NOT NULL,'
                           ' score INTEGER NOT NULL, slot INTEGER NOT NULL,'
                           ' PRIMARY KEY (origin, item))')
                db.execute('CREATE INDEX layout_order ON layout_rows(score DESC, origin, item)')
                db.execute('CREATE TABLE cursors (token TEXT PRIMARY KEY, origin TEXT,'
                           ' item TEXT, score INTEGER)')
                db.executemany('INSERT INTO fragments VALUES (?,?,?,?,?,?)',
                               [(slot, *entry) for slot, entry in enumerate(entries)])
                db.executemany('INSERT INTO layout_rows VALUES (?,?,?,?)', layout_rows)
            try:
                os.link(staged, path)
            except FileExistsError:
                raise ValueError(f'catalog already exists at {path}') from None
        return cls(path)

    def _require_open(self):
        if self._db is None:
            raise ValueError('catalog is closed')

    def _origins(self):
        return {origin for origin, in self._db.execute('SELECT DISTINCT origin FROM layout_rows')}

    def apply_scores(self, changes):
        """Apply score corrections; returns how many revisions actually advanced.

        Each change is (origin, item, revision, score) where score is a signed
        64-bit integer or None to withdraw the row.  The batch is atomic: any
        ValueError (shape, range or unknown identity) or ScoreConflict leaves
        every stored value and revision untouched.
        """
        self._require_open()
        if not isinstance(changes, (list, tuple)):
            raise ValueError('changes must be a list or tuple')
        if not 1 <= len(changes) <= MAX_SCORE_CHANGES:
            raise ValueError(f'changes must hold between 1 and {MAX_SCORE_CHANGES} entries')
        parsed, seen = [], set()
        for change in changes:
            if not isinstance(change, (list, tuple)) or len(change) != 4:
                raise ValueError('each change must be (origin, item, revision, score)')
            origin, item, revision, score = change
            _check_name(origin, 'origin')
            _check_name(item, 'item')
            if type(revision) is not int or not 1 <= revision <= MAX_SCORE:
                raise ValueError('revision must be an integer from 1 to 2**63 - 1')
            if score is not None:
                _check_score(score)
            identity = (origin, item)
            if identity in seen:
                raise ValueError(f'duplicate logical identity {identity!r} in one batch')
            seen.add(identity)
            parsed.append((origin, item, revision, score))
        for origin, item, _, _ in parsed:
            if self._db.execute('SELECT 1 FROM layout_rows WHERE origin=? AND item=?',
                                (origin, item)).fetchone() is None:
                raise ValueError(f'unknown logical identity {(origin, item)!r}')
        advanced = 0
        with self._db:
            for origin, item, revision, score in parsed:
                current = self._db.execute(
                    'SELECT revision,score FROM revisions WHERE origin=? AND item=?',
                    (origin, item)).fetchone()
                current_revision = current[0] if current is not None else 0
                if revision < current_revision:
                    continue
                if revision == current_revision:
                    if current is None or current[1] != score:
                        raise ScoreConflict(origin, item, revision)
                    continue
                if current is None:
                    self._db.execute('INSERT INTO revisions VALUES (?,?,?,?)',
                                     (origin, item, revision, score))
                else:
                    self._db.execute('UPDATE revisions SET revision=?,score=?'
                                     ' WHERE origin=? AND item=?',
                                     (revision, score, origin, item))
                advanced += 1
        return advanced

    def _check_queues(self, queues):
        if not isinstance(queues, (list, tuple)):
            raise ValueError('queues must be a list or tuple')
        if not 1 <= len(queues) <= MAX_QUEUES:
            raise ValueError(f'queues must hold between 1 and {MAX_QUEUES} entries')
        spec, names = [], set()
        total = 0
        for entry in queues:
            if not isinstance(entry, (list, tuple)) or len(entry) != 4:
                raise ValueError('each queue must be (name, seats, minimum, prefixes)')
            name, seats, minimum, prefixes = entry
            _check_name(name, 'queue name')
            if name in names:
                raise ValueError('queue names must be distinct')
            names.add(name)
            if type(seats) is not int or not 1 <= seats <= MAX_SEATS:
                raise ValueError(f'seats must be an integer from 1 to {MAX_SEATS}')
            total += seats
            _check_score(minimum)
            if not isinstance(prefixes, (list, tuple)):
                raise ValueError('prefixes must be a list or tuple')
            if len(prefixes) > MAX_PREFIXES:
                raise ValueError(f'prefixes holds at most {MAX_PREFIXES} entries')
            for prefix in prefixes:
                _check_name(prefix, 'prefix')
            spec.append((name, seats, minimum, tuple(prefixes)))
        if total > MAX_SEATS:
            raise ValueError(f'the total number of seats must be at most {MAX_SEATS}')
        return spec

    def _check_caps(self, origin_caps):
        if not isinstance(origin_caps, dict):
            raise ValueError('origin_caps must be a dict')
        known = self._origins()
        caps = {}
        for origin, cap in origin_caps.items():
            if not isinstance(origin, str) or origin not in known:
                raise ValueError(f'unknown origin {origin!r}')
            if type(cap) is not int or not 0 <= cap <= MAX_ORIGIN_CAP:
                raise ValueError(f'origin cap must be an integer from 0 to {MAX_ORIGIN_CAP}')
            caps[origin] = cap
        return caps

    def _candidate_rows(self, threshold, prefixes, per_origin):
        """Best `per_origin[origin]` eligible rows of each origin.

        Eligibility is an effective score of at least `threshold` and an item
        starting with any prefix (an empty prefix list accepts every item).
        Only catalog metadata is read, so sealed fragment files may be absent.
        """
        if not per_origin:
            return []
        sql = ("SELECT l.origin, l.item,"
               " CASE WHEN r.revision IS NULL THEN l.score ELSE r.score END AS eff"
               " FROM layout_rows l LEFT JOIN revisions r"
               " ON r.origin=l.origin AND r.item=l.item"
               " WHERE (r.revision IS NULL OR r.score IS NOT NULL)"
               " AND CASE WHEN r.revision IS NULL THEN l.score ELSE r.score END >= ?")
        args = [threshold]
        if prefixes:
            sql += ' AND (' + ' OR '.join('substr(l.item,1,?)=?' for _ in prefixes) + ')'
            for prefix in prefixes:
                args.extend((len(prefix), prefix))
        sql += ' ORDER BY eff DESC, l.origin, l.item'
        counts, kept = {}, []
        cursor = self._db.execute(sql, args)
        while True:
            batch = cursor.fetchmany(1024)
            if not batch:
                break
            for origin, item, score in batch:
                limit = per_origin.get(origin, 0)
                if counts.get(origin, 0) < limit:
                    counts[origin] = counts.get(origin, 0) + 1
                    kept.append((origin, item, score))
        return kept

    def allocate(self, queues, origin_caps):
        """Plan seat allocation over the effective ranking.

        `queues` is a list of (queue, seats, minimum, prefixes); `origin_caps`
        maps logical origins to per-origin limits.  Returns, in queue order,
        ((queue, rows), ...) where rows are (origin, item, score) picks.  The
        plan is recomputed on every call and reads no sealed fragment file.
        """
        self._require_open()
        spec = self._check_queues(queues)
        caps = self._check_caps(origin_caps)
        total_seats = sum(item[1] for item in spec)
        # No queue can use more than its total seats, and no plan can use more
        # than an origin's cap, so this many best eligible rows per origin per
        # queue is a superset of every maximum plan.
        per_origin = {origin: min(total_seats, cap) for origin, cap in caps.items()
                      if cap > 0}
        pool = {}
        for _, _, minimum, prefixes in spec:
            for origin, item, score in self._candidate_rows(minimum, prefixes, per_origin):
                pool.setdefault((origin, item), (origin, item, score))
        ranked = sorted(pool.values(), key=_sort_key)
        allows = [[] for _ in ranked]
        for queue_index, (_, _, minimum, prefixes) in enumerate(spec):
            for index, (_, item, score) in enumerate(ranked):
                if score < minimum:
                    continue
                if prefixes and not any(item.startswith(prefix) for prefix in prefixes):
                    continue
                allows[index].append(queue_index)
        candidates = [(origin, tuple(allows[index]))
                      for index, (origin, item, score) in enumerate(ranked) if allows[index]]
        seats = [item[1] for item in spec]
        capacity = _max_flow(candidates, seats, caps)
        if not capacity:
            return tuple((name, ()) for name, *_ in spec)
        # Lexicographically smallest rank-index set: take each candidate in
        # rank order whenever a capacity-respecting completion still exists.
        chosen = set()
        for position in range(len(candidates)):
            if len(chosen) >= capacity:
                break
            trial = chosen | {position}
            if _has_feasible_flow(candidates, seats, caps, trial, None, capacity):
                chosen = trial
        # Lexicographically smallest placement: for each input queue in turn,
        # fill its seats left to right with the best-ranked still-unplaced
        # chosen row that still leaves every chosen row assignable.  When no
        # row can occupy the next seat, this queue's remaining seats stay empty
        # (empty sorts after any row), so we move to the next queue.
        selected = sorted(chosen)
        fixed = {}
        for queue_index, (_, seats_here, _, _) in enumerate(spec):
            for _ in range(seats_here):
                placed = None
                for position in selected:
                    if position in fixed or queue_index not in candidates[position][1]:
                        continue
                    trial = {**fixed, position: queue_index}
                    if _has_feasible_flow(candidates, seats, caps, chosen, trial, capacity):
                        placed = position
                        break
                if placed is None:
                    break
                fixed[placed] = queue_index
        assignment = [[] for _ in spec]
        for position, queue_index in fixed.items():
            origin, item, score = ranked[position]
            assignment[queue_index].append((origin, item, score))
        return tuple((name, tuple(sorted(rows, key=_sort_key)))
                     for (name, *_), rows in zip(spec, assignment))

    def _layout(self):
        return self._db.execute(
            'SELECT slot,kind,path,identity,ceiling,nrows FROM fragments ORDER BY slot').fetchall()

    def replace(self, fragments):
        """Verify and publish a complete new layout; returns the retired paths.

        Both the current layout files and the candidate files are re-read in
        full and checked against their descriptors before anything changes.
        """
        self._require_open()
        with self._lock:
            if self._active_repack() is not None:
                raise ValueError('a rolling repack plan is in progress; finish or '
                                 'abandon it before calling replace')
            return self._replace_locked(fragments)

    def _replace_locked(self, fragments):
        fragments = tuple(fragments)
        for fragment in fragments:
            if not isinstance(fragment, (Shard, Fragment)):
                raise ValueError('replace expects Shard or Fragment descriptors')
        current = self._layout()
        _check_layout_paths(fragments, self.path, [Path(entry[2]) for entry in current])
        current_rows = {}
        for entry in current:
            for origin, item, score in _verified_rows(_descriptor(entry)):
                current_rows[(origin, item)] = score
        candidate_rows = {}
        entries, layout_rows = [], []
        for slot, fragment in enumerate(fragments):
            rows = _verified_rows(fragment)
            kind = 'shard' if isinstance(fragment, Shard) else 'fragment'
            ceiling = fragment.ceiling if kind == 'shard' else None
            entries.append((kind, str(Path(fragment.path).absolute()), fragment.identity,
                            ceiling, len(rows)))
            for origin, item, score in rows:
                if (origin, item) in candidate_rows:
                    raise LayoutRejected('not_equivalent')
                candidate_rows[(origin, item)] = score
                layout_rows.append((origin, item, score, slot))
        if candidate_rows != current_rows:
            raise LayoutRejected('not_equivalent')
        with self._db:
            self._db.execute('DELETE FROM fragments')
            self._db.execute('DELETE FROM layout_rows')
            self._db.executemany('INSERT INTO fragments VALUES (?,?,?,?,?,?)',
                                 [(slot, *entry) for slot, entry in enumerate(entries)])
            self._db.executemany('INSERT INTO layout_rows VALUES (?,?,?,?)', layout_rows)
        self._board = None
        return tuple(sorted(Path(entry[2]) for entry in current))

    # --- Rolling repack -----------------------------------------------------

    def _active_repack(self):
        """Return the active plan row (token, workdir, status) or None."""
        row = self._db.execute(
            'SELECT token, workdir, status FROM repack_plan WHERE id = 1').fetchone()
        if row is None or row[2] != 'active':
            return None
        return row

    @staticmethod
    def _sorted_paths(paths):
        return tuple(sorted((Path(p) for p in paths), key=lambda p: str(p)))

    def _existing_retire_paths(self):
        """Authorized retire paths that are still present on the volume."""
        rows = self._db.execute('SELECT path FROM repack_retire').fetchall()
        return self._sorted_paths(
            row[0] for row in rows if Path(row[0]).exists() or Path(row[0]).is_symlink())

    def begin_repack(self, targets):
        """Register a rolling regrouping plan without touching any row file.

        ``targets`` is 1..32 ``(path, identities)`` entries; the identity
        sets must partition the current sealed board exactly.  All validation
        happens before the plan is persisted, so an invalid call leaves the
        catalog and every file untouched.  A persisted plan survives
        close/reopen and is continued by :meth:`repack_step`.
        """
        self._require_open()
        with self._lock:
            if not isinstance(targets, (list, tuple)):
                raise ValueError('targets must be a list or tuple')
            if not 1 <= len(targets) <= MAX_REPACK_TARGETS:
                raise ValueError(f'targets must hold between 1 and {MAX_REPACK_TARGETS} entries')
            if self._active_repack() is not None:
                raise ValueError('a repack plan is already in progress')

            board = self._db.execute(
                'SELECT origin,item,score,slot FROM layout_rows').fetchall()
            board_map = {(origin, item): score for origin, item, score, _ in board}
            board_slot = {(origin, item): slot for origin, item, _, slot in board}
            board_ids = set(board_map)

            parsed = []
            seen_paths, seen_names = set(), set()
            all_identities = []
            for slot, entry in enumerate(targets):
                if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                    raise ValueError('each target must be (path, identities)')
                raw_path, identities = entry
                if isinstance(raw_path, bytes) or not isinstance(
                        raw_path, (str, os.PathLike)):
                    raise ValueError('target path must be a string or path-like')
                try:
                    path = Path(raw_path)
                except (TypeError, ValueError):
                    raise ValueError(f'invalid target path {raw_path!r}') from None
                if not path.is_absolute():
                    raise ValueError('target path must be absolute')
                path = path.absolute()
                if path in seen_paths:
                    raise ValueError('target paths must be distinct')
                if path.name in seen_names:
                    raise ValueError('target basenames must be distinct')
                seen_paths.add(path)
                seen_names.add(path.name)
                if not isinstance(identities, (list, tuple)):
                    raise ValueError('target identities must be a list or tuple')
                if not 1 <= len(identities) <= MAX_FRAGMENT_ROWS:
                    raise ValueError(
                        f'each target holds between 1 and {MAX_FRAGMENT_ROWS} identities')
                ids = []
                for identity in identities:
                    if not isinstance(identity, (list, tuple)) or len(identity) != 2:
                        raise ValueError('each identity must be (origin, item)')
                    origin, item = identity
                    _check_name(origin, 'origin')
                    _check_name(item, 'item')
                    key = (origin, item)
                    ids.append(key)
                    all_identities.append(key)
                parsed.append((slot, path, ids))

            if len(all_identities) != len(set(all_identities)):
                raise ValueError('each identity must appear exactly once across all targets')
            if set(all_identities) != board_ids:
                missing = sorted(board_ids - set(all_identities))
                extra = sorted(set(all_identities) - board_ids)
                raise ValueError(
                    'target identities must cover the sealed board exactly '
                    f'(missing={missing[:3]}, extra={extra[:3]})')

            catalog_path = self.path
            current_entries = self._layout()
            current_paths = [Path(entry[2]).absolute() for entry in current_entries]
            current_names = {p.name for p in current_paths}
            for _slot, path, _ids in parsed:
                if path == catalog_path:
                    raise ValueError('target path must differ from the catalog database')
                if path in current_paths or path.name in current_names:
                    raise ValueError('target path must differ from the current shard paths')
                if path.exists() or path.is_symlink():
                    raise ValueError(f'target path is already occupied: {path}')
                if not path.parent.is_dir():
                    raise ValueError(f'target parent directory does not exist: {path.parent}')

            token = uuid.uuid4().hex
            workdir = self.path.parent / f'{REPACK_WORKDIR_PREFIX}{token}'
            with self._db:
                self._db.execute(
                    'INSERT INTO repack_plan(id, token, workdir, status) VALUES (1, ?, ?, ?)',
                    (token, str(workdir), 'active'))
                for slot, path, ids in parsed:
                    self._db.execute(
                        'INSERT INTO repack_targets(slot, path, nrows) VALUES (?, ?, ?)',
                        (slot, str(path), len(ids)))
                    self._db.executemany(
                        'INSERT INTO repack_target_rows(target_slot, origin, item, score) '
                        'VALUES (?, ?, ?, ?)',
                        [(slot, origin, item, board_map[(origin, item)]) for origin, item in ids])
                # The rolling relay uses one transit file per nonempty
                # (current-source slot, target slot) intersection.  There are at
                # most 32 * 32 = 1024 such cells, each at most M <= 4096 rows.
                cell_pairs = {}
                for slot, _path, ids in parsed:
                    for identity in ids:
                        source_slot = board_slot[identity]
                        cell_pairs[(source_slot, slot)] = (
                            workdir / f'cell-s{source_slot}-t{slot}.db')
                for (source_slot, target_slot), cell_path in sorted(cell_pairs.items()):
                    self._db.execute(
                        'INSERT INTO repack_cells(source_slot, target_slot, path) '
                        'VALUES (?, ?, ?)',
                        (source_slot, target_slot, str(cell_path)))
        return None

    def repack_step(self):
        """Move one relay file forward and return the reclaim/done receipt.

        Each successful call creates or updates at most one physical row
        SQLite file and never deletes files itself.  Authorized-but-still
        present retire paths are re-listed until the operator reclaims them;
        a missing required source raises :class:`RankingUnavailable` without
        advancing the plan.
        """
        self._require_open()
        with self._lock:
            plan = self._active_repack()
            if plan is None:
                raise ValueError('no repack plan is in progress')
            # While authorized files still occupy the volume, only repeat the
            # retire list: never write first and delete later past the budget.
            pending = self._existing_retire_paths()
            if pending:
                return RepackResult(pending, False, ())
            if self._all_targets_built():
                return self._finalize_repack()
            return self._advance_repack()

    def _all_targets_built(self):
        total = self._db.execute('SELECT COUNT(*) FROM repack_targets').fetchone()[0]
        built = self._db.execute(
            "SELECT COUNT(*) FROM repack_targets t WHERE EXISTS ("
            "SELECT 1 FROM repack_files f WHERE f.role='target' AND f.target_slot=t.slot)"
        ).fetchone()[0]
        return total > 0 and built == total

    def _repack_budget(self):
        n_rows = self._db.execute('SELECT COUNT(*) FROM layout_rows').fetchone()[0]
        source_sizes = [entry[5] for entry in self._layout()]
        target_sizes = [row[1] for row in self._db.execute(
            'SELECT slot, nrows FROM repack_targets')]
        max_file = max(source_sizes + target_sizes)
        return n_rows, n_rows + max_file

    def _repack_copy_row_total(self):
        """Actual physical row copies on disk, counting a shared inode once."""
        inodes = {}
        for entry in self._layout():
            path = Path(entry[2])
            try:
                stat = path.stat()
            except OSError:
                continue
            key = (stat.st_dev, stat.st_ino)
            inodes.setdefault(key, entry[5])
        for path_s, nrows in self._db.execute('SELECT path, nrows FROM repack_files'):
            path = Path(path_s)
            try:
                stat = path.stat()
            except OSError:
                continue
            key = (stat.st_dev, stat.st_ino)
            inodes.setdefault(key, nrows)
        return sum(inodes.values())

    def _publish_repack_file(self, path, rows):
        """Publish a repack row file, adopting a complete earlier attempt.

        Returns ``(Fragment, verified_rows)``; the file is always re-read in
        full through the identity/manifest check before it is trusted.
        """
        path = Path(path)
        if path.exists() or path.is_symlink():
            try:
                uri = path.as_uri() + '?mode=ro'
                with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
                    meta = db.execute('SELECT identity, rows FROM manifest').fetchone()
            except sqlite3.DatabaseError:
                meta = None
            if meta is None:
                raise RankingUnavailable(path.name)
            fragment = Fragment(path, meta[0], meta[1])
        else:
            fragment = seal_fragment(path, rows)
        verified = read_fragment(fragment, None, MAX_FRAGMENT_ROWS + 1)
        if len(verified) > MAX_FRAGMENT_ROWS:
            raise ValueError(f'repack file {path.name} holds more than 4096 rows')
        return fragment, verified

    def _verify_source_slot(self, source_slot, descriptor):
        """Full physical read of one current layout source against catalog."""
        rows = read_fragment(descriptor, None, MAX_FRAGMENT_ROWS + 1)
        if len(rows) > MAX_FRAGMENT_ROWS:
            raise ValueError(f'shard {Path(descriptor.path).name} holds more than 4096 rows')
        physical = {(origin, item): score for origin, item, score in rows}
        catalog = {(origin, item): score
                   for origin, item, score in self._db.execute(
                       'SELECT origin, item, score FROM layout_rows WHERE slot=?',
                       (source_slot,))}
        if physical != catalog:
            # The readable file is not the verified sealed copy (identity or
            # full values differ); the blocked operation names its basename.
            raise RankingUnavailable(Path(descriptor.path).name)
        return rows

    def _cell_expected_rows(self, source_slot, target_slot):
        return [(origin, item, score) for origin, item, score in self._db.execute(
            'SELECT t.origin, t.item, t.score FROM repack_target_rows t '
            'JOIN layout_rows l ON l.origin = t.origin AND l.item = t.item '
            'WHERE l.slot = ? AND t.target_slot = ? '
            'ORDER BY t.score DESC, t.origin, t.item',
            (source_slot, target_slot))]

    def _advance_repack(self):
        unbuilt_cells = self._db.execute(
            'SELECT c.source_slot, c.target_slot, c.path FROM repack_cells c '
            'WHERE NOT EXISTS (SELECT 1 FROM repack_files f WHERE f.path = c.path) '
            'ORDER BY c.source_slot, c.target_slot').fetchall()
        if unbuilt_cells:
            return self._advance_cell(unbuilt_cells[0])
        return self._advance_target()

    def _advance_cell(self, action):
        source_slot, target_slot, cell_path_s = action
        cell_path = Path(cell_path_s)
        entries = self._layout()
        descriptor = _descriptor(entries[source_slot])
        # Moved values are read from the current physical source copy; the
        # catalog rows only tell us which identities belong to this cell and
        # provide the expected full values for verification.
        source_rows = self._verify_source_slot(source_slot, descriptor)
        expected = self._cell_expected_rows(source_slot, target_slot)
        wanted_ids = {(origin, item) for origin, item, _ in expected}
        cell_rows = [row for row in source_rows if (row[0], row[1]) in wanted_ids]
        if { (o, i) for o, i, _ in cell_rows } != wanted_ids:
            raise RankingUnavailable(Path(descriptor.path).name)

        _n_total, budget = self._repack_budget()
        if self._repack_copy_row_total() + len(cell_rows) > budget:
            # The cell-relay schedule never reaches this with prompt
            # reclamation; refuse to exceed the volume row-copy budget.
            raise RuntimeError('rolling repack capacity budget exceeded')

        # The relay workspace lives on the catalog's volume and is created
        # only now, after the source copy has been read and verified.
        cell_path.parent.mkdir(parents=True, exist_ok=True)
        fragment, verified = self._publish_repack_file(cell_path, cell_rows)
        verified_map = {(o, i): s for o, i, s in verified}
        if verified_map != {(o, i): s for o, i, s in expected}:
            raise RankingUnavailable(cell_path.name)
        transit_count = self._db.execute(
            "SELECT COUNT(*) FROM repack_files WHERE role='transit'").fetchone()[0]
        if transit_count >= MAX_REPACK_TRANSIT_FILES:
            raise ValueError('a repack plan uses more than 1024 transit files')
        with self._db:
            self._db.execute(
                'INSERT OR REPLACE INTO repack_files(role, path, identity, nrows,'
                ' target_slot, cell_source_slot, cell_target_slot) '
                "VALUES ('transit', ?, ?, ?, NULL, ?, ?)",
                (str(cell_path), fragment.identity, fragment.rows,
                 source_slot, target_slot))
            source_left = self._db.execute(
                'SELECT COUNT(*) FROM repack_cells c WHERE c.source_slot = ? '
                'AND NOT EXISTS (SELECT 1 FROM repack_files f WHERE f.path = c.path)',
                (source_slot,)).fetchone()[0]
            retire = ()
            if source_left == 0:
                source_path = str(entries[source_slot][2])
                self._db.execute('INSERT OR IGNORE INTO repack_retire(path) VALUES (?)',
                                 (source_path,))
                if Path(source_path).exists():
                    retire = (Path(source_path),)
        return RepackResult(retire, False, ())

    def _advance_target(self):
        targets = self._db.execute(
            'SELECT slot, path, nrows FROM repack_targets ORDER BY slot').fetchall()
        target_slot = None
        target_path_s = None
        for slot, path_s, _nrows in targets:
            built = self._db.execute(
                "SELECT 1 FROM repack_files WHERE role='target' AND target_slot=?",
                (slot,)).fetchone()
            if built is None:
                target_slot, target_path_s = slot, path_s
                break
        if target_slot is None:
            return self._finalize_repack()
        target_path = Path(target_path_s)
        planned = [(o, i, s) for o, i, s in self._db.execute(
            'SELECT origin, item, score FROM repack_target_rows WHERE target_slot=? '
            'ORDER BY score DESC, origin, item', (target_slot,))]
        planned_map = {(o, i): s for o, i, s in planned}

        cell_rows_all = []
        cell_paths = [row[0] for row in self._db.execute(
            'SELECT path FROM repack_cells WHERE target_slot = ? ORDER BY source_slot',
            (target_slot,))]
        for cell_path_s in cell_paths:
            record = self._db.execute(
                'SELECT identity, nrows FROM repack_files WHERE path = ?',
                (cell_path_s,)).fetchone()
            if record is None:  # pragma: no cover - schedule ordering prevents this
                raise RankingUnavailable(Path(cell_path_s).name)
            cell_fragment = Fragment(Path(cell_path_s), record[0], record[1])
            rows = read_fragment(cell_fragment, None, MAX_FRAGMENT_ROWS + 1)
            if len(rows) > MAX_FRAGMENT_ROWS:
                raise ValueError(f'transit file {Path(cell_path_s).name} too large')
            src_slot = self._db.execute(
                'SELECT source_slot FROM repack_cells WHERE path = ?',
                (cell_path_s,)).fetchone()[0]
            expected_cell = self._cell_expected_rows(src_slot, target_slot)
            if {(o, i): s for o, i, s in rows} != \
                    {(o, i): s for o, i, s in expected_cell}:
                raise RankingUnavailable(Path(cell_path_s).name)
            cell_rows_all.extend(rows)
        if {(o, i): s for o, i, s in cell_rows_all} != planned_map:
            raise RankingUnavailable(target_path.name)

        _n_total, budget = self._repack_budget()
        if self._repack_copy_row_total() + len(cell_rows_all) > budget:
            raise RuntimeError('rolling repack capacity budget exceeded')

        fragment, verified = self._publish_repack_file(target_path, cell_rows_all)
        if {(o, i): s for o, i, s in verified} != planned_map:
            raise RankingUnavailable(target_path.name)

        retire_paths = [p for p in cell_paths if Path(p).exists()]
        with self._db:
            self._db.execute(
                'INSERT OR REPLACE INTO repack_files(role, path, identity, nrows,'
                ' target_slot, cell_source_slot, cell_target_slot) '
                "VALUES ('target', ?, ?, ?, ?, NULL, NULL)",
                (str(target_path), fragment.identity, fragment.rows, target_slot))
            for cell_path_s in cell_paths:
                self._db.execute('INSERT OR IGNORE INTO repack_retire(path) VALUES (?)',
                                  (cell_path_s,))
        return RepackResult(self._sorted_paths(retire_paths), False, ())

    def _finalize_repack(self):
        targets = self._db.execute(
            'SELECT slot, path FROM repack_targets ORDER BY slot').fetchall()
        descriptors = []
        # Every target must be complete and readable through read_fragment,
        # with identity and every row (tail included) matching the plan.
        for slot, path_s in targets:
            record = self._db.execute(
                "SELECT identity, nrows FROM repack_files WHERE role='target' "
                'AND target_slot=?', (slot,)).fetchone()
            if record is None:
                raise RankingUnavailable(Path(path_s).name)
            fragment = Fragment(Path(path_s), record[0], record[1])
            rows = read_fragment(fragment, None, MAX_FRAGMENT_ROWS + 1)
            expected = {(o, i): s for o, i, s in self._db.execute(
                'SELECT origin, item, score FROM repack_target_rows WHERE target_slot=?',
                (slot,))}
            if len(rows) > MAX_FRAGMENT_ROWS or \
                    {(o, i): s for o, i, s in rows} != expected:
                raise RankingUnavailable(Path(path_s).name)
            descriptors.append(fragment)

        # All old layout files and every relay transit file must be actually
        # reclaimed before the new layout is published.
        gone_paths = [entry[2] for entry in self._layout()]
        gone_paths.extend(row[0] for row in self._db.execute('SELECT path FROM repack_cells'))
        still_present = [p for p in gone_paths if Path(p).exists() or Path(p).is_symlink()]
        if still_present:
            with self._db:
                for path_s in still_present:
                    self._db.execute('INSERT OR IGNORE INTO repack_retire(path) VALUES (?)',
                                     (path_s,))
            return RepackResult(self._sorted_paths(still_present), False, ())

        entries, layout_rows = [], []
        for slot, fragment in enumerate(descriptors):
            entries.append(('fragment', str(Path(fragment.path).absolute()),
                            fragment.identity, None, fragment.rows))
            for origin, item, score in self._db.execute(
                    'SELECT origin, item, score FROM repack_target_rows WHERE target_slot=?',
                    (slot,)):
                layout_rows.append((origin, item, score, slot))
        plan = self._active_repack()
        workdir = Path(plan[1]) if plan is not None else None
        with self._db:
            self._db.execute('DELETE FROM fragments')
            self._db.execute('DELETE FROM layout_rows')
            self._db.executemany('INSERT INTO fragments VALUES (?,?,?,?,?,?)',
                                 [(slot, *entry) for slot, entry in enumerate(entries)])
            self._db.executemany('INSERT INTO layout_rows VALUES (?,?,?,?)', layout_rows)
            self._db.execute('DELETE FROM repack_plan')
            self._db.execute('DELETE FROM repack_targets')
            self._db.execute('DELETE FROM repack_target_rows')
            self._db.execute('DELETE FROM repack_cells')
            self._db.execute('DELETE FROM repack_files')
            self._db.execute('DELETE FROM repack_retire')
        self._board = None
        if workdir is not None:
            try:
                os.rmdir(workdir)
            except OSError:
                pass
        return RepackResult((), True, tuple(descriptors))

    def _repack_file_identities(self, role, target_slot, source_slot, cell_target_slot):
        if role == 'target':
            return {(origin, item) for origin, item in self._db.execute(
                'SELECT origin, item FROM repack_target_rows WHERE target_slot=?',
                (target_slot,))}
        return {(origin, item) for origin, item in self._db.execute(
            'SELECT l.origin, l.item FROM layout_rows l '
            'JOIN repack_target_rows t ON t.origin = l.origin AND t.item = l.item '
            'WHERE l.slot = ? AND t.target_slot = ?',
            (source_slot, cell_target_slot))}

    def open_cursor(self):
        """Open a new reader at the start of the ranking; returns an opaque token."""
        self._require_open()
        opened, = self._db.execute('SELECT COUNT(*) FROM cursors').fetchone()
        if opened >= MAX_OPEN_CURSORS:
            raise ValueError(f'catalog already has {MAX_OPEN_CURSORS} open cursors')
        token = uuid.uuid4().hex
        with self._db:
            self._db.execute('INSERT INTO cursors VALUES (?,?,?,?)', (token, None, None, None))
        return token

    def close_cursor(self, cursor):
        """Release a reader position; unknown cursors raise ValueError."""
        self._require_open()
        with self._db:
            removed = self._db.execute('DELETE FROM cursors WHERE token=?', (cursor,)).rowcount
        if not removed:
            raise ValueError('unknown cursor')

    def next_page(self, cursor, count, *, read=None):
        """Deliver the next exact page of up to count logical rows for cursor."""
        self._require_open()
        if type(count) is not int or not 1 <= count <= 32:
            raise ValueError('count must be an integer from 1 to 32')
        if read is None:
            read = read_fragment
        with self._lock:
            page = self._read_next_page(cursor, count, read)
            if page.rows:
                last = page.rows[-1]
                with self._db:
                    self._db.execute('UPDATE cursors SET origin=?,item=?,score=? WHERE token=?',
                                     (last[0], last[1], last[2], cursor))
            return page

    def preview_next_page(self, cursor, count, *, read=None):
        """Return exactly the page :meth:`next_page` would deliver.

        The cursor row is never written, so a rotation preflight can really
        read and identity-check every open reader's next page against a
        candidate file view without moving any reader or producing a response.
        An empty last page returns ``Page((), True)`` without touching files.
        """
        self._require_open()
        if type(count) is not int or not 1 <= count <= 32:
            raise ValueError('count must be an integer from 1 to 32')
        if read is None:
            read = read_fragment
        with self._lock:
            return self._read_next_page(cursor, count, read)

    def _read_next_page(self, cursor, count, read):
        row = self._db.execute('SELECT origin,item,score FROM cursors WHERE token=?',
                               (cursor,)).fetchone()
        if row is None:
            raise ValueError('unknown cursor')
        position = None if row[0] is None else (row[0], row[1], row[2])
        if position is None:
            found = self._db.execute(
                'SELECT origin,item,score,slot FROM layout_rows'
                ' ORDER BY score DESC,origin,item LIMIT ?', (count + 1,)).fetchall()
        else:
            origin, item, score = position
            found = self._db.execute(
                'SELECT origin,item,score,slot FROM layout_rows WHERE score<?'
                ' OR (score=? AND origin>?) OR (score=? AND origin=? AND item>?)'
                ' ORDER BY score DESC,origin,item LIMIT ?',
                (score, score, origin, score, origin, item, count + 1)).fetchall()
        page, done = found[:count], len(found) <= count
        if not page:
            return Page((), True)
        tail = _sort_key(page[-1][:3])
        page_limit = count + 1
        if self._active_repack() is None:
            delivered = self._read_primary_page(page, position, tail, read, page_limit)
        else:
            delivered = self._read_repack_page(page, position, tail, read, page_limit)
        return Page(tuple(delivered), done)

    def _read_primary_page(self, page, position, tail, read, limit):
        """The original per-layout-slot verification read path."""
        wanted = {}
        for origin, item, score, slot in page:
            wanted.setdefault(slot, []).append((origin, item, score))
        descriptors = {entry[0]: _descriptor(entry) for entry in self._layout()}
        delivered = []
        for slot, expect in wanted.items():
            descriptor = descriptors[slot]
            rows = read(descriptor, position, limit)
            mine = [row for row in rows if _sort_key(row) <= tail]
            if mine != expect:
                raise RankingUnavailable(Path(descriptor.path).name)
            delivered.extend(mine)
        delivered.sort(key=_sort_key)
        return delivered

    def _read_repack_page(self, page, position, tail, read, limit):
        """Read a page while a rolling repack is active.

        Every published layout file is still a candidate, and every verified
        repack relay/target copy holding a page identity is also tried, each
        physical file at most once per page with at most ``limit`` rows.  A
        row is delivered from the first good read that matches the catalog's
        sealed values; if all of its copies fail, RankingUnavailable names a
        physical file that was actually attempted.
        """
        expected = [(origin, item, score) for origin, item, score, _slot in page]
        expected_map = {(origin, item): score for origin, item, score in expected}
        page_ids = set(expected_map)

        candidates = []
        seen_paths = set()

        def add_candidate(descriptor):
            key = str(Path(descriptor.path).absolute())
            if key not in seen_paths:
                seen_paths.add(key)
                candidates.append(descriptor)

        # Published layout slots, in the same page/slot order as the baseline
        # path so the primary copy is attempted first.
        wanted_slots = []
        for _origin, _item, _score, slot in page:
            if slot not in wanted_slots:
                wanted_slots.append(slot)
        descriptors = {entry[0]: _descriptor(entry) for entry in self._layout()}
        for slot in wanted_slots:
            add_candidate(descriptors[slot])

        # Verified repack physical copies that can supply a page row.
        for record in self._db.execute(
                'SELECT path, identity, nrows, role, target_slot,'
                ' cell_source_slot, cell_target_slot FROM repack_files ORDER BY file_id'):
            path_s, identity, nrows, role, target_slot, source_slot, cell_slot = record
            key = str(Path(path_s).absolute())
            if key in seen_paths:
                continue
            identities = self._repack_file_identities(
                role, target_slot, source_slot, cell_slot)
            if identities & page_ids:
                add_candidate(Fragment(Path(path_s), identity, nrows))

        coverage = {}
        first_failure = None
        attempted_names = []
        for descriptor in candidates:
            name = Path(descriptor.path).name
            attempted_names.append(name)
            try:
                rows = read(descriptor, position, limit)
            except RankingUnavailable as error:
                if first_failure is None:
                    first_failure = error
                continue
            contrib = []
            try:
                for row in rows:
                    origin, item, score = row
                    if type(score) is not int:
                        raise ValueError('score must be an integer')
                    if _sort_key((origin, item, score)) <= tail \
                            and (origin, item) in expected_map:
                        contrib.append((origin, item, score))
            except (TypeError, ValueError):
                if first_failure is None:
                    first_failure = RankingUnavailable(name)
                continue
            if any(expected_map[(origin, item)] != score
                   for origin, item, score in contrib):
                # A readable but mismatching copy is not a verified replica.
                if first_failure is None:
                    first_failure = RankingUnavailable(name)
                continue
            for row in contrib:
                coverage.setdefault((row[0], row[1]), row)

        if any(identity not in coverage for identity in expected_map):
            if first_failure is not None:
                raise first_failure
            raise RankingUnavailable(attempted_names[0] if attempted_names else 'catalog')
        return [coverage[(origin, item)] for origin, item, _score in expected]

    def _board_commitment(self):
        self._require_open()
        if self._board is None:
            checkpoint, board_root, entries = _build_board_commitment(self._db)
            self._board = (checkpoint, board_root, entries)
        return self._board

    def rank_checkpoint(self):
        """Return the 64-hex-char SHA-256 commitment of the sealed ranking.

        The commitment covers every logical row (origin, item, score) and is
        independent of the physical layout, so equivalent re-sharding, retired
        fragment files and catalog reopenings keep it stable.  Score
        corrections never alter the sealed commitment.
        """
        return self._board_commitment()[0]

    def rank_export(self, origins, count):
        """Export the top `count` rows over `origins` with an offline proof.

        Returns (rows, proof); rows are (origin, item, score) tuples ordered by
        (-score, origin, item).  The proof is self-contained bytes of at most
        24 KiB and discloses no out-of-scope item or score beyond, at most, the
        first unreturned row of each requested origin.
        """
        self._require_open()
        requested = _check_export_arguments(origins, count)
        checkpoint, board_root, entries = self._board_commitment()
        known = set(entries)
        unknown = [origin for origin in requested if origin not in known]
        if unknown:
            raise ValueError(f'unknown origin {unknown[0]!r}')
        if len(known) > MAX_RANK_ORIGINS:
            raise ValueError(f'a catalog holds at most {MAX_RANK_ORIGINS} logical origins')

        placeholders = ','.join('?' for _ in requested)
        rows = tuple(self._db.execute(
            'SELECT origin,item,score FROM layout_rows WHERE origin IN ('
            + placeholders + ') ORDER BY score DESC,origin,item LIMIT ?',
            (*requested, count)).fetchall())

        # The proof layout is canonical in sorted origin order, so an export
        # does not depend on the order the caller listed the origins.
        canonical = sorted(requested)

        # Registry authentication paths for the requested origins.
        registry_order = sorted(entries)
        registry_leaves = []
        origin_roots = {}
        for origin in registry_order:
            row_count, leaves, _ = entries[origin]
            origin_root = _merkle_root(leaves, _node_hash, _pad_hash)
            origin_roots[origin] = origin_root
            registry_leaves.append(_registry_leaf_hash(origin, row_count, origin_root))

        per_origin = {origin: [] for origin in requested}
        for row in rows:
            per_origin[row[0]].append(row)

        raw = bytearray()
        raw += _PROOF_MAGIC
        raw += board_root
        raw.append(len(requested))
        for origin in canonical:
            row_count, _, _ = entries[origin]
            raw += _u16(len(origin.encode('utf-8'))) + origin.encode('utf-8')
            raw += _u64(row_count)
            raw += origin_roots[origin]
            raw += _encode_path(_merkle_path(
                registry_leaves, registry_order.index(origin),
                _registry_node_hash, _pad_hash))

        for origin in canonical:
            mine = per_origin[origin]
            row_count, leaves, ordered = entries[origin]
            n_o = len(mine)
            raw += _u64(n_o)
            for index, (_, item, score) in enumerate(mine):
                raw += _u16(len(item.encode('utf-8'))) + item.encode('utf-8')
                raw += _i64(score)
                raw += _encode_path(_merkle_path(leaves, index, _node_hash, _pad_hash))
            if n_o < row_count:
                # Disclose exactly the first unreturned row of this origin in
                # board order, authenticated against the same origin tree.
                b_item, b_score = ordered[n_o]
                raw.append(1)
                raw += _u64(n_o + 1)
                raw += _u16(len(b_item.encode('utf-8'))) + b_item.encode('utf-8')
                raw += _i64(b_score)
                raw += _encode_path(_merkle_path(
                    leaves, n_o, _node_hash, _pad_hash))
            else:
                raw.append(0)

        proof = bytes(raw)
        if len(proof) > MAX_PROOF_BYTES:
            raise RuntimeError('rank export proof exceeds 24 KiB')
        return rows, proof

    # --- Additional-signal boosts -----------------------------------------

    def seal_boost(self, path, signal, origin, entries):
        """Publish one immutable additional-score shard for a registered origin.

        `signal` is the signal name and `origin` must be a logical source
        already registered in this catalog's verified sealed facts.  `entries`
        is a list/tuple of at most 4096 distinct `(item, boost)` pairs; every
        item must be a sealed logical row of `origin` and every boost a plain
        integer from 1 to 1_000_000 (booleans rejected).  An empty batch is
        legal and publishes an all-zero partition with `maximum == 0`.

        Validation reads only catalog metadata, so the original sealed shard
        files may be offline.  Any invalid input or an already occupied target
        path raises ValueError before anything is published or overwritten.
        Returns an immutable :class:`BoostShard` bound to this catalog's
        current rank checkpoint.
        """
        self._require_open()
        _check_name(signal, 'signal')
        _check_name(origin, 'origin')
        if not isinstance(path, (str, os.PathLike)) or isinstance(path, bytes):
            raise ValueError('path must be a filesystem path string')
        path = Path(path).absolute()
        if path == self.path:
            raise ValueError('boost path must differ from the catalog database')
        if path.exists() or path.is_symlink():
            raise ValueError(f'boost path is already occupied: {path}')
        if not path.parent.is_dir():
            raise ValueError(f'boost directory does not exist: {path.parent}')
        if not isinstance(entries, (list, tuple)):
            raise ValueError('entries must be a list or tuple of (item, boost)')
        if len(entries) > MAX_BOOST_ENTRIES:
            raise ValueError(f'a boost batch holds at most {MAX_BOOST_ENTRIES} entries')
        known_origins = self._origins()
        if origin not in known_origins:
            raise ValueError(f'unknown registered origin {origin!r}')

        parsed, seen_items = [], set()
        for entry in entries:
            if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                raise ValueError('each boost entry must be a (item, boost) pair')
            item, boost = entry
            _check_name(item, 'item')
            if type(boost) is not int or not MIN_BOOST_VALUE <= boost <= MAX_BOOST_VALUE:
                raise ValueError('boost must be an integer from 1 to 1000000; booleans are rejected')
            if item in seen_items:
                raise ValueError(f'duplicate boost item {item!r} within one batch')
            seen_items.add(item)
            sealed = self._db.execute(
                'SELECT 1 FROM layout_rows WHERE origin=? AND item=?',
                (origin, item)).fetchone()
            if sealed is None:
                raise ValueError(
                    f'item {(origin, item)!r} is not a sealed logical row of this origin')
            parsed.append((item, boost))

        checkpoint = self.rank_checkpoint()
        identity = uuid.uuid4().hex
        maximum = max((boost for _, boost in parsed), default=0)
        with TemporaryDirectory(dir=path.parent) as staging:
            staged = Path(staging) / 'boost.db'
            with closing(sqlite3.connect(staged)) as db, db:
                db.execute('CREATE TABLE boosts (item TEXT PRIMARY KEY,'
                           ' boost INTEGER NOT NULL CHECK (boost BETWEEN 1 AND 1000000))')
                db.execute('CREATE INDEX boost_order ON boosts(boost DESC, item)')
                db.executemany('INSERT INTO boosts VALUES (?,?)', parsed)
                db.execute('CREATE TABLE manifest (identity TEXT NOT NULL, signal TEXT NOT NULL,'
                           ' origin TEXT NOT NULL, checkpoint TEXT NOT NULL, maximum INTEGER NOT NULL)')
                db.execute('INSERT INTO manifest VALUES (?,?,?,?,?)',
                           (identity, signal, origin, checkpoint, maximum))
            try:
                os.link(staged, path)
            except FileExistsError:
                raise ValueError(f'boost path is already occupied: {path}') from None
        return BoostShard(path=path, identity=identity, checkpoint=checkpoint,
                          signal=signal, origin=origin, maximum=maximum)

    def boosted_top(self, origins, boosts, count, budget, *,
                    point_read=None, prefix_read=None):
        """Exact top-`count` ranking with one or two additional-signal sets.

        Returns a tuple of `(origin, item, base, total)` ordered by
        `(-total, origin, item)`, where `base` is the original sealed score
        and `total` is the exact Python integer `base + sum of selected
        boosts`.  All descriptor and argument validation happens before any
        boost read.  Evidence is acquired only through `point_read` /
        `prefix_read` (defaulting to :func:`read_boost_points` and
        :func:`read_boost_prefix`); each point call charges its item count and
        each prefix call charges its requested limit against `budget`,
        including short, zero and failed requests.  Raises
        :class:`BoostQueryIncomplete` when the exact slice cannot be certified
        in quota.
        """
        self._require_open()
        if point_read is None:
            point_read = read_boost_points
        if prefix_read is None:
            prefix_read = read_boost_prefix

        if not isinstance(origins, (list, tuple)):
            raise ValueError('origins must be a list or tuple')
        if not 1 <= len(origins) <= MAX_BOOST_ORIGINS:
            raise ValueError(f'origins must hold between 1 and {MAX_BOOST_ORIGINS} entries')
        known_origins = self._origins()
        origin_list, seen_origins = [], set()
        for origin in origins:
            if not isinstance(origin, str):
                raise ValueError('every origin must be a string')
            _check_name(origin, 'origin')
            if origin in seen_origins:
                raise ValueError('origins must be distinct')
            seen_origins.add(origin)
            if origin not in known_origins:
                raise ValueError(f'unknown registered origin {origin!r}')
            origin_list.append(origin)

        if type(count) is not int or not 1 <= count <= MAX_BOOST_COUNT:
            raise ValueError(f'count must be an integer from 1 to {MAX_BOOST_COUNT}; booleans rejected')
        if type(budget) is not int or not 1 <= budget <= MAX_BOOST_BUDGET:
            raise ValueError(
                f'budget must be an integer from 1 to {MAX_BOOST_BUDGET}; booleans rejected')

        if not isinstance(boosts, (list, tuple)):
            raise ValueError('boosts must be a list or tuple of BoostShard descriptors')
        if not 1 <= len(boosts) <= MAX_BOOST_ORIGINS * MAX_BOOST_SIGNALS:
            raise ValueError(
                f'boosts must hold between 1 and {MAX_BOOST_ORIGINS * MAX_BOOST_SIGNALS} descriptors')
        checkpoint = self.rank_checkpoint()
        partitions, combo_seen, signal_set = [], set(), set()
        for shard in boosts:
            if not isinstance(shard, BoostShard):
                raise ValueError('every boost entry must be a BoostShard descriptor')
            _check_name(shard.signal, 'signal')
            _check_name(shard.origin, 'origin')
            if not isinstance(shard.identity, str) or not shard.identity:
                raise ValueError('BoostShard.identity must be a nonempty string')
            if not isinstance(shard.checkpoint, str) or len(shard.checkpoint) != 64:
                raise ValueError('BoostShard.checkpoint must be the 64-hex catalog checkpoint')
            if type(shard.maximum) is not int or not 0 <= shard.maximum <= MAX_BOOST_VALUE:
                raise ValueError('BoostShard.maximum must be an integer from 0 to 1000000')
            if not isinstance(shard.path, (str, os.PathLike)) or isinstance(shard.path, bytes):
                raise ValueError('BoostShard.path must be a filesystem path')
            if shard.checkpoint != checkpoint:
                raise ValueError('boost descriptor is not bound to this catalog sealed checkpoint')
            if shard.origin not in seen_origins:
                raise ValueError(f'boost descriptor for unselected origin {shard.origin!r}')
            combo = (shard.origin, shard.signal)
            if combo in combo_seen:
                raise ValueError(f'duplicate boost partition for combo {combo!r}')
            combo_seen.add(combo)
            signal_set.add(shard.signal)
            partitions.append(_BoostPartition(shard))
        if not 1 <= len(signal_set) <= MAX_BOOST_SIGNALS:
            raise ValueError(f'boosts must cover between 1 and {MAX_BOOST_SIGNALS} distinct signals')
        signals = sorted(signal_set)
        expected_combos = {(origin, signal)
                           for origin in origin_list for signal in signals}
        if combo_seen != expected_combos:
            missing = sorted(expected_combos - combo_seen)
            extra = sorted(combo_seen - expected_combos)
            raise ValueError(
                'boosts must provide exactly one descriptor per selected origin/signal '
                f'combo; missing={missing} extra={extra}')
        partitions.sort(key=lambda part: (part.shard.origin, part.shard.signal,
                                          str(Path(part.shard.path).absolute())))

        placeholders = ','.join('?' for _ in origin_list)
        board_rows = tuple(self._db.execute(
            'SELECT origin,item,score FROM layout_rows WHERE origin IN ('
            + placeholders + ')', origin_list).fetchall())
        if not board_rows:
            raise ValueError('selected origins have no sealed ranking rows')
        return _boosted_top_solve(board_rows, partitions, signals, count, budget,
                                 point_read, prefix_read)

    def close(self):
        """Close this catalog object; saved readers stay usable after reopening."""
        with self._lock:
            if self._db is not None:
                self._db.close()
                self._db = None


# --- Sealed ranking checkpoints and offline-verifiable exports -------------

MAX_EXPORT_ORIGINS = 4
MIN_EXPORT_COUNT = 1
MAX_EXPORT_COUNT = 8
MAX_RANK_ORIGINS = 32
MAX_RANK_ROWS_PER_ORIGIN = MAX_FRAGMENT_ROWS
MAX_PROOF_BYTES = 24 * 1024

_PROOF_MAGIC = b'RKX1'
_DOMAIN_BOARD = b'rank-export/v1/board\x00'
_DOMAIN_LEAF = b'rank-export/v1/leaf\x00'
_DOMAIN_NODE = b'rank-export/v1/node\x00'
_DOMAIN_REG_LEAF = b'rank-export/v1/registry-leaf\x00'
_DOMAIN_REG_NODE = b'rank-export/v1/registry-node\x00'
_DOMAIN_PAD = b'rank-export/v1/pad\x00'


def _sha256(data):
    return hashlib.sha256(data).digest()


def _u64(value):
    return value.to_bytes(8, 'big')


def _i64(value):
    return value.to_bytes(8, 'big', signed=True)


def _u16(value):
    return value.to_bytes(2, 'big')


def _row_leaf_hash(origin, item, score):
    data = (_DOMAIN_LEAF + _u16(len(origin.encode('utf-8'))) + origin.encode('utf-8')
            + _u16(len(item.encode('utf-8'))) + item.encode('utf-8') + _i64(score))
    return _sha256(data)


def _node_hash(left, right):
    return _sha256(_DOMAIN_NODE + left + right)


def _pad_hash(depth):
    # Deterministic, domain-separated padding so empty slots never collide
    # with real leaves or internal nodes.
    return _sha256(_DOMAIN_PAD + _u64(depth))


def _registry_leaf_hash(origin, row_count, origin_root):
    data = (_DOMAIN_REG_LEAF + _u16(len(origin.encode('utf-8')))
            + origin.encode('utf-8') + _u64(row_count) + origin_root)
    return _sha256(data)


def _registry_node_hash(left, right):
    return _sha256(_DOMAIN_REG_NODE + left + right)


def _merkle_root(leaf_hashes, node_hash, pad_hash):
    """Root of a fixed-shape Merkle tree padded to a power of two."""
    if not leaf_hashes:
        raise ValueError('cannot build an empty Merkle tree')
    level = list(leaf_hashes)
    depth = 0
    while len(level) > 1:
        if len(level) % 2:
            level.append(pad_hash(depth))
        level = [node_hash(level[index], level[index + 1])
                 for index in range(0, len(level), 2)]
        depth += 1
    return level[0]


def _merkle_path(leaf_hashes, index, node_hash, pad_hash):
    """Sibling hashes from the leaf up to the root, with their sides."""
    level = list(leaf_hashes)
    depth = 0
    path = []
    position = index
    while len(level) > 1:
        if len(level) % 2:
            level.append(pad_hash(depth))
        if position % 2:
            path.append((level[position - 1], 1))
        else:
            path.append((level[position + 1], 0))
        level = [node_hash(level[slot], level[slot + 1])
                 for slot in range(0, len(level), 2)]
        position //= 2
        depth += 1
    return path


def _walk_merkle_path(leaf_hash, path, node_hash, pad_hash):
    """Recompute a root from a leaf and an authentication path."""
    digest = leaf_hash
    for sibling, side in path:
        if side:
            digest = node_hash(sibling, digest)
        else:
            digest = node_hash(digest, sibling)
    return digest


def _path_index(path):
    """Recover a leaf's zero-based tree index from a bottom-up path.

    Each side bit is one binary digit of the index: a right child carries 1,
    a left child 0, read from the least significant bit upward.
    """
    index = 0
    for depth, (_, side) in enumerate(path):
        index |= side << depth
    return index


def _encode_path(path):
    raw = bytearray()
    if len(path) > 16:
        raise ValueError('Merkle path too deep')
    raw.append(len(path))
    for sibling, side in path:
        raw += sibling + bytes((side,))
    return bytes(raw)


class _ProofReader:
    """Strict binary reader: every field is bounds-checked and the whole
    proof must be consumed exactly once."""

    def __init__(self, data):
        if not isinstance(data, (bytes, bytearray)):
            raise ValueError('proof must be bytes')
        self.data = bytes(data)
        self.offset = 0

    def take(self, size):
        if size < 0 or self.offset + size > len(self.data):
            raise ValueError('truncated proof')
        chunk = self.data[self.offset:self.offset + size]
        self.offset += size
        return chunk

    def byte(self):
        return self.take(1)[0]

    def u16(self):
        return int.from_bytes(self.take(2), 'big')

    def u64(self):
        return int.from_bytes(self.take(8), 'big')

    def i64(self):
        return int.from_bytes(self.take(8), 'big', signed=True)

    def text(self):
        length = self.u16()
        if not length:
            raise ValueError('empty name in proof')
        raw = self.take(length)
        try:
            return raw.decode('utf-8')
        except UnicodeDecodeError:
            raise ValueError('invalid UTF-8 in proof') from None

    def path(self):
        depth = self.byte()
        if not 0 <= depth <= 16:
            raise ValueError('bad Merkle path depth')
        steps = []
        for _ in range(depth):
            sibling = self.take(32)
            side = self.byte()
            if side not in (0, 1):
                raise ValueError('bad path side bit')
            steps.append((sibling, side))
        return steps

    def exhausted(self):
        return self.offset == len(self.data)


def _check_export_arguments(origins, count):
    if not isinstance(origins, (list, tuple)):
        raise ValueError('origins must be a list or tuple')
    if not 1 <= len(origins) <= MAX_EXPORT_ORIGINS:
        raise ValueError(f'origins must hold between 1 and {MAX_EXPORT_ORIGINS} entries')
    requested = []
    seen = set()
    for origin in origins:
        if not isinstance(origin, str):
            raise ValueError('every origin must be a string')
        if origin in seen:
            raise ValueError('origins must be distinct')
        seen.add(origin)
        requested.append(origin)
    if type(count) is not int or not MIN_EXPORT_COUNT <= count <= MAX_EXPORT_COUNT:
        raise ValueError(f'count must be an integer from {MIN_EXPORT_COUNT} to {MAX_EXPORT_COUNT}')
    return requested


def _build_board_commitment(catalog_db):
    """Build the checkpoint material from the sealed logical rows.

    Returns (checkpoint_hex, board_root, entries) where entries maps each
    origin to (row_count, leaves_in_rank_order).  The checkpoint depends only
    on the logical (origin, item, score) rows, so equivalent re-layouts,
    retired files and reopenings leave it unchanged; score corrections live in
    a separate table and never enter this commitment.
    """
    per_origin = {}
    for origin, item, score in catalog_db.execute(
            'SELECT origin,item,score FROM layout_rows ORDER BY score DESC,origin,item'):
        per_origin.setdefault(origin, []).append((item, score))
    if not per_origin:
        raise ValueError('catalog has no sealed ranking rows')
    entries = {}
    registry_leaves = []
    for origin in sorted(per_origin):
        ordered = per_origin[origin]
        leaves = [_row_leaf_hash(origin, item, score) for item, score in ordered]
        origin_root = _merkle_root(leaves, _node_hash, _pad_hash)
        entries[origin] = (len(leaves), leaves, ordered)
        registry_leaves.append(_registry_leaf_hash(origin, len(leaves), origin_root))
    board_root = _merkle_root(registry_leaves, _registry_node_hash, _pad_hash)
    checkpoint = _sha256(_DOMAIN_BOARD + board_root).hex()
    return checkpoint, board_root, entries


def verify_rank_export(checkpoint, origins, count, rows, proof):
    """Offline verification of a rank export against a trusted checkpoint.

    Returns True only when the rows are members of the sealed ranking bound by
    `checkpoint`, appear in the exact logical board order, and form a complete
    top-`count` slice over the requested origins (or provably exhaust them).
    Every malformed, tampered, truncated, overlong or re-contextualized proof
    returns False instead of raising.
    """
    try:
        if not isinstance(checkpoint, str) or len(checkpoint) != 64:
            return False
        try:
            int(checkpoint, 16)
        except ValueError:
            return False
        if checkpoint != checkpoint.lower():
            return False
        if not isinstance(rows, (list, tuple)):
            return False
        if not isinstance(proof, (bytes, bytearray)) or len(proof) > MAX_PROOF_BYTES:
            return False
        try:
            requested = _check_export_arguments(origins, count)
        except ValueError:
            return False

        parsed_rows = []
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) != 3:
                return False
            origin, item, score = row
            if not isinstance(origin, str) or not isinstance(item, str):
                return False
            if type(score) is not int or not MIN_SCORE <= score <= MAX_SCORE:
                return False
            if not 1 <= len(origin.encode('utf-8')) <= MAX_NAME_BYTES:
                return False
            if not 1 <= len(item.encode('utf-8')) <= MAX_NAME_BYTES:
                return False
            parsed_rows.append((origin, item, score))

        reader = _ProofReader(proof)
        if reader.take(len(_PROOF_MAGIC)) != _PROOF_MAGIC:
            return False
        board_root = reader.take(32)
        if _sha256(_DOMAIN_BOARD + board_root).hex() != checkpoint:
            return False
        m = reader.byte()
        if m != len(requested):
            return False

        # Block 1: registry membership for every requested origin. Entries are
        # canonical in sorted origin order.
        canonical = sorted(requested)
        registry_info = {}
        for expected_origin in canonical:
            origin = reader.text()
            if origin != expected_origin:
                return False
            row_count = reader.u64()
            if not 1 <= row_count <= MAX_RANK_ROWS_PER_ORIGIN:
                return False
            origin_root = reader.take(32)
            reg_path = reader.path()
            leaf_hash = _registry_leaf_hash(origin, row_count, origin_root)
            if _walk_merkle_path(leaf_hash, reg_path, _registry_node_hash,
                                 _pad_hash) != board_root:
                return False
            registry_info[origin] = (row_count, origin_root)

        # Block 2: returned rows and the optional boundary row per origin.
        group = {origin: [] for origin in requested}
        boundary = {}
        total = 0
        for origin in canonical:
            row_count, origin_root = registry_info[origin]
            n_o = reader.u64()
            if n_o > row_count or n_o > count:
                return False
            positions = []
            for position in range(n_o):
                item = reader.text()
                score = reader.i64()
                if not MIN_SCORE <= score <= MAX_SCORE:
                    return False
                row_path = reader.path()
                if _walk_merkle_path(_row_leaf_hash(origin, item, score), row_path,
                                     _node_hash, _pad_hash) != origin_root:
                    return False
                # The path side bits pin the row to this exact tree index, so
                # the per-origin sequence is cryptographically a prefix.
                if _path_index(row_path) != position:
                    return False
                positions.append((item, score))
            group[origin] = positions
            total += n_o

            flag = reader.byte()
            if flag not in (0, 1):
                return False
            if flag:
                if n_o >= row_count:
                    return False
                b_position = reader.u64()
                if b_position != n_o + 1:
                    return False
                b_item = reader.text()
                b_score = reader.i64()
                if not MIN_SCORE <= b_score <= MAX_SCORE:
                    return False
                b_path = reader.path()
                if _walk_merkle_path(_row_leaf_hash(origin, b_item, b_score), b_path,
                                     _node_hash, _pad_hash) != origin_root:
                    return False
                # The disclosed row must be exactly the first unreturned row
                # of this origin, not an arbitrary later row.
                if _path_index(b_path) != n_o:
                    return False
                boundary[origin] = (b_item, b_score)
            else:
                if n_o != row_count:
                    return False
        if not reader.exhausted():
            return False
        if total > count:
            return False

        # The delivered rows must be exactly the rows reconstructed from the
        # proof, grouped per origin and ordered by the board key.
        expected = []
        for origin in canonical:
            for item, score in group[origin]:
                expected.append((origin, item, score))
        expected.sort(key=_sort_key)
        if tuple(expected) != tuple(parsed_rows):
            return False
        if len(expected) != len(set(expected)):
            return False

        # Per-origin sequences are contiguous board-order prefixes; the
        # boundary rows prove nothing earlier was skipped.
        for origin in canonical:
            sequence = group[origin]
            if sequence != sorted(sequence, key=lambda pair: (-pair[1], pair[0])):
                return False
            if origin in boundary and sequence:
                b_item, b_score = boundary[origin]
                if _sort_key((origin, b_item, b_score)) <= _sort_key(
                        (origin, sequence[-1][0], sequence[-1][1])):
                    return False

        # Completeness of the merged slice: a short return is only valid when
        # every requested origin is exhausted; otherwise each origin that
        # still holds rows must expose one sitting after the cutoff.
        if len(expected) < count:
            if boundary:
                return False
        else:
            if not expected:
                return False
            cutoff = _sort_key(expected[-1])
            for origin, (b_item, b_score) in boundary.items():
                if _sort_key((origin, b_item, b_score)) <= cutoff:
                    return False
        return True
    except Exception:
        return False


# --- Additional-signal boost publication, reading and exact boosted top-K ----

MAX_BOOST_ENTRIES = 4096
MAX_BOOST_READ_ITEMS = 16
MIN_BOOST_VALUE = 1
MAX_BOOST_VALUE = 1_000_000
MAX_BOOST_ORIGINS = 32
MAX_BOOST_SIGNALS = 2
MAX_BOOST_COUNT = 16
MAX_BOOST_BUDGET = 128


class BoostUnavailable(Exception):
    """A boost partition file is missing, unreadable or fails its binding.

    `signal` and `origin` identify the partition that could not be read.
    """

    def __init__(self, signal, origin, detail='unreadable or descriptor binding mismatch'):
        self.signal = signal
        self.origin = origin
        super().__init__(
            f'boost partition signal={signal!r} origin={origin!r} is unavailable: {detail}')


class BoostQueryIncomplete(Exception):
    """The boosted top-K could not be certified with the available evidence.

    `reason` is ``'unavailable'`` when an already attempted partition may still
    change the result (then `signal`/`origin` name one such partition), or
    ``'budget'`` when the read quota ran out without a blocking outage (then
    both fields are ``None``).
    """

    def __init__(self, reason, signal=None, origin=None):
        if reason not in ('unavailable', 'budget'):
            raise ValueError("reason must be 'unavailable' or 'budget'")
        self.reason = reason
        self.signal = signal
        self.origin = origin
        if reason == 'unavailable':
            message = (f'boosted query incomplete: partition {signal!r}/{origin!r} '
                       'is unavailable and its unresolved values may change the result')
        else:
            message = 'boosted query incomplete: read budget exhausted before the ranking was certified'
        super().__init__(message)


@dataclass(frozen=True)
class BoostShard:
    """Immutable descriptor of one published additional-score partition."""

    path: Path
    identity: str
    checkpoint: str
    signal: str
    origin: str
    maximum: int


def _open_boost_manifest(shard):
    """Open a boost file read-only and verify its manifest binds the descriptor.

    Returns the open connection; raises BoostUnavailable on any read or
    binding failure.
    """
    if not isinstance(shard, BoostShard):
        raise ValueError('expected a BoostShard descriptor')
    path = Path(shard.path).absolute()
    try:
        uri = path.as_uri() + '?mode=ro'
        db = sqlite3.connect(uri, uri=True, timeout=2)
        try:
            meta = db.execute(
                'SELECT identity,signal,origin,checkpoint,maximum FROM manifest').fetchone()
        except sqlite3.DatabaseError:
            db.close()
            raise
        if meta != (shard.identity, shard.signal, shard.origin,
                    shard.checkpoint, shard.maximum):
            db.close()
            raise BoostUnavailable(shard.signal, shard.origin,
                                   'manifest does not match the bound descriptor')
        return db
    except BoostUnavailable:
        raise
    except sqlite3.DatabaseError as error:
        raise BoostUnavailable(shard.signal, shard.origin) from error
    except OSError as error:
        raise BoostUnavailable(shard.signal, shard.origin) from error


def read_boost_points(shard, items):
    """Return one `(item, boost)` pair per requested item, in input order.

    `items` holds 1..16 distinct legal names; items absent from the partition
    return boost 0.  A missing, unreadable or identity-binding-mismatched file
    raises :class:`BoostUnavailable`.
    """
    if not isinstance(shard, BoostShard):
        raise ValueError('shard must be a BoostShard descriptor')
    if not isinstance(items, (list, tuple)):
        raise ValueError('items must be a list or tuple')
    if not 1 <= len(items) <= MAX_BOOST_READ_ITEMS:
        raise ValueError(f'items must hold between 1 and {MAX_BOOST_READ_ITEMS} names')
    wanted, seen = [], set()
    for item in items:
        _check_name(item, 'item')
        if item in seen:
            raise ValueError('items must be distinct')
        seen.add(item)
        wanted.append(item)
    db = _open_boost_manifest(shard)
    try:
        placeholders = ','.join('?' for _ in wanted)
        found = dict(db.execute(
            f'SELECT item, boost FROM boosts WHERE item IN ({placeholders})',
            wanted).fetchall())
    except sqlite3.DatabaseError as error:
        raise BoostUnavailable(shard.signal, shard.origin) from error
    finally:
        db.close()
    return tuple((item, found.get(item, 0)) for item in wanted)


def read_boost_prefix(shard, after, limit):
    """Read positive boosts in `(-boost, item)` order as `(entries, done)`.

    `entries` is at most `limit` `(item, boost)` tuples; `after` is the last
    complete `(item, boost)` of the previous page and excludes that row and
    everything before it; ``None`` starts at the top.  `limit` is an integer
    from 1 to 16 and booleans are rejected.  `done` is true when no positive
    row remains after the returned page.
    """
    if not isinstance(shard, BoostShard):
        raise ValueError('shard must be a BoostShard descriptor')
    if type(limit) is not int or not 1 <= limit <= MAX_BOOST_READ_ITEMS:
        raise ValueError(f'limit must be an integer from 1 to {MAX_BOOST_READ_ITEMS}; booleans rejected')
    after_item = after_boost = None
    if after is not None:
        if not isinstance(after, (list, tuple)) or len(after) != 2:
            raise ValueError('after must be None or a complete (item, boost) pair')
        after_item, after_boost = after
        _check_name(after_item, 'after item')
        if type(after_boost) is not int or not MIN_BOOST_VALUE <= after_boost <= MAX_BOOST_VALUE:
            raise ValueError('after boost must be an integer from 1 to 1000000')
    db = _open_boost_manifest(shard)
    try:
        # One extra row distinguishes a full page from a tail-exhausted page.
        fetch_limit = limit + 1
        if after is None:
            rows = db.execute(
                'SELECT item, boost FROM boosts ORDER BY boost DESC, item ASC LIMIT ?',
                (fetch_limit,)).fetchall()
        else:
            rows = db.execute(
                'SELECT item, boost FROM boosts WHERE boost < ?'
                ' OR (boost = ? AND item > ?)'
                ' ORDER BY boost DESC, item ASC LIMIT ?',
                (after_boost, after_boost, after_item, fetch_limit)).fetchall()
    except sqlite3.DatabaseError as error:
        raise BoostUnavailable(shard.signal, shard.origin) from error
    finally:
        db.close()
    entries = tuple((item, boost) for item, boost in rows[:limit])
    done = len(rows) <= limit
    return entries, done


class _BoostPartition:
    """Mutable evidence state for one selected (origin, signal) combo."""

    __slots__ = ('shard', 'known', 'done', 'probed', 'failed')

    def __init__(self, shard):
        self.shard = shard
        self.known = {}   # item -> exactly observed boost (including explicit zeros)
        self.done = False  # a prefix scan certified that every positive row was seen
        self.probed = False  # at least one prefix probe request was issued
        self.failed = None  # first BoostUnavailable raised by a read callback

    def exact_boost(self, item):
        """Return the pinned boost, or None when the item is still unknown."""
        if item in self.known:
            return self.known[item]
        if self.done or self.shard.maximum == 0:
            # A completed positive-only prefix lists every nonzero entry; an
            # empty batch's trusted maximum of zero bounds every value to 0.
            return 0
        return None


def _boosted_top_solve(board_rows, partitions, signals, count, budget,
                       point_read, prefix_read):
    """Certify the exact boosted top-`count` slice inside the read quota.

    The certification invariant is interval-based: every row has a possible
    total interval [base + sum of pinned boosts, base + sum of per-partition
    upper bounds].  Sorting rows by their best possible key
    ``(-upper_total, origin, item)`` gives an optimistic candidate slice; once
    every row of that slice has an exactly known total, the tie-break proof
    shows no outside row can displace it.  Evidence calls are chosen to pin
    those candidates while probing every partition once with a cost-1 prefix
    request so outages are discovered and charged.
    """
    by_key = {(part.shard.origin, part.shard.signal): part for part in partitions}
    spent = 0

    def charge(cost):
        nonlocal spent
        if spent + cost > budget:
            return False
        spent += cost
        return True

    def run_point(part, items):
        items = tuple(items)
        if not charge(len(items)):
            return False
        try:
            result = point_read(part.shard, items)
        except BoostUnavailable as error:
            if part.failed is None:
                part.failed = error
            return True
        for item, boost in result:
            part.known[item] = boost
        return True

    def run_prefix_probe(part):
        if not charge(1):
            return False
        part.probed = True
        try:
            entries, done = prefix_read(part.shard, None, 1)
        except BoostUnavailable as error:
            if part.failed is None:
                part.failed = error
            return True
        for item, boost in entries:
            part.known[item] = boost
        if done:
            part.done = True
        return True

    def statistics():
        stats = []
        for origin, item, base in board_rows:
            low_total = base
            high_total = base
            exact = True
            for signal in signals:
                part = by_key[(origin, signal)]
                pinned = part.exact_boost(item)
                if pinned is None:
                    exact = False
                    high_total += part.shard.maximum
                else:
                    low_total += pinned
                    high_total += pinned
            stats.append((origin, item, base, low_total, high_total, exact))
        return stats

    while True:
        stats = statistics()
        # Best-case key ordering: each unknown boost takes its trusted upper
        # bound, and the full (-total, origin, item) tie-break is applied.
        optimistic = sorted(stats, key=lambda s: (-s[4], s[0], s[1]))
        candidates = optimistic[:count]

        if all(stat[5] for stat in candidates):
            chosen = sorted(candidates, key=lambda s: (-s[3], s[0], s[1]))
            return tuple((origin, item, base, total)
                         for origin, item, base, total, _high, _exact in chosen)

        # First contact with each partition via a cheap one-row prefix probe;
        # this both discovers the leading positive boost and records outages.
        unprobed = [part for part in partitions if not part.probed]
        if unprobed and spent < budget:
            run_prefix_probe(unprobed[0])
            continue

        if spent >= budget:
            break

        # Targeted point reads for the missing boosts of candidate rows.
        needs = {}
        first_gap_part = None
        for stat in candidates:
            if stat[5]:
                continue
            origin, item = stat[0], stat[1]
            for signal in signals:
                part = by_key[(origin, signal)]
                if part.exact_boost(item) is None:
                    needs.setdefault(part, [])
                    if item not in needs[part]:
                        needs[part].append(item)
                    if first_gap_part is None:
                        first_gap_part = part
        if first_gap_part is None:
            break
        wanted = needs[first_gap_part]
        take = min(len(wanted), MAX_BOOST_READ_ITEMS, budget - spent)
        if take <= 0:
            break
        run_point(first_gap_part, wanted[:take])

    # Evidence is insufficient.  Classify the failure: an attempted partition
    # whose unresolved values still touch an optimistic top-K candidate makes
    # the outage the blocking cause; otherwise the quota is the cause.
    stats = statistics()
    optimistic = sorted(stats, key=lambda s: (-s[4], s[0], s[1]))
    candidates = optimistic[:count]
    for part in partitions:
        if part.failed is None:
            continue
        for stat in candidates:
            origin, item = stat[0], stat[1]
            if origin != part.shard.origin:
                continue
            candidate_part = by_key.get((origin, part.shard.signal))
            if candidate_part is part and part.exact_boost(item) is None:
                raise BoostQueryIncomplete(
                    'unavailable', part.shard.signal, part.shard.origin)
    raise BoostQueryIncomplete('budget')
