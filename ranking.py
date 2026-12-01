"""Certify exact global rankings using sealed shard score bounds."""
import heapq
import os
import sqlite3
import uuid
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory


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
        return tuple(sorted(Path(entry[2]) for entry in current))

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
        wanted = {}
        for origin, item, score, slot in page:
            wanted.setdefault(slot, []).append((origin, item, score))
        descriptors = {entry[0]: _descriptor(entry) for entry in self._layout()}
        delivered = []
        for slot, expect in wanted.items():
            descriptor = descriptors[slot]
            rows = read(descriptor, position, count + 1)
            mine = [row for row in rows if _sort_key(row) <= tail]
            if mine != expect:
                raise RankingUnavailable(Path(descriptor.path).name)
            delivered.extend(mine)
        delivered.sort(key=_sort_key)
        last = delivered[-1]
        with self._db:
            self._db.execute('UPDATE cursors SET origin=?,item=?,score=? WHERE token=?',
                             (last[0], last[1], last[2], cursor))
        return Page(tuple(delivered), done)

    def close(self):
        """Close this catalog object; saved readers stay usable after reopening."""
        if self._db is not None:
            self._db.close()
            self._db = None
