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
