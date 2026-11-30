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
