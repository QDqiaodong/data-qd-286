# Exact Top-K across sealed shards

`seal(path, rows)` writes unique item IDs and signed 64-bit scores to an immutable SQLite shard. The returned descriptor carries the shard path, identity and maximum score. `top(shards, count)` returns up to 10,000 results ordered by descending score, shard basename, then item. It reads at most K rows per consulted shard. Once there are K candidates, it can skip any remaining shard whose trusted maximum is strictly below the current cutoff. A missing or replaced shard that could change the answer raises `RankingUnavailable`. The response exposes which shards were read and which were skipped.

The caller retains the descriptors and must prevent edits to sealed files. Shard basenames must be distinct. Publishing a shard uses a same-filesystem hard link and refuses to overwrite. This baseline reads fixed partitions and returns one result set. Fixtures use synthetic scores and temporary databases.

# Regrouping layouts with RankCatalog

`RankCatalog.create(path, shards)` registers existing sealed shards in a new catalog database; `RankCatalog(path)` reopens it. A logical row is `(origin, item, score)` with `origin` the initial shard basename; rows sort by descending score, then origin, then item. `seal_fragment(path, rows)` publishes an immutable fragment that may mix origins, and `catalog.replace(fragments)` re-reads the current and candidate files in full — identity plus every logical row, including tails no reader has seen — then publishes the new layout atomically. A candidate that drops, adds, duplicates or re-scores a logical row raises `LayoutRejected` with `reason='not_equivalent'`; an unreadable or identity-mismatched file gives `reason='unavailable'` with `fragment` set to its basename. A failed `replace` changes nothing and may be retried with good descriptors.

Readers page with `open_cursor()` and `next_page(cursor, count)` (1–32 rows), continuing after the reader's last delivered row; `done` is true once nothing remains. Each delivered row is read fresh from the current layout files — at most one request of at most `count + 1` rows per fragment per page — so a missing file only blocks readers that still need rows from it. Cursors persist across `close()` and reopening, with at most 16 open at once.

```python
from pathlib import Path
from ranking import RankCatalog, RankingUnavailable, seal, seal_fragment

root = Path('demo-run'); root.mkdir(exist_ok=True)
a = seal(root / 'a.db', [('lead', 100), ('trail', 70)])
b = seal(root / 'b.db', [('lead', 100), ('final', 60)])
catalog = RankCatalog.create(root / 'catalog.db', [a, b])
cursor = catalog.open_cursor()
assert catalog.next_page(cursor, 2).rows == (('a.db', 'lead', 100), ('b.db', 'lead', 100))

u = seal_fragment(root / 'u.db', [('a.db', 'lead', 100), ('a.db', 'trail', 70)])
v = seal_fragment(root / 'v.db', [('b.db', 'lead', 100), ('b.db', 'final', 60)])
retired = catalog.replace([u, v])      # verify both layouts, then publish
for old in retired:                    # only these paths, only after replace returns
    old.unlink()

try:
    page = catalog.next_page(cursor, 2)   # continues on the new files
except RankingUnavailable as error:
    # Restore the exact sealed file named by error.shard (a same-path impostor
    # fails the identity check) and retry the same call: a failed page never
    # delivers partial rows and never moves the reader.
    raise
assert page.rows == (('a.db', 'trail', 70), ('b.db', 'final', 60)) and page.done
catalog.close()
```

`replace` returns the absolute paths of every retired file, sorted; those are the files that are safe to delete, and only once `replace` has succeeded. The catalog never deletes files itself. On `RankingUnavailable`, put the named fragment back and retry the same `next_page` call — readers positioned past all of a missing file's rows keep paging without it, while readers that still need its rows wait for the file. `demo_catalog.py` runs the full swap, outage and recovery flow locally:

```sh
.venv/bin/python -B demo_catalog.py
```

# Score corrections and seat allocation

Scorers submit corrections with `catalog.apply_scores(changes)`, where `changes` holds 1–256 `(origin, item, revision, score)` tuples. `revision` is a positive 64-bit integer and starts at 0 for the sealed row; `score` is a signed 64-bit integer, or `None` to withdraw the task. Each task keeps its own maximum revision: a higher revision replaces the current value (including withdraw/reinstate), a lower one is ignored, and the same revision with a different value raises `ScoreConflict` carrying `origin`, `item`, `revision`. Same revision and same value is a harmless replay. The batch is all-or-nothing; shape, range or unknown-identity problems raise `ValueError` before anything is stored, and the return value counts only the tasks whose revision actually advanced. Withdrawn tasks keep their revision, so a late older correction cannot revive them after the catalog is reopened.

`sched.catalog.allocate(queues, origin_caps)` plans dispatch but does not dispatch: it returns `((queue, rows), ...)` in input order, each `rows` a tuple of `(origin, item, score)` sorted by `(-score, origin, item)`. A queue entry is `(name, seats, minimum, prefixes)`: a row is eligible when its effective score is at least `minimum` and its item starts with any prefix (an empty prefix list accepts every item). `origin_caps` maps each logical origin to a quota of 0–16 shared across all queues; unlisted origins get 0. At most one row per identity is assigned. The planner first maximizes the number of filled seats; among equal counts it picks the lexicographically smallest set of rank keys as one merged sequence, then the lexicographically smallest placement, comparing each queue's sorted rank keys in input order with empty seats padded past every row. This reads only catalog metadata, so it works while shard files are offline. Both entry points persist through `close()` and reopening, and upgrade catalogs created by the previous version on open.

```python
from pathlib import Path
from ranking import RankCatalog, ScoreConflict, seal

root = Path('alloc-run'); root.mkdir(exist_ok=True)
red = seal(root / 'red.db', [('flex', 100), ('urgent0', 99), ('urgent1', 97)])
blue = seal(root / 'blue.db', [('urgent2', 60), ('deep', 98)])
catalog = RankCatalog.create(root / 'catalog.db', [red, blue])

queues = [('interactive', 1, 10, ['urgent']), ('batch', 1, 10, ['flex', 'deep'])]
caps = {'red.db': 1, 'blue.db': 1}
assert catalog.allocate(queues, caps) == (
    ('interactive', (('blue.db', 'urgent2', 60),)),
    ('batch', (('red.db', 'flex', 100),)))

# Lower red.db/flex at revision 2: the shared origin quota reshuffles both seats.
assert catalog.apply_scores([('red.db', 'flex', 2, 5)]) == 1
assert catalog.allocate(queues, caps) == (
    ('interactive', (('red.db', 'urgent0', 99),)),
    ('batch', (('blue.db', 'deep', 98),)))

# A lower revision and a replay both advance nothing and change nothing.
assert catalog.apply_scores([('red.db', 'flex', 1, 120)]) == 0
assert catalog.apply_scores([('red.db', 'flex', 2, 5)]) == 0

# Withdraw at revision 4, then try to sneak in an older value at revision 3.
assert catalog.apply_scores([('blue.db', 'deep', 4, None)]) == 1
assert catalog.apply_scores([('blue.db', 'deep', 3, 400)]) == 0
assert catalog.allocate(queues, caps)[1] == ('batch', ())   # empty seat

try:                                       # same revision, different value
    catalog.apply_scores([('red.db', 'flex', 2, 999)])
except ScoreConflict as error:
    assert (error.origin, error.item, error.revision) == ('red.db', 'flex', 2)

assert catalog.apply_scores([('blue.db', 'deep', 5, 400)]) == 1  # reinstate
assert catalog.allocate(queues, caps)[1] == ('batch', (('blue.db', 'deep', 400),))
catalog.close()
```

Because `allocate` is a plan query, call it again after every correction; the caller is responsible for actually dispatching the returned rows.

# Offline-auditable sealed ranking exports

`catalog.rank_checkpoint()` returns the SHA-256 commitment of the whole sealed ranking as 64 lowercase hex characters. The commitment binds every logical row `(origin, item, score)` of every origin and is computed only from the catalog's verified sealed facts, so equivalent re-sharding (`replace`), retired fragment files, closing and reopening leave it unchanged. Score corrections affect only seat allocation; the checkpoint and the export ranking always use the original sealed scores. Distribute the checkpoint through your own trusted channel — the audit side must compare against that digest, never against a value bundled with a response.

`catalog.rank_export(origins, count)` returns `(rows, proof)`: the first `count` logical rows over the requested origins merged by `(-score, origin, item)` (fewer if the origins run out), plus a self-contained binary proof of at most 24 KiB. `origins` is a list or tuple of 1–4 distinct registered origins; `count` is an integer from 1 to 8 (booleans are rejected); anything else raises `ValueError`.

`verify_rank_export(checkpoint, origins, count, rows, proof)` runs fully offline: in a fresh process it needs only these five arguments — no catalog database, fragment files, network or publisher cache. It returns `True` only when the proof binds to `checkpoint`, every delivered row is a sealed-board member, the rows follow the exact logical order including full-key tie handling, and the slice is complete relative to this request. A short return passes only when every requested origin is provably exhausted; otherwise the proof must show, per origin, the first board row that was not returned sitting past the cutoff. Tampering, unknown origins, malformed or truncated proofs, unconsumed trailing bytes, proofs over 24 KiB, and a genuine proof replayed against a different request all return `False`.

The proof discloses only: the board commitment and the registry entries (origin names and sealed row counts) of the requested origins, the returned rows themselves, and at most one extra row per requested origin — exactly its first unreturned row in board order, needed to prove the cut. Every other value appears solely as SHA-256 hashes inside Merkle authentication paths; no out-of-scope item or score is stored, even reversibly.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from ranking import RankCatalog, seal, verify_rank_export

with TemporaryDirectory() as temp:
    root = Path(temp)
    north = seal(root / 'north.db', [('alpha', 100), ('zed', 91)])
    west = seal(root / 'west.db', [('beta', 100), ('gamma', 90)])
    catalog = RankCatalog.create(root / 'catalog.db', [north, west])

    # 1. Publish: the checkpoint travels to the auditor out of band.
    checkpoint = catalog.rank_checkpoint()

    # 2. Export: the distribution node answers a work order.
    rows, proof = catalog.rank_export(['west.db', 'north.db'], 2)
    assert rows == (('north.db', 'alpha', 100), ('west.db', 'beta', 100))
    assert len(proof) <= 24 * 1024
    # A real single-origin export exists and verifies on its own...
    single_rows, single_proof = catalog.rank_export(['west.db'], 2)
    assert verify_rank_export(checkpoint, ['west.db'], 2,
                              single_rows, single_proof)
    catalog.close()

# 3. Offline audit, anywhere: only the five parameters are required.
assert verify_rank_export(checkpoint, ['west.db', 'north.db'], 2, rows, proof)

# ...but it cannot answer the two-origin work order.
assert not verify_rank_export(checkpoint, ['west.db', 'north.db'], 2,
                              single_rows, single_proof)
```

Python 3.9+ and the standard library. Run on a local filesystem supporting hard links.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

```text
exact=(('main.db', 'leader', 95), ('main.db', 'runner', 80)) skipped=('cold.db',) refused=challenger.db
```

