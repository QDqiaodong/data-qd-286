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

# Rolling repack under a one-shard spare capacity

`catalog.begin_repack(targets)` registers a rolling regrouping without writing any row file. `targets` is 1–32 `(path, identities)` entries; each target path is absolute, unused and distinct from the catalog database and the current shard paths (basenames distinct too), each target holds 1–4096 `(origin, item)` identities under the same name rules, and the identity sets partition the current sealed board exactly (each identity once). Any invalid plan, an existing unfinished plan, or a path conflict raises `ValueError` and leaves the old state and files untouched; while a plan is active the legacy `replace` also raises `ValueError`. The plan is stored in the catalog database, so `close()`/reopen continues it.

`catalog.repack_step()` returns a `RepackResult(retire, done, fragments)` (a named tuple with those attributes). Each call creates or updates at most one physical row SQLite file and never deletes files itself. `retire` is the sorted tuple of absolute paths that still exist and are now safe for the operator to delete — every row in them has another read-and-verified physical copy outside the batch; files left undeleted are listed again on later steps. The operator may delete a batch in any order and may reclaim between calls; while an authorized file is still on disk, the step just repeats `retire` and never writes past the volume budget. A missing required source raises `RankingUnavailable` naming the blocked operation's shard basename; the plan and every reader position are preserved, and restoring the file lets the same step continue. `done=True` is returned only after every target is a complete `read_fragment`-readable `Fragment` and all old/relay files are actually reclaimed; then `fragments` holds the target descriptors in `begin_repack` input order. Calling `repack_step()` with no plan raises `ValueError`.

The migration keeps physical row-copy occupancy at or below `N + M` (`N` sealed rows, `M` the largest existing-shard/target file): for every nonempty intersection of a current source slot and a target it writes one small relay `fragment_rows` cell (at most 32×32 = 1024 relay files, each ≤ 4096 rows, in a `.repack-<token>` work directory on the catalog volume), retires each source once its cells are verified, assembles each target from its cells, and retires that target's cells. With prompt reclamation every legal plan finishes in at most 1057 steps. Moved values are always read from current physical copies and identity plus every row (tails included) is verified; catalog rows only position and cross-check.

Paging keeps the sealed board semantics unchanged during a repack: `next_page` still derives each page, tie order, `done` and cursor progress from `layout_rows`, and every delivered row comes from one successful real file read on that page. When a row has several verified physical copies (the published shards plus the relay/target copies), a temporarily unreadable one is skipped and another copy supplies the exact row once; the existing `read` callback sees every real attempt — at most one request per physical file per page, each with `after` equal to the reader's logical position and `limit = count + 1`. If all copies of a page row fail, `RankingUnavailable` names a physical file actually attempted and the reader does not advance.

`demo_repack.py` runs the acceptance fixture end to end — a.db `alto:100, ash:90`, b.db `bell:99, birch:90`, targets x.db (`a.db/alto`, `b.db/bell`) and y.db (`a.db/ash`, `b.db/birch`) — rejecting a tail-dropping plan, surviving the move-away outage, recording the six-slot peak, failing over a paging reader from a broken first copy to the relay copy, deleting the retired shard, reopening, continuing the reader, and finishing with the exact final contents and unchanged checkpoint:

```sh
python3 -B demo_repack.py
python3 -B test_rank_repack.py -v
```

A compact call pattern:

```python
from pathlib import Path
from ranking import RankCatalog, RankingUnavailable, seal

root = Path('repack-run').resolve()   # begin_repack takes absolute target paths
root.mkdir(exist_ok=True)
a = seal(root / 'a.db', [('alto', 100), ('ash', 90)])
b = seal(root / 'b.db', [('bell', 99), ('birch', 90)])
catalog = RankCatalog.create(root / 'catalog.db', [a, b])
checkpoint = catalog.rank_checkpoint()

catalog.begin_repack([
    (root / 'x.db', [('a.db', 'alto'), ('b.db', 'bell')]),
    (root / 'y.db', [('a.db', 'ash'), ('b.db', 'birch')]),
])
cursor = catalog.open_cursor()
while True:
    try:
        result = catalog.repack_step()
    except RankingUnavailable as error:
        # Restore the named missing source file and retry the same step.
        raise
    for old_path in result.retire:      # only paths authorized by this result
        old_path.unlink()               # operator reclaims between calls
    if result.done:
        break
catalog.close()

catalog = RankCatalog(root / 'catalog.db')   # plan/commitment survive reopen
while True:
    page = catalog.next_page(cursor, 2)      # continues after the delivered row
    print(page.rows, page.done)
    if page.done:
        break
assert catalog.rank_checkpoint() == checkpoint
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

# Additional-signal boosts and quota-bounded boosted top-K

Independent publishers generate additional scores per logical source (for example `fresh` and `affinity`). `catalog.seal_boost(path, signal, origin, entries)` publishes one immutable SQLite partition from at most 4,096 `(item, boost)` pairs: `item` must be a sealed logical row of the registered `origin` (validated against the catalog's verified `layout_rows`, so the original shard files may be offline), items are unique in the batch, and `boost` is a plain integer from 1 to 1,000,000 (booleans rejected). An empty batch is legal and publishes an all-zero partition with `maximum == 0`. Invalid input or an occupied target path raises `ValueError` before any file is written or overwritten. The returned frozen `BoostShard` carries absolute `path`, unique `identity`, the catalog `rank_checkpoint()` it binds, `signal`, `origin` and the actual `maximum` (0 for an empty batch). Re-publishing the same signal/origin to a new path issues a new descriptor; a query keeps using exactly the descriptor it received, and a same-source/same-score file placed at the old path with a different identity fails the binding check.

Two read entries serve the search side. `read_boost_points(shard, items)` takes 1–16 distinct legal names and returns one `(item, boost)` per request in input order, with 0 for unlisted items. `read_boost_prefix(shard, after, limit)` reads only positive boosts in `(-boost, item)` order and returns `(entries, done)` for 1–16 rows; `after` is the previous complete `(item, boost)` and excludes that row and everything before it. Both verify the actual file against every field bound by the descriptor; a missing, unreadable or mismatched file raises `BoostUnavailable` with `.signal` and `.origin` naming the partition.

`catalog.boosted_top(origins, boosts, count, budget, *, point_read=None, prefix_read=None)` returns `(origin, item, base, total)` tuples ordered by `(-total, origin, item)`, where `base` is the original sealed score (never a `apply_scores` correction) and `total` is an exact Python integer. `origins` is 1–32 distinct registered origins; `boosts` is the list of 1–64 `BoostShard` descriptors covering exactly one shard per selected origin × 1–2 distinct signals (the cartesian product, no duplicates or extra origins), and every descriptor must bind this catalog's checkpoint. All of that validation raises `ValueError` before any read callback runs. `count` is 1–16 and `budget` is 1–128, both plain integers (booleans rejected).

The query reaches boost entries only through the two read callbacks (defaulting to the module readers); a point call charges `len(items)` and a prefix call charges its requested `limit`, including short returns, zeros and failed requests, and the planner never lets the cumulative charge cross `budget`. Descriptor upper bounds (`maximum`) are used as evidence without reading. It returns as soon as the exact top slice is certified; a partition that is unreadable but whose bounds cannot change the answer is tolerated. If evidence is insufficient it raises `BoostQueryIncomplete` without a partial board: `reason='unavailable'` with `.signal`/`.origin` naming an already attempted partition that may still affect the result, or `reason='budget'` with both fields `None`. On `BoostQueryIncomplete`, retry the same request with a larger `budget` (or after restoring the named partition and obtaining a fresh descriptor if the checkpoint changed); failed calls already consumed quota, so prefer raising the budget for a retry rather than repeating the same plan.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import (BoostQueryIncomplete, RankCatalog, read_boost_points,
                     read_boost_prefix, seal)

with TemporaryDirectory() as temp:
    root = Path(temp)
    east = seal(root / 'east.db', [('early', 110), ('tail', 1)])
    west = seal(root / 'west.db',
                [('anchor', 100), ('runner', 112), ('low', 10)])
    catalog = RankCatalog.create(root / 'catalog.db', [east, west])

    east_boost = catalog.seal_boost(root / 'east-fresh.db', 'fresh', 'east.db',
                                   [('early', 19)])
    west_boost = catalog.seal_boost(root / 'west-fresh.db', 'fresh', 'west.db',
                                    [('low', 31), ('anchor', 30)])

    print(read_boost_points(west_boost, ['anchor', 'runner', 'low']))
    print(read_boost_prefix(west_boost, None, 2))

    top = catalog.boosted_top(['east.db', 'west.db'],
                              [east_boost, west_boost], 1, 4)
    assert top == (('west.db', 'anchor', 100, 130),)

    try:
        catalog.boosted_top(['west.db'], [west_boost], 1, 1)
    except BoostQueryIncomplete as error:
        # quota too small: raise the budget and retry the identical request
        assert error.reason == 'budget' and error.signal is None
        top = catalog.boosted_top(['west.db'], [west_boost], 1, 8)
        assert top == (('west.db', 'anchor', 100, 130),)
    catalog.close()
```

`demo_boost.py` runs this flow (including the budget rejection and retry) locally; `test_rank_boost.py` encodes the three acceptance fixtures — the east outage with the west/anchor delivery at quota 4, the early:19→20 same-total tie that blocks with `reason='unavailable'` and its recovery to east/early at 130, the mix.db two-signal quota-3 hybrid read plan (fresh prefix probe plus an affinity point read for `anchor`, certifying the 32 score-95 rows by bound), plus publication errors, prefix tie pagination, impostor identity replacement, checkpoint rejection before callbacks, equivalent re-shard with close/reopen and offline sealed files, and the `apply_scores` allocation-only semantics.

```sh
python3 -B demo_boost.py
python3 -B test_rank_boost.py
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

