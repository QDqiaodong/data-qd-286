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
