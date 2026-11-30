# Exact Top-K across sealed shards

`seal(path, rows)` writes unique item IDs and signed 64-bit scores to an immutable SQLite shard. The returned descriptor carries the shard path, identity and maximum score. `top(shards, count)` returns up to 10,000 results ordered by descending score, shard basename, then item. It reads at most K rows per consulted shard. Once there are K candidates, it can skip any remaining shard whose trusted maximum is strictly below the current cutoff. A missing or replaced shard that could change the answer raises `RankingUnavailable`. The response exposes which shards were read and which were skipped.

The caller retains the descriptors and must prevent edits to sealed files. Shard basenames must be distinct. Publishing a shard uses a same-filesystem hard link and refuses to overwrite. This baseline reads fixed partitions and returns one result set. Fixtures use synthetic scores and temporary databases.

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
