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

# 换进程时保住翻页连接：rank_service.py

`rank_service.py` 在现有 `RankCatalog` 之上提供一个只监听 loopback 的本机排名服务和不间断换代入口。`RankService(catalog_path, view, page_size)` 在启动时拉起第一个**真实工作进程**（`rank_service.py --worker` 子进程，每个响应里的 `pid` 都是实际执行命令的工作进程 OS PID），主管进程持有监听 socket 与全部 TCP 连接、负责逐行组帧和“连接 → 目录游标”绑定；工作进程打开同一个目录库，用给定视图目录实际读取分片。`page_size` 必须是 1–32 的普通整数（`True`/`False` 被拒绝）；`view` 必须是绝对路径目录。启动后 `service.address` 是可直接传给 `socket.create_connection` 的 `('127.0.0.1', 系统分配端口)`；最多同时接受 8 条客户连接，每条连接至多绑定一个读者；`service.close()` 回收监听 socket、全部连接和工作进程。

线上协议是逐行 UTF-8 JSON（命令为区分大小写的 ASCII 行，可任意拆分写入或一次多行）：

- `OPEN\n`：为该连接从头建立读者，回 `{"ok":true,"pid":<pid>}`；重复 `OPEN` 回 `invalid` 且不重置原位置。
- `NEXT\n`：按封存榜逻辑顺序返回下一页，`{"ok":true,"pid":<pid>,"rows":[[origin,item,score],...],"done":<bool>}`；末页之后再 `NEXT` 仍得到 `rows: []`、`done: true` 的空末页。
- `CLOSE\n`：释放本连接读者，回 `{"ok":true,"pid":<pid>}`，连接可再次 `OPEN`；客户端断开同样释放读者。
- `OPEN` 重复、无读者时 `NEXT`/`CLOSE`、未知命令或非法完整帧回 `{"ok":false,"pid":<pid>,"error":"invalid"}`，读者位置不变。单行累积超过 64 字节仍无换行时直接关闭该连接并释放读者。
- 实际分页时，目录库描述的每个物理分片都从 `view / 描述符的 basename` 读取，沿用描述符绑定的身份（shard 的 identity+ceiling / fragment 的 identity+rows）和现有 `read_fragment` 校验语义；服务绝不从其他目录、目录库里的逻辑行或预检结果直接交付。文件缺少、身份不符或不可读导致本页失败时回 `{"ok":false,"pid":<pid>,"error":"unavailable","shard":"<分片 basename>"}`，游标不前进，同一连接可放回文件后重试同一页。

运维接管入口 `service.rotate(view)` 同步返回 `RotateResult(switched, pid, shard)`（三个属性只读），同一服务内的 rotate 串行执行；`service.status()` 返回只读快照 `ServiceStatus(pid, partial_bytes)`，其中 `partial_bytes` 是服务已观察到但尚未组成完整帧的输入字节总数（允许短暂滞后，运维不能借此消费客户输入）。换代在 IO 线程的命令边界决定：此前解析出的完整命令都已同步执行完（旧进程已提交的 `NEXT` 游标位置持久在目录库中，即使响应还在发送），而未执行命令和不完整帧仍留在主管的连接缓冲里，不会提前执行或被预读成页。每次 rotate 都新起一个候选工作进程，用新视图对**每个打开读者当前位置的下一页**做一次真实文件读取与身份核验（非推进式 `preview_next_page`，不写游标、不产生客户响应；空末页不读文件）：

- 任一读者的下一页文件不可用/身份不符：返回 `switched=False`、`pid` 仍是旧工作进程号、`shard` 为其中一个阻塞分片的 basename；候选进程立即回收，旧进程、原 TCP 连接、读者位置和未完成输入全部继续有效，可对同一视图重试。
- 全部读者预检通过：切换工作进程句柄，旧工作进程优雅退出并被 `waitpid` 回收后才返回 `switched=True`、`pid=<新进程号>`、`shard=None`。监听地址、已建立连接、响应顺序、半帧和游标位置都不变；接管不等待客户补完半帧，之后收到的完整命令（包括把半帧补成的命令）只由新进程按当时文件状态重新实读。
- 候选进程自身初始化失败时 `rotate` 抛 `RuntimeError`，旧服务同样保留。

下面的本地例子（与 `demo_rank_service.py` 同一流程，全部使用临时目录与 loopback，无需外部服务）演示启动、翻页、指定候选视图以及处理接管拒绝：

```python
import os, socket, json
from pathlib import Path
from tempfile import TemporaryDirectory
from ranking import RankCatalog, seal
from rank_service import RankService

with TemporaryDirectory() as temp:
    root = Path(temp)
    old_view, cand_view = root / 'old_view', root / 'cand_view'
    old_view.mkdir(); cand_view.mkdir()
    east = seal(old_view / 'east.db', [('lead', 100)])
    west = seal(old_view / 'west.db', [('next', 90), ('tail', 80)])
    catalog = RankCatalog.create(root / 'catalog.db', [east, west])
    catalog.close()
    os.link(old_view / 'west.db', cand_view / 'west.db')  # 候选只挂同身份 west

    service = RankService(root / 'catalog.db', old_view, page_size=1)
    print(service.address, service.status().pid)

    def call(command):
        s = socket.create_connection(service.address)
        f = s.makefile('rb')
        s.sendall(command.encode())
        return s, f, json.loads(f.readline())

    # 真实用法中每条连接持有自己的 socket；这里仅示意单次调用。
    # A、B 分别 OPEN；A 先翻完 east.db/lead，并写入半帧 b'NE' 后
    # 轮询 service.status().partial_bytes == 2。
    rejected = service.rotate(cand_view)
    if not rejected.switched:
        # 例如 RotateResult(switched=False, pid=<旧PID>, shard='east.db')
        print('接管被拒绝，阻塞分片:', rejected.shard, '旧 PID:', rejected.pid)
        # 旧服务与所有连接继续可用：让仍需要 east 的读者在原连接继续 NEXT，
        # 等两个读者都越过 east.db 后，对同一 cand_view 再 rotate 一次。
        taken = service.rotate(cand_view)
        print('接管成功:', taken.switched, '新 PID:', taken.pid)
    service.close()  # 回收监听 socket、连接与新旧工作进程
```

完整验收脚本（开 A/B 两条真实连接、半帧可观察等待、第一次拒绝、原连接接管、`XT\nNEXT\n` 补帧后依次收到 `west.db/next:90`（done=false）与 `west.db/tail:80`（done=true）、移走/放回候选 `west.db` 的 unavailable 与重试恢复）可直接运行：

```sh
python3 -B demo_rank_service.py
python3 -B -m unittest test_rank_service -v
```

`test_rank_service.py` 共 14 个用例，全部走真实进程与 socket，并用 `status().partial_bytes` 和响应行等待顺序，不使用定长睡眠制造时序；覆盖协议帧拆分/批量、64 字节溢出关连接并释放读者、断连释放游标、8 连接上限、布尔 page_size 拒绝、身份不符预检拒绝、拒绝后同视图重试、`close()` 回收端口与工作进程等。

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

