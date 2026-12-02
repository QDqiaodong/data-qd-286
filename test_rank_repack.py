"""Rolling repack tests: catalog.begin_repack / RankCatalog.repack_step.

The acceptance narrative from the task is encoded in
``AcceptanceScenarioTests`` with the exact four-row fixture (a.db =
alto:100, ash:90; b.db = bell:99, birch:90; x.db/y.db regroup the rows under
the N+M = 6 physical row-slot budget).  Run with:

    python3 -B test_rank_repack.py -v

The module also prints the required summary values (peak row slots, the
all-copies failure that did not advance the reader, the row switched to, and
the final fragment contents).
"""
import sqlite3
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import (Fragment, RankCatalog, RankingUnavailable,
                     verify_rank_export, read_fragment, seal, seal_fragment)

PROJECT_ROOT = Path(__file__).resolve().parent


# --- filesystem inspection helpers (the operator's capacity view) ---------

def iter_row_files(root):
    """Yield (path, normalized (origin, item, score) rows) for row DBs."""
    for path in Path(root).rglob('*.db'):
        try:
            db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if 'fragment_rows' in tables:
                rows = db.execute(
                    'SELECT origin, item, score FROM fragment_rows').fetchall()
            elif 'scores' in tables:
                rows = [(path.name, item, score) for item, score in db.execute(
                    'SELECT item, score FROM scores')]
            else:
                db.close()
                continue
            db.close()
            yield path, rows
        except sqlite3.DatabaseError:
            continue


def count_physical_slots(root):
    """Count physical data-row copies, deduping hard-linked inodes."""
    total = 0
    seen_inodes = set()
    per_file = {}
    for path, rows in iter_row_files(root):
        stat = path.stat()
        key = (stat.st_dev, stat.st_ino)
        if key in seen_inodes:
            continue
        seen_inodes.add(key)
        total += len(rows)
        per_file[path.name] = len(rows)
    return total, per_file


def copy_basenames_of(root, origin, item):
    """Every physical row file currently holding one logical identity."""
    names = set()
    for path, rows in iter_row_files(root):
        if any(row[0] == origin and row[1] == item for row in rows):
            names.add(path.name)
    return names


class RepackReadRecorder:
    """Read callback logging requests and simulating copy outages."""

    def __init__(self, broken=(), fail_first=None):
        self.calls = []
        self.broken = set(broken)
        self.fail_first = fail_first
        self._first_failed = False
        self.served = {}

    def __call__(self, fragment, after, limit):
        name = Path(fragment.path).name
        self.calls.append((name, after, limit))
        if name in self.broken:
            raise RankingUnavailable(name)
        if self.fail_first is not None and name == self.fail_first \
                and not self._first_failed:
            self._first_failed = True
            raise RankingUnavailable(name)
        rows = read_fragment(fragment, after, limit)
        self.served[name] = rows
        return rows


class RepackCase(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.a = seal(self.root / 'a.db', [('alto', 100), ('ash', 90)])
        self.b = seal(self.root / 'b.db', [('bell', 99), ('birch', 90)])
        self.catalog = RankCatalog.create(self.root / 'catalog.db', [self.a, self.b])
        self.addCleanup(self._close_catalog)
        self.checkpoint = self.catalog.rank_checkpoint()

    def _close_catalog(self):
        if self.catalog._db is not None:
            self.catalog.close()

    def reopen(self):
        self.catalog.close()
        self.catalog = RankCatalog(self.root / 'catalog.db')
        return self.catalog

    def correct_targets(self):
        return [
            (self.root / 'x.db', [('a.db', 'alto'), ('b.db', 'bell')]),
            (self.root / 'y.db', [('a.db', 'ash'), ('b.db', 'birch')]),
        ]

    def drive_to_done(self, *, track_peak=True):
        """Run steps with prompt reclamation; return (final, peak, log)."""
        peak = 0
        log = []
        step = 0
        while True:
            step += 1
            result = self.catalog.repack_step()
            slots, per_file = count_physical_slots(self.root)
            peak = max(peak, slots)
            log.append((step, result, slots, per_file))
            for path in result.retire:
                path.unlink()
            if result.done:
                return result, peak, log


class BeginValidationTests(RepackCase):
    def test_missing_tail_plan_rejected_without_any_change(self):
        before = sorted(str(p.relative_to(self.root))
                        for p in self.root.rglob('*') if p.is_file())
        bad = [
            (self.root / 'x.db', [('a.db', 'alto'), ('b.db', 'bell')]),
            (self.root / 'y.db', [('a.db', 'ash')]),  # missing b.db/birch
        ]
        with self.assertRaises(ValueError) as ctx:
            self.catalog.begin_repack(bad)
        self.assertIn('exactly', str(ctx.exception))
        after = sorted(str(p.relative_to(self.root))
                       for p in self.root.rglob('*') if p.is_file())
        self.assertEqual(before, after)
        self.assertFalse((self.root / 'x.db').exists())
        self.assertFalse((self.root / 'y.db').exists())
        self.assertIsNone(self.catalog._active_repack())
        with self.assertRaises(ValueError):
            self.catalog.repack_step()
        # The correct plan is still accepted afterwards.
        self.catalog.begin_repack(self.correct_targets())
        self.assertIsNotNone(self.catalog._active_repack())

    def test_invalid_target_shapes_paths_and_coverage(self):
        all_rows = [('a.db', 'alto'), ('a.db', 'ash'),
                    ('b.db', 'bell'), ('b.db', 'birch')]
        occupied = self.root / 'occupied.db'
        occupied.write_text('not a database')
        bad_plans = [
            [],
            'targets',
            [('only-path', all_rows)],
            [(self.root / 't.db', [])],
            [(self.root / 't.db', [('a.db', 'x')] * 4097)],
            [(self.root / 't.db', [('a.db', 'alto'), ('a.db', 'alto')]
              + [('b.db', 'bell'), ('b.db', 'birch')])],
            [(self.root / 't.db', [('a.db', 'alto'), ('a.db', 'ash'),
                                   ('b.db', 'bell')])],          # missing birch
            [(self.root / 't.db', all_rows + [('c.db', 'extra')])],  # extra row
            [(self.root / 't.db', [('a.db', 'alto'), ('a.db', 'ash'),
                                   ('b.db', 'bell'), ('b.db', 'ghost')])],
            [(self.root / 'x.db', all_rows), (self.root / 'x2.db', all_rows)],
            [(self.root / 'same-name.db', all_rows),
             (self.root / 'sub' / 'same-name.db', all_rows)],
            [(self.catalog.path, all_rows)],                       # catalog itself
            [(self.root / 'a.db', all_rows)],                      # current shard
            [(occupied, all_rows)],                                # occupied path
            [('relative-target.db', all_rows)],                    # not absolute
            [(self.root / 't.db', [('', 'x')])],
            [(self.root / 't.db', [('a.db', '')])],
            [(self.root / 't.db', [('a.db' * 200, 'x')])],
            [self.root / 't.db'],                                  # not a (path, ids)
            [(self.root / 't.db', 'identities')],
        ]
        for index, plan in enumerate(bad_plans):
            with self.subTest(plan=index):
                with self.assertRaises(ValueError):
                    self.catalog.begin_repack(plan)
                self.assertIsNone(self.catalog._active_repack())

    def test_existing_plan_blocks_second_begin_and_replace(self):
        self.catalog.begin_repack(self.correct_targets())
        with self.assertRaises(ValueError):
            self.catalog.begin_repack(self.correct_targets())
        with self.assertRaises(ValueError):
            self.catalog.replace([Fragment(self.root / 'unused.db', 'id', 1)])
        # The plan itself still advances.
        result = self.catalog.repack_step()
        self.assertIsInstance(result.retire, tuple)
        self.assertFalse(result.done)
        self.assertEqual(result.fragments, ())

    def test_step_without_plan_raises_value_error(self):
        fresh = RankCatalog.create(self.root / 'fresh.db', [self.a])
        self.addCleanup(fresh.close)
        with self.assertRaises(ValueError):
            fresh.repack_step()

    def test_plan_progress_survives_close_and_reopen(self):
        self.catalog.begin_repack(self.correct_targets())
        r1 = self.catalog.repack_step()
        self.assertEqual(r1.retire, ())
        r2 = self.catalog.repack_step()
        self.assertEqual([p.name for p in r2.retire], ['a.db'])
        r2.retire[0].unlink()
        self.reopen()
        final, peak, log = self.drive_to_done()
        self.assertTrue(final.done)
        self.assertEqual([f.path.name for f in final.fragments], ['x.db', 'y.db'])
        self.assertLessEqual(peak, 6)
        self.assertEqual(self.catalog.rank_checkpoint(), self.checkpoint)
        self.reopen()
        board = []
        cursor = self.catalog.open_cursor()
        while True:
            page = self.catalog.next_page(cursor, 2)
            board.extend(page.rows)
            if page.done:
                break
        self.assertEqual(board, [('a.db', 'alto', 100), ('b.db', 'bell', 99),
                                ('a.db', 'ash', 90), ('b.db', 'birch', 90)])


class AcceptanceScenarioTests(RepackCase):
    def test_acceptance_1_capacity_outage_peak_and_early_reclaim(self):
        # 1) A plan that drops the tail row is rejected, no file changes.
        before = sorted(p.name for p in self.root.iterdir())
        with self.assertRaises(ValueError):
            self.catalog.begin_repack([
                (self.root / 'x.db', [('a.db', 'alto'), ('b.db', 'bell')]),
                (self.root / 'y.db', [('a.db', 'ash')]),
            ])
        self.assertEqual(sorted(p.name for p in self.root.iterdir()), before)

        # 2) Register the correct plan, then move every original shard away.
        self.catalog.begin_repack(self.correct_targets())
        (self.root / 'a.db').rename(self.root / 'a.db.away')
        (self.root / 'b.db').rename(self.root / 'b.db.away')
        with self.assertRaises(RankingUnavailable) as ctx:
            self.catalog.repack_step()
        self.assertIn(ctx.exception.shard, {'a.db', 'b.db'})
        # The failed step authorized nothing and created no relay file.
        self.assertEqual(self.catalog._db.execute(
            'SELECT COUNT(*) FROM repack_retire').fetchone()[0], 0)
        self.assertEqual(self.catalog._db.execute(
            'SELECT COUNT(*) FROM repack_files').fetchone()[0], 0)
        print('\n[验收1] 移走原片后搬运失败: RankingUnavailable(shard=%r)'
              % ctx.exception.shard)

        # Restore and roll forward with prompt reclamation.
        (self.root / 'a.db.away').rename(self.root / 'a.db')
        (self.root / 'b.db.away').rename(self.root / 'b.db')

        peak = 0
        removed_original_step = {}
        target_disk_step = {}
        step = 0
        final = None
        while True:
            step += 1
            result = self.catalog.repack_step()
            slots, _per = count_physical_slots(self.root)
            peak = max(peak, slots)
            for name in ('x.db', 'y.db'):
                if (self.root / name).exists() and name not in target_disk_step:
                    target_disk_step[name] = step
            for path in result.retire:
                if path.name in ('a.db', 'b.db'):
                    removed_original_step[path.name] = step
                path.unlink()
            if result.done:
                final = result
                break
            self.assertLess(step, 4096)

        print('[验收1] 每个成功步骤后的实物行位副本峰值 =', peak,
              '（预算 N+M = 4+2 = 6）')
        print('[验收1] 原片实际移除步骤 =', removed_original_step,
              '；目标文件落盘步骤 =', target_disk_step, '；总步骤 =', step)

        # Peak never exceeds N+M and the tight budget is actually reached.
        self.assertLessEqual(peak, 6)
        self.assertEqual(peak, 6)
        self.assertEqual(step, 7)
        # At least one original shard is gone before both targets exist.
        self.assertTrue(removed_original_step)
        self.assertLess(min(removed_original_step.values()),
                        max(target_disk_step.values()))

        # Completion receipt and exact target contents.
        self.assertTrue(final.done)
        self.assertEqual(final.retire, ())
        self.assertEqual([f.path.name for f in final.fragments], ['x.db', 'y.db'])
        self.assertTrue(all(isinstance(f, Fragment) for f in final.fragments))
        self.assertEqual(read_fragment(final.fragments[0], None, 10),
                         (('a.db', 'alto', 100), ('b.db', 'bell', 99)))
        self.assertEqual(read_fragment(final.fragments[1], None, 10),
                         (('a.db', 'ash', 90), ('b.db', 'birch', 90)))
        self.assertFalse((self.root / 'a.db').exists())
        self.assertFalse((self.root / 'b.db').exists())
        self.assertFalse(list(self.root.glob('.repack-*')))
        # Old shards and relay files were all reclaimed.
        leftover = [p.name for _p, rows in iter_row_files(self.root)
                    if _p.name not in ('x.db', 'y.db', 'catalog.db')]
        self.assertEqual(leftover, [])
        self.assertEqual(self.catalog.rank_checkpoint(), self.checkpoint)

        # Reopen and page the exact board, including the 90-point tie order.
        self.reopen()
        reader = self.catalog.open_cursor()
        board = []
        while True:
            page = self.catalog.next_page(reader, 2)
            board.extend(page.rows)
            if page.done:
                break
        self.assertEqual(board, [('a.db', 'alto', 100), ('b.db', 'bell', 99),
                                ('a.db', 'ash', 90), ('b.db', 'birch', 90)])

    def test_acceptance_2_all_copies_fail_then_switch_to_another(self):
        self.catalog.begin_repack(self.correct_targets())
        # Roll to the first retire authorization and keep that file.
        retired = None
        while True:
            result = self.catalog.repack_step()
            if result.retire:
                retired = result.retire[0]
                break
        self.assertEqual(retired.name, 'a.db')
        top_row = read_fragment(self.a, None, 1)[0]
        self.assertEqual(top_row, ('a.db', 'alto', 100))
        copy_names = copy_basenames_of(self.root, top_row[0], top_row[1])
        self.assertEqual(copy_names, {'a.db', 'cell-s0-t0.db'})

        reader = self.catalog.open_cursor()
        broken_all = RepackReadRecorder(broken=copy_names)
        with self.assertRaises(RankingUnavailable) as ctx:
            self.catalog.next_page(reader, 1, read=broken_all)
        attempted = [name for name, _after, _limit in broken_all.calls]
        print('\n[验收2] 全部副本故障结果: RankingUnavailable(shard=%r)'
              % ctx.exception.shard)
        print('[验收2] 真实尝试过的物理文件 =', attempted)
        self.assertIn(ctx.exception.shard, attempted)
        self.assertEqual(set(attempted), copy_names)
        # A failed page never advances the reader.
        position = self.catalog._db.execute(
            'SELECT origin, item, score FROM cursors WHERE token=?',
            (reader,)).fetchone()
        self.assertEqual(position, (None, None, None))

        # Now only the first file attempted for the row is unreadable.
        first_name = attempted[0]
        switch = RepackReadRecorder(fail_first=first_name)
        page = self.catalog.next_page(reader, 1, read=switch)
        print('[验收2] 切换副本后同一读者读出的行 =', page.rows)
        print('[验收2] 重试页读请求 =', switch.calls)
        self.assertEqual(page.rows, (top_row,))
        self.assertFalse(page.done)
        names = [name for name, _after, _limit in switch.calls]
        self.assertEqual(len(names), len(set(names)), 'one request per file/page')
        self.assertTrue(all(limit <= 2 for _n, _a, limit in switch.calls))
        served_by_other = [name for name, rows in switch.served.items()
                           if name != first_name and top_row in rows]
        self.assertTrue(served_by_other, 'another verified copy served the row')
        self.assertIn(first_name, names)

        # Reclaim the retired shard, reopen, and continue after the row.
        retired.unlink()
        self.reopen()
        following = self.catalog.next_page(reader, 1)
        print('[验收2] 删除退役片并重开后，读者继续读出 =', following.rows)
        self.assertEqual(following.rows, (('b.db', 'bell', 99),))
        rest = []
        while True:
            page = self.catalog.next_page(reader, 2)
            rest.extend(page.rows)
            if page.done:
                break
        self.assertEqual(rest, [('a.db', 'ash', 90), ('b.db', 'birch', 90)])

    def test_acceptance_3_sustained_completion_and_original_semantics(self):
        self.catalog.begin_repack(self.correct_targets())
        reader = self.catalog.open_cursor()
        first = self.catalog.next_page(reader, 1)
        self.assertEqual(first.rows, (('a.db', 'alto', 100),))

        final, peak, log = self.drive_to_done()
        self.assertTrue(final.done)
        self.assertLessEqual(peak, 6)
        self.assertEqual(peak, 6)
        self.assertEqual(log[-1][0], 7)
        print('\n[验收3] 持续回收完成：步数 =', log[-1][0], '，峰值行位 =', peak)
        print('[验收3] 最终 x.db =',
              read_fragment(final.fragments[0], None, 10))
        print('[验收3] 最终 y.db =',
              read_fragment(final.fragments[1], None, 10))

        # The pre-existing reader continues from just after alto to the end,
        # with the ash/birch score tie ordered by origin then item.
        tail = []
        while True:
            page = self.catalog.next_page(reader, 2)
            tail.extend(page.rows)
            if page.done:
                break
        self.assertEqual(tail, [('b.db', 'bell', 99),
                                ('a.db', 'ash', 90), ('b.db', 'birch', 90)])

        # A second, fresh reader checks the complete ranking.
        fresh_reader = self.catalog.open_cursor()
        board = []
        while True:
            page = self.catalog.next_page(fresh_reader, 2)
            board.extend(page.rows)
            if page.done:
                break
        self.assertEqual(board, [('a.db', 'alto', 100), ('b.db', 'bell', 99),
                                ('a.db', 'ash', 90), ('b.db', 'birch', 90)])
        self.assertEqual(self.catalog.rank_checkpoint(), self.checkpoint)

        # Corrections still drive allocation on the sealed origins...
        self.assertEqual(
            self.catalog.apply_scores([('b.db', 'birch', 1, 95)]), 1)
        assignment = self.catalog.allocate(
            [('interactive', 2, 0, [])], {'a.db': 2, 'b.db': 2})
        self.assertEqual(assignment, (('interactive', (
            ('a.db', 'alto', 100), ('b.db', 'bell', 99))),))

        # ...and offline export proofs still verify against the stable board.
        rows, proof = self.catalog.rank_export(['a.db', 'b.db'], 4)
        self.assertTrue(verify_rank_export(
            self.checkpoint, ['a.db', 'b.db'], 4, rows, proof))

        # The legacy replace entry still works on the repacked layout.
        p = seal_fragment(self.root / 'p.db', [
            ('a.db', 'alto', 100), ('a.db', 'ash', 90)])
        q = seal_fragment(self.root / 'q.db', [
            ('b.db', 'bell', 99), ('b.db', 'birch', 90)])
        retired = self.catalog.replace([p, q])
        self.assertEqual([Path(x).name for x in retired], ['x.db', 'y.db'])
        for old in retired:
            Path(old).unlink()
        self.reopen()
        reader2 = self.catalog.open_cursor()
        page = self.catalog.next_page(reader2, 32)
        self.assertEqual(page.rows, tuple(board))
        self.assertTrue(page.done)

        # The catalog can be repacked again after reopening.
        self.catalog.begin_repack([(self.root / 'all.db', [
            ('a.db', 'alto'), ('a.db', 'ash'),
            ('b.db', 'bell'), ('b.db', 'birch')])])
        again, peak2, _log2 = self.drive_to_done()
        self.assertTrue(again.done)
        self.assertEqual([f.path.name for f in again.fragments], ['all.db'])
        self.assertEqual(read_fragment(again.fragments[0], None, 10),
                         tuple(sorted(board, key=lambda r: (-r[2], r[0], r[1]))))
        self.assertLessEqual(peak2, 8)  # N=4, M=max(4, sources 2) = 4 -> 8


class ScheduleBoundsTests(RepackCase):
    def test_cross_cut_cell_relay_bounds_and_reopen(self):
        # Replace the four-row fixture with a 6-source x 5-target cross plan
        # in which every one of the 30 cells is nonempty.
        self.catalog.close()
        for path in (self.root / 'a.db', self.root / 'b.db'):
            path.unlink()
        sources = []
        for i in range(6):
            rows = [(f'item{k}', 1000 - i * 10 - k) for k in range(8)]
            sources.append(seal(self.root / f'src{i:02d}.db', rows))
        self.catalog = RankCatalog.create(self.root / 'catalog2.db', sources)
        self.addCleanup(self._close_catalog)

        targets = []
        expected = {}
        for j in range(5):
            ids = []
            for i in range(6):
                for k in range(8):
                    if (i + k) % 5 == j:
                        origin = f'src{i:02d}.db'
                        item = f'item{k}'
                        ids.append((origin, item))
                        expected[(origin, item)] = 1000 - i * 10 - k
            targets.append((self.root / f'tgt{j}.db', ids))
        self.catalog.begin_repack(targets)

        peak = 0
        max_transit = 0
        steps = 0
        reopened = False
        while True:
            steps += 1
            result = self.catalog.repack_step()
            slots, per_file = count_physical_slots(self.root)
            peak = max(peak, slots)
            max_transit = max(max_transit,
                              sum(1 for name in per_file if name.startswith('cell-')))
            for path in result.retire:
                path.unlink()
            if steps == 15 and not reopened:
                self.catalog.close()
                self.catalog = RankCatalog(self.root / 'catalog2.db')
                reopened = True
            if result.done:
                final = result
                break
            self.assertLess(steps, 4096)

        self.assertTrue(reopened)
        self.assertEqual(steps, 30 + 5 + 1)  # 30 cell files, 5 targets, finalize
        self.assertLessEqual(steps, 4096)
        self.assertLessEqual(max_transit, 1024)
        n_rows = 48
        max_file = max([8] * 6 + [len(t[1]) for t in targets])
        self.assertLessEqual(peak, n_rows + max_file)
        for j, fragment in enumerate(final.fragments):
            rows = read_fragment(fragment, None, 4097)
            got = {(origin, item): score for origin, item, score in rows}
            want = {identity: expected[identity] for identity in targets[j][1]}
            self.assertEqual(got, want)
            self.assertEqual(len(rows), len(targets[j][1]))
        print('\n[边界] 30 单元交叉计划: 步骤 =', steps, '，峰值行位 =', peak,
              '，预算 =', n_rows + max_file, '，同时中转文件峰值 =', max_transit)


class DemoScriptTests(unittest.TestCase):
    def test_demo_repack_script_runs(self):
        proc = subprocess.run(
            [sys.executable, '-B', str(PROJECT_ROOT / 'demo_repack.py')],
            cwd=str(PROJECT_ROOT), capture_output=True, text=True, timeout=300)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn('DEMO REPACK OK', proc.stdout)
        self.assertIn('实际行位峰值 = 6', proc.stdout)
        self.assertIn('切换后读出的行', proc.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)
