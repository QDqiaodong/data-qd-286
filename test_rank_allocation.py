import os
import sqlite3
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import (MAX_ORIGIN_CAP, MAX_PREFIXES, MAX_QUEUES, MAX_SCORE_CHANGES,
                     MAX_SEATS, RankCatalog, ScoreConflict, read_fragment, seal)

PROJECT = Path(__file__).resolve().parent

RED = [('flex', 100), ('urgent0', 99), ('urgent1', 97)]
BLUE = [('urgent2', 60), ('deep', 98)]

QUEUES = [('interactive', 1, 10, ['urgent']), ('batch', 1, 10, ['flex', 'deep'])]
CAPS = {'red.db': 1, 'blue.db': 1}


def make_catalog(root):
    red = seal(root / 'red.db', RED)
    blue = seal(root / 'blue.db', BLUE)
    catalog = RankCatalog.create(root / 'catalog.db', [red, blue])
    return red, blue, catalog


class AllocationCase(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)


class ApplyScoreTests(AllocationCase):
    def test_revision_advances_report_count(self):
        red, blue, catalog = make_catalog(self.root)
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 2, 5)]), 1)
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 3, 6),
                                               ('blue.db', 'deep', 1, 1)]), 2)
        # Replays of the winning revision advance nothing.
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 3, 6)]), 0)
        self.assertEqual(catalog.apply_scores([('blue.db', 'deep', 1, 1)]), 0)
        # Older revisions are ignored, including ones with different values.
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 2, 1)]), 0)
        catalog.close()

    def test_conflict_reports_identity_and_keeps_values(self):
        red, blue, catalog = make_catalog(self.root)
        catalog.apply_scores([('red.db', 'flex', 2, 5)])
        with self.assertRaises(ScoreConflict) as ctx:
            catalog.apply_scores([('red.db', 'flex', 2, 999)])
        self.assertEqual((ctx.exception.origin, ctx.exception.item, ctx.exception.revision),
                         ('red.db', 'flex', 2))
        self.assertIsInstance(ctx.exception, Exception)
        # Revision still 2 with score 5.
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 2, 5)]), 0)

    def test_batch_is_atomic(self):
        red, blue, catalog = make_catalog(self.root)
        catalog.apply_scores([('red.db', 'flex', 2, 5)])
        with self.assertRaises(ScoreConflict):
            catalog.apply_scores([('blue.db', 'deep', 4, 1),
                                  ('red.db', 'flex', 2, 999)])
        # blue.db/deep never advanced; its sealed score 98 is still used.
        plan = dict(catalog.allocate([('q', 2, 0, [])], {'blue.db': 2}))
        self.assertEqual(plan['q'], (('blue.db', 'deep', 98), ('blue.db', 'urgent2', 60)))

    def test_shape_and_range_rejections(self):
        red, blue, catalog = make_catalog(self.root)
        bad = [
            None, 'nope', [], [('red.db', 'flex', 1, 1)] * (MAX_SCORE_CHANGES + 1),
            [('red.db', 'flex', 0, 1)], [('red.db', 'flex', 2 ** 63, 1)],
            [('red.db', 'flex', True, 1)], [('red.db', 'flex', 1, True)],
            [('red.db', 'flex', 1, 2 ** 63)], [('red.db', 'flex', 1, -(2 ** 63) - 1)],
            [('red.db', 'flex', 1.0, 1)], [('red.db', 'flex', 1, 1.0)],
            [('', 'flex', 1, 1)], [('red.db', '', 1, 1)],
            [('red.db' * 100, 'flex', 1, 1)], [('red.db', 'flex', 1)],
            [('red.db', 'flex', 1, 1, 2)], ['not-a-row'],
            [('red.db', 'flex', 1, 1), ('red.db', 'flex', 2, 2)],
            [('red.db', 'missing', 1, 1)],
        ]
        for change in bad:
            with self.subTest(change=change):
                with self.assertRaises(ValueError):
                    catalog.apply_scores(change)
        # Nothing above leaked through.
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 1, 1)]), 1)
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 1, 1)]), 0)

    def test_withdraw_and_reinstate(self):
        red, blue, catalog = make_catalog(self.root)
        self.assertEqual(catalog.apply_scores([('blue.db', 'deep', 4, None)]), 1)
        plan = dict(catalog.allocate([('q', 1, 0, [])], {'blue.db': 1}))
        self.assertEqual(plan['q'], (('blue.db', 'urgent2', 60),))
        self.assertEqual(catalog.apply_scores([('blue.db', 'deep', 5, 400)]), 1)
        plan = dict(catalog.allocate([('q', 1, 1, [])], {'blue.db': 1}))
        self.assertEqual(plan['q'], (('blue.db', 'deep', 400),))

    def test_recovery_after_reopen_with_shards_offline(self):
        red, blue, catalog = make_catalog(self.root)
        # Drop flex so the batch seat depends on blue.db/deep.
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 2, 5),
                                               ('blue.db', 'deep', 4, None)]), 2)
        catalog.close()
        for shard in (red, blue):
            shard.path.rename(shard.path.with_suffix('.away'))
        catalog = RankCatalog(self.root / 'catalog.db')
        # A late, lower revision cannot resurrect the withdrawn row.
        self.assertEqual(catalog.apply_scores([('blue.db', 'deep', 3, 120)]), 0)
        plan = dict(catalog.allocate(QUEUES, CAPS))
        self.assertEqual(plan['batch'], ())
        # A higher revision reinstates it.
        self.assertEqual(catalog.apply_scores([('blue.db', 'deep', 5, 400)]), 1)
        plan = dict(catalog.allocate(QUEUES, CAPS))
        self.assertEqual(plan['batch'], (('blue.db', 'deep', 400),))
        catalog.close()


class AllocateTests(AllocationCase):
    def test_acceptance_seat_shift(self):
        red, blue, catalog = make_catalog(self.root)
        self.assertEqual(catalog.allocate(QUEUES, CAPS),
                         (('interactive', (('blue.db', 'urgent2', 60),)),
                          ('batch', (('red.db', 'flex', 100),))))
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 2, 5)]), 1)
        expected = (('interactive', (('red.db', 'urgent0', 99),)),
                    ('batch', (('blue.db', 'deep', 98),)))
        self.assertEqual(catalog.allocate(QUEUES, CAPS), expected)
        # A stale lower revision and a replay both return 0 and keep the plan.
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 1, 120)]), 0)
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 2, 5)]), 0)
        self.assertEqual(catalog.allocate(QUEUES, CAPS), expected)

    def test_score_ordering_and_ties(self):
        a = seal(self.root / 'a.db', [('x', 10), ('y', 5)])
        b = seal(self.root / 'b.db', [('x', 10), ('z', 5)])
        catalog = RankCatalog.create(self.root / 'catalog.db', [a, b])
        # One seat: ties break by origin then item, not shard order.
        plan = dict(catalog.allocate([('q', 1, 0, [])], {'a.db': 1, 'b.db': 1}))
        self.assertEqual(plan['q'], (('a.db', 'x', 10),))
        # Three seats keeps the whole ranking order.
        plan = dict(catalog.allocate([('q', 3, 0, [])], {'a.db': 2, 'b.db': 2}))
        self.assertEqual(plan['q'], (('a.db', 'x', 10), ('b.db', 'x', 10),
                                     ('a.db', 'y', 5)))

    def test_threshold_is_inclusive(self):
        red, blue, catalog = make_catalog(self.root)
        plan = dict(catalog.allocate([('q', 1, 60, [])], {'blue.db': 1}))
        self.assertEqual(plan['q'], (('blue.db', 'deep', 98),))
        plan = dict(catalog.allocate([('q', 1, 61, [])], {'blue.db': 1}))
        self.assertEqual(plan['q'], (('blue.db', 'deep', 98),))
        plan = dict(catalog.allocate([('q', 1, 60, ['urgent'])], {'blue.db': 1}))
        self.assertEqual(plan['q'], (('blue.db', 'urgent2', 60),))

    def test_origin_cap_is_shared_across_queues(self):
        red, blue, catalog = make_catalog(self.root)
        queues = [('first', 1, 0, ['urgent']), ('second', 1, 0, ['urgent'])]
        plan = dict(catalog.allocate(queues, {'red.db': 1, 'blue.db': 1}))
        self.assertEqual(plan['first'], (('red.db', 'urgent0', 99),))
        self.assertEqual(plan['second'], (('blue.db', 'urgent2', 60),))

    def test_total_is_maximized_before_rank(self):
        # Both queues can take any row; only one seat total is feasible
        # because the sole origin has one unit of quota.
        a = seal(self.root / 'a.db', [('high', 10), ('low', 1)])
        catalog = RankCatalog.create(self.root / 'catalog.db', [a])
        queues = [('q0', 1, 0, []), ('q1', 1, 0, [])]
        plan = catalog.allocate(queues, {'a.db': 1})
        self.assertEqual(plan, (('q0', (('a.db', 'high', 10),)), ('q1', ())))

    def test_selection_set_prefers_best_ranks(self):
        a = seal(self.root / 'a.db', [('best', 100)])
        b = seal(self.root / 'b.db', [('second', 90), ('third', 80)])
        catalog = RankCatalog.create(self.root / 'catalog.db', [a, b])
        plan = dict(catalog.allocate([('q', 2, 0, [])], {'a.db': 1, 'b.db': 1}))
        self.assertEqual(plan['q'], (('a.db', 'best', 100), ('b.db', 'second', 90)))

    def test_placement_tie_break(self):
        # Both rows fit either queue; the best row goes to the first queue.
        a = seal(self.root / 'a.db', [('x', 10), ('y', 5)])
        catalog = RankCatalog.create(self.root / 'catalog.db', [a])
        queues = [('q0', 1, 0, []), ('q1', 1, 0, [])]
        plan = catalog.allocate(queues, {'a.db': 2})
        self.assertEqual(plan, (('q0', (('a.db', 'x', 10),)),
                                ('q1', (('a.db', 'y', 5),))))

    def test_empty_plan_when_nothing_qualifies(self):
        red, blue, catalog = make_catalog(self.root)
        plan = catalog.allocate([('q', 1, 1000, [])], {'red.db': 1})
        self.assertEqual(plan, (('q', ()),))

    def test_withdrawn_rows_are_not_allocated(self):
        red, blue, catalog = make_catalog(self.root)
        catalog.apply_scores([('red.db', 'urgent0', 1, None),
                              ('red.db', 'urgent1', 1, None),
                              ('blue.db', 'urgent2', 1, None)])
        plan = catalog.allocate(QUEUES, CAPS)
        self.assertEqual(plan[0], ('interactive', ()))

    def test_queue_and_cap_shape_rejections(self):
        red, blue, catalog = make_catalog(self.root)
        good = ('q', 1, 0, [])
        bad_queues = [
            'nope', (), [good] * (MAX_QUEUES + 1),
            [('q', 0, 0, [])], [('q', MAX_SEATS + 1, 0, [])],
            [('q', True, 0, [])], [('q', 1.0, 0, [])],
            [('q', 1, True, [])], [('q', 1, 0, 'x')],
            [('q', 1, 0, ['p']), ('q', 1, 0, [])],
            [('', 1, 0, [])], [('q', 1, 0, [''])] ,
            [('q', 1, 0, ['p'] * (MAX_PREFIXES + 1))],
            [('q', 9, 0, []), ('r', 8, 0, [])],  # total > 16
            [('q', 1, 0)],
        ]
        for queues in bad_queues:
            with self.subTest(queues=queues):
                with self.assertRaises(ValueError):
                    catalog.allocate(queues, {})
        for caps in [None, [], {'nope.db': 1}, {'red.db': -1},
                     {'red.db': MAX_ORIGIN_CAP + 1}, {'red.db': True},
                     {'red.db': 1.0}, {1: 1}]:
            with self.subTest(caps=caps):
                with self.assertRaises(ValueError):
                    catalog.allocate([good], caps)

    def test_caps_default_to_zero(self):
        red, blue, catalog = make_catalog(self.root)
        self.assertEqual(catalog.allocate(QUEUES, {}),
                         (('interactive', ()), ('batch', ())))

    def test_plan_query_is_repeatable_and_need_not_be_used(self):
        red, blue, catalog = make_catalog(self.root)
        first = catalog.allocate(QUEUES, CAPS)
        second = catalog.allocate(QUEUES, CAPS)
        self.assertEqual(first, second)
        # Querying again after a correction reflects the new scores.
        catalog.apply_scores([('red.db', 'flex', 2, 5)])
        self.assertNotEqual(catalog.allocate(QUEUES, CAPS), first)


class ReopenTests(AllocationCase):
    def test_legacy_catalog_upgrades_on_open(self):
        red, blue, catalog = make_catalog(self.root)
        catalog.close()
        # Remove the revisions table to mimic a catalog written before this
        # feature; reopening must recreate it and keep old readers working.
        connection = sqlite3.connect(self.root / 'catalog.db')
        with connection:
            connection.execute('DROP TABLE revisions')
        connection.close()
        catalog = RankCatalog(self.root / 'catalog.db')
        self.assertEqual(catalog.allocate(QUEUES, CAPS)[1], ('batch', (('red.db', 'flex', 100),)))
        self.assertEqual(catalog.apply_scores([('red.db', 'flex', 2, 5)]), 1)
        self.assertEqual(catalog.allocate(QUEUES, CAPS)[1], ('batch', (('blue.db', 'deep', 98),)))
        catalog.close()

    def test_original_seal_readers_unchanged(self):
        red, blue, catalog = make_catalog(self.root)
        catalog.apply_scores([('red.db', 'flex', 2, 5)])
        # The sealed shard keeps its original score; only the catalog view moves.
        self.assertEqual(read_fragment(red, None, 1), (('red.db', 'flex', 100),))
        cursor = catalog.open_cursor()
        self.assertEqual(catalog.next_page(cursor, 1).rows, (('red.db', 'flex', 100),))
        catalog.close()


BIG_SCRIPT = textwrap.dedent('''
    import resource, sys
    limit = 64 * 1024 * 1024
    resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    sys.path.insert(0, sys.argv[1])
    from pathlib import Path
    from ranking import RankCatalog
    names = ['red.db', 'blue.db'] + ['f%02d.db' % i for i in range(30)]
    catalog = RankCatalog(Path(sys.argv[2]) / 'catalog.db')
    queues = [('interactive', 1, 10, ['urgent']), ('batch', 1, 10, ['flex', 'deep'])]
    plan = catalog.allocate(queues, {name: 1 for name in names})
    assert plan == (('interactive', (('blue.db', 'urgent2', 60),)),
                    ('batch', (('red.db', 'flex', 100),))), plan
    print('ok')
''')

BUILD_SCRIPT = textwrap.dedent('''
    import sys
    sys.path.insert(0, sys.argv[1])
    from pathlib import Path
    from ranking import RankCatalog, seal
    root = Path(sys.argv[2])
    names = ['red.db', 'blue.db'] + ['f%02d.db' % i for i in range(30)]
    key = {'red.db': [('flex', 100), ('urgent0', 99), ('urgent1', 97)],
           'blue.db': [('urgent2', 60), ('deep', 98)]}
    long_prefix = 'urgent' + 'x' * 80
    shards = []
    for name in names:
        rows = list(key.get(name, []))
        shortfall = 4096 - len(rows)
        for k in range(shortfall):
            if name == 'red.db' and k < 32:
                rows.append(('urgentfill%02d' % k, 61))
            else:
                rows.append((('%s%05d' % (long_prefix, k))[:256], -(k % 50)))
        shards.append(seal(root / name, rows))
    catalog = RankCatalog.create(root / 'catalog.db', shards)
    catalog.close()
    for shard in shards:
        shard.path.unlink()
''')


@unittest.skipUnless(sys.platform.startswith('linux'), 'address-space budget is Linux only')
class BudgetTests(AllocationCase):
    def test_32_shards_of_4096_rows_within_64_mib(self):
        build = subprocess.run([sys.executable, '-B', '-c', BUILD_SCRIPT, str(PROJECT),
                                str(self.root)], capture_output=True, text=True)
        self.assertEqual(build.returncode, 0, build.stderr)
        alloc = subprocess.run([sys.executable, '-B', '-c', BIG_SCRIPT, str(PROJECT),
                                str(self.root)], capture_output=True, text=True)
        self.assertEqual(alloc.returncode, 0, alloc.stderr)
        self.assertIn('ok', alloc.stdout)


if __name__ == '__main__':
    unittest.main()
