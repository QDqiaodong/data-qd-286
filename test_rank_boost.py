"""Acceptance and regression tests for additional-signal boost ranking.

Covers the three acceptance fixtures from the task:

1. east.db/west.db with a fresh signal, a partition outage, a same-total tie
   that blocks delivery until the unavailable partition is recovered, and a
   budget-only rejection; every read is recorded and charged.
2. mix.db with fresh + affinity and a three-unit quota forcing one prefix
   probe plus one targeted point read.
3. Publication/reuse/version errors, prefix tie pagination, point defaults,
   impostor identity replacement, checkpoint rejection before callbacks,
   equivalent re-sharding with reopen and offline sealed shards, and the
   fact that apply_scores only changes allocation semantics.
"""
import dataclasses
import shutil
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import (BoostQueryIncomplete, BoostShard, BoostUnavailable,
                     RankCatalog, read_boost_points, read_boost_prefix,
                     seal, seal_fragment)


class BoostRecorder:
    """Recording pair of read callbacks with per-origin failure injection.

    Every request is logged with the exact quota charge the contract defines:
    ``len(items)`` for a point read and ``limit`` for a prefix read.  Failed
    requests are logged (and therefore charged) just like short or zero
    returns.
    """

    def __init__(self, fail_origins=(), fail_signals=()):
        self.calls = []
        self.fail_origins = set(fail_origins)
        self.fail_signals = set(fail_signals)

    def point(self, shard, items):
        items = tuple(items)
        record = {'kind': 'point', 'signal': shard.signal, 'origin': shard.origin,
                  'path': str(Path(shard.path).absolute()), 'request': items,
                  'charge': len(items), 'failed': False, 'entries': None}
        self.calls.append(record)
        if shard.origin in self.fail_origins or shard.signal in self.fail_signals:
            record['failed'] = True
            raise BoostUnavailable(shard.signal, shard.origin)
        record['entries'] = read_boost_points(shard, items)
        return record['entries']

    def prefix(self, shard, after, limit):
        record = {'kind': 'prefix', 'signal': shard.signal, 'origin': shard.origin,
                  'path': str(Path(shard.path).absolute()), 'request': (after, limit),
                  'charge': limit, 'failed': False, 'entries': None, 'done': None}
        self.calls.append(record)
        if shard.origin in self.fail_origins or shard.signal in self.fail_signals:
            record['failed'] = True
            raise BoostUnavailable(shard.signal, shard.origin)
        entries, done = read_boost_prefix(shard, after, limit)
        record['entries'] = entries
        record['done'] = done
        return entries, done

    def slice(self, start):
        return self.calls[start:]

    @staticmethod
    def total_charge(calls):
        return sum(call['charge'] for call in calls)

    def assert_quota(self, testcase, calls, budget):
        running = 0
        for call in calls:
            if call['kind'] == 'point':
                testcase.assertEqual(call['charge'], len(call['request']))
            else:
                testcase.assertEqual(call['charge'], call['request'][1])
            running += call['charge']
            testcase.assertLessEqual(running, budget,
                                      'cumulative charge exceeded the query budget')
        testcase.assertLessEqual(self.total_charge(calls), budget)

    def describe(self, calls):
        parts = []
        for call in calls:
            if call['kind'] == 'point':
                parts.append(
                    f"point {call['signal']}/{call['origin']} items={list(call['request'])}"
                    f" -> {len(call['entries'] or ())} 条"
                    + (' [失败]' if call['failed'] else ''))
            else:
                parts.append(
                    f"prefix {call['signal']}/{call['origin']} after={call['request'][0]}"
                    f" limit={call['request'][1]} -> {len(call['entries'] or ())} 条"
                    f" done={call['done']}"
                    + (' [失败]' if call['failed'] else ''))
        return '; '.join(parts)


def build_scenario_one(root):
    """east.db (early 110) + west.db fixtures and the fresh descriptors."""
    east = seal(root / 'east.db', [('early', 110), ('east-tail', 1)])
    west = seal(root / 'west.db',
                [('anchor', 100), ('runner', 112), ('low', 10), ('west-tail', 11)])
    catalog = RankCatalog.create(root / 'catalog.db', [east, west])
    east_v1 = catalog.seal_boost(root / 'east-fresh-v1.db', 'fresh', 'east.db',
                                 [('early', 19)])
    west_fresh = catalog.seal_boost(
        root / 'west-fresh.db', 'fresh', 'west.db',
        [('low', 31), ('anchor', 30), ('west-tail', 10)])
    east_v2 = catalog.seal_boost(root / 'east-fresh-v2.db', 'fresh', 'east.db',
                                 [('early', 20)])
    return catalog, east_v1, east_v2, west_fresh


class ScenarioOneAcceptanceTests(unittest.TestCase):
    """Acceptance 1: missing source delivery, tie blocking, recovery, budget."""

    def test_full_flow(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            catalog, east_v1, east_v2, west_fresh = build_scenario_one(root)
            rec = BoostRecorder(fail_origins={'east.db'})

            # Both read modes honour the injected outage for the east partition.
            with self.assertRaises(BoostUnavailable) as ctx:
                rec.point(east_v1, ('early',))
            self.assertEqual((ctx.exception.signal, ctx.exception.origin),
                             ('fresh', 'east.db'))
            with self.assertRaises(BoostUnavailable):
                rec.prefix(east_v1, None, 1)
            # The two direct probe calls are part of the recorder log but not
            # part of any query quota slice; reset the log for query accounting.
            rec.calls.clear()

            # 1a: east fresh is unavailable (its v1 maximum is 19); west/anchor
            # at 130 beats every east bound (110 + 19 = 129).  Budget 4.
            result = catalog.boosted_top(
                ['east.db', 'west.db'], [east_v1, west_fresh], 1, 4,
                point_read=rec.point, prefix_read=rec.prefix)
            self.assertEqual(result, (('west.db', 'anchor', 100, 130),))
            q1 = list(rec.calls)
            rec.assert_quota(self, q1, 4)
            self.assertTrue(any(c['origin'] == 'east.db' and c['failed']
                                for c in q1), 'a failed east request must be logged')
            failed_charge = BoostRecorder.total_charge(
                [c for c in q1 if c['failed']])
            self.assertEqual(failed_charge, 1, 'the failed prefix probe charges 1')
            q1_charge = BoostRecorder.total_charge(q1)

            # 1b: early boost raised to 20 under a new descriptor; the east
            # bound becomes 110 + 20 = 130, tying anchor with east winning the
            # origin tie-break, so the unavailable partition blocks delivery.
            start = len(rec.calls)
            with self.assertRaises(BoostQueryIncomplete) as ctx:
                catalog.boosted_top(
                    ['east.db', 'west.db'], [east_v2, west_fresh], 1, 4,
                    point_read=rec.point, prefix_read=rec.prefix)
            self.assertEqual(ctx.exception.reason, 'unavailable')
            self.assertEqual((ctx.exception.signal, ctx.exception.origin),
                             ('fresh', 'east.db'))
            q2 = rec.slice(start)
            rec.assert_quota(self, q2, 4)
            self.assertTrue(any(c['origin'] == 'east.db' and c['failed'] for c in q2))
            q2_charge = BoostRecorder.total_charge(q2)

            # 1c: restore the new east partition (stop injecting failures);
            # the same budget now delivers east/early at the same total 130,
            # winning the full key tie-break over west/anchor.
            rec.fail_origins.clear()
            start = len(rec.calls)
            recovered = catalog.boosted_top(
                ['east.db', 'west.db'], [east_v2, west_fresh], 1, 4,
                point_read=rec.point, prefix_read=rec.prefix)
            self.assertEqual(recovered, (('east.db', 'early', 110, 130),))
            q3 = rec.slice(start)
            rec.assert_quota(self, q3, 4)
            east_prefix = [c for c in q3
                           if c['kind'] == 'prefix' and c['origin'] == 'east.db']
            self.assertTrue(east_prefix and east_prefix[0]['done']
                            and east_prefix[0]['entries'] == (('early', 20),))
            q3_charge = BoostRecorder.total_charge(q3)

            # 1d: west only with budget 1 cannot certify the top row.
            west_rec = BoostRecorder()
            with self.assertRaises(BoostQueryIncomplete) as ctx:
                catalog.boosted_top(
                    ['west.db'], [west_fresh], 1, 1,
                    point_read=west_rec.point, prefix_read=west_rec.prefix)
            self.assertEqual(ctx.exception.reason, 'budget')
            self.assertIsNone(ctx.exception.signal)
            self.assertIsNone(ctx.exception.origin)
            west_rec.assert_quota(self, list(west_rec.calls), 1)
            q4_charge = BoostRecorder.total_charge(list(west_rec.calls))

            print('\n[验收1] 缺源交付(东fresh不可用,v1上界19): '
                  'west.db/anchor base=100 total=130；查询扣费 %d/4，记录 %s'
                  % (q1_charge, rec.describe(q1)))
            print('[验收1] 同分阻断(early改20/新描述符,上界130): '
                  'BoostQueryIncomplete(reason=unavailable, signal=fresh, origin=east.db)；'
                  '扣费 %d/4，失败请求照样计费' % q2_charge)
            print('[验收1] 恢复(东新分区可读): east.db/early base=110 total=130 '
                  '凭 (-total, origin, item) 压过 west.db/anchor(130)；扣费 %d/4' % q3_charge)
            print('[验收1] 仅 west.db 配额1: BoostQueryIncomplete(reason=budget,'
                  ' signal=None, origin=None)；扣费 %d，记录 %s'
                  % (q4_charge, west_rec.describe(list(west_rec.calls))))
            catalog.close()


class ScenarioTwoAcceptanceTests(unittest.TestCase):
    """Acceptance 2: two signals, quota 3, hybrid prefix + point evidence."""

    def test_mix_dual_signals(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            rows = [('anchor', 100)]
            rows += [('r%02d' % i, 95) for i in range(32)]
            rows += [('low%02d' % i, 0) for i in range(32)]
            mix = seal(root / 'mix.db', rows)
            catalog = RankCatalog.create(root / 'mix-catalog.db', [mix])
            fresh = catalog.seal_boost(root / 'mix-fresh.db', 'fresh', 'mix.db',
                                       [('anchor', 20)])
            affinity_entries = [('anchor', 10)]
            affinity_entries += [('low%02d' % i, 25) for i in range(32)]
            affinity = catalog.seal_boost(root / 'mix-affinity.db', 'affinity',
                                          'mix.db', affinity_entries)

            rec = BoostRecorder()
            result = catalog.boosted_top(
                ['mix.db'], [fresh, affinity], 1, 3,
                point_read=rec.point, prefix_read=rec.prefix)
            self.assertEqual(result, (('mix.db', 'anchor', 100, 130),))
            calls = list(rec.calls)
            rec.assert_quota(self, calls, 3)
            kinds = {call['kind'] for call in calls}
            self.assertEqual(kinds, {'point', 'prefix'},
                             'the quota-3 plan must use both read entry types')
            self.assertLessEqual(rec.total_charge(calls), 3)

            # Independent brute-force answer from the full published inputs.
            base = dict(rows)
            fresh_boost = {'anchor': 20}
            affinity_boost = dict(affinity_entries)
            expected = sorted(
                ((base[item] + fresh_boost.get(item, 0)
                  + affinity_boost.get(item, 0), 'mix.db', item) for item in base),
                key=lambda key: (-key[0], key[1], key[2]))[0]
            self.assertEqual((result[0][0], result[0][1], result[0][3]),
                             (expected[1], expected[2], expected[0]))
            self.assertEqual(expected, (130, 'mix.db', 'anchor'))

            # Prefix-only cannot reach anchor's affinity inside budget: the
            # 32 low rows at 25 sort ahead of anchor:10 (33 positives total).
            page, done = read_boost_prefix(affinity, None, 16)
            self.assertFalse(done)
            self.assertNotIn('anchor', [item for item, _ in page])
            full_prefix, full_done = read_boost_prefix(affinity, None, 16)
            walked = list(full_prefix)
            after = full_prefix[-1]
            while not full_done:
                page2, full_done = read_boost_prefix(affinity, after, 16)
                walked.extend(page2)
                after = page2[-1]
            self.assertTrue(full_done)
            self.assertEqual(len(walked), 33)
            self.assertEqual(walked[-1], ('anchor', 10))
            # Reaching anchor by prefix alone costs at least 33 quota units.
            self.assertGreater(33, 3)

            prefix_entry_count = sum(len(c['entries']) for c in calls if c['kind'] == 'prefix')
            point_item_count = sum(c['charge'] for c in calls if c['kind'] == 'point')
            print('\n[验收2] 双信号查询 mix.db count=1 budget=3 -> '
                  'mix.db/anchor base=100 total=130（与全量直算一致）')
            print('[验收2] 读取记录（扣费合计 %d/3，prefix 返回条目 %d，point 请求条目 %d）：'
                  % (rec.total_charge(calls), prefix_entry_count, point_item_count))
            print('   ' + rec.describe(calls))
            catalog.close()


class BoostPublicationTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.shard = seal(self.root / 'o.db',
                          [('alpha', 100), ('beta', 90), ('gamma', 90), ('delta', 10)])
        self.catalog = RankCatalog.create(self.root / 'catalog.db', [self.shard])
        self.checkpoint = self.catalog.rank_checkpoint()

    def test_descriptor_shape_immutability_and_reuse(self):
        first = self.catalog.seal_boost(self.root / 'boost-v1.db', 'fresh', 'o.db',
                                        [('alpha', 10)])
        self.assertIsInstance(first, BoostShard)
        self.assertTrue(first.path.is_absolute())
        self.assertEqual(first.path, (self.root / 'boost-v1.db').absolute())
        self.assertEqual(len(first.identity), 32)
        self.assertEqual(first.checkpoint, self.checkpoint)
        self.assertEqual((first.signal, first.origin, first.maximum),
                         ('fresh', 'o.db', 10))
        with self.assertRaises(dataclasses.FrozenInstanceError):
            first.maximum = 999  # type: ignore[misc]

        # Same signal/origin may be published to a new path; the old descriptor
        # keeps serving its own bound version.
        second = self.catalog.seal_boost(self.root / 'boost-v2.db', 'fresh', 'o.db',
                                         [('alpha', 20), ('beta', 1)])
        self.assertNotEqual(first.identity, second.identity)
        self.assertEqual(second.maximum, 20)
        self.assertEqual(read_boost_points(first, ['alpha']), (('alpha', 10),))
        self.assertEqual(read_boost_points(second, ['alpha', 'beta']),
                         (('alpha', 20), ('beta', 1)))
        old_query = self.catalog.boosted_top(['o.db'], [first], 1, 16)
        new_query = self.catalog.boosted_top(['o.db'], [second], 1, 16)
        self.assertEqual(old_query, (('o.db', 'alpha', 100, 110),))
        self.assertEqual(new_query, (('o.db', 'alpha', 100, 120),))
        self.catalog.close()

    def test_invalid_batches_raise_value_error_and_do_not_occupy_path(self):
        target = self.root / 'should-not-exist.db'
        bad_batches = [
            dict(path=target, signal='fresh', origin='o.db',
                 entries=[('ghost', 5)]),                      # unknown sealed item
            dict(path=self.root / 'dup.db', signal='fresh', origin='o.db',
                 entries=[('alpha', 5), ('alpha', 6)]),        # duplicate item
            dict(path=self.root / 'zero.db', signal='fresh', origin='o.db',
                 entries=[('alpha', 0)]),                      # boost below range
            dict(path=self.root / 'big.db', signal='fresh', origin='o.db',
                 entries=[('alpha', 1_000_001)]),               # boost above range
            dict(path=self.root / 'bool.db', signal='fresh', origin='o.db',
                 entries=[('alpha', True)]),                    # boolean rejected
            dict(path=self.root / 'float.db', signal='fresh', origin='o.db',
                 entries=[('alpha', 1.5)]),                    # non-integer
            dict(path=self.root / 'strboost.db', signal='fresh', origin='o.db',
                 entries=[('alpha', '5')]),                     # string boost
            dict(path=self.root / 'unknown-origin.db', signal='fresh', origin='nope.db',
                 entries=[('alpha', 5)]),
            dict(path=self.root / 'bad-signal.db', signal='', origin='o.db',
                 entries=[('alpha', 5)]),
            dict(path=self.root / 'bad-item.db', signal='fresh', origin='o.db',
                 entries=[('', 5)]),
            dict(path=self.root / 'too-many.db', signal='fresh', origin='o.db',
                 entries=[('alpha', 1)] * 4097),
            dict(path=self.root / 'generator.db', signal='fresh', origin='o.db',
                 entries=(('alpha', 1) for _ in range(1))),
            dict(path=self.root / 'entries-dict.db', signal='fresh', origin='o.db',
                 entries={'alpha': 1}),
            dict(path=self.root / 'bad-entry.db', signal='fresh', origin='o.db',
                 entries=[('alpha', 1, 2)]),
        ]
        for kwargs in bad_batches:
            with self.subTest(kwargs=kwargs['path'].name):
                with self.assertRaises(ValueError):
                    self.catalog.seal_boost(**kwargs)
                self.assertFalse(kwargs['path'].exists(),
                                 'failed publication must not create the target file')
        self.assertFalse(target.exists())

    def test_occupied_path_is_refused_and_original_is_untouched(self):
        published = self.catalog.seal_boost(
            self.root / 'occupied.db', 'fresh', 'o.db', [('alpha', 10)])
        before = (self.root / 'occupied.db').read_bytes()
        with self.assertRaises(ValueError):
            self.catalog.seal_boost(self.root / 'occupied.db', 'fresh', 'o.db',
                                   [('alpha', 999)])
        self.assertEqual((self.root / 'occupied.db').read_bytes(), before)
        self.assertEqual(read_boost_points(published, ['alpha']), (('alpha', 10),))
        # The catalog database path itself is not a legal boost target.
        with self.assertRaises(ValueError):
            self.catalog.seal_boost(self.catalog.path, 'fresh', 'o.db',
                                    [('alpha', 1)])
        self.catalog.close()

    def test_empty_batch_is_legal_and_reads_as_zero(self):
        empty = self.catalog.seal_boost(self.root / 'empty.db', 'fresh', 'o.db', ())
        self.assertEqual(empty.maximum, 0)
        self.assertEqual(empty.identity and len(empty.identity), 32)
        self.assertEqual(read_boost_points(empty, ['alpha', 'beta', 'delta']),
                         (('alpha', 0), ('beta', 0), ('delta', 0)))
        self.assertEqual(read_boost_prefix(empty, None, 16), ((), True))
        self.assertEqual(read_boost_prefix(empty, None, 1), ((), True))
        # An empty partition's bound lets a query certify without any read call.
        calls = []
        result = self.catalog.boosted_top(
            ['o.db'], [empty], 2, 16,
            point_read=lambda s, i: calls.append(i) or read_boost_points(s, i),
            prefix_read=lambda s, a, l: calls.append(l) or read_boost_prefix(s, a, l))
        self.assertEqual(result, (('o.db', 'alpha', 100, 100),
                                  ('o.db', 'beta', 90, 90)))
        self.assertEqual(calls, [])
        self.catalog.close()

    def test_prefix_tie_pagination_has_no_gap_or_duplicate(self):
        shard = self.catalog.seal_boost(
            self.root / 'tie-boost.db', 'fresh', 'o.db',
            [('beta', 10), ('alpha', 10), ('gamma', 5)])
        first, done = read_boost_prefix(shard, None, 2)
        self.assertEqual(first, (('alpha', 10), ('beta', 10)))
        self.assertFalse(done)
        second, done = read_boost_prefix(shard, first[-1], 2)
        self.assertEqual(second, (('gamma', 5),))
        self.assertTrue(done)

        walked, after = [], None
        while True:
            page, page_done = read_boost_prefix(shard, after, 1)
            walked.extend(page)
            after = page[-1] if page else None
            if page_done:
                break
        self.assertEqual(walked, [('alpha', 10), ('beta', 10), ('gamma', 5)])
        self.assertEqual(len(walked), len(set(walked)))

        # Point reads preserve input order and report 0 for unlisted items.
        self.assertEqual(
            read_boost_points(shard, ['gamma', 'missing', 'alpha', 'beta']),
            (('gamma', 5), ('missing', 0), ('alpha', 10), ('beta', 10)))

    def test_read_argument_validation(self):
        shard = self.catalog.seal_boost(self.root / 'read-args.db', 'fresh', 'o.db',
                                        [('alpha', 1)])
        with self.assertRaises(ValueError):
            read_boost_points(shard, [])
        with self.assertRaises(ValueError):
            read_boost_points(shard, [item for item in ('a',) * 17])
        with self.assertRaises(ValueError):
            read_boost_points(shard, ['alpha', 'alpha'])
        with self.assertRaises(ValueError):
            read_boost_points(shard, [''])
        with self.assertRaises(ValueError):
            read_boost_points('not-a-shard', ['alpha'])
        for bad_limit in (0, 17, True, False, 1.0, '2'):
            with self.assertRaises(ValueError):
                read_boost_prefix(shard, None, bad_limit)
        with self.assertRaises(ValueError):
            read_boost_prefix(shard, ('alpha',), 1)
        with self.assertRaises(ValueError):
            read_boost_prefix(shard, ('alpha', 0), 1)
        with self.assertRaises(ValueError):
            read_boost_prefix('not-a-shard', None, 1)
        self.catalog.close()

    def test_impostor_same_origin_scores_other_identity_fails_both_readers(self):
        shard = self.catalog.seal_boost(
            self.root / 'version.db', 'fresh', 'o.db',
            [('alpha', 10), ('beta', 10), ('gamma', 5)])
        backup = self.root / 'version.backup.db'
        shutil.copy2(shard.path, backup)
        impostor = self.catalog.seal_boost(
            self.root / 'impostor.db', 'fresh', 'o.db',
            [('alpha', 10), ('beta', 10), ('gamma', 5)])
        # Replace the bound path with a same-source, same-score, different
        # identity file: it must not impersonate the descriptor.
        shard.path.unlink()
        shutil.copyfile(impostor.path, shard.path)
        with self.assertRaises(BoostUnavailable) as ctx:
            read_boost_points(shard, ['alpha', 'beta'])
        self.assertEqual((ctx.exception.signal, ctx.exception.origin),
                         ('fresh', 'o.db'))
        with self.assertRaises(BoostUnavailable) as ctx:
            read_boost_prefix(shard, None, 16)
        self.assertEqual((ctx.exception.signal, ctx.exception.origin),
                         ('fresh', 'o.db'))
        # The query surfaces the same binding failure as an incomplete query
        # when the blocked partition can still matter.
        with self.assertRaises(BoostQueryIncomplete) as ctx:
            self.catalog.boosted_top(['o.db'], [shard], 1, 4)
        self.assertEqual(ctx.exception.reason, 'unavailable')
        self.assertEqual((ctx.exception.signal, ctx.exception.origin),
                         ('fresh', 'o.db'))
        # Restore the exact bound file and both readers work again.
        shard.path.unlink()
        shutil.copyfile(backup, shard.path)
        self.assertEqual(read_boost_points(shard, ['alpha']), (('alpha', 10),))
        entries, done = read_boost_prefix(shard, None, 16)
        self.assertTrue(done)
        self.assertEqual(len(entries), 3)
        self.catalog.close()

    def test_checkpoint_mismatch_rejects_before_any_callback(self):
        shard = self.catalog.seal_boost(self.root / 'bound.db', 'fresh', 'o.db',
                                        [('alpha', 10)])
        # A different catalog with one sealed score changed, same origin name
        # (the variant shard lives in its own directory so its basename is o.db).
        variant_dir = self.root / 'variant'
        variant_dir.mkdir()
        variant = seal(variant_dir / 'o.db',
                        [('alpha', 101), ('beta', 90), ('gamma', 90), ('delta', 10)])
        other = RankCatalog.create(self.root / 'catalog-other.db', [variant])
        calls = []

        def point_read(descriptor, items):
            calls.append(('point', tuple(items)))
            return read_boost_points(descriptor, items)

        def prefix_read(descriptor, after, limit):
            calls.append(('prefix', limit))
            return read_boost_prefix(descriptor, after, limit)

        with self.assertRaises(ValueError):
            other.boosted_top(['o.db'], [shard], 1, 16,
                               point_read=point_read, prefix_read=prefix_read)
        self.assertEqual(calls, [])
        other.close()
        self.catalog.close()

    def test_equivalent_repack_reopen_offline_and_corrections(self):
        shard = self.catalog.seal_boost(
            self.root / 'boost.db', 'fresh', 'o.db',
            [('alpha', 10), ('beta', 10), ('gamma', 5)])
        checkpoint = self.catalog.rank_checkpoint()

        # Equivalent re-sharding into a fragment layout keeps every sealed fact.
        layout = seal_fragment(self.root / 'o-layout.db', [
            ('o.db', 'alpha', 100), ('o.db', 'beta', 90),
            ('o.db', 'gamma', 90), ('o.db', 'delta', 10)])
        retired = self.catalog.replace([layout])
        self.assertEqual([Path(p).name for p in retired], ['o.db'])
        self.assertEqual(self.catalog.rank_checkpoint(), checkpoint)

        # Close and reopen: commitment and descriptors survive.
        self.catalog.close()
        self.catalog = RankCatalog(self.root / 'catalog.db')
        self.assertEqual(self.catalog.rank_checkpoint(), checkpoint)

        # Take every sealed layout file offline; boosted_top needs only the
        # catalog's verified sealed facts plus the boost partition.
        (self.root / 'o-layout.db').rename(self.root / 'offline-layout.db')
        for old_path in retired:
            Path(old_path).rename(self.root / (Path(old_path).name + '.retired'))

        result = self.catalog.boosted_top(['o.db'], [shard], 2, 32)
        self.assertEqual(result, (('o.db', 'alpha', 100, 110),
                                   ('o.db', 'beta', 90, 100)))

        # Score corrections change effective allocation semantics only; the
        # sealed board, checkpoint and boosted ranking stay unchanged.
        self.assertEqual(
            self.catalog.apply_scores([('o.db', 'alpha', 1, 500)]), 1)
        allocation = self.catalog.allocate([('queue', 1, 0, [])], {'o.db': 1})
        self.assertEqual(allocation, (('queue', (('o.db', 'alpha', 500),)),))
        self.assertEqual(self.catalog.rank_checkpoint(), checkpoint)
        self.assertEqual(
            self.catalog.boosted_top(['o.db'], [shard], 1, 32),
            (('o.db', 'alpha', 100, 110),))
        self.catalog.close()


class BoostedTopValidationTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        east = seal(self.root / 'east.db', [('early', 110)])
        west = seal(self.root / 'west.db', [('anchor', 100), ('runner', 112)])
        self.catalog = RankCatalog.create(self.root / 'catalog.db', [east, west])
        self.east = self.catalog.seal_boost(self.root / 'east-b.db', 'fresh',
                                            'east.db', [('early', 19)])
        self.west = self.catalog.seal_boost(self.root / 'west-b.db', 'fresh',
                                             'west.db', [('anchor', 30)])
        self.calls = []

        def point_read(shard, items):
            self.calls.append(('point', len(items)))
            return read_boost_points(shard, items)

        def prefix_read(shard, after, limit):
            self.calls.append(('prefix', limit))
            return read_boost_prefix(shard, after, limit)

        self.point_read = point_read
        self.prefix_read = prefix_read

    def assert_rejected_before_reads(self, *args):
        self.calls.clear()
        with self.assertRaises(ValueError):
            self.catalog.boosted_top(*args, point_read=self.point_read,
                                     prefix_read=self.prefix_read)
        self.assertEqual(self.calls, [], 'validation must precede every read')

    def test_argument_validation(self):
        fresh_pair = [self.east, self.west]
        self.assert_rejected_before_reads('east.db', fresh_pair, 1, 4)  # str origins
        self.assert_rejected_before_reads([], fresh_pair, 1, 4)
        self.assert_rejected_before_reads(
            ['east.db'] * 2, [self.east], 1, 4)                      # duplicate origin
        self.assert_rejected_before_reads(['ghost.db'], [self.east], 1, 4)
        self.assert_rejected_before_reads(
            ['east.db', 'west.db'] + ['o%d.db' % i for i in range(30)],
            fresh_pair, 1, 4)                                        # 32 max origins
        self.assert_rejected_before_reads(['east.db', 'west.db'], fresh_pair,
                                          0, 4)                     # count low
        self.assert_rejected_before_reads(['east.db', 'west.db'], fresh_pair,
                                          17, 4)                    # count high
        self.assert_rejected_before_reads(['east.db', 'west.db'], fresh_pair,
                                          True, 4)                  # bool count
        self.assert_rejected_before_reads(['east.db', 'west.db'], fresh_pair,
                                          1, 0)                     # budget low
        self.assert_rejected_before_reads(['east.db', 'west.db'], fresh_pair,
                                          1, 129)                   # budget high
        self.assert_rejected_before_reads(['east.db', 'west.db'], fresh_pair,
                                          1, True)                  # bool budget
        self.assert_rejected_before_reads(['east.db', 'west.db'], (), 1, 4)
        self.assert_rejected_before_reads(['east.db', 'west.db'], ['fresh'], 1, 4)
        self.assert_rejected_before_reads(['east.db', 'west.db'],
                                          [self.east, self.west, object()], 1, 4)

    def test_combo_coverage_validation(self):
        # Missing one origin's shard.
        self.assert_rejected_before_reads(['east.db', 'west.db'], [self.east], 1, 4)
        # Duplicate combo.
        east_dup = self.catalog.seal_boost(self.root / 'east-b2.db', 'fresh',
                                           'east.db', [('early', 1)])
        self.assert_rejected_before_reads(['east.db', 'west.db'],
                                         [self.east, east_dup, self.west], 1, 8)
        # Descriptor for an unselected origin.
        self.assert_rejected_before_reads(['west.db'], [self.west, self.east], 1, 4)
        # Three distinct signals are not allowed (at most two).
        second = self.catalog.seal_boost(self.root / 'east-second.db', 'second',
                                         'east.db', [('early', 1)])
        third = self.catalog.seal_boost(self.root / 'east-third.db', 'third',
                                         'east.db', [('early', 1)])
        self.assert_rejected_before_reads(
            ['east.db'], [self.east, second, third], 1, 8)
        # Two signals require every origin x signal combo (2x2 = 4 shards).
        affinity_east = self.catalog.seal_boost(self.root / 'east-a.db', 'affinity',
                                                'east.db', [('early', 1)])
        affinity_west = self.catalog.seal_boost(self.root / 'west-a.db', 'affinity',
                                                'west.db', [('anchor', 1)])
        self.assert_rejected_before_reads(
            ['east.db', 'west.db'],
            [self.east, self.west, affinity_east], 1, 16)
        # Complete 2x2 coverage is accepted and returns a result.
        result = self.catalog.boosted_top(
            ['east.db', 'west.db'],
            [self.east, self.west, affinity_east, affinity_west], 2, 32,
            point_read=self.point_read, prefix_read=self.prefix_read)
        self.assertEqual(len(result), 2)
        self.assertTrue(all(len(row) == 4 for row in result))
        self.catalog.close()

    def test_quotas_are_always_respected_with_failing_callbacks(self):
        # A caller recorder that fails every call still charges the request and
        # the query never issues a call that would cross the budget.
        rec = BoostRecorder(fail_origins={'east.db', 'west.db'})
        with self.assertRaises(BoostQueryIncomplete) as ctx:
            self.catalog.boosted_top(
                ['east.db', 'west.db'], [self.east, self.west], 1, 3,
                point_read=rec.point, prefix_read=rec.prefix)
        self.assertEqual(ctx.exception.reason, 'unavailable')
        rec.assert_quota(self, list(rec.calls), 3)
        self.catalog.close()


class TieAndOverflowTests(unittest.TestCase):
    """Small-data checks: count>1 tie order, origin exhaustion, big ints."""

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_count_greater_than_one_same_total_tie_order(self):
        tie = seal(self.root / 'tie.db',
                   [('a', 100), ('b', 90), ('c', 90)])
        catalog = RankCatalog.create(self.root / 'tie-catalog.db', [tie])
        shard = catalog.seal_boost(self.root / 'tie-boost.db', 'fresh', 'tie.db',
                                   [('b', 10)])
        result = catalog.boosted_top(['tie.db'], [shard], 2, 16)
        self.assertEqual(result, (('tie.db', 'a', 100, 100),
                                  ('tie.db', 'b', 90, 100)))
        # Requesting more rows than exist returns the whole origin.
        all_rows = catalog.boosted_top(['tie.db'], [shard], 5, 32)
        self.assertEqual([row[:3] for row in all_rows],
                         [('tie.db', 'a', 100), ('tie.db', 'b', 90),
                          ('tie.db', 'c', 90)])
        catalog.close()

    def test_cross_origin_tie_uses_origin_then_item(self):
        first = seal(self.root / 'a.db', [('z', 100)])
        second = seal(self.root / 'b.db', [('z', 100)])
        catalog = RankCatalog.create(self.root / 'cross-catalog.db', [first, second])
        empty_a = catalog.seal_boost(self.root / 'empty-a.db', 'fresh', 'a.db', [])
        empty_b = catalog.seal_boost(self.root / 'empty-b.db', 'fresh', 'b.db', [])
        result = catalog.boosted_top(['a.db', 'b.db'], [empty_a, empty_b], 2, 16)
        self.assertEqual(result, (('a.db', 'z', 100, 100),
                                  ('b.db', 'z', 100, 100)))
        catalog.close()

    def test_total_beyond_signed_64_bit_has_no_overflow(self):
        huge_base = 2 ** 63 - 1
        big = seal(self.root / 'big.db', [('huge', huge_base), ('small', 1)])
        catalog = RankCatalog.create(self.root / 'big-catalog.db', [big])
        fresh = catalog.seal_boost(self.root / 'big-fresh.db', 'fresh', 'big.db',
                                   [('huge', 1_000_000)])
        affinity = catalog.seal_boost(self.root / 'big-affinity.db', 'affinity',
                                      'big.db', [('huge', 1_000_000)])
        result = catalog.boosted_top(['big.db'], [fresh, affinity], 1, 32)
        expected_total = huge_base + 2_000_000
        self.assertEqual(result, (('big.db', 'huge', huge_base, expected_total),))
        self.assertIsInstance(result[0][3], int)
        self.assertGreater(result[0][3], 2 ** 63 - 1)
        catalog.close()


class CursorNonInterferenceTests(unittest.TestCase):
    """Boosted queries use sealed-board semantics and never move page cursors."""

    def test_boosted_query_does_not_advance_cursor(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            a = seal(root / 'a.db', [('x', 100), ('y', 90), ('z', 80)])
            b = seal(root / 'b.db', [('q', 95), ('r', 70)])
            catalog = RankCatalog.create(root / 'catalog.db', [a, b])
            boost_a = catalog.seal_boost(root / 'boost-a.db', 'fresh', 'a.db',
                                         [('x', 5)])
            boost_b = catalog.seal_boost(root / 'boost-b.db', 'fresh', 'b.db', [])
            cursor = catalog.open_cursor()
            first = catalog.next_page(cursor, 2)
            self.assertEqual(first.rows,
                             (('a.db', 'x', 100), ('b.db', 'q', 95)))

            result = catalog.boosted_top(
                ['a.db', 'b.db'], [boost_a, boost_b], 2, 16)
            self.assertEqual(result[0], ('a.db', 'x', 100, 105))

            second = catalog.next_page(cursor, 2)
            self.assertEqual(second.rows,
                             (('a.db', 'y', 90), ('a.db', 'z', 80)))
            catalog.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
