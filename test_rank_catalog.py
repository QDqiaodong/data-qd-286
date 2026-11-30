import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import (Fragment, LayoutRejected, Page, RankCatalog, RankingUnavailable,
                     Shard, read_fragment, seal, seal_fragment)

REST = [('b.db', 'lead', 100), ('c.db', 'best', 95), ('a.db', 'keep', 90),
        ('a.db', 'rival', 90), ('c.db', 'late', 90), ('c.db', 'low', 80),
        ('a.db', 'trail', 70), ('b.db', 'final', 60)]


def sort_key(row):
    return (-row[2], row[0], row[1])


class Recorder:
    """A read callback that logs requests and can fail chosen basenames."""

    def __init__(self, broken=()):
        self.calls = []
        self.broken = set(broken)

    def __call__(self, fragment, after, limit):
        name = Path(fragment.path).name
        self.calls.append((name, after, limit))
        if name in self.broken:
            raise RankingUnavailable(name)
        return read_fragment(fragment, after, limit)


class CatalogCase(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def seal_initial(self):
        a = seal(self.root / 'a.db', [('lead', 100), ('keep', 90), ('rival', 90), ('trail', 70)])
        b = seal(self.root / 'b.db', [('lead', 100), ('late', 90), ('final', 60)])
        c = seal(self.root / 'c.db', [('best', 95), ('late', 90), ('low', 80)])
        return a, b, c

    def page(self, catalog, cursor, count=2):
        recorder = Recorder()
        page = catalog.next_page(cursor, count, read=recorder)
        names = [call[0] for call in recorder.calls]
        self.assertEqual(len(names), len(set(names)), 'one request per fragment per page')
        self.assertTrue(all(call[2] <= count + 1 for call in recorder.calls))
        return page, recorder


class AcceptanceTests(CatalogCase):
    def test_replace_and_precise_paging(self):
        a, b, c = self.seal_initial()
        catalog = RankCatalog.create(self.root / 'catalog.db', [a, b, c])

        reader1 = catalog.open_cursor()
        page, rec = self.page(catalog, reader1)
        self.assertEqual(page, Page((('a.db', 'lead', 100), ('b.db', 'lead', 100)), False))
        self.assertEqual([call[0] for call in rec.calls], ['a.db', 'b.db'])
        self.assertEqual([call[1] for call in rec.calls], [None, None])

        # Same score distribution and row counts, but b.db/late is miswritten
        # as a.db/keep, which the other file already holds.
        bad_u = seal_fragment(self.root / 'bad_u.db', [('a.db', 'lead', 100), ('a.db', 'keep', 90)])
        bad_v = seal_fragment(self.root / 'bad_v.db', REST)
        with self.assertRaises(LayoutRejected) as ctx:
            catalog.replace([bad_u, bad_v])
        self.assertEqual(ctx.exception.reason, 'not_equivalent')

        # The rejected layout never went live: another reader still pages the
        # original files.
        reader2 = catalog.open_cursor()
        page, rec = self.page(catalog, reader2)
        self.assertEqual(page.rows, (('a.db', 'lead', 100), ('b.db', 'lead', 100)))
        self.assertEqual({call[0] for call in rec.calls}, {'a.db', 'b.db'})

        u = seal_fragment(self.root / 'u.db', [('a.db', 'lead', 100), ('b.db', 'late', 90)])
        v = seal_fragment(self.root / 'v.db', REST)
        retired = catalog.replace([u, v])
        self.assertEqual(retired, (a.path, b.path, c.path))
        self.assertTrue(all(isinstance(p, Path) and p.is_absolute() for p in retired))
        for old in retired:
            old.unlink()
        catalog.close()
        catalog = RankCatalog(self.root / 'catalog.db')

        # u.db disappears: the reader past its rows keeps paging from v.db,
        # while a fresh reader still needs u.db's leading rows.
        tucked = self.root / 'tucked-away.db'
        (self.root / 'u.db').rename(tucked)
        page, rec = self.page(catalog, reader1)
        self.assertEqual(page, Page((('c.db', 'best', 95), ('a.db', 'keep', 90)), False))
        self.assertEqual([call[0] for call in rec.calls], ['v.db'])
        self.assertEqual([call[1] for call in rec.calls], [('b.db', 'lead', 100)])

        reader3 = catalog.open_cursor()
        with self.assertRaises(RankingUnavailable) as ctx:
            catalog.next_page(reader3, 2, read=Recorder())
        self.assertEqual(ctx.exception.shard, 'u.db')

        # reader1 now needs u.db itself: first missing, then an impostor with
        # the same rows but a different identity.
        with self.assertRaises(RankingUnavailable) as ctx:
            catalog.next_page(reader1, 2, read=Recorder())
        self.assertEqual(ctx.exception.shard, 'u.db')
        seal_fragment(self.root / 'u.db', [('a.db', 'lead', 100), ('b.db', 'late', 90)])
        with self.assertRaises(RankingUnavailable) as ctx:
            catalog.next_page(reader1, 2, read=Recorder())
        self.assertEqual(ctx.exception.shard, 'u.db')

        (self.root / 'u.db').unlink()
        tucked.rename(self.root / 'u.db')
        catalog.close()
        catalog = RankCatalog(self.root / 'catalog.db')

        expect = [((('a.db', 'rival', 90), ('b.db', 'late', 90)), False),
                  ((('c.db', 'late', 90), ('c.db', 'low', 80)), False),
                  ((('a.db', 'trail', 70), ('b.db', 'final', 60)), True),
                  ((), True)]
        last = ('a.db', 'keep', 90)
        for rows, done in expect:
            page, rec = self.page(catalog, reader1)
            self.assertEqual(page, Page(rows, done))
            for name, after, limit in rec.calls:
                self.assertIsNotNone(after)
                self.assertGreaterEqual(sort_key(after), sort_key(last))
            if rows:
                last = rows[-1]
        catalog.close()


class SealFragmentTests(CatalogCase):
    def test_descriptor_and_roundtrip(self):
        frag = seal_fragment(self.root / 'f.db', [('a.db', 'x', 1), ('b.db', 'x', 2)])
        self.assertIsInstance(frag, Fragment)
        self.assertTrue(frag.path.is_absolute())
        self.assertEqual(frag.rows, 2)
        self.assertEqual(read_fragment(frag, None, 10), (('b.db', 'x', 2), ('a.db', 'x', 1)))

    def test_rejects_bad_shapes(self):
        bad = [[],
               [('', 'x', 1)],
               [('o', '', 1)],
               [('o', 'x', True)],
               [('o', 'x', 2 ** 63)],
               [('o', 'x', -2 ** 63 - 1)],
               [('o' * 257, 'x', 1)],
               [('o', 'x' * 257, 1)],
               [('é' * 129, 'x', 1)],
               [('o', 'x', 1), ('o', 'x', 2)],
               [('o', 'x')],
               ['not-a-row'],
               [(f'o{i}', 'x', 1) for i in range(4097)]]
        for rows in bad:
            with self.subTest(rows=rows[:2]):
                with self.assertRaises(ValueError):
                    seal_fragment(self.root / 'f.db', rows)

    def test_accepts_boundary_values(self):
        rows = [('é' * 128, 'x' * 256, 2 ** 63 - 1), ('o', 'y', -2 ** 63)]
        frag = seal_fragment(self.root / 'f.db', rows)
        self.assertEqual(frag.rows, 2)
        self.assertEqual(read_fragment(frag, None, 5),
                         (('é' * 128, 'x' * 256, 2 ** 63 - 1), ('o', 'y', -2 ** 63)))

    def test_no_overwrite(self):
        seal_fragment(self.root / 'f.db', [('o', 'x', 1)])
        with self.assertRaises(FileExistsError):
            seal_fragment(self.root / 'f.db', [('o', 'y', 2)])


class ReadFragmentTests(CatalogCase):
    def test_after_excludes_boundary_and_before(self):
        frag = seal_fragment(self.root / 'f.db', [('o1', 'x', 10), ('o1', 'y', 10),
                                                  ('o2', 'x', 10), ('o1', 'z', 5)])
        self.assertEqual(read_fragment(frag, None, 10),
                         (('o1', 'x', 10), ('o1', 'y', 10), ('o2', 'x', 10), ('o1', 'z', 5)))
        self.assertEqual(read_fragment(frag, ('o1', 'y', 10), 10),
                         (('o2', 'x', 10), ('o1', 'z', 5)))
        self.assertEqual(read_fragment(frag, ('o2', 'x', 10), 10), (('o1', 'z', 5),))
        self.assertEqual(read_fragment(frag, ('o1', 'z', 5), 10), ())
        self.assertEqual(read_fragment(frag, None, 2), (('o1', 'x', 10), ('o1', 'y', 10)))

    def test_shard_origin_is_basename(self):
        shard = seal(self.root / 's.db', [('x', 10), ('y', 20)])
        self.assertEqual(read_fragment(shard, None, 5), (('s.db', 'y', 20), ('s.db', 'x', 10)))
        self.assertEqual(read_fragment(shard, ('a.db', 'w', 20), 5),
                         (('s.db', 'y', 20), ('s.db', 'x', 10)))
        self.assertEqual(read_fragment(shard, ('z.db', 'w', 20), 5), (('s.db', 'x', 10),))
        self.assertEqual(read_fragment(shard, ('s.db', 'y', 20), 5), (('s.db', 'x', 10),))

    def test_missing_and_impostor_file(self):
        frag = seal_fragment(self.root / 'f.db', [('o', 'x', 1)])
        frag.path.unlink()
        with self.assertRaises(RankingUnavailable) as ctx:
            read_fragment(frag, None, 1)
        self.assertEqual(ctx.exception.shard, 'f.db')
        seal_fragment(self.root / 'f.db', [('o', 'x', 1)])
        with self.assertRaises(RankingUnavailable) as ctx:
            read_fragment(frag, None, 1)
        self.assertEqual(ctx.exception.shard, 'f.db')

    def test_rejects_bad_arguments(self):
        frag = seal_fragment(self.root / 'f.db', [('o', 'x', 1)])
        with self.assertRaises(ValueError):
            read_fragment(frag, None, 0)
        with self.assertRaises(ValueError):
            read_fragment(frag, None, True)
        with self.assertRaises(ValueError):
            read_fragment(frag, ('o', 'x'), 1)
        with self.assertRaises(ValueError):
            read_fragment(frag, ('o', 'x', True), 1)
        with self.assertRaises(ValueError):
            read_fragment('f.db', None, 1)


class CreateTests(CatalogCase):
    def test_duplicate_create(self):
        a, b, _ = self.seal_initial()
        catalog = RankCatalog.create(self.root / 'catalog.db', [a, b])
        catalog.close()
        with self.assertRaises(ValueError):
            RankCatalog.create(self.root / 'catalog.db', [a, b])

    def test_unavailable_shard(self):
        a, b, _ = self.seal_initial()
        a.path.unlink()
        with self.assertRaises(LayoutRejected) as ctx:
            RankCatalog.create(self.root / 'catalog.db', [a, b])
        self.assertEqual(ctx.exception.reason, 'unavailable')
        self.assertEqual(ctx.exception.fragment, 'a.db')

    def test_shape_violations(self):
        a, b, _ = self.seal_initial()
        with self.assertRaises(ValueError):
            RankCatalog.create(self.root / 'catalog.db', [])
        with self.assertRaises(ValueError):
            RankCatalog.create(self.root / 'catalog.db', [a, a])
        sub = self.root / 'sub'
        sub.mkdir()
        twin = seal(sub / 'a.db', [('other', 1)])
        with self.assertRaises(ValueError):
            RankCatalog.create(self.root / 'catalog.db', [a, twin])
        with self.assertRaises(ValueError):
            RankCatalog.create(a.path, [a, b])
        shards = [seal(self.root / f's{i}.db', [('x', i)]) for i in range(33)]
        with self.assertRaises(ValueError):
            RankCatalog.create(self.root / 'catalog.db', shards)

    def test_range_violations(self):
        long_item = seal(self.root / 'long.db', [('x' * 300, 1)])
        with self.assertRaises(ValueError):
            RankCatalog.create(self.root / 'catalog.db', [long_item])
        big = seal(self.root / 'big.db', [(f'item{i}', i) for i in range(4097)])
        with self.assertRaises(ValueError):
            RankCatalog.create(self.root / 'catalog.db', [big])

    def test_reopen_missing_or_foreign_file(self):
        with self.assertRaises(ValueError):
            RankCatalog(self.root / 'catalog.db')
        stray = self.root / 'stray.db'
        stray.write_text('not a catalog')
        with self.assertRaises(ValueError):
            RankCatalog(stray)


class ReplaceTests(CatalogCase):
    def make_catalog(self):
        a, b, c = self.seal_initial()
        return RankCatalog.create(self.root / 'catalog.db', [a, b, c])

    def test_unavailable_candidate(self):
        catalog = self.make_catalog()
        u = seal_fragment(self.root / 'u.db', [('a.db', 'lead', 100), ('b.db', 'late', 90)])
        v = seal_fragment(self.root / 'v.db', REST)
        u.path.unlink()
        with self.assertRaises(LayoutRejected) as ctx:
            catalog.replace([u, v])
        self.assertEqual((ctx.exception.reason, ctx.exception.fragment), ('unavailable', 'u.db'))

    def test_unavailable_current_layout(self):
        catalog = self.make_catalog()
        u = seal_fragment(self.root / 'u.db', [('a.db', 'lead', 100), ('b.db', 'late', 90)])
        v = seal_fragment(self.root / 'v.db', REST)
        (self.root / 'b.db').unlink()
        with self.assertRaises(LayoutRejected) as ctx:
            catalog.replace([u, v])
        self.assertEqual((ctx.exception.reason, ctx.exception.fragment), ('unavailable', 'b.db'))

    def test_not_equivalent_variants(self):
        catalog = self.make_catalog()
        variants = [
            ([('a.db', 'lead', 100), ('b.db', 'late', 91)], REST),           # score changed
            ([('a.db', 'lead', 100)], REST),                                 # row missing
            ([('a.db', 'lead', 100), ('b.db', 'late', 90)], REST + [('x.db', 'new', 1)]),
            ([('a.db', 'lead', 100), ('b.db', 'late', 90)], REST[:-1]),      # tail missing
        ]
        for index, (u_rows, v_rows) in enumerate(variants):
            with self.subTest(variant=index):
                u = seal_fragment(self.root / f'u{index}.db', u_rows)
                v = seal_fragment(self.root / f'v{index}.db', v_rows)
                with self.assertRaises(LayoutRejected) as ctx:
                    catalog.replace([u, v])
                self.assertEqual(ctx.exception.reason, 'not_equivalent')

    def test_path_conflicts(self):
        catalog = self.make_catalog()
        u = seal_fragment(self.root / 'u.db', [('a.db', 'lead', 100), ('b.db', 'late', 90)])
        v = seal_fragment(self.root / 'v.db', REST)
        with self.assertRaises(ValueError):
            catalog.replace([u, u])
        stale = Fragment(self.root / 'a.db', 'whatever', 4)
        with self.assertRaises(ValueError):
            catalog.replace([stale, v])
        stray = Fragment(catalog.path, 'whatever', 1)
        with self.assertRaises(ValueError):
            catalog.replace([stray])
        with self.assertRaises(ValueError):
            catalog.replace([])
        with self.assertRaises(ValueError):
            catalog.replace([u] * 1 + [v] * 0 + [Fragment(self.root / f'f{i}.db', 'x', 1)
                                                 for i in range(32)])

    def test_second_replace(self):
        catalog = self.make_catalog()
        u = seal_fragment(self.root / 'u.db', [('a.db', 'lead', 100), ('b.db', 'late', 90)])
        v = seal_fragment(self.root / 'v.db', REST)
        retired = catalog.replace([u, v])
        for old in retired:
            old.unlink()
        x = seal_fragment(self.root / 'x.db', REST[:4])
        y = seal_fragment(self.root / 'y.db', REST[4:] + [('a.db', 'lead', 100), ('b.db', 'late', 90)])
        retired = catalog.replace([x, y])
        self.assertEqual(retired, (u.path, v.path))
        cursor = catalog.open_cursor()
        page = catalog.next_page(cursor, 32)
        self.assertEqual(len(page.rows), 10)
        self.assertTrue(page.done)
        catalog.close()


class CursorTests(CatalogCase):
    def test_quota_and_unknown_cursor(self):
        a, b, _ = self.seal_initial()
        catalog = RankCatalog.create(self.root / 'catalog.db', [a, b])
        tokens = [catalog.open_cursor() for _ in range(16)]
        self.assertEqual(len(set(tokens)), 16)
        with self.assertRaises(ValueError):
            catalog.open_cursor()
        catalog.close_cursor(tokens[0])
        with self.assertRaises(ValueError):
            catalog.close_cursor(tokens[0])
        catalog.open_cursor()
        with self.assertRaises(ValueError):
            catalog.next_page('no-such-cursor', 1)
        for bad_count in (0, 33, True, 2.5):
            with self.assertRaises(ValueError):
                catalog.next_page(tokens[1], bad_count)
        catalog.close()

    def test_cursors_survive_reopen_and_advance_independently(self):
        a, b, c = self.seal_initial()
        catalog = RankCatalog.create(self.root / 'catalog.db', [a, b, c])
        first = catalog.open_cursor()
        second = catalog.open_cursor()
        page = catalog.next_page(first, 3)
        self.assertEqual(page.rows, (('a.db', 'lead', 100), ('b.db', 'lead', 100),
                                     ('c.db', 'best', 95)))
        catalog.close()
        catalog = RankCatalog(self.root / 'catalog.db')
        page = catalog.next_page(first, 2)
        self.assertEqual(page.rows, (('a.db', 'keep', 90), ('a.db', 'rival', 90)))
        page = catalog.next_page(second, 2)
        self.assertEqual(page.rows, (('a.db', 'lead', 100), ('b.db', 'lead', 100)))
        catalog.close()
        with self.assertRaises(ValueError):
            catalog.next_page(first, 1)
        with self.assertRaises(ValueError):
            catalog.open_cursor()

    def test_default_read_entry(self):
        a, b, c = self.seal_initial()
        catalog = RankCatalog.create(self.root / 'catalog.db', [a, b, c])
        cursor = catalog.open_cursor()
        page = catalog.next_page(cursor, 2)
        self.assertEqual(page, Page((('a.db', 'lead', 100), ('b.db', 'lead', 100)), False))
        catalog.close()

    def test_failed_page_keeps_position(self):
        a, b, c = self.seal_initial()
        catalog = RankCatalog.create(self.root / 'catalog.db', [a, b, c])
        cursor = catalog.open_cursor()
        recorder = Recorder(broken={'b.db'})
        with self.assertRaises(RankingUnavailable) as ctx:
            catalog.next_page(cursor, 2, read=recorder)
        self.assertEqual(ctx.exception.shard, 'b.db')
        page = catalog.next_page(cursor, 2)
        self.assertEqual(page.rows, (('a.db', 'lead', 100), ('b.db', 'lead', 100)))
        catalog.close()


if __name__ == '__main__':
    unittest.main()
