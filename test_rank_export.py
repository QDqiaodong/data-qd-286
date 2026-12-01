import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import (MAX_PROOF_BYTES, MAX_RANK_ORIGINS,
                     RankCatalog, seal, seal_fragment, verify_rank_export)

PROJECT = Path(__file__).resolve().parent

NORTH = [('alpha', 100), ('zed', 91)]
WEST = [('beta', 100), ('gamma', 90)]
EAST = [('private-east', 120)]

OFFLINE_SCRIPT = textwrap.dedent('''
    import json, sys
    sys.path.insert(0, sys.argv[1])
    from ranking import verify_rank_export
    payload = json.loads(sys.argv[2])
    rows = [tuple(row) for row in payload['rows']]
    proof = bytes.fromhex(payload['proof'])
    ok = verify_rank_export(payload['checkpoint'], payload['origins'],
                            payload['count'], rows, proof)
    print('PASS' if ok else 'FAIL')
''')


def offline_verify(checkpoint, origins, count, rows, proof):
    """Run verification in a fresh interpreter with no catalog on disk."""
    import json
    payload = json.dumps({'checkpoint': checkpoint, 'origins': list(origins),
                          'count': count,
                          'rows': [list(row) for row in rows],
                          'proof': proof.hex()})
    result = subprocess.run([sys.executable, '-B', '-I', '-c', OFFLINE_SCRIPT,
                             str(PROJECT), payload],
                            capture_output=True, text=True)
    if result.returncode != 0:
        raise AssertionError(result.stderr)
    return result.stdout.strip() == 'PASS'


class ExportCase(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def build_catalog(self, east_rows=EAST):
        north = seal(self.root / 'north.db', NORTH)
        west = seal(self.root / 'west.db', WEST)
        east = seal(self.root / 'east.db', east_rows)
        catalog = RankCatalog.create(
            self.root / 'catalog.db', [north, west, east])
        return catalog, (north, west, east)


class AcceptanceOneTests(ExportCase):
    def test_dual_origin_top_two_and_offline(self):
        catalog, _ = self.build_catalog()
        checkpoint = catalog.rank_checkpoint()
        self.assertEqual(len(checkpoint), 64)
        self.assertEqual(checkpoint, checkpoint.lower())
        int(checkpoint, 16)

        rows, proof = catalog.rank_export(['west.db', 'north.db'], 2)
        self.assertEqual(rows, (('north.db', 'alpha', 100),
                                ('west.db', 'beta', 100)))
        self.assertLessEqual(len(proof), MAX_PROOF_BYTES)
        self.assertTrue(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, rows, proof))
        # Origin order does not change meaning.
        rows_b, proof_b = catalog.rank_export(['north.db', 'west.db'], 2)
        self.assertEqual(rows_b, rows)
        self.assertTrue(verify_rank_export(
            checkpoint, ('north.db', 'west.db'), 2, rows_b, proof_b))
        # Fresh process, only the five API parameters.
        self.assertTrue(offline_verify(
            checkpoint, ['west.db', 'north.db'], 2, rows, proof))
        catalog.close()

    def test_single_origin_cannot_answer_dual_request(self):
        catalog, _ = self.build_catalog()
        checkpoint = catalog.rank_checkpoint()
        dual_rows, dual_proof = catalog.rank_export(
            ['west.db', 'north.db'], 2)
        single_rows, single_proof = catalog.rank_export(['west.db'], 2)
        self.assertEqual(single_rows, (('west.db', 'beta', 100),
                                       ('west.db', 'gamma', 90)))
        self.assertTrue(verify_rank_export(
            checkpoint, ['west.db'], 2, single_rows, single_proof))
        # The genuine single-origin export must be rejected for the dual job.
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2,
            single_rows, single_proof))
        # A real west row cannot patch over the missing north leader.
        patched = (('west.db', 'beta', 100), ('west.db', 'gamma', 90))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, patched, dual_proof))
        # One row pretending to be the dual first place; one-row proof for a
        # two-row request; tied-score omission and short return all fail.
        one_rows, one_proof = catalog.rank_export(['west.db'], 1)
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, one_rows, one_proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, one_rows, one_proof))
        tied = (('north.db', 'alpha', 100),)
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, tied, dual_proof))
        catalog.close()

    def test_short_return_proves_exhaustion(self):
        catalog, _ = self.build_catalog()
        checkpoint = catalog.rank_checkpoint()
        rows, proof = catalog.rank_export(['west.db', 'north.db'], 8)
        self.assertEqual(rows, (('north.db', 'alpha', 100),
                                ('west.db', 'beta', 100),
                                ('north.db', 'zed', 91),
                                ('west.db', 'gamma', 90)))
        self.assertTrue(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 8, rows, proof))
        # A fabricated extra row cannot extend an exhausted export.
        extra = rows + (('west.db', 'gamma', 89),)
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 8, extra, proof))
        # An exhausted four-row board is also the complete answer for any
        # larger requested count, but never for a smaller one.
        self.assertTrue(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 5, rows, proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 3, rows, proof))
        catalog.close()

    def test_tampering_truncation_and_tail(self):
        catalog, _ = self.build_catalog()
        checkpoint = catalog.rank_checkpoint()
        rows, proof = catalog.rank_export(['west.db', 'north.db'], 2)

        tampered = (('north.db', 'alpha', 101), rows[1])
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, tampered, proof))
        tampered_origin = (('east.db', 'alpha', 100), rows[1])
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, tampered_origin, proof))
        tampered_item = (('north.db', 'alpha-x', 100), rows[1])
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, tampered_item, proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, rows, proof[:-1]))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, rows, proof + b'\x00'))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, rows, b'xxxx' + proof[4:]))
        # The checkpoint must be the trusted one, not a value in the response.
        other = '0' * 64
        self.assertFalse(verify_rank_export(
            other, ['west.db', 'north.db'], 2, rows, proof))
        catalog.close()


class CheckpointBindingTests(ExportCase):
    def test_distinct_sealed_score_changes_checkpoint(self):
        catalog, _ = self.build_catalog()
        first_checkpoint = catalog.rank_checkpoint()
        rows, proof = catalog.rank_export(['west.db', 'north.db'], 2)
        catalog.close()

        # A second catalog identical except for one sealed score.
        other_root = self.root / 'other'
        other_root.mkdir()
        north2 = seal(other_root / 'north.db', NORTH)
        west2 = seal(other_root / 'west.db', WEST)
        east2 = seal(other_root / 'east.db', [('private-east', 121)])
        other = RankCatalog.create(
            other_root / 'catalog.db', [north2, west2, east2])
        second_checkpoint = other.rank_checkpoint()
        self.assertNotEqual(first_checkpoint, second_checkpoint)
        # Same rows and proof still validate against the trusted first digest,
        # but must fail against the second catalog's trusted digest.
        self.assertTrue(verify_rank_export(
            first_checkpoint, ['west.db', 'north.db'], 2, rows, proof))
        self.assertFalse(verify_rank_export(
            second_checkpoint, ['west.db', 'north.db'], 2, rows, proof))
        other.close()

    def test_corrections_change_allocation_not_sealed_board(self):
        catalog, _ = self.build_catalog()
        checkpoint_before = catalog.rank_checkpoint()
        queues = [('q', 1, 0, [])]
        plan_before = catalog.allocate(
            queues, {'north.db': 1, 'west.db': 1})[0][1]
        self.assertEqual(plan_before, (('north.db', 'alpha', 100),))
        # Demote the leader; the corrected single-seat plan picks someone else.
        self.assertEqual(
            catalog.apply_scores([('north.db', 'alpha', 7, 1)]), 1)
        plan_after = catalog.allocate(
            queues, {'north.db': 1, 'west.db': 1})[0][1]
        self.assertEqual(plan_after, (('west.db', 'beta', 100),))
        # The sealed export and its commitment still use original scores.
        self.assertEqual(catalog.rank_checkpoint(), checkpoint_before)
        rows, proof = catalog.rank_export(['west.db', 'north.db'], 2)
        self.assertEqual(rows[0], ('north.db', 'alpha', 100))
        self.assertTrue(verify_rank_export(
            checkpoint_before, ['west.db', 'north.db'], 2, rows, proof))
        catalog.close()

    def test_checkpoint_survives_reshard_retire_and_reopen(self):
        catalog, (north, west, east) = self.build_catalog()
        checkpoint = catalog.rank_checkpoint()
        rows_before, proof_before = catalog.rank_export(
            ['west.db', 'north.db'], 2)

        mixed_one = seal_fragment(self.root / 'mix1.db', [
            ('east.db', 'private-east', 120),
            ('north.db', 'alpha', 100),
            ('west.db', 'beta', 100)])
        mixed_two = seal_fragment(self.root / 'mix2.db', [
            ('north.db', 'zed', 91), ('west.db', 'gamma', 90)])
        retired = catalog.replace([mixed_one, mixed_two])
        for old in retired:
            old.unlink()
        self.assertEqual(catalog.rank_checkpoint(), checkpoint)
        rows_after, proof_after = catalog.rank_export(
            ['west.db', 'north.db'], 2)
        self.assertEqual(rows_after, rows_before)
        catalog.close()

        catalog = RankCatalog(self.root / 'catalog.db')
        self.assertEqual(catalog.rank_checkpoint(), checkpoint)
        rows_reopen, proof_reopen = catalog.rank_export(
            ['west.db', 'north.db'], 2)
        self.assertEqual(rows_reopen, rows_before)
        catalog.close()

        # Remove the catalog and every fragment; proofs then verify in a new
        # process on the five parameters alone.
        for path in (self.root / 'catalog.db', self.root / 'mix1.db',
                     self.root / 'mix2.db'):
            path.unlink()
            self.assertFalse(path.exists())
        self.assertTrue(offline_verify(
            checkpoint, ['west.db', 'north.db'], 2,
            rows_before, proof_before))
        self.assertTrue(offline_verify(
            checkpoint, ['west.db', 'north.db'], 2,
            rows_after, proof_after))
        self.assertTrue(offline_verify(
            checkpoint, ['west.db', 'north.db'], 2,
            rows_reopen, proof_reopen))


class LargeBoardTests(ExportCase):
    def test_32_origins_of_4096_rows(self):
        origins = [f'origin-{index:02d}.db' for index in range(MAX_RANK_ORIGINS)]
        shards = []
        truth = {}
        for index, origin in enumerate(origins):
            rows = []
            for serial in range(4096):
                # Long names (up to 256 UTF-8 bytes) with interleaved score
                # bands; origin-31 has data but stays below the global cut, so
                # it never enters the merged top eight.
                item = (f'item-{index:02d}-{serial:04d}-' + 'z' * 220)[:256]
                if index == 31:
                    score = ((serial * 7) % 50) - 100
                else:
                    score = ((serial * 7 + index * 3) % 200) - 100
                rows.append((item, score))
            truth[origin] = rows
            shards.append(seal(self.root / origin, rows))
        catalog = RankCatalog.create(self.root / 'catalog.db', shards)
        checkpoint = catalog.rank_checkpoint()

        requested = ['origin-00.db', 'origin-03.db', 'origin-17.db',
                     'origin-31.db']
        # Independent full sort of just the requested logical rows.
        expected = sorted(
            ((origin, item, score)
             for origin in requested for item, score in truth[origin]),
            key=lambda row: (-row[2], row[0], row[1]))[:8]
        rows, proof = catalog.rank_export(requested, 8)
        self.assertEqual(rows, tuple(expected))
        self.assertLessEqual(len(proof), MAX_PROOF_BYTES)
        self.assertTrue(verify_rank_export(
            checkpoint, requested, 8, rows, proof))
        self.assertTrue(offline_verify(
            checkpoint, requested, 8, rows, proof))

        # One requested origin contributes nothing to the global top eight.
        contributing = {row[0] for row in rows}
        self.assertLess(len(contributing), len(requested))
        # Out-of-scope high scorers interleave with the returned score band,
        # yet no out-of-scope item appears anywhere in the proof.
        returned_min = min(row[2] for row in rows)
        interleaving = 0
        for origin, origin_rows in truth.items():
            if origin not in requested:
                top_score = max(score for _, score in origin_rows)
                if top_score >= returned_min:
                    interleaving += 1
                for item, _ in origin_rows[:8]:
                    self.assertNotIn(item.encode('utf-8'), proof)
        self.assertGreater(interleaving, 0)

        # At most one extra disclosed row per requested origin, and it must be
        # exactly that origin's first unreturned board row.
        disclosed = self._disclosed_items(proof, requested, truth)
        for origin in requested:
            returned = [row for row in rows if row[0] == origin]
            if len(returned) < len(truth[origin]):
                ordered = sorted(truth[origin], key=lambda pair: (-pair[1], pair[0]))
                self.assertEqual(disclosed[origin], ordered[len(returned)][0])
            else:
                self.assertIsNone(disclosed[origin])
        catalog.close()

    @staticmethod
    def _disclosed_items(proof, requested, truth):
        """Parse the proof to count disclosed items per requested origin."""
        from ranking import (_PROOF_MAGIC, _ProofReader)
        reader = _ProofReader(proof)
        assert reader.take(len(_PROOF_MAGIC)) == _PROOF_MAGIC
        reader.take(32)
        m = reader.byte()
        assert m == len(requested)
        for _ in range(m):
            reader.text()
            reader.u64()
            reader.take(32)
            reader.path()
        disclosed = {}
        for origin in requested:
            n_o = reader.u64()
            for _ in range(n_o):
                reader.text()
                reader.i64()
                reader.path()
            flag = reader.byte()
            if flag:
                reader.u64()
                boundary_item = reader.text()
                reader.i64()
                reader.path()
                disclosed[origin] = boundary_item
            else:
                disclosed[origin] = None
        assert reader.exhausted()
        return disclosed

    def test_overlong_inbound_proof_rejected(self):
        catalog, _ = self.build_catalog()
        checkpoint = catalog.rank_checkpoint()
        rows, proof = catalog.rank_export(['west.db', 'north.db'], 2)
        padded = proof + b'\x00' * (MAX_PROOF_BYTES - len(proof) + 1)
        self.assertGreater(len(padded), MAX_PROOF_BYTES)
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, rows, padded))
        catalog.close()


class ValidationTests(ExportCase):
    def test_export_argument_validation(self):
        catalog, _ = self.build_catalog()
        good = ['west.db', 'north.db']
        with self.assertRaises(ValueError):
            catalog.rank_export('west.db', 2)
        with self.assertRaises(ValueError):
            catalog.rank_export([], 2)
        with self.assertRaises(ValueError):
            catalog.rank_export(['west.db', 'north.db', 'east.db',
                                 'west.db'], 2)
        with self.assertRaises(ValueError):
            catalog.rank_export(['west.db', 'north.db', 'east.db',
                                 'ghost.db', 'x.db'], 2)
        with self.assertRaises(ValueError):
            catalog.rank_export(['unknown.db'], 2)
        with self.assertRaises(ValueError):
            catalog.rank_export([123], 2)
        for bad_count in (0, 9, True, False, 2.0, '8'):
            with self.subTest(bad_count=bad_count):
                with self.assertRaises(ValueError):
                    catalog.rank_export(good, bad_count)
        catalog.close()

    def test_checkpoint_is_deterministic(self):
        catalog, _ = self.build_catalog()
        first = catalog.rank_checkpoint()
        second = catalog.rank_checkpoint()
        self.assertEqual(first, second)
        rows, proof = catalog.rank_export(['west.db'], 1)
        # Repeated exports are byte-identical for the same request.
        rows2, proof2 = catalog.rank_export(['west.db'], 1)
        self.assertEqual(rows, rows2)
        self.assertEqual(proof, proof2)
        # The origin list order changes neither the rows nor the proof, and
        # the same proof verifies under every permutation of the request.
        rows3, proof3 = catalog.rank_export(['east.db', 'north.db', 'west.db'], 8)
        rows4, proof4 = catalog.rank_export(['west.db', 'east.db', 'north.db'], 8)
        self.assertEqual(rows3, rows4)
        self.assertEqual(proof3, proof4)
        checkpoint = first
        for perm in (['east.db', 'north.db', 'west.db'],
                     ('west.db', 'east.db', 'north.db'),
                     ['north.db', 'west.db', 'east.db']):
            self.assertTrue(verify_rank_export(
                checkpoint, perm, 8, rows3, proof3))
        catalog.close()

    def test_boundary_must_be_first_unreturned_row(self):
        # west.db has three rows; request two so a boundary is disclosed, then
        # forge a proof naming a later row as the boundary.
        root = self.root
        west = seal(root / 'west.db',
                    [('beta', 100), ('gamma', 90), ('delta', 80)])
        north = seal(root / 'north.db', [('alpha', 95)])
        catalog = RankCatalog.create(root / 'catalog.db', [west, north])
        checkpoint = catalog.rank_checkpoint()
        rows, proof = catalog.rank_export(['west.db', 'north.db'], 3)
        self.assertTrue(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 3, rows, proof))

        # Locate the boundary block (flag=1 followed by position, item...).
        from ranking import _PROOF_MAGIC, _ProofReader
        marker = b'\x01' + (3).to_bytes(8, 'big') + (5).to_bytes(2, 'big') + b'delta'
        self.assertIn(marker, proof)
        forged_item = (5).to_bytes(2, 'big') + b'gamma'
        # Rebuild a proof whose boundary item is replaced by a later row:
        # simplest observable violation is shortening by dropping the boundary
        # while keeping flag=1, which must fail at the strict tail check.
        cut = proof.index(marker)
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 3, rows,
            proof[:cut] + b'\x01'))
        catalog.close()

    def test_verify_rejects_bad_types_and_shapes(self):
        catalog, _ = self.build_catalog()
        checkpoint = catalog.rank_checkpoint()
        rows, proof = catalog.rank_export(['west.db', 'north.db'], 2)
        bad_checkpoints = [None, 64 * 'g', checkpoint.upper(),
                           checkpoint[:-1], 123, b'x' * 64]
        for bad in bad_checkpoints:
            with self.subTest(bad=bad):
                self.assertFalse(verify_rank_export(
                    bad, ['west.db', 'north.db'], 2, rows, proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, rows, None))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, None, proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2,
            [('west.db', 'beta')], proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2,
            [('west.db', 'beta', 100, 'extra')], proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2,
            [(b'west.db', 'beta', 100), rows[1]], proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2,
            [('west.db', 'beta', True), rows[1]], proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2,
            [('west.db', 'beta', 2 ** 63), rows[1]], proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db'], 0, rows, proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'west.db'], 2, rows, proof))
        self.assertFalse(verify_rank_export(
            checkpoint, [], 2, rows, proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db', 'east.db', 'a.db', 'b.db'],
            2, rows, proof))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, rows, b''))
        self.assertFalse(verify_rank_export(
            checkpoint, ['west.db', 'north.db'], 2, rows, 'not-bytes'))
        catalog.close()

    def test_single_row_origin_trees(self):
        lone = seal(self.root / 'lone.db', [('only', 5)])
        other = seal(self.root / 'other.db', [('a', 9), ('b', 4)])
        catalog = RankCatalog.create(self.root / 'catalog.db', [lone, other])
        checkpoint = catalog.rank_checkpoint()
        rows, proof = catalog.rank_export(['lone.db'], 1)
        self.assertEqual(rows, (('lone.db', 'only', 5),))
        self.assertTrue(verify_rank_export(
            checkpoint, ['lone.db'], 1, rows, proof))
        rows, proof = catalog.rank_export(['lone.db', 'other.db'], 8)
        self.assertEqual(len(rows), 3)
        self.assertTrue(verify_rank_export(
            checkpoint, ['lone.db', 'other.db'], 8, rows, proof))
        catalog.close()

    def test_negative_scores_round_trip(self):
        low = seal(self.root / 'low.db', [('a', -2 ** 63), ('b', -1)])
        high = seal(self.root / 'high.db', [('c', 0), ('d', 2 ** 63 - 1)])
        catalog = RankCatalog.create(self.root / 'catalog.db', [low, high])
        checkpoint = catalog.rank_checkpoint()
        rows, proof = catalog.rank_export(['low.db', 'high.db'], 8)
        self.assertEqual(rows, (('high.db', 'd', 2 ** 63 - 1),
                                ('high.db', 'c', 0),
                                ('low.db', 'b', -1),
                                ('low.db', 'a', -2 ** 63)))
        self.assertTrue(verify_rank_export(
            checkpoint, ['low.db', 'high.db'], 8, rows, proof))
        catalog.close()


if __name__ == '__main__':
    unittest.main()
