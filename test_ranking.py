import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from ranking import Ranking, RankingUnavailable, seal, top


class RankingTests(unittest.TestCase):
    def test_missing_shard_requires_proof(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp)), (Ranking((('main.db', 'leader', 95),
                ('main.db', 'runner', 80)), ('main.db',), ('cold.db',)), 'challenger.db'))

    def test_tie_order_and_swapped_file(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            a = seal(root / 'a.db', [('a', 10), ('b', 2)])
            b = seal(root / 'b.db', [('x', 10), ('y', 12)])
            self.assertEqual(top([a, b], 2).rows, (('b.db', 'y', 12), ('a.db', 'a', 10)))
            a.path.unlink()
            seal(a.path, [('different', 10)])
            with self.assertRaisesRegex(RankingUnavailable, 'a.db'):
                top([a, b], 2)
