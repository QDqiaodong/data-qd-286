from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import RankingUnavailable, seal, top


def exercise(root):
    primary = seal(root / 'main.db', [('runner', 80), ('leader', 95)])
    cold = seal(root / 'cold.db', [('late', 79)])
    contender = seal(root / 'challenger.db', [('tie', 80)])
    cold.path.unlink()
    exact = top([cold, primary], 2)
    contender.path.unlink()
    try:
        top([cold, primary, contender], 2)
    except RankingUnavailable as error:
        return exact, error.shard
    raise AssertionError('potential tie accepted without its shard')


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        exact, refused = exercise(Path(temp))
        assert exact.rows == (('main.db', 'leader', 95), ('main.db', 'runner', 80))
        assert exact.skipped == ('cold.db',) and refused == 'challenger.db'
        print(f'exact={exact.rows} skipped={exact.skipped} refused={refused}')
