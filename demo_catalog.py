"""RankCatalog 换片与继续翻页演示：python3 -B demo_catalog.py"""
from pathlib import Path
from tempfile import TemporaryDirectory

from ranking import LayoutRejected, RankCatalog, RankingUnavailable, seal, seal_fragment

REST = [('b.db', 'lead', 100), ('c.db', 'best', 95), ('a.db', 'keep', 90),
        ('a.db', 'rival', 90), ('c.db', 'late', 90), ('c.db', 'low', 80),
        ('a.db', 'trail', 70), ('b.db', 'final', 60)]


def main():
    with TemporaryDirectory() as temp:
        root = Path(temp)
        a = seal(root / 'a.db', [('lead', 100), ('keep', 90), ('rival', 90), ('trail', 70)])
        b = seal(root / 'b.db', [('lead', 100), ('late', 90), ('final', 60)])
        c = seal(root / 'c.db', [('best', 95), ('late', 90), ('low', 80)])
        catalog = RankCatalog.create(root / 'catalog.db', [a, b, c])
        reader = catalog.open_cursor()
        page = catalog.next_page(reader, 2)
        print('首屏:', page.rows)

        bad_u = seal_fragment(root / 'bad_u.db', [('a.db', 'lead', 100), ('a.db', 'keep', 90)])
        bad_v = seal_fragment(root / 'bad_v.db', REST)
        try:
            catalog.replace([bad_u, bad_v])
        except LayoutRejected as error:
            print(f'换片被拒绝: reason={error.reason}')

        u = seal_fragment(root / 'u.db', [('a.db', 'lead', 100), ('b.db', 'late', 90)])
        v = seal_fragment(root / 'v.db', REST)
        retired = catalog.replace([u, v])
        print('退役文件:', [p.name for p in retired])
        for old in retired:
            old.unlink()

        (root / 'u.db').rename(root / 'u.away')
        page = catalog.next_page(reader, 2)
        print('缺 u.db 时老读者:', page.rows, 'done=', page.done)
        newcomer = catalog.open_cursor()
        try:
            catalog.next_page(newcomer, 2)
        except RankingUnavailable as error:
            print(f'缺 u.db 时新读者: RankingUnavailable(shard={error.shard!r})')

        (root / 'u.away').rename(root / 'u.db')
        catalog.close()
        catalog = RankCatalog(root / 'catalog.db')
        rows = []
        while True:
            page = catalog.next_page(reader, 2)
            rows.extend(page.rows)
            if page.done:
                break
        print('恢复后排名:', rows)
        catalog.close()


if __name__ == '__main__':
    main()
